// SPDX-License-Identifier: MIT
#include "vortex/arrow_filter.h"

#include <algorithm>
#include <array>
#include <numeric>

#include "kernels.h"
#include "kernels_output.h"
#include "profile.h"
#include "utf8.h"

namespace quixote::detail::vortex {
namespace {
using interop::foreign::Load;
using interop::foreign::Malformed;
using interop::foreign::Source;

// Arrow C Data exposes logical extents. A view can address any byte of
// any variadic buffer, including bytes shared by many rows.
uint64_t Storage(const Source& source, const ArrowArray& array) {
  const uint64_t end = array.offset + array.length;
  uint64_t bytes = array.buffers[0] ? (end + 7) / 8 : 0;
  auto add = [&](int64_t size) {
    if (size < 0 || __builtin_add_overflow(bytes, uint64_t(size), &bytes))
      Malformed("invalid string buffer size");
  };
  if (source.Type() == NANOARROW_TYPE_STRING_VIEW) {
    add(end * 16);
    add(CheckedSize(array.n_buffers - 3, sizeof(int64_t)));
    for (int64_t i = 0; i < array.n_buffers - 3; ++i)
      add(Load<int64_t>(array.buffers[array.n_buffers - 1], i));
  } else if (source.Type() == NANOARROW_TYPE_STRING) {
    if (array.length) {
      add((end + 1) * 4);
      add(Load<int32_t>(array.buffers[1], end));
    }
  } else {
    add(end * source.width());
  }
  return bytes;
}

std::optional<StringPredicate> BindLeaf(const BoundExpr& expr) {
  if (auto test = StringPredicate::Bind(expr)) return test;
  const auto* e = &expr;
  bool negate = false;
  while (e->op == Op::Not) {
    e = e->left.get();
    negate = !negate;
  }
  // SQL lowers LIKE with an explicit ESCAPE to a compiled regular expression.
  if ((e->op == Op::IsNull || e->op == Op::IsNotNull || e->op == Op::RegexpLike) &&
      e->left->op == Op::Column && e->left->type.is_text())
    return StringPredicate{e, e->left->column, negate};
  return {};
}
}  // namespace

void ProjectLengths(BoundPlan& plan, ScanProjection& projection) {
  // Direct projections and aggregate operands can use the same length slot.
  // Leave a slot alone if any key or other output needs the actual strings.
  auto length = [&](const auto& expr) -> const BoundExpr* {
    const auto* arg = plan.aggregate ? expr->left.get() : expr.get();
    return arg && arg->op == Op::ByteLength && arg->left->op == Op::Column && arg->left->type == Type::Utf8
        ? arg : nullptr;
  };
  if (std::ranges::none_of(plan.values, length)) return;
  std::vector<bool> needs_bytes(projection.outputs.size());
  auto keep = [&](size_t slot) { needs_bytes[slot] = true; };
  for (const auto& key : plan.keys) VisitColumnRefs(*key, keep);
  for (const auto& value : plan.values)
    if (!length(value)) VisitColumnRefs(*value, keep);
  for (auto& value : plan.values) {
    const auto* arg = length(value);
    if (!arg || needs_bytes[arg->left->column]) continue;
    const auto slot = arg->left->column;
    projection.byte_lengths.push_back(projection.outputs[slot]);
    auto column = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, arg->nullable, slot});
    if (plan.aggregate) {
      auto aggregate = std::make_shared<BoundExpr>(*value);
      aggregate->left = std::move(column);
      value = std::move(aggregate);
    } else {
      value = std::move(column);
    }
  }
}

ArrowStrings::ArrowStrings(const ArrowSchema& field, const ArrowArray& array)
    : values_(field.dictionary ? field.dictionary : &field, field.dictionary ? array.dictionary : &array) {
  if (bool(field.dictionary) != bool(array.dictionary)) Malformed("dictionary differs from schema");
  bytes_ = Storage(values_, field.dictionary ? *array.dictionary : array);
  if (field.dictionary) {
    indices_.emplace(&field, &array);
    if (__builtin_add_overflow(bytes_, Storage(*indices_, array), &bytes_))
      Malformed("dictionary size overflow");
  }
}

int64_t ArrowStrings::Index(int64_t row) const {
  if (indices_) {
    if (indices_->IsNull(row)) return -1;
    row = indices_->Integer(row);
    if (row < 0 || row >= values_.length()) Malformed("dictionary index out of range");
  }
  return row;
}

int64_t ArrowStrings::ValueIndex(int64_t row) const {
  const auto index = Index(row);
  return index < 0 || values_.IsNull(index) ? -1 : index;
}

std::string_view ArrowStrings::Value(int64_t index) const {
  const auto view = values_.Bytes(index);
  return {reinterpret_cast<const char*>(view.data.data), size_t(view.size_bytes)};
}

Column ArrowStrings::Lengths(const std::shared_ptr<QueryBudget>& budget, uint64_t begin,
                              std::span<const uint32_t> rows) const {
  if (!indices_ && values_.Type() == NANOARROW_TYPE_STRING_VIEW && !values_.has_validity()) {
    OutputColumn out(budget, {"", Type::Int64, false, {}}, rows.size());
    for (size_t i = 0; i < rows.size(); ++i) {
      const int64_t length = values_.View(begin + rows[i]).size_bytes;
      std::memcpy(out.data + i * 8, &length, 8);
    }
    return out.Finish();
  }
  OutputColumn out(budget, {"", Type::Int64, true, {}}, rows.size());
  bool nulls = false;
  for (size_t i = 0; i < rows.size(); ++i) {
    const auto index = ValueIndex(begin + rows[i]);
    nulls |= index < 0;
    bits::SetBitTo(out.valid, i, index >= 0);
    const int64_t length = index < 0 ? 0 : values_.Bytes(index).size_bytes;
    std::memcpy(out.data + i * 8, &length, 8);
  }
  if (!nulls) out.validity = {};
  return out.Finish();
}

Column ArrowStrings::Gather(const std::shared_ptr<QueryBudget>& budget, uint64_t begin,
                            std::span<const uint32_t> rows) const {
  return MakeStringsWithOffsets<int32_t>(budget, rows.size(), [&](size_t i) -> StringValue {
    const auto index = ValueIndex(begin + rows[i]);
    if (index < 0) return {};
    return Value(index);
  });
}

ArrowMatches::ArrowMatches(const ArrowStrings& strings, StringPredicate predicate,
                           std::pmr::memory_resource* resource)
    : strings_(strings), predicate_(predicate), dictionary_(resource) {
  if (predicate.expr->regex) regex_.emplace(*predicate.expr->regex, resource);
  if (strings.indices_) {
    dictionary_.resize((strings.values_.length() + 31) / 32);
    for (int64_t i = 0; i < strings.values_.length(); ++i) {
      const auto result = Match(strings.values_.IsNull(i) ? -1 : i);
      dictionary_[i / 32] |= uint64_t(result) << (2 * (i % 32));
    }
  }
}

ArrowMatches::Result ArrowMatches::Match(int64_t index) {
  const auto op = predicate_.expr->op;
  if (op == Op::IsNull || op == Op::IsNotNull)
    return ((index < 0) == (op == Op::IsNull)) != predicate_.negate ? Yes : No;
  if (index < 0) return Unknown;
  const auto value = strings_.Value(index);
  if (regex_) return regex_->Like(value) != predicate_.negate ? Yes : No;
  if (op == Op::IsIn && predicate_.expr->membership->has_null) {
    if (!std::ranges::binary_search(predicate_.expr->membership->strings, value)) return Unknown;
    return predicate_.negate ? No : Yes;
  }
  if (predicate_.Matches(value)) return Yes;
  return No;
}

ArrowMatches::Result ArrowMatches::Get(int64_t row) {
  if (!strings_.indices_) return Match(strings_.ValueIndex(row));
  const auto index = strings_.Index(row);
  if (index < 0) return Match(-1);
  return Result((dictionary_[index / 32] >> (2 * (index % 32))) & 3);
}

size_t ArrowMatches::Refine(uint64_t begin, std::span<uint32_t> rows, bool all) {
  auto refine = [&](auto match) {
    size_t kept = 0;
    for (size_t i = 0; i < rows.size(); ++i) {
      const uint32_t row = all ? uint32_t(i) : rows[i];
      rows[kept] = row;
      kept += match(begin + row);
    }
    return kept;
  };
  const auto& values = strings_.values_;
  if (!strings_.indices_ && values.Type() == NANOARROW_TYPE_STRING_VIEW) {
    if (predicate_.require_empty) {
      const bool empty = *predicate_.require_empty;
      return refine([&](int64_t row) {
        return !values.IsNull(row) && (values.View(row).size_bytes == 0) == empty;
      });
    }
    if (predicate_.search) {
      const auto& literals = predicate_.literals;
      const auto search = predicate_.search;
      const bool negate = predicate_.negate;
      if (literals.rest.empty() || literals.rest == "%") {
        // Expanded dictionary entries repeat the same buffer, offset and
        // length. Only a miss needs to validate and resolve that reference.
        struct Hit { uint64_t reference; int32_t size; bool found; };
        std::array<Hit, 512> recent{};
        return refine([&](int64_t row) {
          if (values.IsNull(row)) return false;
          const auto* entry = values.ViewEntry(row);
          const auto size = Load<int32_t>(entry, 0);
          if (size <= 12) {
            const auto view = values.View(row);
            const std::string_view text(reinterpret_cast<const char*>(view.data.data), view.size_bytes);
            return (text.size() >= literals.first.size() && search(text, literals.first) != text.npos) != negate;
          }
          const auto reference = Load<uint64_t>(entry, 1);
          auto& hit = recent[(Load<uint32_t>(entry, 3) >> 5) % recent.size()];
          if (hit.reference != reference || hit.size != size) {
            const auto view = values.View(row);
            const std::string_view text(reinterpret_cast<const char*>(view.data.data), size);
            hit = {reference, size, search(text, literals.first) != text.npos};
          }
          return hit.found != negate;
        });
      }
      return refine([&](int64_t row) {
        if (values.IsNull(row)) return false;
        const auto view = values.View(row);
        return literals.Matches({reinterpret_cast<const char*>(view.data.data), size_t(view.size_bytes)}, search)
               != negate;
      });
    }
  }
  return refine([&](int64_t row) { return Get(row) == Yes; });
}

Column ArrowMatches::Booleans(const std::shared_ptr<QueryBudget>& budget, uint64_t begin, size_t rows) {
  OutputColumn out(budget, {"", Type::Boolean, true, {}}, rows);
  for (size_t i = 0; i < rows; ++i) {
    const auto result = Get(begin + i);
    bits::SetBitTo(out.valid, i, result != Unknown);
    bits::SetBitTo(reinterpret_cast<uint8_t*>(out.data), i, result == Yes);
  }
  return out.Finish();
}

void ArrowFilter::Project(ArrowSchema& schema, ArrowArray& array) {
  if (array.n_children != schema.n_children || (array.n_children && (!array.children || !schema.children)) ||
      array.offset < 0 || array.length < 0 || array.length > INT64_MAX - array.offset)
    Malformed("invalid Vortex record batch");
  for (int64_t i = 0; i < schema.n_children; ++i) {
    auto* field = schema.children[i];
    auto* child = array.children[i];
    if (!field || !field->format || (field->dictionary && !field->dictionary->format))
      Malformed("missing Vortex field");
    const std::string_view format = (field->dictionary ? field->dictionary : field)->format;
    if (format != "vu" && format != "u") {
      fields_.push_back(field);
      arrays_.push_back(child);
      continue;
    }
    if (!child || child->length < array.offset + array.length) Malformed("short Vortex string column");
    if (strings_.empty()) strings_.resize(schema.n_children);
    strings_[i] = std::make_unique<ArrowStrings>(*field, *child);
    if (__builtin_add_overflow(bytes_, strings_[i]->bytes(), &bytes_)) Malformed("string size overflow");
  }
  if (strings_.empty()) return;
  // Keep the producer's root and child list intact for its release callback.
  // The projected struct borrows those children until the next pull.
  original_.value = array;
  array.release = [](ArrowArray* self) { self->release = nullptr; };
  array.n_children = schema.n_children = arrays_.size();
  array.children = arrays_.data();
  schema.children = fields_.data();
}

void ArrowFilter::Slice(std::vector<Column>& out, std::span<const Column> imported, uint64_t begin) const {
  out.clear();
  size_t next = 0;
  for (const auto& string : strings_) {
    if (string) out.emplace_back().offset = original_.value.offset + begin;
    else {
      out.push_back(imported[next++]);
      out.back().offset += begin;
    }
  }
}

void ArrowFilter::Bind(const BoundPlan& plan, std::span<const size_t> positions,
                       std::pmr::memory_resource* resource) {
  auto bind = [&](const BoundExpr& expr) {
    const auto test = BindLeaf(expr);
    if (!test || !At(positions[test->column])) return false;
    tests_.emplace_back(*At(positions[test->column]), *test, resource);
    return true;
  };
  // Only a leading run may narrow the selection. For mixed Boolean trees
  // leave AND, OR and NOT to SelectRows, substituting nullable Boolean
  // columns for the string tests. Preserve checked expressions and their order.
  using Expr = std::shared_ptr<const BoundExpr>;
  auto rewrite = [&](auto&& self, const Expr& expr) -> Expr {
    if (expr->op == Op::And || expr->op == Op::Or || expr->op == Op::Not) {
      auto copy = std::make_shared<BoundExpr>(*expr);
      copy->left = self(self, expr->left);
      if (expr->right) copy->right = self(self, expr->right);
      return copy;
    }
    if (bind(*expr)) {
      const size_t slot = positions.size() + tests_.size() - prefix_ - 1;
      return std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Boolean, true, slot});
    }
    VisitColumnRefs(*expr, [&](size_t slot) {
      if (At(positions[slot]) && std::ranges::find(materialize_, slot) == materialize_.end())
        materialize_.push_back(slot);
    });
    return expr;
  };
  for (const auto& expr : plan.predicates) {
    if (residual_.predicates.empty() && bind(*expr)) ++prefix_;
    else residual_.predicates.push_back(rewrite(rewrite, expr));
  }
}

std::span<const uint32_t> ArrowFilter::Select(const std::shared_ptr<QueryBudget>& budget, const BoundPlan& plan,
    std::span<const size_t> positions, std::vector<Column>& columns, uint64_t begin,
    size_t rows, ScanWork& work, std::optional<size_t> active) {
  ProfileScope filter(work.filter_profile);
  auto& selection = *work.selection;
  if (!begin) Bind(plan, positions, selection.get_allocator().resource());
  if (active && !*active) return {};
  begin += original_.value.offset;
  if (selection.size() < rows) {
    selection.clear();
    selection.reserve(rows);
    selection.resize(rows);
  }
  for (size_t i = 0; i < prefix_; ++i) {
    active = tests_[i].Refine(begin, std::span(selection).first(active.value_or(rows)), !active);
    if (!*active) return {};
  }
  if (residual_.predicates.empty()) {
    if (!active) std::iota(selection.begin(), selection.begin() + rows, uint32_t{0});
    return std::span(selection).first(active.value_or(rows));
  }
  for (size_t i = prefix_; i < tests_.size(); ++i) columns.push_back(tests_[i].Booleans(budget, begin, rows));
  if (!materialize_.empty()) {
    std::pmr::vector<uint32_t> all(rows, selection.get_allocator().resource());
    std::iota(all.begin(), all.end(), uint32_t{0});
    for (auto slot : materialize_) columns[slot] = At(positions[slot])->Gather(budget, begin, all);
  }
  std::optional<SelectedPrefix> prefix;
  if (active) prefix = SelectedPrefix{0, *active};
  return SelectRows(*work.scratch, residual_, columns, 0, rows, selection, nullptr, prefix);
}
}  // namespace quixote::detail::vortex
