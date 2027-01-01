// SPDX-License-Identifier: MIT
#include "kernels_visit.h"
#include "list_column.h"
#include "list_series.h"
#include "nested.h"
#include "nested_copy.h"
#include "nested_key.h"
#include "kernels_output.h"
#include "profile.h"
#include "quantile.h"
#include "range_selection.h"
#include "scan_predicate.h"
#include "string_ops_view.h"
#include <array>
#include <numeric>

namespace quixote::detail {
namespace {
// A comparison of two columns or literals of one type, or of two decimals of
// any scales, a membership or null test on a column, and a Boolean column
// cannot fail. None of them computes a value. The right arm of an OR sees only
// the rows that the left one drops, and the outputs could not use such a value
// for the others. See KeptResults::SameColumns.
bool CannotFail(const BoundExpr& e) {
  auto operand = [](const BoundExpr& x) { return x.op == Op::Column || x.op == Op::Literal; };
  auto decimal = [](const BoundExpr& x) { return x.type.id() == TypeId::Decimal128; };
  switch (e.op) {
    case Op::Less: case Op::LessEqual: case Op::Equal: case Op::NotEqual:
      return operand(*e.left) && operand(*e.right) && !e.left->type.is_nested() &&
             (e.left->type == e.right->type || (decimal(*e.left) && decimal(*e.right)));
    case Op::IsIn: case Op::IsNull: case Op::IsNotNull:
      return e.left->op == Op::Column && !e.left->type.is_nested();
    case Op::Column:
      return e.type == Type::Boolean;
    default:
      return false;
  }
}

// An AND or OR whose every leaf cannot fail may be decided arm by arm: no row
// that one arm has decided has an error to report from the other. Any other
// boolean expression is evaluated whole, on its original input, so that a
// failure in either arm is still raised.
bool DecidedByArm(const BoundExpr& e) {
  CheckStack();
  if (e.op == Op::And || e.op == Op::Or) return DecidedByArm(*e.left) && DecidedByArm(*e.right);
  return CannotFail(e);
}

std::optional<size_t> SelectCompound(const BoundExpr& expr, std::span<const Column> input,
                                     uint64_t begin, uint64_t count, std::span<uint32_t> rows,
                                     bool all) {
  PredicateMask predicate;
  if (!predicate.Bind(expr, input, begin)) return {};
  if (all || rows.size() == count) {
    return CompactMasks(count, reinterpret_cast<std::byte*>(rows.data()),
                        [&](size_t row, unsigned n) { return predicate.Mask(row, n); });
  }
  // Visit only words containing survivors. Each word is read before the in-place write can reach it.
  size_t selected = 0;
  for (size_t i = 0; i < rows.size();) {
    const uint64_t base = rows[i] & ~uint32_t{63};
    uint64_t open = 0;
    do open |= uint64_t{1} << (rows[i++] - base);
    while (i < rows.size() && rows[i] < base + 64);
    for (auto mask = predicate.Mask(base, std::min<uint64_t>(64, count - base), open); mask; mask &= mask - 1)
      rows[selected++] = static_cast<uint32_t>(base + std::countr_zero(mask));
  }
  return selected;
}

// Narrows `rows[0, active)`, ascending row numbers, to those where `predicate`
// is true, in place, and returns how many remain. With `all` the input is
// every row of the batch: `rows` holds nothing yet and `active` is `count`.
uint64_t Narrow(KernelScratch& scratch, const BoundExpr& predicate, std::span<const Column> input,
                uint64_t begin, uint64_t count, uint32_t* rows, uint64_t active, bool all) {
  CheckStack();
  if (const auto test = TextComparison::Bind(predicate)) {
    const auto& column = input[test->column];
    if (Dictionary(column)) {
      if (test->literal.empty() && column.children->dictionary_identity &&
          column.children->dictionary_identity->offsets_valid.load(std::memory_order_acquire)) {
        const uint64_t cached = column.children->dictionary_identity->empty_info.load(std::memory_order_acquire);
        if (cached || active >= column.children->length) {
          const auto [empty_count, empty_code] = DictionaryEmptyInfo(*column.children);
          if (empty_count <= 1) {
            const bool want_empty = predicate.op == Op::Equal;
            const auto* validity = column.validity.size()
                ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
            const auto base = column.offset + begin;
            if (empty_count == 0) {
              if (want_empty) return 0;
              if (!validity) {
                if (all) std::iota(rows, rows + active, uint32_t{0});
                return active;
              }
              uint64_t selected = 0;
              for (uint64_t j = 0; j < active; ++j) {
                const auto row = all ? static_cast<uint32_t>(j) : rows[j];
                const bool keep = bits::GetBit(validity, base + row);
                rows[selected] = row;
                selected += keep;
              }
              return selected;
            }
            const auto* numbers = column.values.data() + base * sizeof(uint32_t);
            uint64_t selected = 0;
            if (!validity) {
              for (uint64_t j = 0; j < active; ++j) {
                const auto row = all ? static_cast<uint32_t>(j) : rows[j];
                uint32_t code;
                std::memcpy(&code, numbers + row * sizeof(uint32_t), sizeof(uint32_t));
                rows[selected] = row;
                selected += (code == empty_code) == want_empty;
              }
            } else {
              for (uint64_t j = 0; j < active; ++j) {
                const auto row = all ? static_cast<uint32_t>(j) : rows[j];
                if (!bits::GetBit(validity, base + row)) continue;
                uint32_t code;
                std::memcpy(&code, numbers + row * sizeof(uint32_t), sizeof(uint32_t));
                rows[selected] = row;
                selected += (code == empty_code) == want_empty;
              }
            }
            return selected;
          }
        }
      }
      const auto* dict = Dictionary(column);
      const bool want_eq = predicate.op == Op::Equal;
      const auto lit_len = static_cast<int64_t>(test->literal.size());
      const char* lit_data = test->literal.data();
      if (dict->offset_width == 4 && !column.validity.size() && !dict->validity.size()) {
        const auto* numbers = column.values.data() + (column.offset + begin) * sizeof(uint32_t);
        const auto* offsets = dict->offsets.data();
        const auto* bytes = reinterpret_cast<const char*>(dict->values.data());
        const auto match_codes = [&](auto&& eq_bytes) -> std::pair<uint32_t, uint32_t> {
          const uint64_t entries = column.children->length;
          if (!entries || entries > active * 2 || !column.children->dictionary_identity ||
              !column.children->dictionary_identity->offsets_valid.load(std::memory_order_acquire))
            return {2, 0};
          const int64_t total_end = StringOffset(offsets, entries, 4);
          if (total_end < 0 || static_cast<uint64_t>(total_end) > dict->values.size()) return {2, 0};
          uint32_t count_found = 0, found_code = 0;
          int32_t start;
          std::memcpy(&start, offsets, sizeof(int32_t));
          for (uint64_t i = 0; i < entries; ++i) {
            int32_t end;
            std::memcpy(&end, offsets + (i + 1) * sizeof(int32_t), sizeof(int32_t));
            if (static_cast<int64_t>(end) - start == lit_len && eq_bytes(bytes + start)) {
              found_code = static_cast<uint32_t>(i);
              if (++count_found > 1) return {2, 0};
            }
            start = end;
          }
          return {count_found, found_code};
        };
        auto run = [&](auto&& eq_bytes) {
          const auto [found_count, found_code] = match_codes(eq_bytes);
          if (found_count == 0) {
            if (want_eq) return uint64_t{0};
            if (all) std::iota(rows, rows + active, uint32_t{0});
            return active;
          }
          if (found_count == 1) {
            uint64_t selected = 0;
            for (uint64_t j = 0; j < active; ++j) {
              const auto row = all ? static_cast<uint32_t>(j) : rows[j];
              uint32_t code;
              std::memcpy(&code, numbers + row * sizeof(uint32_t), sizeof(uint32_t));
              rows[selected] = row;
              selected += ((code == found_code) == want_eq);
            }
            return selected;
          }
          uint64_t selected = 0;
          for (uint64_t j = 0; j < active; ++j) {
            const auto row = all ? static_cast<uint32_t>(j) : rows[j];
            uint32_t code;
            std::memcpy(&code, numbers + row * sizeof(uint32_t), sizeof(uint32_t));
            int32_t start, end;
            std::memcpy(&start, offsets + code * sizeof(int32_t), sizeof(int32_t));
            std::memcpy(&end, offsets + (code + 1) * sizeof(int32_t), sizeof(int32_t));
            const bool eq = (static_cast<int64_t>(end) - start == lit_len) && eq_bytes(bytes + start);
            rows[selected] = row;
            selected += (eq == want_eq);
          }
          return selected;
        };
        if (lit_len == 0) return run([](const char*) { return true; });
        if (lit_len == 1) {
          const char c = lit_data[0];
          return run([c](const char* p) { return p[0] == c; });
        }
        if (lit_len == 2) {
          uint16_t lit;
          std::memcpy(&lit, lit_data, 2);
          return run([lit](const char* p) { uint16_t v; std::memcpy(&v, p, 2); return v == lit; });
        }
        if (lit_len == 4) {
          uint32_t lit;
          std::memcpy(&lit, lit_data, 4);
          return run([lit](const char* p) { uint32_t v; std::memcpy(&v, p, 4); return v == lit; });
        }
        if (lit_len == 8) {
          uint64_t lit;
          std::memcpy(&lit, lit_data, 8);
          return run([lit](const char* p) { uint64_t v; std::memcpy(&v, p, 8); return v == lit; });
        }
        return run([lit_data, n = static_cast<size_t>(lit_len)](const char* p) { return std::memcmp(p, lit_data, n) == 0; });
      }
      const StringColumnView texts(column);
      uint64_t selected = 0;
      for (uint64_t j = 0; j < active; ++j) {
        const auto row = all ? static_cast<uint32_t>(j) : rows[j];
        const auto text = texts.Get(begin + row);
        rows[selected] = row;
        selected += text && ((*text == test->literal) == want_eq);
      }
      return selected;
    }
    // Equality with an empty string needs only the two offsets and validity.
    if (test->literal.empty()) {
      const auto* offsets = column.offsets.data();
      const auto* validity = column.validity.size() ?
          reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
      const auto width = column.offset_width;
      const bool want_empty = predicate.op == Op::Equal;
      uint64_t selected = 0;
      for (uint64_t j = 0; j < active; ++j) {
        const auto row = all ? static_cast<uint32_t>(j) : rows[j];
        const auto i = column.offset + begin + row;
        rows[selected] = row;
        if (validity && !bits::GetBit(validity, i)) continue;
        const bool empty = StringOffset(offsets, i, width) == StringOffset(offsets, i + 1, width);
        selected += empty == want_empty;
      }
      return selected;
    }
  }
  if (all && (predicate.op == Op::Less || predicate.op == Op::Equal) &&
      predicate.left->op == Op::Column && predicate.left->type == Type::Int64 &&
      predicate.right->op == Op::Literal) {
    const auto& column = input[predicate.left->column];
    const auto* data = column.values.data() + (column.offset + begin) * 8;
    return SelectInt64(data, count, predicate.right->value, predicate.op == Op::Less,
                       reinterpret_cast<std::byte*>(rows), column.validity.size() ?
                           reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr,
                       column.offset + begin);
  }
  if (auto range = BindIntegerRange(predicate, input, begin)) {
    if (!all) return range->Refine({rows, static_cast<size_t>(active)});
    return CompactMasks(count, reinterpret_cast<std::byte*>(rows),
                        [&](size_t row, unsigned n) { return range->Mask(row, n); });
  }
  const bool pair = predicate.left && predicate.right &&
      predicate.left->op == Op::Column && predicate.right->op == Op::Column;
  const bool text = ((predicate.op == Op::Equal || predicate.op == Op::NotEqual) && predicate.left->type.has_byte_offsets()) || IsTextRange(predicate);
  if (pair || text || predicate.op == Op::And || predicate.op == Op::Or ||
      predicate.op == Op::Not || predicate.op == Op::IsIn) {
    if (auto matched = SelectCompound(predicate, input, begin, count, {rows, static_cast<size_t>(active)}, all))
      return *matched;
  }
  if ((predicate.op == Op::IsNull || predicate.op == Op::IsNotNull) &&
      predicate.left->op == Op::Column) {
    const auto& col = input[predicate.left->column];
    const bool present = predicate.op == Op::IsNotNull;
    if (!col.validity.size()) {
      if (!present) return 0;
      if (all) std::iota(rows, rows + active, uint32_t{0});
      return active;
    }
    const auto* validity = reinterpret_cast<const uint8_t*>(col.validity.data());
    const auto offset = col.offset + begin;
    if (all) {
      return CompactMasks(count, reinterpret_cast<std::byte*>(rows), [&](size_t row, unsigned n) {
        const auto valid = ValidityMask(validity, offset + row, n);
        return (present ? valid : ~valid) & (UINT64_MAX >> (64 - n));
      });
    }
    uint64_t selected = 0;
    for (const auto row : std::span(rows, active)) {
      rows[selected] = row;
      selected += bits::GetBit(validity, offset + row) == present;
    }
    return selected;
  }
  if (predicate.op == Op::And && DecidedByArm(predicate)) {
    active = Narrow(scratch, *predicate.left, input, begin, count, rows, active, all);
    return active ? Narrow(scratch, *predicate.right, input, begin, count, rows, active, false) : 0;
  }
  if (predicate.op == Op::Or && DecidedByArm(predicate)) {
    // The expression evaluator reads every operand of a boolean node for
    // every row, one row at a time. Here the left arm narrows a copy of the
    // rows, the right arm narrows the rows the left arm did not keep, and the
    // two ascending results merge. Each leaf runs its typed comparison.
    auto* resource = scratch.slots.get_allocator().resource();
    std::pmr::vector<uint32_t> left(active, resource);
    if (!all) std::copy_n(rows, active, left.data());
    const auto kept = Narrow(scratch, *predicate.left, input, begin, count, left.data(), active, all);
    std::pmr::vector<uint32_t> rest(active - kept, resource);
    uint64_t undecided = 0;
    for (uint64_t i = 0, l = 0; i < active; ++i) {
      const auto row = all ? static_cast<uint32_t>(i) : rows[i];
      if (l < kept && left[l] == row) ++l;
      else rest[undecided++] = row;
    }
    const auto also = undecided
        ? Narrow(scratch, *predicate.right, input, begin, count, rest.data(), undecided, false) : 0;
    std::merge(left.begin(), left.begin() + kept, rest.begin(), rest.begin() + also, rows);
    return kept + also;
  }
  uint64_t selected = 0;
  const auto selection = all ? Selection{} : Selection{std::span<const uint32_t>(rows, active)};
  const ReuseScope reuse(scratch, ReuseScope::Predicate(scratch, predicate), begin, count, selection);
  VisitRows(!all, std::span<const uint32_t>(rows, active), [&](auto index) {
    VisitExpression(scratch, predicate, input, begin, count, selection, [&](auto get, auto is_valid) {
      for (uint64_t i = 0; i < active; ++i) {
        const auto row = index(i);
        rows[selected] = row;
        selected += is_valid(row) && get(row) != 0;
      }
    });
  });
  return selected;
}

using Conditions = std::pmr::vector<const BoundExpr*>;

// Narrow() for several conditions after one has failed. That matters only for a row that all the others let through. So
// such a row stays until they are tested, and then the condition fails after all.
uint64_t NarrowAgain(KernelScratch& scratch, const Conditions& conditions, std::span<const Column> input,
                     uint64_t begin, uint64_t count, uint32_t* rows, uint64_t active) {
  for (const auto* condition : conditions) {
    if (!active) return 0;
    if (!CanFailOnAnyRow(*condition)) {
      active = Narrow(scratch, *condition, input, begin, count, rows, active, false);
      continue;
    }
    scratch.next = 0;
    const auto passes = Evaluate(scratch, *condition, input, begin, count, Selection{std::span<const uint32_t>(rows, active)});
    uint64_t kept = 0;
    for (uint64_t i = 0; i < active; ++i) {
      const auto row = rows[i];
      rows[kept] = row;
      kept += (passes.errors && bits::GetBit(passes.errors, row)) || (IsValid(passes, row) && ReadLane(passes, row) != 0);
    }
    active = kept;
  }
  for (const auto* condition : conditions)
    if (active && CanFailOnAnyRow(*condition)) active = Narrow(scratch, *condition, input, begin, count, rows, active, false);
  return active;
}

// The parts of the condition that can fail on a row, or those that cannot.
void AddConditions(const BoundExpr& condition, bool can_fail, Conditions& conditions) {
  CheckStack();
  if (condition.op == Op::And) {
    AddConditions(*condition.left, can_fail, conditions);
    AddConditions(*condition.right, can_fail, conditions);
  } else if (CanFailOnAnyRow(condition) == can_fail) {
    conditions.push_back(&condition);
  }
}
}  // namespace

std::span<const uint32_t> SelectRows(KernelScratch& scratch, const BoundPlan& plan,
    std::span<const Column> input,
    uint64_t begin, uint64_t count, std::pmr::vector<uint32_t>& selection,
    ProfileSlot* filter, std::optional<SelectedPrefix> prefix, size_t end) {
  if (plan.predicates.empty() || count == 0) return {};
  ProfileScope filter_scope(filter);
  if (selection.size() < count) {
    // Discard old indices and reserve directly; growth must not double scratch capacity.
    const auto needed = CheckedSize(count);
    selection.clear();
    selection.reserve(needed);
    selection.resize(needed);
  }
  uint64_t active = prefix ? prefix->rows : count;
  if (!active) return {};
  // Whether the next condition sees every row. Then it needs no list of rows, which costs more than a loop over a block.
  bool all = !prefix;
  const auto predicates = std::span(plan.predicates).first(std::min(end, plan.predicates.size()));
  const auto ranges = all ? BindScanRanges(predicates, input, begin) : FilterRanges{};
  if (ranges.size) {
    active = SelectRanges(ranges.view(), count, reinterpret_cast<std::byte*>(selection.data()));
    if (!active) return {};
    all = active == count;
  }
  auto rest = predicates.subspan(prefix ? prefix->predicates : ranges.predicates);
  for (; active && !rest.empty(); rest = rest.subspan(1)) {
    const auto& predicate = *rest.front();
    // Whether another condition can still drop a row on which this one fails.
    const bool others = rest.size() > 1 || predicate.op == Op::And;
    Conditions conditions(scratch.slots.get_allocator().resource());
    std::pmr::vector<uint32_t> before(conditions.get_allocator().resource());
    if (others && !all && CanFailOnAnyRow(predicate)) before.assign(selection.begin(), selection.begin() + active);
    try {
      active = Narrow(scratch, predicate, input, begin, count, selection.data(), active, all);
    } catch (const EngineError& error) {
      // Only an error about a value depends on the row. Those that cannot fail go first now, as they are quicker.
      if (error.code() != ErrorCode::Invalid || !others || (!all && before.empty())) throw;
      if (all) std::iota(selection.begin(), selection.begin() + active, uint32_t{0});
      else std::ranges::copy(before, selection.begin());
      for (const bool can_fail : {false, true})
        for (const auto& condition : rest) AddConditions(*condition, can_fail, conditions);
      return {selection.data(), static_cast<size_t>(NarrowAgain(scratch, conditions, input, begin, count, selection.data(), active))};
    }
    all = active == count;
  }
  return {selection.data(), static_cast<size_t>(active)};
}

Column GatherColumn(const std::shared_ptr<QueryBudget>& budget, const Field& field,
                    const Column& column, std::span<const uint32_t> selection, bool preserve_storage) {
  if (field.type.is_nested()) return GatherNested(budget, field.type, column, selection);
  if (Dictionary(column)) {
    if (!preserve_storage) {
      const StringColumnView view(column);
      return MakeStrings(budget, selection.size(), field.type.offset_width(),
                         [&](size_t i) { return view.Get(selection[i]); });
    }
    if (selection.empty()) {
      Column empty{{}, {}, 0, 0, {}, column.offset_width};
      empty.children = column.children;
      return empty;
    }
    auto values = MutableBuffer::Allocate(budget, CheckedSize(selection.size(), sizeof(uint32_t)));
    auto* out = reinterpret_cast<uint32_t*>(values.data());
    const auto* src = column.values.data() + column.offset * sizeof(uint32_t);
    for (size_t i = 0; i < selection.size(); ++i)
      std::memcpy(out + i, src + static_cast<size_t>(selection[i]) * sizeof(uint32_t), sizeof(uint32_t));
    Buffer validity;
    if (column.validity.size()) {
      auto bits = MutableBuffer::Allocate(budget, (selection.size() + 7) / 8);
      std::memset(bits.data(), 0, bits.size());
      const auto* valid_src = reinterpret_cast<const uint8_t*>(column.validity.data());
      auto* valid_out = reinterpret_cast<uint8_t*>(bits.data());
      for (size_t i = 0; i < selection.size(); ++i)
        if (bits::GetBit(valid_src, column.offset + selection[i])) valid_out[i >> 3] |= uint8_t(1u << (i & 7));
      validity = std::move(bits).Freeze();
    }
    Column gathered{std::move(values).Freeze(), std::move(validity), 0, 0, {}, column.offset_width};
    gathered.children = column.children;
    return gathered;
  }
  if (field.type.has_byte_offsets())
    return GatherStrings(budget, column, selection);
  if (selection.empty()) return {};
  // Nullability belongs to the schema. A batch with no nulls needs no
  // output bitmap, even when another batch of the same field has nulls.
  const Field storage{"", field.type, field.nullable && column.validity.size(), {}};
  const bool narrow = preserve_storage && column.value_width && field.type.precision() <= 18;
  if (field.type != Type::Boolean && (!column.value_width || narrow)) {
    // A gather that preserves the representation only needs the physical
    // width. In particular, narrow integers need no per-row type switch.
    OutputColumn output(budget, storage, selection.size(), column.value_width);
    const auto* validity = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
    const auto gather = [&]<std::size_t W>() {
      const auto* values = column.values.data() + column.offset * W;
      if (!validity) {
        for (size_t row = 0; row < selection.size(); ++row)
          std::memcpy(output.data + row * W, values + selection[row] * W, W);
        return;
      }
      for (size_t row = 0; row < selection.size(); ++row) {
        const auto index = selection[row];
        const bool valid = bits::GetBit(validity, column.offset + index);
        if (valid) std::memcpy(output.data + row * W, values + index * W, W);
        else std::memset(output.data + row * W, 0, W);
        if (output.valid) bits::SetBitTo(output.valid, row, valid);
      }
    };
    switch (narrow ? column.value_width : ValueBitWidth(field.type) / 8) {
      case 1: gather.template operator()<1>(); break;
      case 2: gather.template operator()<2>(); break;
      case 4: gather.template operator()<4>(); break;
      case 8: gather.template operator()<8>(); break;
      case 16: gather.template operator()<16>(); break;
      default: throw EngineError(ErrorCode::Internal, "unsupported gather width");
    }
    auto result = output.Finish();
    result.value_width = column.value_width;
    return result;
  }
  OutputColumn output(budget, storage, selection.size());
  const auto vector = ColumnVector(field.type, column);
  VisitTypedValues(field.type, vector, [&](auto get) {
    VisitValidity(vector, [&](auto valid) {
      Write(output, field.type, selection.size(),
            [selection](uint64_t row) { return selection[row]; }, get, valid);
    });
  });
  return output.Finish();
}

namespace {
// The column in which a field of a struct is stored, if it can stand for the field in these rows: no struct is NULL there,
// or the fields have no NULLs of their own and those of the structs can take their place.
std::optional<Column> StoredField(const BoundExpr& expr, std::span<const Column> input, uint64_t begin, uint64_t count) {
  if (expr.op == Op::Column) return input[expr.column];
  if (expr.op != Op::StructField) return {};
  const auto structs = StoredField(*expr.left, input, begin, count);
  if (!structs || !structs->children) return {};
  auto field = structs->children->columns[expr.column];
  const auto* valid = structs->validity.size() ? reinterpret_cast<const uint8_t*>(structs->validity.data()) : nullptr;
  bool all = true;
  for (uint64_t row = 0; valid && all && row < count; row += 64) {
    const auto rows = static_cast<unsigned>(std::min<uint64_t>(64, count - row));
    all = !(~ValidityMask(valid, structs->offset + begin + row, rows) << (64 - rows));
  }
  if (!all) {
    if (field.validity.size() || field.offset) return {};
    field.validity = structs->validity;
  }
  field.offset += structs->offset;
  return field;
}
}  // namespace

// For ChosenText() of a column that holds numbers of dictionary entries: the numbers stay, and only the rows that are NULL are new.
// Text itself is copied, because a result must not take along that of the rows which the condition rejects.
static Column ChooseNumbers(const std::shared_ptr<QueryBudget>& budget, KernelScratch& scratch, const Field& field, const BoundExpr& expr,
                            std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection) {
  scratch.next = 0;
  Vector holds;
  if (!EvaluateCondition(scratch, *expr.left, input, begin, count, selection, holds)) holds = Evaluate(scratch, *expr.left, input, begin, count, selection);
  if (const auto row = FirstError(holds, {}, count, selection, false)) ThrowFailure(scratch, *expr.left, input, begin, count, *row);
  auto column = input[expr.right->column];
  column.offset += begin;
  const auto rows = selection ? selection->size() : count;
  auto validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
  auto* kept = reinterpret_cast<uint8_t*>(validity.data());
  std::memset(kept, 0, validity.size());
  const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  uint64_t all = 0;
  VisitValues(holds, [&](auto get) {
    for (uint64_t i = 0; i < rows; ++i) {
      const uint64_t row = selection ? (*selection)[i] : i;
      const bool keep = get(row) && IsValid(holds, row) && (!valid || bits::GetBit(valid, column.offset + row));
      kept[i / 8] |= static_cast<uint8_t>(keep << (i % 8));
      all += keep;
    }
  });
  // The bits begin at the first row, so the numbers have to as well.
  if (selection) column = GatherColumn(budget, field, column, *selection, true);
  column.values = column.values.Slice(column.offset * sizeof(uint32_t), rows * sizeof(uint32_t));
  column.offset = 0;
  column.validity = all < rows ? std::move(validity).Freeze() : Buffer{};
  return column;
}

Batch Project(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
    KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection, bool preserve_storage,
    std::optional<Column> row_positions, bool checked, bool takes_numbers) {
  const bool filtered = selection.has_value();
  const auto rows = filtered ? selection->size() : count;
  const ReuseScope reuse(scratch, ReuseScope::Outputs(scratch), begin, count, selection);
  std::pmr::vector<Column> columns(resource);
  columns.reserve(plan.values.size() + (row_positions.has_value() ? 1 : 0));
  std::pmr::vector<uint8_t> passed(plan.values.size() + row_positions.has_value(), resource);
  for (std::size_t c = 0; c < plan.values.size(); ++c) {
    const auto& expr = *plan.values[c];
    passed[c] = expr.op == Op::Column;
    if (expr.op == Op::StructField) {
      if (auto column = StoredField(expr, input, begin, count)) {
        column->offset += begin;
        passed[c] = true;
        columns.push_back(filtered ? GatherColumn(budget, plan.schema.fields[c], *column, *selection, true) : std::move(*column));
        continue;
      }
    }
    if (IsQuantile(expr.op) && expr.left->op == Op::Column && c + 1 < plan.values.size()) {
      const auto values = ColumnVector(expr.left->type, input[expr.left->column], begin);
      if (const auto n = ProjectQuantiles(budget, plan, c, values, count, selection, columns, scratch.query)) {
        c += n - 1;
        continue;
      }
    }
    if (expr.op == Op::EncodeKey || expr.op == Op::DecodeKey) {
      scratch.next = 0;
      const auto values = Evaluate(scratch, *expr.left, input, begin, count, selection);
      if (const auto row = FirstError(values, {}, count, selection, false))
        ThrowFailure(scratch, *expr.left, input, begin, count, *row);
      const auto at = [&](size_t i) -> uint64_t { return filtered ? (*selection)[i] : i; };
      columns.push_back(expr.op == Op::EncodeKey ? EncodeKeys(budget, expr.left->type, values, rows, at, scratch.query) :
          DecodeKeys(budget, expr.type, rows, [&](size_t i) -> StringValue {
            return IsValid(values, at(i)) ? ReadString(values, at(i)) : std::nullopt;
          }, scratch.query));
      continue;
    }
    if (expr.op == Op::SeriesParts) {
      columns.push_back(PackSeriesParts(scratch, budget, expr, input, begin, count, selection));
      continue;
    }
    if (expr.type.is_nested() && expr.op != Op::Column) {
      scratch.next = 0;
      auto value = Evaluate(scratch, expr, input, begin, count, selection);
      if (const auto row = FirstError(value, {}, count, selection, false))
        ThrowFailure(scratch, expr, input, begin, count, *row);
      auto packed = PackNested(budget, expr.type, value, count, selection, scratch.query);
      columns.push_back(packed ? std::move(*packed) : PackCells(budget, expr.type, rows, [&](size_t i) {
        return CellAt(expr.type, value, filtered ? (*selection)[i] : i);
      }));
      continue;
    }
    if (const auto* chosen = ChosenText(expr); chosen && Dictionary(input[chosen->column])) {
      columns.push_back(ChooseNumbers(budget, scratch, plan.schema.fields[c], expr, input, begin, count, selection));
      passed[c] = true;
      continue;
    }
    if (expr.type.has_byte_offsets() && expr.op != Op::Column) {
      scratch.next = 0;
      // MakeStrings checks the cumulative offsets of the selected output.
      // A final offset-width cast can therefore materialize its operand directly.
      const auto& operand =
          expr.op == Op::Cast && !(expr.value & kCastTries) && expr.left->type.has_byte_offsets() ? *expr.left : expr;
      auto value = Evaluate(scratch, operand, input, begin, count, selection);
      if (const auto row = FirstError(value, {}, count, selection, false))
        ThrowFailure(scratch, operand, input, begin, count, *row);
      columns.push_back(MakeStrings(budget, rows, expr.type.offset_width(), [&](size_t i) -> StringValue {
        auto row = filtered ? (*selection)[i] : i;
        return IsValid(value, row) ? ReadString(value, row) : std::nullopt;
      }));
      continue;
    }
    const bool narrow = expr.op == Op::Column && preserve_storage &&
        input[expr.column].value_width && expr.type.precision() <= 18;
    if (expr.op == Op::Column && (!input[expr.column].value_width || narrow)) {
      auto column = input[expr.column];
      column.offset += begin;
      columns.push_back(filtered ? GatherColumn(budget, plan.schema.fields[c], column, *selection, true) :
                                   std::move(column));
    } else {
      OutputColumn output(budget, plan.schema.fields[c], rows);
      VisitRows(filtered, selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
        VisitExpression(scratch, expr, input, begin, count, selection, [&](auto get, auto valid) {
          Write(output, plan.schema.fields[c].type, rows, index, get, valid);
        });
      });
      columns.push_back(output.Finish());
    }
  }
  if (row_positions) columns.push_back(std::move(*row_positions));
  if (checked && !filtered) {
    return MakeProjectedBatch(budget, plan.schema, rows, columns, passed, preserve_storage || takes_numbers);
  }
  return preserve_storage || takes_numbers ? MakeSinkBatch(budget, plan.schema, rows, columns) :
                                             MakeBatch(budget, plan.schema, rows, columns);
}
}  // namespace quixote::detail
