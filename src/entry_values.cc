// SPDX-License-Identifier: MIT
#include "entry_values.h"

#include <algorithm>
#include <bit>
#include <cstring>
#include <map>
#include <ranges>
#include <set>
#include <string>
#include <utility>

#include "column_pruning.h"
#include "kernels.h"
#include "query.h"
#include "quixote/error.h"
#include "sort.h"
#include "stack_guard.h"
#include "string_ops_view.h"
#include "utf8.h"

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

// The operators that give the same value for the same text, in any query and at any time, and whose values have about the length of their operands.
// None of them can fail on a row: see CanFailOnARow.
// A new operator belongs here only after somebody has thought about it.
bool IsOfItsOperands(Op op) {
  switch (op) {
    case Op::Column: case Op::Literal: case Op::TypedNull:
    case Op::Less: case Op::LessEqual: case Op::Equal: case Op::NotEqual: case Op::Between: case Op::IsIn: case Op::IsDistinctFrom:
    case Op::And: case Op::Or: case Op::Not: case Op::IsNull: case Op::IsNotNull:
    case Op::IfElse: case Op::SimpleCase: case Op::NullIf: case Op::Coalesce:
    case Op::StartsWith: case Op::EndsWith: case Op::Contains: case Op::Like: case Op::RegexpLike: case Op::FindText: case Op::Strpos:
    case Op::Length: case Op::ByteLength: case Op::Ascii:
    case Op::Lower: case Op::Upper: case Op::InitCap: case Op::Trim: case Op::LTrim: case Op::RTrim: case Op::Reverse:
    case Op::Substr: case Op::Left: case Op::Right: case Op::SplitPart: case Op::RegexpExtract: case Op::Replace:
    case Op::Concat:
      return true;
    default: return false;
  }
}
bool IsOfItsOperands(const BoundExpr& e) {
  CheckStack();
  const auto fits = [](const auto& part) { return !part || IsOfItsOperands(*part); };
  // With a constant text in place of each find, a value has a known length at most.
  if (e.op == Op::Replace && (e.otherwise || !e.right || e.right->op != Op::Literal)) return false;
  return IsOfItsOperands(e.op) && e.part_casts.empty() && fits(e.left) && fits(e.right) && fits(e.otherwise) && std::ranges::all_of(e.fields, fits);
}
bool IsColumn(const BoundExpr& e) { return e.op == Op::Column; }
// Whether it needs the text itself. Whether a text is NULL is known without a dictionary.
bool ReadsText(const BoundExpr& e) {
  CheckStack();
  if (IsColumn(e)) return true;
  if ((e.op == Op::IsNull || e.op == Op::IsNotNull) && IsColumn(*e.left)) return false;
  const auto reads = [](const auto& part) { return part && ReadsText(*part); };
  return reads(e.left) || reads(e.right) || reads(e.otherwise) || std::ranges::any_of(e.fields, reads);
}
// How much longer than the text in a column the texts are that the expression makes: so many times, and so many bytes more. Hardly any text
// grows like that, above all not with several replacements one inside the other, which multiply.
std::pair<double, double> Growth(const BoundExpr& e) {
  CheckStack();
  if (IsColumn(e)) return {1, 0};
  if (e.op == Op::Literal) return {0, double(e.text.size())};
  double times = 0, bytes = 0;
  const auto add = [&](const auto& part) {
    if (!part) return;
    const auto [more_times, more_bytes] = Growth(*part);
    times += more_times;
    bytes += more_bytes;
  };
  add(e.left);
  if (e.op == Op::Replace) {
    const auto length = double(e.right->text.size());
    const auto factor = std::max(1.0, length / double(std::max<size_t>(1, e.text.size())));  // `text` is what it looks for.
    return {times * factor, bytes * factor + length};
  }
  add(e.right);
  add(e.otherwise);
  for (const auto& field : e.fields) add(field);
  return {times, bytes};
}
// With longer values the steps of a scan would be too small, and one value for NULL could be too much for the memory.
constexpr double kMostTimes = 16, kMostBytes = 1024;
bool IsLengthOfColumn(const BoundExpr& e) { return (e.op == Op::Length || e.op == Op::ByteLength) && IsColumn(*e.left); }

// The column with texts that is all that the expression reads, if a scan can compute it once for each entry of a dictionary.
std::optional<size_t> OnlyText(const BoundExpr& e, const ScanPlan& scan) {
  int room = 100;
  if (IsColumn(e) || !IsShort(e, room) || !IsOfItsOperands(e) || !ReadsText(e) || CanFailOnAnyRow(e)) return {};
  if (!e.type.has_byte_offsets() && e.type.is_nested()) return {};
  std::optional<size_t> only;
  bool one = true;
  VisitColumnRefs(e, [&](size_t c) { one = one && c == only.value_or(c), only = c; });
  if (!one || !only || !scan.schema().fields[*only].type.has_byte_offsets() || !scan.ComesAsNumbers(*only)) return {};
  return only;
}

class Rewriter {
 public:
  JoinChild Visit(const JoinChild& child) {
    CheckStack();
    // Several branches can read the same part.
    auto& known = done_[{child.input.get(), child.plan.get()}];
    if (!known) known = Done{child, Rewrite(child)};
    return known->part;
  }
  // Whether something that was visited reads this part. Nobody looks into a recursion, so that may read any.
  bool Reads(const SharedResult* part) const { return recursion_ || reads_.contains(part); }

 private:
  JoinChild Rewrite(const JoinChild& child) {
    const auto& input = child.input;
    for (const auto* stage = child.plan.get(); stage; stage = stage->upstream.get())
      if (stage->row_limit == 0u) return child;  // Nobody even opens the tables below.
    if (input->shared) reads_.insert(input->shared.get());
    recursion_ |= input->iterate != nullptr;
    if (input->scan) return OfScan(child);
    if (const auto& join = input->join) {
      auto left = Visit(join->left), right = Visit(join->right);
      if (Same(left, join->left) && Same(right, join->right)) return child;
      auto plan = std::make_shared<JoinPlan>(*join);
      plan->left = std::move(left);
      plan->right = std::move(right);
      return {std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan))), child.plan};
    }
    if (const auto& both = input->set_op) {
      auto left = Visit(both->left), right = Visit(both->right);
      if (Same(left, both->left) && Same(right, both->right)) return child;
      return {std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), both->kind)), child.plan};
    }
    return child;
  }

  // Only the first stage reads the columns of the scan.
  JoinChild OfScan(const JoinChild& child) {
    std::vector<const BoundPlan*> stages;
    for (const auto* stage = child.plan.get(); stage; stage = stage->upstream.get()) stages.push_back(stage);
    const auto& first = *stages.back();
    const auto& scan = *child.input->scan;
    if (const auto kind = Classify(first); kind != StageKind::Project && kind != StageKind::Aggregate) return child;
    // Right below a limit, the list is computed later too: see LimitBeforeSelect.
    if (!first.aggregate && (first.row_limit || (stages.size() > 1 && stages[stages.size() - 2]->row_limit && stages[stages.size() - 2]->order.empty()))) return child;
    const auto width = scan.schema().fields.size();
    if (!std::ranges::any_of(std::views::iota(size_t{0}, width), [&](size_t c) { return scan.ComesAsNumbers(c); })) return child;
    // A scan has a shorter way for one kind of length of a column that nothing else reads, but not if it is a key: see ProjectByteLengths.
    std::vector<bool> read(width);
    std::vector<std::optional<Op>> length(width);
    const auto note = [&](const BoundExpr& e) { VisitColumnRefs(e, [&](size_t c) { read[c] = true; }); };
    for (const auto& key : first.keys) note(*key);
    for (const auto& value : first.values) {
      const auto& operand = first.aggregate && IsReductionOfOne(*value) ? *value->left : *value;
      if (const auto c = IsLengthOfColumn(operand) ? operand.left->column : width; c == width || length[c].value_or(operand.op) != operand.op) note(*value);
      else length[c] = operand.op;
    }

    std::vector<EntryValue> found;
    const auto column = [&](const ExprPtr& e) -> ExprPtr {
      const auto text = OnlyText(*e, scan);
      if (!text || (IsLengthOfColumn(*e) && !read[*text]) || !HasFewEntries(scan, *text)) return e;
      const auto [times, bytes] = Growth(*e);
      if (times > kMostTimes || bytes > kMostBytes) return e;
      auto at = std::ranges::find_if(found, [&](const EntryValue& known) { return known.column == *text && BoundExprEqual(known.original, e); });
      if (at == found.end()) {
        at = found.insert(at, {*text, RemapColumns(e, [](size_t) { return size_t{0}; }), e, times, bytes});
      }
      return std::make_shared<BoundExpr>(BoundExpr{Op::Column, e->type, e->nullable, width + static_cast<size_t>(at - found.begin())});
    };
    // Below a sort with a small limit, all but its keys is computed later, for the rows that are left: see TopKBeforeSelect.
    const auto* const limit = stages.size() > 2 ? stages[stages.size() - 3] : nullptr;
    const auto* const sort = limit && limit->row_limit ? stages[stages.size() - 2] : nullptr;
    const bool few = sort && *limit->row_limit + limit->row_offset <= kLateTopKMaxRows;
    std::vector<bool> carried(width);  // With a larger limit, only what the query returns as it is goes through the sort.
    for (const auto& value : first.values) if (IsColumn(*value)) carried[value->column] = true;
    const auto comes_later = [&](size_t v) {
      if (!sort || sort->order.empty() || std::ranges::find(sort->order, v, &BoundPlan::OrderKey::column) != sort->order.end()) return false;
      bool all = true;
      VisitColumnRefs(*first.values[v], [&](size_t c) { all = all && carried[c]; });
      return few || all;
    };
    auto stage = std::make_shared<BoundPlan>(first);
    for (auto& key : stage->keys) key = column(key);
    for (size_t v = 0; v < stage->values.size(); ++v) {
      auto& value = stage->values[v];
      if (!first.aggregate) {
        if (!comes_later(v)) value = column(value);
      } else if (IsReductionOfOne(*value)) {
        const ExprPtr left = column(value->left);
        if (left == value->left) continue;
        auto copy = std::make_shared<BoundExpr>(*value);
        copy->left = left;
        value = std::move(copy);
      }
    }
    if (found.empty()) return child;
    auto longer = scan.WithEntryValues(found);
    if (!longer) return child;
    auto input = std::make_shared<Input>(*child.input);
    input->schema.fields.insert(input->schema.fields.end(), longer->schema().fields.begin() + static_cast<ptrdiff_t>(width), longer->schema().fields.end());
    input->scan = std::move(longer);
    std::shared_ptr<const BoundPlan> plan = std::move(stage);
    for (const auto* above : stages | std::views::reverse | std::views::drop(1)) {
      auto copy = std::make_shared<BoundPlan>(*above);
      copy->upstream = std::move(plan);
      plan = std::move(copy);
    }
    return {std::move(input), std::move(plan)};
  }
  static bool IsReductionOfOne(const BoundExpr& e) {
    switch (e.op) {
      case Op::Sum: case Op::Avg: case Op::Min: case Op::Max: case Op::Count: case Op::CountDistinct: return e.left && !e.right && !e.otherwise && e.fields.empty();
      default: return false;
    }
  }
  bool HasFewEntries(const ScanPlan& scan, size_t column) {
    const auto [known, fresh] = few_.try_emplace({&scan, column}, false);
    if (fresh) known->second = scan.HasFewEntries(column);
    return known->second;
  }
  static bool Same(const JoinChild& a, const JoinChild& b) { return a.input == b.input && a.plan == b.plan; }
  struct Done { JoinChild old, part; };  // The old one keeps the addresses in use.
  std::map<std::pair<const Input*, const BoundPlan*>, std::optional<Done>> done_;
  std::map<std::pair<const ScanPlan*, size_t>, bool> few_;
  std::set<const SharedResult*> reads_;
  bool recursion_ = false;
};

constexpr uint64_t kStep = 4096;  // entries between two looks at whether the query goes on

BoundPlan PlanOf(const EntryValue& value) {
  BoundPlan plan;
  plan.schema.fields.push_back({"value", value.value->type, true, {}});
  plan.values.push_back(value.value);
  return plan;
}

// Values of a fixed size, one part after the other.
class FixedValues {
 public:
  FixedValues(const std::shared_ptr<QueryBudget>& budget, const Type& type, uint64_t rows)
      : bits_(ValueBitWidth(type)), values_(MutableBuffer::Allocate(budget, (static_cast<uint64_t>(bits_) * rows + 7) / 8)),
        validity_(MutableBuffer::Allocate(budget, (rows + 7) / 8)) {
    if (bits_ == 1) std::memset(values_.data(), 0, values_.size());
    std::memset(validity_.data(), 0, validity_.size());
  }
  void Add(const Column& part, uint64_t rows) {
    const auto* const valid = part.validity.size() ? reinterpret_cast<const uint8_t*>(part.validity.data()) : nullptr;
    for (uint64_t r = 0; r < rows; ++r)
      if (!valid || bits::GetBit(valid, part.offset + r)) validity_.data()[(next_ + r) / 8] |= std::byte(1U << ((next_ + r) % 8));
    if (bits_ == 1) {
      for (uint64_t r = 0; r < rows; ++r)
        if (bits::GetBit(reinterpret_cast<const uint8_t*>(part.values.data()), part.offset + r)) values_.data()[(next_ + r) / 8] |= std::byte(1U << ((next_ + r) % 8));
    } else if (rows) {
      const auto bytes = static_cast<size_t>(bits_) / 8;
      std::memcpy(values_.data() + next_ * bytes, part.values.data() + part.offset * bytes, rows * bytes);
    }
    next_ += rows;
  }
  Column Finish() && { return {std::move(values_).Freeze(), std::move(validity_).Freeze()}; }

 private:
  const int bits_;
  MutableBuffer values_, validity_;
  uint64_t next_ = 0;
};

// How many of the next texts make a step. Long ones would take too much memory at once, so a text that is too long is a step by itself.
template <class Get>
uint64_t StepOf(uint64_t left, uint64_t limit, const EntryValue& value, const Get& get) {
  const auto most = std::clamp(double(limit) / 256, 16384.0, 1048576.0);
  uint64_t step = 0;
  for (double bytes = 0; step < std::min(kStep, left); ++step) {
    const StringValue text = get(step);
    bytes += (text ? double(text->size()) * value.times : 0) + value.bytes;
    if (step && bytes > most) break;
  }
  return step;
}

// The values for all entries, or for those in `used`.
EntryResults ComputeEntries(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value,
                            const Column& of_null, const Column& entries, uint64_t count, std::optional<std::span<const uint32_t>> used) {
  const auto plan = PlanOf(value);
  const auto& type = value.value->type;
  const uint64_t rows = used ? used->size() : count;
  KernelScratch scratch(resource);
  scratch.query = query;
  // The values from `done` on, and how many these are.
  const auto next = [&](uint64_t done) -> std::pair<Batch, uint64_t> {
    if (query && query->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "query cancelled");
    const auto of = [&](const Column& texts, uint64_t first, uint64_t step) { return std::pair(Project(budget, resource, scratch, plan, {&texts, 1}, first, step, {}, true), step); };
    if (!used) return of(entries, done, std::min(kStep, rows - done));
    // A selection would take memory for all entries.
    const StringColumnView texts(entries);
    const auto get = [&](size_t i) { return texts.Get((*used)[done + i]); };
    const auto step = StepOf(rows - done, budget->state()->limit, value, get);
    // A long text is read where it is. It can be longer than the query's memory.
    return step == 1 ? of(entries, (*used)[done], 1) : of(MakeStrings(budget, step, entries.offset_width, get), 0, step);
  };
  CountsOfEntryValues().values.fetch_add(rows, std::memory_order_relaxed);
  EntryResults out;
  out.entries = rows;
  if (!type.has_byte_offsets()) {
    FixedValues values(budget, type, rows + 1);
    for (uint64_t done = 0; done < rows;) {
      const auto [some, step] = next(done);
      values.Add(Columns(some)[0], step);
      done += step;
    }
    values.Add(of_null, 1);
    out.values = std::move(values).Finish();
    return out;
  }
  std::vector<Batch> parts;
  std::vector<uint64_t> ends;  // of the parts
  for (uint64_t done = 0; done < rows; ends.push_back(done)) {
    auto [some, step] = next(done);
    parts.push_back(std::move(some));
    done += step;
  }

  // The values are asked for one after the other.
  size_t part = 0;
  const auto part_of = [&](uint64_t i) -> std::pair<const Column&, uint64_t> {
    if (i == rows) return {of_null, 0};
    if (part && i < ends[part - 1]) part = 0;
    while (i >= ends[part]) ++part;
    return {Columns(parts[part])[0], i - (part ? ends[part - 1] : 0)};
  };
  const auto is_valid = [&](uint64_t i) {
    const auto [column, row] = part_of(i);
    return !column.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset + row);
  };
  out.only_null_gives_null = !is_valid(rows);
  for (uint64_t i = 0; i < rows && out.only_null_gives_null; ++i) out.only_null_gives_null = is_valid(i);
  auto texts = MakeStrings(budget, rows + 1, type.offset_width(), [&](size_t i) -> StringValue {
    const auto [column, row] = part_of(i);
    return StringColumnView(column).Get(row);
  });
  out.values.validity = texts.validity;
  texts.validity = {};  // A row whose value is NULL has no number.
  out.texts = NestedColumns::MakeDictionary(budget, type, rows + 1, std::move(texts));
  if (out.texts->dictionary_identity) out.texts->dictionary_identity->offsets_valid.store(true, std::memory_order_release);
  return out;
}

// `place_of` gives the place of an entry among the results. With `compact` the column has only the rows of the selection.
template <class PlaceOf>
Column RowsOf(const std::shared_ptr<QueryBudget>& budget, const Type& type, const EntryResults& results, const Column& rows, uint64_t count,
              std::optional<std::span<const uint32_t>> selection, bool compact, bool same_places, const PlaceOf& place_of) {
  if (results.texts && results.only_null_gives_null && same_places) {
    auto column = rows;
    column.children = results.texts;
    return column;
  }
  const auto* const numbers = rows.values.data() + rows.offset * sizeof(uint32_t);
  const auto* const valid = rows.validity.size() ? reinterpret_cast<const uint8_t*>(rows.validity.data()) : nullptr;
  const auto* const has_value = results.values.validity.size() ? reinterpret_cast<const uint8_t*>(results.values.validity.data()) : nullptr;
  const auto bits_of_value = results.texts ? 32 : ValueBitWidth(type);
  const auto length = compact ? selection->size() : count;
  auto values = MutableBuffer::Allocate(budget, (static_cast<uint64_t>(bits_of_value) * length + 7) / 8);
  auto validity = MutableBuffer::Allocate(budget, (length + 7) / 8);
  std::memset(values.data(), 0, values.size());
  std::memset(validity.data(), 0, validity.size());
  const auto each = [&](const auto& put) {
    const auto row = [&](uint64_t r, uint64_t to) {
      uint32_t number = 0;
      const bool present = !valid || bits::GetBit(valid, rows.offset + r);
      if (present) std::memcpy(&number, numbers + r * sizeof(number), sizeof(number));
      const uint64_t place = present ? place_of(number) : results.entries;
      if (has_value && !bits::GetBit(has_value, place)) return;
      validity.data()[to / 8] |= std::byte(1U << (to % 8));
      put(to, place);
    };
    if (selection) for (size_t i = 0; i < selection->size(); ++i) row((*selection)[i], compact ? i : (*selection)[i]);
    else for (uint64_t r = 0; r < count; ++r) row(r, r);
  };
  auto* const out = values.data();
  if (results.texts) {
    each([&](uint64_t r, uint64_t place) { const auto number = static_cast<uint32_t>(place); std::memcpy(out + r * sizeof(number), &number, sizeof(number)); });
    Column column(std::move(values).Freeze(), std::move(validity).Freeze());
    column.children = results.texts;
    return column;
  }
  const auto* const from = results.values.values.data();
  const auto copy = [&]<size_t kBytes>() { each([&](uint64_t r, uint64_t place) { std::memcpy(out + r * kBytes, from + place * kBytes, kBytes); }); };
  switch (bits_of_value) {
    case 1: each([&](uint64_t r, uint64_t place) { if (bits::GetBit(reinterpret_cast<const uint8_t*>(from), place)) out[r / 8] |= std::byte(1U << (r % 8)); }); break;
    case 8: copy.template operator()<1>(); break;
    case 16: copy.template operator()<2>(); break;
    case 32: copy.template operator()<4>(); break;
    case 64: copy.template operator()<8>(); break;
    default: copy.template operator()<16>(); break;
  }
  return {std::move(values).Freeze(), std::move(validity).Freeze()};
}
}  // namespace

EntryValueCounts& CountsOfEntryValues() {
  static EntryValueCounts counts;
  return counts;
}

void ReadEntryValues(JoinChild& root, std::vector<SharedProducer>& producers) {
  Rewriter rewriter;
  root = rewriter.Visit(root);
  // A part reads only those before it.
  for (auto& producer : producers | std::views::reverse) {
    if (!rewriter.Reads(producer.result.get())) continue;
    auto part = rewriter.Visit({producer.input, producer.plan});
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}

void ConditionsOnTexts(const ScanPlan& scan, BoundPlan& plan) {
  const auto values = scan.EntryValues();
  if (values.empty() || plan.predicates.empty()) return;
  const auto& fields = scan.schema().fields;
  std::vector<ExprPtr> columns;
  for (size_t c = 0; c < fields.size() - values.size(); ++c) columns.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::Column, fields[c].type, fields[c].nullable, c}));
  for (const auto& value : values) columns.push_back(value.original);
  ExprCopies copies;
  for (auto& condition : plan.predicates) condition = ReplaceColumns(condition, columns, false, copies);
}

Column ValuesOfUsedEntries(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value, const Column& of_null, const Column& rows,
                           uint64_t count, std::optional<std::span<const uint32_t>> selection, bool compact) {
  const auto& dictionary = *rows.children;
  const auto* const numbers = rows.values.data() + rows.offset * sizeof(uint32_t);
  const auto* const valid = rows.validity.size() ? reinterpret_cast<const uint8_t*>(rows.validity.data()) : nullptr;
  const auto each = [&](const auto& take) {
    const auto row = [&](uint64_t r) {
      if (valid && !bits::GetBit(valid, rows.offset + r)) return;
      uint32_t number;
      std::memcpy(&number, numbers + r * sizeof(number), sizeof(number));
      take(number);
    };
    if (selection) for (const auto r : *selection) row(r);
    else for (uint64_t r = 0; r < count; ++r) row(r);
  };
  const auto& entries = dictionary.columns.front();
  const uint64_t asked = selection ? selection->size() : count;
  std::pmr::vector<uint32_t> used(resource);
  const auto values_of_rows = [&](const auto& place_of) {
    const auto results = ComputeEntries(query, budget, resource, value, of_null, entries, dictionary.length, std::span<const uint32_t>(used));
    if (!results.texts) return RowsOf(budget, value.value->type, results, rows, count, selection, compact, false, place_of);
    // Steps such as a join remember something for each dictionary that they see, so these few texts do not become another one.
    std::pmr::vector<uint32_t> places(compact ? asked : count, UINT32_MAX, resource);
    const auto place = [&](uint64_t r, uint64_t to) {
      uint32_t number = 0;
      const bool present = !valid || bits::GetBit(valid, rows.offset + r);
      if (present) std::memcpy(&number, numbers + r * sizeof(number), sizeof(number));
      const uint64_t at = present ? place_of(number) : results.entries;
      if (!results.values.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(results.values.validity.data()), at)) places[to] = static_cast<uint32_t>(at);
    };
    if (selection) for (size_t i = 0; i < selection->size(); ++i) place((*selection)[i], compact ? i : (*selection)[i]);
    else for (uint64_t r = 0; r < count; ++r) place(r, r);
    const StringColumnView texts(results.texts->columns.front());
    return MakeStrings(budget, places.size(), value.value->type.offset_width(), [&](size_t r) { return places[r] == UINT32_MAX ? StringValue{} : texts.Get(places[r]); });
  };
  if (dictionary.length > asked) {
    // Most of these rows have an entry of their own.
    if (!selection || compact) {
      CountsOfEntryValues().values.fetch_add(asked, std::memory_order_relaxed);
      return ValuesOfTexts(query, budget, resource, value, rows, entries.offset_width, count, selection);
    }
    used.reserve(asked);
    each([&](uint32_t number) { used.push_back(number); });
    uint64_t next = 0;
    return values_of_rows([&](uint32_t) { return next++; });
  }
  std::pmr::vector<uint64_t> words(dictionary.length / 64 + 1, resource);
  std::pmr::vector<uint32_t> before(words.size(), resource);
  each([&](uint32_t number) { words[number / 64] |= uint64_t{1} << (number % 64); });
  uint32_t sum = 0;
  for (size_t w = 0; w < words.size(); ++w) before[w] = sum, sum += static_cast<uint32_t>(std::popcount(words[w]));
  used.reserve(sum);
  for (size_t w = 0; w < words.size(); ++w)
    for (auto word = words[w]; word; word &= word - 1) used.push_back(static_cast<uint32_t>(w * 64 + static_cast<size_t>(std::countr_zero(word))));
  return values_of_rows([&](uint32_t number) -> uint64_t {
    return before[number / 64] + static_cast<uint64_t>(std::popcount(words[number / 64] & ((uint64_t{1} << (number % 64)) - 1)));
  });
}

Column ValuesOfTexts(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value, const Column& texts, uint8_t offset_width,
                     uint64_t count, std::optional<std::span<const uint32_t>> selection) {
  const auto plan = PlanOf(value);
  KernelScratch scratch(resource);
  scratch.query = query;
  const StringColumnView view(texts);
  const auto text_of = [&](uint64_t i) { return view.Get(selection ? size_t{(*selection)[i]} : i); };
  const uint64_t asked = selection ? selection->size() : count;
  const auto values_of = [&](uint64_t begin, uint64_t rows) {
    if (!selection && !Dictionary(texts)) return Columns(Project(budget, resource, scratch, plan, {&texts, 1}, begin, rows, {}, true))[0];
    const uint64_t row = selection ? (*selection)[begin] : begin;
    if (const auto* const entries = Dictionary(texts); rows == 1 && view.Get(row)) {
      // As in ComputeEntries.
      uint32_t number = static_cast<uint32_t>(row);
      if (entries) std::memcpy(&number, texts.values.data() + (texts.offset + row) * sizeof(number), sizeof(number));
      return Columns(Project(budget, resource, scratch, plan, {entries ? entries : &texts, 1}, number, 1, {}, true))[0];
    }
    const auto taken = MakeStrings(budget, rows, offset_width, [&](size_t i) { return text_of(begin + i); });
    return Columns(Project(budget, resource, scratch, plan, {&taken, 1}, 0, rows, {}, true))[0];
  };
  if (value.value->type.has_byte_offsets()) return values_of(0, asked);
  // The texts on the way to a value of a fixed size can be long.
  FixedValues values(budget, value.value->type, asked);
  for (uint64_t done = 0; done < asked;) {
    if (query && query->IsTerminal()) throw EngineError(ErrorCode::Cancelled, "query cancelled");
    const auto step = StepOf(asked - done, budget->state()->limit, value, [&](uint64_t i) { return text_of(done + i); });
    values.Add(values_of(done, step), step);
    done += step;
  }
  return std::move(values).Finish();
}

Column ValueOfNull(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, const EntryValue& value) {
  return ValuesOfTexts(nullptr, budget, resource, value, MakeStrings(budget, 1, 4, [](size_t) -> StringValue { return {}; }), 4, 1, {});
}

Column ValuesOfRows(const std::shared_ptr<QueryBudget>& budget, const EntryValue& value, const EntryResults& results, const Column& rows, uint64_t count) {
  return RowsOf(budget, value.value->type, results, rows, count, {}, false, true, [](uint32_t number) -> uint64_t { return number; });
}

const EntryResults* SharedEntryResults::Get(const QueryState* query, const std::shared_ptr<QueryBudget>& budget, const EntryValue& value,
                                            const Column& of_null, const NestedColumns& entries, uint64_t asked, uint64_t count, uint64_t all_rows, uint64_t to_come) {
  if (const auto* ready = Ready()) return ready;
  const auto all_asked = asked_.fetch_add(asked, std::memory_order_relaxed) + asked, seen = seen_.fetch_add(count, std::memory_order_relaxed) + count;
  if (state_.load(std::memory_order_relaxed) != State::None || all_asked < entries.length) return nullptr;
  // As many of the other rows will want it, for what these show.
  const auto left = std::min(to_come, all_rows - std::min(all_rows, seen));
  if (double(left) * double(all_asked) <= double(entries.length) * double(seen)) return nullptr;
  auto none = State::None;
  if (!state_.compare_exchange_strong(none, State::Busy, std::memory_order_acquire)) return nullptr;
  const auto& texts = entries.columns.front();
  const auto bytes = static_cast<double>(StringOffset(texts, texts.offset + entries.length) - StringOffset(texts, texts.offset));
  try {
    const auto takes = bytes * std::max(1.0, value.times) + (16 + value.bytes) * double(entries.length);
    taken_ = static_cast<uint64_t>(takes);
    if (bytes_of_lists_->fetch_add(taken_, std::memory_order_relaxed) + taken_ <= budget->state()->limit / 16 && takes <= double(budget->state()->Available()) / 4) {
      auto resource = std::make_shared<BudgetResource>(budget);
      results_ = ComputeEntries(query, budget, resource.get(), value, of_null, texts, entries.length, {});
      // Some letters get longer in the other case. Then the list takes more than was thought.
      const auto bytes_of = [](const Column& column) { return column.values.capacity() + column.offsets.capacity() + column.validity.capacity(); };
      const uint64_t has = bytes_of(results_.values) + (results_.texts ? bytes_of(results_.texts->columns.front()) : 0);
      const auto before = std::exchange(taken_, has);
      if (bytes_of_lists_->fetch_add(has - before, std::memory_order_relaxed) + (has - before) <= budget->state()->limit / 16) {
        CountsOfEntryValues().lists.fetch_add(1, std::memory_order_relaxed);
        state_.store(State::Ready, std::memory_order_release);
        return &results_;
      }
      results_ = {};
    }
  } catch (const EngineError& error) {
    // An entry that no row has must not fail a query. If a row has it, that fails where the row is.
    if (error.code() == ErrorCode::Cancelled) throw;
    results_ = {};
  }
  bytes_of_lists_->fetch_sub(std::exchange(taken_, 0), std::memory_order_relaxed);
  state_.store(State::Never, std::memory_order_release);
  return nullptr;
}
}  // namespace quixote::detail
