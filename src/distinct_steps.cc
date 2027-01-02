// SPDX-License-Identifier: MIT
#include "distinct_steps.h"
#include "collected.h"
#include "pipeline.h"
#include "scan.h"
#include <algorithm>
#include <optional>
#include <ranges>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

ExprPtr ColumnAt(const Field& field, size_t column) {
  return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, column});
}

// `exact` is for sums of integers, and for sums of such sums.
ExprPtr Reduction(Op op, const Type& type, bool nullable, ExprPtr operand, bool exact = false, Place place = {}) {
  BoundExpr out{op, type, nullable};
  out.left = std::move(operand);
  out.exact_sum = exact;
  out.place = place;
  return std::make_shared<const BoundExpr>(std::move(out));
}

// The most rows that the stage can read. No query reads more than 2^46. A table in memory knows its rows, and a scan knows them
// exactly or not at all. A table of the application, which only estimates them, is neither.
uint64_t MostRows(const BoundPlan& stage, const Input& input) {
  constexpr uint64_t kMost = uint64_t{1} << 46;
  for (const auto* below = stage.upstream.get(); below; below = below->upstream.get()) if (below->unnest) return kMost;
  return std::min(kMost, input.table ? input.table->num_rows() : input.scan ? input.scan->EstimatedRows().value_or(kMost) : kMost);
}

// The type of the sums of parts of the operand, if they add up to the sum of all rows.
std::optional<Type> TypeOfParts(const BoundExpr& operand, uint64_t rows) {
  const auto& type = operand.type;
  // A sum of `rows` numbers of 18 digits has at most 32.
  if (type.id() == TypeId::Decimal128) return type.precision() <= 18 ? std::optional(Type::Decimal128(38, type.scale())) : std::nullopt;
  // The order of the rows decides about the last digits of floating-point numbers.
  if (!type.integer_bits()) return {};
  // A part can leave 64 bits where the whole does not. Then it is the exact total, see BoundExpr::exact_sum.
  if (LargestInteger(operand) * rows > Int128{1} << 62) return Type::Decimal128(38, 0);
  return type.is_unsigned_integer() ? Type::UInt64 : Type::Int64;
}

// The same with `column` in the place of x. Nothing if it reads anything else.
ExprPtr WithColumn(const ExprPtr& expr, const ExprPtr& x, const ExprPtr& column) {
  CheckStack();
  if (BoundExprEqual(expr, x)) return column;
  if (expr->op == Op::Column || !expr->part_casts.empty()) return {};
  auto copy = std::make_shared<BoundExpr>(*expr);
  for (auto* part : {&copy->left, &copy->right, &copy->otherwise})
    if (*part && !(*part = WithColumn(*part, x, column))) return {};
  for (auto& field : copy->fields) if (!(field = WithColumn(field, x, column))) return {};
  return copy;
}

// The x of the two steps: that of count(DISTINCT x), or else the value of the first list. With a filter that is a CASE, which is NULL
// where the filter is not met. If the filter reads the same value, x is what the CASE takes, unless that fails where it must not.
ExprPtr DistinctArgument(const BoundPlan& stage) {
  for (const auto& value : stage.values) if (value->op == Op::CountDistinct) return value->left;
  for (const auto& list : stage.values) {
    if (!CollectsEachOnce(*list)) continue;
    const auto& value = list->left->fields[1];
    return value->op == Op::IfElse && !CanFailOnAnyRow(*value->right) && !WithColumn(list->left, value, value) ? ExprPtr(value->right) : ExprPtr(value);
  }
  return {};
}

// Whether the values of a list differ if each x has one row: it takes x itself and not something made of x. A row that the filter leaves
// out has a NULL instead and is not collected.
bool TakesArgument(const BoundExpr& list, const ExprPtr& x) {
  const auto& condition = list.left->fields[0];
  const auto& value = list.left->fields[1];
  if (BoundExprEqual(value, x)) return true;
  return value->op == Op::IfElse && BoundExprEqual(value->right, x) && value->otherwise->op == Op::TypedNull &&
         (BoundExprEqual(condition, value->left) || (condition->op == Op::And && BoundExprEqual(condition->left, value->left)));
}

// The first step keeps one of the values that are equal as keys, as 0.0 and -0.0 are. Whether `expr` is the same for all of them, or
// with `compared`, at least equal. That is enough for what is only compared, and for the values of the list itself.
bool SameForEqual(const ExprPtr& expr, const ExprPtr& x, bool compared = false) {
  CheckStack();
  if (!x->type.is_floating() && !x->type.is_nested()) return true;
  if (!expr) return true;
  if (BoundExprEqual(expr, x)) return compared;
  const auto op = expr->op;
  const bool compares = op == Op::IsNull || op == Op::IsNotNull || op == Op::Less || op == Op::LessEqual || op == Op::Equal || op == Op::NotEqual;
  const bool chosen = compares || (compared && op == Op::IfElse);
  return SameForEqual(expr->left, x, compares) && SameForEqual(expr->right, x, chosen) && SameForEqual(expr->otherwise, x, chosen) &&
         std::ranges::all_of(expr->fields, [&](const auto& field) { return SameForEqual(field, x); });
}

// Whether the second step can make this list of one row for each x.
bool CanCollectLater(const BoundExpr& list, const ExprPtr& x) {
  if (!WithColumn(list.left, x, x)) return false;
  const auto& fields = list.left->fields;
  return SameForEqual(fields[0], x) && std::ranges::all_of(fields | std::views::drop(1), [&](const auto& field) { return SameForEqual(field, x, true); });
}
}  // namespace

bool AlwaysInTwoSteps(const BoundPlan& stage) {
  return stage.aggregate && std::ranges::any_of(stage.values, [](const auto& value) { return CollectsEachOnce(*value); });
}

std::shared_ptr<const BoundPlan> ReadingEachOnce(const std::shared_ptr<const BoundPlan>& above, const BoundPlan& stage) {
  const auto x = DistinctArgument(stage);
  const auto once = [&](const BoundExpr& list) { return CollectsEachOnce(list) && TakesArgument(list, x); };
  const auto reads = [&](const auto& self, const ExprPtr& expr) -> ExprPtr {
    CheckStack();
    if (!expr) return expr;
    auto copy = std::make_shared<BoundExpr>(*expr);
    bool changed = false;
    if (expr->value && (expr->op == Op::ListAgg || expr->op == Op::StringAgg) && expr->left->op == Op::Column &&
        expr->left->column >= stage.keys.size() && once(*stage.values[expr->left->column - stage.keys.size()])) {
      copy->value = 0;
      changed = true;
    }
    const auto visit = [&](auto& part) {
      const auto next = self(self, part);
      changed |= next != part;
      part = next;
    };
    visit(copy->left), visit(copy->right), visit(copy->otherwise);
    for (auto& field : copy->fields) visit(field);
    for (auto& cast : copy->part_casts) visit(cast);
    return changed ? ExprPtr(std::move(copy)) : expr;
  };
  auto out = std::make_shared<BoundPlan>(*above);
  for (auto& value : out->values) value = reads(reads, value);
  for (auto& predicate : out->predicates) predicate = reads(reads, predicate);
  return out;
}

TwoStepCosts CostsOfTwoSteps(const BoundPlan& stage) {
  uint64_t bytes = 0, parts = 0;
  bool text = false, unknown = false;
  // By measurement. A group has more beside a wide number than beside others, and a text has a place and a length beside its bytes.
  const auto size = [](const Type& type) { return type.id() == TypeId::Decimal128 ? 32 : type.has_byte_offsets() ? 20 : 8; };
  for (const auto& key : stage.keys) {
    text |= key->type.has_byte_offsets();
    unknown |= key->type.is_nested();
    bytes += size(key->type);
  }
  for (const auto& value : stage.values) {
    const auto& type = value->left ? value->left->type : value->type;
    const bool pair = value->op == Op::CountDistinct, average = value->op == Op::Avg;
    unknown |= (pair || value->op == Op::Min || value->op == Op::Max) && type.is_nested();
    // The parts of a sum of 64 bits have 128.
    const bool sum = average || value->op == Op::Sum, counts = value->op == Op::Count || value->op == Op::CountRows;
    const auto part = counts ? 8 : type.integer_bits() == 64 && sum ? 16 : type.has_byte_offsets() && !pair ? 28 : size(type);
    bytes += average ? part + 8 : part;
    parts += pair ? 0 : average ? 2 : 1;
  }
  // A thread keeps a pair in a table of its own, and hands it on in a chunk. Both can be there.
  return {unknown ? std::nullopt : std::optional(2 * bytes + 16), static_cast<double>(std::max<uint64_t>(1, parts)) / (text ? 256 : 64)};
}

std::vector<std::shared_ptr<const BoundPlan>> DistinctInTwoSteps(const BoundPlan& stage, const Input& input) {
  if (!stage.aggregate || (stage.keys.empty() && !AlwaysInTwoSteps(stage))) return {};
  const auto x = DistinctArgument(stage);
  if (!x) return {};
  const auto rows = MostRows(stage, input);
  for (const auto& value : stage.values) {
    switch (value->op) {
      case Op::CountDistinct:
        if (!BoundExprEqual(x, value->left)) return {};
        break;
      case Op::CountRows: case Op::Count: break;
      case Op::Sum: case Op::Avg:
        if (!TypeOfParts(*value->left, rows)) return {};
        break;
      case Op::Min: case Op::Max:
        // 0.0 and -0.0 are equal, and so are some lists, structs and maps that differ. The operand of those is a key in bytes.
        if (value->type.is_floating() || value->type.is_nested()) return {};
        break;
      default: if (!CollectsEachOnce(*value) || !CanCollectLater(*value, x)) return {};
    }
  }

  const size_t keys = stage.keys.size();
  BoundPlan parts{{{}, stage.schema.metadata}, {}, stage.predicates, true}, totals{{{}, stage.schema.metadata}, {}, {}, true};
  parts.upstream = stage.upstream;
  parts.keys = stage.keys;
  parts.keys.push_back(x);
  parts.schema.fields.assign(stage.schema.fields.begin(), stage.schema.fields.begin() + static_cast<std::ptrdiff_t>(keys));
  parts.schema.fields.push_back({"x", x->type, x->nullable, {}});
  for (size_t k = 0; k < keys; ++k) totals.keys.push_back(ColumnAt(stage.schema.fields[k], k));
  totals.schema.fields.assign(stage.schema.fields.begin(), stage.schema.fields.begin() + static_cast<std::ptrdiff_t>(keys));

  const auto add_total = [&](ExprPtr value) {
    totals.schema.fields.push_back({"total" + std::to_string(totals.values.size()), value->type, value->nullable, {}});
    totals.values.push_back(std::move(value));
    return ColumnAt(totals.schema.fields.back(), totals.schema.fields.size() - 1);
  };
  // The total of a part. An average reads a sum and a count that other aggregates can have as well. A sum fails if its total does
  // not fit its type, and an average does not, so the same part can have two totals.
  const auto add_part = [&](const ExprPtr& part) {
    const size_t at = std::ranges::find_if(parts.values, [&](const auto& other) { return SameReduction(*other, *part); }) - parts.values.begin();
    if (at == parts.values.size()) {
      parts.schema.fields.push_back({"part" + std::to_string(at), part->type, part->nullable, {}});
      parts.values.push_back(part);
    }
    return at;
  };
  struct Total { size_t part; Type type; ExprPtr column; };
  std::vector<Total> made;
  const auto total = [&](Op op, const ExprPtr& part, const Type& type, bool nullable, bool exact, Place place = {}) {
    const auto at = add_part(part);
    for (const auto& known : made) if (known.part == at && known.type == type) return known.column;
    const auto column = keys + 1 + at;
    return made.emplace_back(at, type, add_total(Reduction(op, type, nullable, ColumnAt(parts.schema.fields[column], column), exact, place))).column;
  };
  std::vector<ExprPtr> output(totals.keys);
  ExprPtr different;
  for (const auto& value : stage.values) {
    switch (value->op) {
      case Op::CountDistinct:
        // A NULL has a row in the first step and does not count.
        if (!different) different = add_total(x->nullable ? Reduction(Op::Count, Type::Int64, false, ColumnAt(parts.schema.fields[keys], keys))
                                                          : Reduction(Op::CountRows, Type::Int64, false, nullptr));
        output.push_back(different);
        break;
      case Op::CountRows: case Op::Count: output.push_back(total(Op::Sum, value, Type::Int64, false, true)); break;
      case Op::Sum: case Op::Avg: {
        const auto type = *TypeOfParts(*value->left, rows);
        const bool exact = value->left->type.integer_bits() && !type.integer_bits();  // Else no total leaves 64 bits.
        const auto part = Reduction(Op::Sum, type, true, value->left, exact);
        if (value->op == Op::Sum) {
          output.push_back(total(Op::Sum, part, value->type, value->nullable, exact, value->place));
          break;
        }
        BoundExpr average{Op::Divide, value->type, true};
        average.value = kAverageOfSum;
        average.left = total(Op::Sum, part, type, true, exact);
        average.right = total(Op::Sum, Reduction(Op::Count, Type::Int64, false, value->left), Type::Int64, false, true);
        output.push_back(std::make_shared<const BoundExpr>(std::move(average)));
        break;
      }
      case Op::Collect: {
        // A key of -0.0 becomes 0.0. So a list of floating-point numbers takes a value that is really there.
        const auto column = x->type.is_floating() ? keys + 1 + add_part(Reduction(Op::AnyValue, x->type, true, x)) : keys;
        auto list = std::make_shared<BoundExpr>(*value);
        list->value = 0;
        list->left = WithColumn(value->left, x, ColumnAt(parts.schema.fields[column], column));
        output.push_back(add_total(std::move(list)));
        break;
      }
      default: output.push_back(total(value->op, value, value->type, value->nullable, false));
    }
  }

  auto first = std::make_shared<const BoundPlan>(std::move(parts));
  totals.upstream = first;
  bool same = output.size() == totals.schema.fields.size();
  for (size_t i = 0; same && i < output.size(); ++i) same = output[i]->op == Op::Column && output[i]->column == i;
  if (same) {
    totals.schema = stage.schema;
    return {std::make_shared<const BoundPlan>(std::move(totals)), std::move(first)};
  }
  BoundPlan select{stage.schema, std::move(output)};
  auto second = std::make_shared<const BoundPlan>(std::move(totals));
  select.upstream = second;
  return {std::make_shared<const BoundPlan>(std::move(select)), std::move(second), std::move(first)};
}
}  // namespace quixote::detail
