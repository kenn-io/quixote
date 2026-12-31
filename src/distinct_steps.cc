// SPDX-License-Identifier: MIT
#include "distinct_steps.h"
#include "pipeline.h"
#include "scan.h"
#include <algorithm>
#include <optional>
#include <string>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

ExprPtr ColumnAt(const Field& field, size_t column) {
  return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, column});
}

ExprPtr Reduction(Op op, const Type& type, bool nullable, ExprPtr operand) {
  BoundExpr out{op, type, nullable};
  out.left = std::move(operand);
  out.exact_sum = op == Op::Sum && type.integer_bits();
  return std::make_shared<const BoundExpr>(std::move(out));
}

// The most rows that the stage can read. No query reads more than 2^46. A table in memory knows its rows, and a scan knows them
// exactly or not at all. A table of the application, which only estimates them, is neither.
uint64_t MostRows(const BoundPlan& stage, const Input& input) {
  constexpr uint64_t kMost = uint64_t{1} << 46;
  for (const auto* below = stage.upstream.get(); below; below = below->upstream.get()) if (below->unnest) return kMost;
  return std::min(kMost, input.table ? input.table->num_rows() : input.scan ? input.scan->EstimatedRows().value_or(kMost) : kMost);
}

// Whether the sums of parts of the operand give the same as the sum of all rows.
bool AddsUp(const BoundExpr& reduction, uint64_t rows) {
  const auto& type = reduction.left->type;
  // A sum of `rows` numbers of 18 digits has at most 32.
  if (type.id() == TypeId::Decimal128) return reduction.op == Op::Sum && type.precision() <= 18;
  // The order of the rows decides about the last digits of floating-point numbers.
  if (!type.integer_bits()) return false;
  // No part may leave 64 bits where the whole does not. The sum for an average has to be exact as a DOUBLE as well, as the
  // average of all rows is rounded only once.
  return LargestInteger(*reduction.left) * rows <= Int128{1} << (reduction.op == Op::Avg ? 53 : 62);
}
}  // namespace

TwoStepCosts CostsOfTwoSteps(const BoundPlan& stage) {
  uint64_t bytes = 0, parts = 0;
  bool text = false, unknown = false;
  // By measurement. A group has more beside a wide number than beside others.
  const auto size = [](const Type& type) { return type.id() == TypeId::Decimal128 ? 32 : 8; };
  for (const auto& key : stage.keys) {
    text |= key->type.has_byte_offsets();
    unknown |= key->type.is_nested();
    bytes += size(key->type);
  }
  for (const auto& value : stage.values) {
    const auto& type = value->left ? value->left->type : value->type;
    const bool pair = value->op == Op::CountDistinct, average = value->op == Op::Avg;
    unknown |= (pair || value->op == Op::Min || value->op == Op::Max) && (type.has_byte_offsets() || type.is_nested());
    bytes += average ? 16 : size(type);
    parts += pair ? 0 : average ? 2 : 1;
  }
  // A thread keeps a pair in a table of its own, and hands it on in a chunk. Both can be there.
  return {unknown ? std::nullopt : std::optional(2 * bytes + 16), static_cast<double>(std::max<uint64_t>(1, parts)) / (text ? 256 : 64)};
}

std::vector<std::shared_ptr<const BoundPlan>> DistinctInTwoSteps(const BoundPlan& stage, const Input& input) {
  if (!stage.aggregate || stage.keys.empty()) return {};
  ExprPtr x;
  const auto rows = MostRows(stage, input);
  for (const auto& value : stage.values) {
    switch (value->op) {
      case Op::CountDistinct:
        if (x && !BoundExprEqual(x, value->left)) return {};
        x = value->left;
        break;
      case Op::CountRows: case Op::Count: break;
      case Op::Sum: case Op::Avg:
        if (!AddsUp(*value, rows) || (value->op == Op::Avg && value->type == Type::Int64)) return {};
        break;
      case Op::Min: case Op::Max:
        // 0.0 and -0.0 are equal, and so are some lists, structs and maps that differ. The operand of those is a key in bytes.
        if (value->type.is_floating() || value->type.is_nested()) return {};
        break;
      default: return {};
    }
  }
  if (!x) return {};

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
  // The total of a part. An average reads a sum and a count that other aggregates can have as well.
  std::vector<ExprPtr> total_of;
  const auto total = [&](Op op, const ExprPtr& part, bool nullable) {
    const auto same = std::ranges::find_if(parts.values, [&](const auto& other) { return SameReduction(*other, *part); });
    if (same != parts.values.end()) return total_of[same - parts.values.begin()];
    parts.schema.fields.push_back({"part" + std::to_string(parts.values.size()), part->type, part->nullable, {}});
    parts.values.push_back(part);
    return total_of.emplace_back(add_total(Reduction(op, part->type, nullable, ColumnAt(parts.schema.fields.back(), parts.schema.fields.size() - 1))));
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
      case Op::CountRows: case Op::Count: output.push_back(total(Op::Sum, value, false)); break;
      case Op::Avg: {
        const Type wide = value->left->type.is_unsigned_integer() ? Type::UInt64 : Type::Int64;
        BoundExpr sum{Op::Cast, Type::Float64, true}, count{Op::Cast, Type::Float64, false}, average{Op::Divide, Type::Float64, true};
        sum.left = total(Op::Sum, Reduction(Op::Sum, wide, true, value->left), true);
        count.left = total(Op::Sum, Reduction(Op::Count, Type::Int64, false, value->left), false);
        average.left = std::make_shared<const BoundExpr>(std::move(sum));
        average.right = std::make_shared<const BoundExpr>(std::move(count));
        output.push_back(std::make_shared<const BoundExpr>(std::move(average)));
        break;
      }
      default: output.push_back(total(value->op, value, value->nullable));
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
