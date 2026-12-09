// SPDX-License-Identifier: MIT
#include "kernels_visit.h"
#include "nested.h"
#include "kernels_output.h"
#include "decimal_reduce.h"

namespace quixote::detail {
void Accumulate(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection,
    std::span<Accumulator> state, std::span<DecimalSum> decimals) {
  const bool filtered = selection.has_value();
  const auto rows = filtered ? selection->size() : count;
  if (!rows) return;
  if (plan.values.size() == 2 && AccumulateConditionalTotal(
      scratch, plan, input, begin, count, selection, state, decimals, Evaluate)) return;
  for (std::size_t c = 0; c < plan.values.size(); ++c) {
    const auto& expr = *plan.values[c];
    if (expr.op == Op::CountRows) { state[c].count += rows; continue; }
    auto& accumulator = state[c];
    if (ExtendedAggregate(expr)) {
      scratch.next = 0;
      auto v = Evaluate(scratch, *expr.left, input, begin, count, selection);
      if (const auto row = FirstError(v, {}, count, selection, false))
        ThrowFailure(scratch, *expr.left, input, begin, count, *row);
      for (size_t r = 0; r < rows; ++r)
        AccumulateExtended(expr,v,selection ? (*selection)[r] : r, accumulator,
                           WideAggregate(expr) ? &decimals[c] : nullptr, scratch.aggregate_storage);
      continue;
    }
    VisitRows(filtered, selection.value_or(std::span<const uint32_t>{}), [&](auto index) {
      VisitExpression(scratch, *expr.left, input, begin, count, selection, [&](auto get, auto is_valid) {
        if (expr.op == Op::Count) {
          for (uint64_t row = 0; row < rows; ++row) accumulator.count += is_valid(index(row));
        } else if (expr.type.id() == TypeId::Decimal128) {
          uint64_t valid_count = 0;
          for (uint64_t row = 0; row < rows; ++row) {
            const auto i = index(row);
            if (is_valid(i)) { decimals[c].Add(get(i)); ++valid_count; }
          }
          if (valid_count > UINT64_MAX - accumulator.count)
            throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
          accumulator.count += valid_count;
        } else {
          uint64_t sum = 0, valid_count = 0;
          for (uint64_t row = 0; row < rows; ++row) {
            const auto i = index(row);
            const bool valid = is_valid(i);
            valid_count += valid;
            sum += valid ? static_cast<uint64_t>(get(i)) : 0;
          }
          accumulator.sum += sum;
          accumulator.count += valid_count;
        }
      });
    });
  }
}

Batch Reduce(const std::shared_ptr<QueryBudget>& budget,
    const BoundPlan& plan, std::span<const Accumulator> state, std::span<const DecimalSum> decimals, const AggregateStorage& aggregate_storage) {
  return BuildBatch(budget, plan.schema, 1, [&](size_t c) {
    const auto sum = plan.values[c]->op == Op::Sum;
    const bool valid = !sum || state[c].count != 0;
    const auto value = std::bit_cast<int64_t>(sum ? state[c].sum : state[c].count);
    const auto& expr = *plan.values[c];
    if (expr.type.is_nested()) {
      return PackCells(budget, expr.type, 1, [&](size_t) {
        return state[c].count ? DecodeCell(expr.type, aggregate_storage.strings[state[c].sum]) : CellValue{};
      });
    }
    if (expr.type.has_byte_offsets()) {
      return MakeStrings(budget, 1, expr.type.offset_width(), [&](size_t) -> StringValue {
        return state[c].count ? StringValue(aggregate_storage.strings[state[c].sum]) : std::nullopt;
      });
    }
    OutputColumn output(budget, plan.schema.fields[c], 1);
    if (ExtendedAggregate(expr)) {
      auto result = FinishExtended(expr,state[c],WideAggregate(expr) ? &decimals[c] : nullptr, aggregate_storage.moments);
      Write(output,expr.type,1,[](auto r){return r;},[&](auto){return result;},[&](auto){return AggregateValid(expr.op, state[c]);});
      return output.Finish();
    }
    if (plan.values[c]->type.id() == TypeId::Decimal128) {
      Int128 decimal = 0;
      if (valid && !decimals[c].Get(plan.values[c]->type, decimal))
        throw EngineError(ErrorCode::Invalid, "decimal sum overflow");
      Write(output, plan.schema.fields[c].type, 1, [](uint64_t row) { return row; },
            [=](uint64_t) { return decimal; }, [=](uint64_t) { return valid; });
    } else {
      Write(output, plan.schema.fields[c].type, 1, [](uint64_t row) { return row; },
            [=](uint64_t) { return value; }, [=](uint64_t) { return valid; });
    }
    return output.Finish();
  });
}
}  // namespace quixote::detail
