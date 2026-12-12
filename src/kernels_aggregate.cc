// SPDX-License-Identifier: MIT
#include "kernels_visit.h"
#include "nested.h"
#include "kernels_output.h"
#include "decimal_reduce.h"

#include <array>

namespace quixote::detail {
namespace {
bool IsLosslessInt64Source(Type type) noexcept {
  return type.integer_bits() && (!type.is_unsigned_integer() || type.integer_bits() < 64);
}

bool UnwrapIntColumn(const BoundExpr& expr, std::size_t& col_idx, Type& col_type) noexcept {
  if (expr.op == Op::Column && IsLosslessInt64Source(expr.type)) {
    col_idx = expr.column;
    col_type = expr.type;
    return true;
  }
  if (expr.op == Op::Cast && expr.type == Type::Int64 && expr.left &&
      expr.left->op == Op::Column && IsLosslessInt64Source(expr.left->type)) {
    col_idx = expr.left->column;
    col_type = expr.left->type;
    return true;
  }
  return false;
}

bool ExtractLinearIntSum(const BoundExpr& expr, std::size_t& col_idx, Type& col_type,
                         int64_t& sign, uint64_t& offset) noexcept {
  if (expr.op != Op::Sum || expr.type != Type::Int64 || ExtendedAggregate(expr) || !expr.left)
    return false;
  const auto& arg = *expr.left;
  if (UnwrapIntColumn(arg, col_idx, col_type)) {
    sign = 1;
    offset = 0;
    return true;
  }
  if ((arg.op == Op::Add || arg.op == Op::Subtract) && arg.type == Type::Int64 &&
      arg.left && arg.right) {
    if (UnwrapIntColumn(*arg.left, col_idx, col_type) &&
        arg.right->op == Op::Literal && arg.right->type == Type::Int64) {
      sign = 1;
      const auto lit = static_cast<uint64_t>(arg.right->value);
      offset = (arg.op == Op::Add) ? lit : (uint64_t{0} - lit);
      return true;
    }
    if (arg.left->op == Op::Literal && arg.left->type == Type::Int64 &&
        UnwrapIntColumn(*arg.right, col_idx, col_type)) {
      sign = (arg.op == Op::Add) ? 1 : -1;
      offset = static_cast<uint64_t>(arg.left->value);
      return true;
    }
  }
  return false;
}

template <class T>
void SumTypedColumn(const Column& col, uint64_t begin, uint64_t count, Selection selection,
                    uint64_t& sum_out, uint64_t& count_out) noexcept {
  const auto* raw = col.values.data() + (col.offset + begin) * sizeof(T);
  const auto* valid = col.validity.size()
      ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  const uint64_t valid_base = col.offset + begin;
  uint64_t sum = 0;
  uint64_t valid_count = 0;
  auto load = [&](uint64_t i) noexcept -> uint64_t {
    T val;
    std::memcpy(&val, raw + i * sizeof(T), sizeof(T));
    if constexpr (std::is_signed_v<T>) return static_cast<uint64_t>(static_cast<int64_t>(val));
    else return static_cast<uint64_t>(val);
  };
  if (!selection) {
    if (!valid) {
      for (uint64_t i = 0; i < count; ++i) sum += load(i);
      valid_count = count;
    } else {
      for (uint64_t i = 0; i < count; ++i) {
        const bool ok = bits::GetBit(valid, valid_base + i);
        valid_count += ok;
        sum += ok ? load(i) : 0;
      }
    }
  } else {
    const auto sel = *selection;
    if (!valid) {
      for (uint32_t i : sel) sum += load(i);
      valid_count = sel.size();
    } else {
      for (uint32_t i : sel) {
        const bool ok = bits::GetBit(valid, valid_base + i);
        valid_count += ok;
        sum += ok ? load(i) : 0;
      }
    }
  }
  sum_out = sum;
  count_out = valid_count;
}

void SumIntegerColumn(const Column& col, Type col_type, uint64_t begin, uint64_t count,
                      Selection selection, uint64_t& sum_out, uint64_t& count_out) noexcept {
  if (col_type == Type::Int8) SumTypedColumn<int8_t>(col, begin, count, selection, sum_out, count_out);
  else if (col_type == Type::Int16) SumTypedColumn<int16_t>(col, begin, count, selection, sum_out, count_out);
  else if (col_type == Type::Int32) SumTypedColumn<int32_t>(col, begin, count, selection, sum_out, count_out);
  else if (col_type == Type::Int64) SumTypedColumn<int64_t>(col, begin, count, selection, sum_out, count_out);
  else if (col_type == Type::UInt8) SumTypedColumn<uint8_t>(col, begin, count, selection, sum_out, count_out);
  else if (col_type == Type::UInt16) SumTypedColumn<uint16_t>(col, begin, count, selection, sum_out, count_out);
  else SumTypedColumn<uint32_t>(col, begin, count, selection, sum_out, count_out);
}
}  // namespace

void Accumulate(KernelScratch& scratch, const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, Selection selection,
    std::span<Accumulator> state, std::span<DecimalSum> decimals) {
  const bool filtered = selection.has_value();
  const auto rows = filtered ? selection->size() : count;
  if (!rows) return;
  if (plan.values.size() == 2 && AccumulateConditionalTotal(
      scratch, plan, input, begin, count, selection, state, decimals, Evaluate)) return;
  struct CachedColumnSum {
    std::size_t col;
    uint64_t sum;
    uint64_t count;
  };
  std::array<CachedColumnSum, 8> col_cache;
  std::size_t col_cache_size = 0;
  for (std::size_t c = 0; c < plan.values.size(); ++c) {
    const auto& expr = *plan.values[c];
    // The values of a distinct aggregate are reduced once its operand's set is complete.
    if (IsDistinctAggregate(expr.op)) continue;
    if (expr.op == Op::CountRows) { state[c].count += rows; continue; }
    std::size_t col_idx = 0;
    Type col_type = Type::Int64;
    int64_t sign = 1;
    uint64_t offset = 0;
    if (ExtractLinearIntSum(expr, col_idx, col_type, sign, offset)) {
      uint64_t col_sum = 0, col_count = 0;
      bool hit = false;
      for (std::size_t k = 0; k < col_cache_size; ++k) {
        if (col_cache[k].col == col_idx) {
          col_sum = col_cache[k].sum;
          col_count = col_cache[k].count;
          hit = true;
          break;
        }
      }
      if (!hit) {
        SumIntegerColumn(input[col_idx], col_type, begin, count, selection, col_sum, col_count);
        if (col_cache_size < col_cache.size())
          col_cache[col_cache_size++] = {col_idx, col_sum, col_count};
      }
      const uint64_t signed_sum = (sign >= 0) ? col_sum : (uint64_t{0} - col_sum);
      state[c].sum += signed_sum + offset * col_count;
      state[c].count += col_count;
      continue;
    }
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
