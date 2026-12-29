// SPDX-License-Identifier: MIT
#include "decimal_reduce.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "vendor/arrow/bit_util.h"
#include "quixote/error.h"
#include <bit>
#include <cstring>

namespace quixote::detail {
std::optional<DecimalProduct> BindDecimalProduct(const BoundPlan& plan) {
  if (!plan.keys.empty() || plan.predicates.empty() || plan.values.size() != 1) return {};
  return BindDecimalProduct(*plan.values.front());
}

std::optional<DecimalProduct> BindDecimalProduct(const BoundExpr& sum) {
  if (sum.op != Op::Sum || sum.type.id() != TypeId::Decimal128) return {};
  const auto& product = *sum.left;
  if (product.op != Op::Multiply || product.left->op != Op::Column) return {};
  const auto& factor = *product.right;
  if (factor.op == Op::Column)
    return DecimalProduct{product.left->column, factor.column, product.type, factor.type, {}, &product};
  if (factor.op != Op::Subtract || factor.left->op != Op::Literal || factor.right->op != Op::Column ||
      factor.type.scale() != factor.right->type.scale()) return {};
  Int128 constant;
  if (__builtin_mul_overflow(factor.left->decimal,
      DecimalPower(factor.type.scale() - factor.left->type.scale()), &constant)) return {};
  return DecimalProduct{product.left->column, factor.right->column, product.type, factor.type, constant, &product};
}

template<bool count_matches>
uint64_t DecimalProduct::Accumulate(const FilterRanges& ranges, const Column& a, const Column& b,
                                uint64_t begin, uint64_t count, DecimalSum& sum, Accumulator& state) const {
  const bool subtract = subtract_from.has_value();
  const Int128 constant = subtract_from.value_or(0);
  const auto load = [](const Column& column, uint64_t i) -> Int128 {
    if (column.value_width == 4) {
      int32_t value;
      std::memcpy(&value, column.values.data() + i * 4, 4);
      return value;
    }
    int64_t value;
    std::memcpy(&value, column.values.data() + i * 8, 8);
    return value;
  };
  const auto present = [](const Column& column, uint64_t i) {
    return !column.validity.size() || ((uint8_t(column.validity.data()[i / 8]) >> (i % 8)) & 1);
  };
  const bool narrow = !a.validity.size() && !b.validity.size() &&
      product_type.precision() >= 19 && (!subtract ||
      (factor_type.precision() >= 10 && constant >= INT32_MIN && constant <= INT32_MAX));
  uint64_t valid = 0, matched = 0;
  for (uint64_t row = 0; row < count; row += 64) {
    const auto n = static_cast<unsigned>(std::min<uint64_t>(64, count - row));
    uint64_t mask = UINT64_MAX >> (64 - n);
    for (const auto& range : ranges.view()) {
      mask &= RangeMask(range, row, n);
      if (!mask) break;
    }
    if constexpr (count_matches) matched += std::popcount(mask);
    while (mask) {
      const auto lane = std::countr_zero(mask);
      const auto i = begin + row + lane;
      if (narrow && ((mask >> lane) & 15) == 15) {
        int64_t products[4];
        if (NarrowProducts(a.values.data() + (a.offset + i) * a.value_width, a.value_width,
                           b.values.data() + (b.offset + i) * b.value_width, b.value_width,
                           subtract, static_cast<int32_t>(constant), products)) {
          sum.Add(Int128(products[0]) + products[1] + products[2] + products[3]);
          valid += 4;
          mask &= ~(uint64_t{15} << lane);
          continue;
        }
      }
      mask &= mask - 1;
      if (!present(a, a.offset + i) || !present(b, b.offset + i)) continue;
      auto right = load(b, b.offset + i);
      if (subtract && (__builtin_sub_overflow(constant, right, &right) || !FitsDecimal(right, factor_type)))
        ThrowAt(product->right->place, ErrorCode::Invalid, FailureMessage(*product->right));
      Int128 result;
      if (!MultiplyDecimal(load(a, a.offset + i), right, product_type, result))
        ThrowAt(product->place, ErrorCode::Invalid, FailureMessage(*product));
      sum.Add(result);
      ++valid;
    }
  }
  if (valid > UINT64_MAX - state.count) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
  state.count += valid;
  return matched;
}

template uint64_t DecimalProduct::Accumulate<false>(const FilterRanges&, const Column&, const Column&,
    uint64_t, uint64_t, DecimalSum&, Accumulator&) const;
template uint64_t DecimalProduct::Accumulate<true>(const FilterRanges&, const Column&, const Column&,
    uint64_t, uint64_t, DecimalSum&, Accumulator&) const;

namespace {
// A narrow coefficient, optionally shifted by a literal at the same scale.
// The literal and coefficient both fit int64, so the shift is exact in Int128.
struct DecimalFactor {
  Vector values;
  Int128 offset;
  bool negate;
  Type type;

  bool Read(uint64_t row, Int128& result) const {
    const auto value = ReadLane(values, row);
    result = negate ? offset - value : offset + value;
    return FitsDecimal(result, type);
  }
};

std::optional<DecimalFactor> BindFactor(const BoundExpr& expr, std::span<const Column> input,
                                        uint64_t begin) {
  auto* field = &expr;
  Int128 offset = 0;
  bool negate = false;
  if (expr.op == Op::Add || expr.op == Op::Subtract) {
    field = expr.left.get();
    auto* literal = expr.right.get();
    if (field->op == Op::Literal) {
      std::swap(field, literal);
      negate = expr.op == Op::Subtract;
    }
    if (literal->op != Op::Literal || expr.type.scale() != field->type.scale() ||
        __builtin_mul_overflow(literal->decimal,
            DecimalPower(expr.type.scale() - literal->type.scale()), &offset) ||
        offset < INT64_MIN || offset > INT64_MAX) return {};
    if (expr.op == Op::Subtract && !negate) offset = -offset;
  }
  if (field->op != Op::Column || !input[field->column].value_width) return {};
  return DecimalFactor{ColumnVector(field->type, input[field->column], begin), offset, negate, expr.type};
}
}

bool AccumulateDecimalChain(const BoundExpr& product, std::span<const Column> input, uint64_t begin,
                            uint64_t count, Selection selection, DecimalSum& sum, Accumulator& state) {
  if (product.op != Op::Multiply) return false;
  auto* pair = product.left.get();
  auto* factor = product.right.get();
  if (pair->op != Op::Multiply) std::swap(pair, factor);
  if (pair->op != Op::Multiply) return false;
  const auto a = BindFactor(*pair->left, input, begin);
  const auto b = BindFactor(*pair->right, input, begin);
  const auto c = BindFactor(*factor, input, begin);
  if (!a || !b || !c) return false;

  uint64_t valid = 0;
  const auto rows = selection ? selection->size() : count;
  for (uint64_t i = 0; i < rows; ++i) {
    const auto row = selection ? (*selection)[i] : i;
    // All operations are strict. A null anywhere suppresses errors from
    // that row, but a zero factor cannot hide an overflowing inner product.
    if (!IsValid(a->values, row) || !IsValid(b->values, row) || !IsValid(c->values, row)) continue;
    Int128 x, y, z, partial, result;
    if (!a->Read(row, x) || !b->Read(row, y) || !c->Read(row, z) ||
        !MultiplyDecimal(x, y, pair->type, partial) || !MultiplyDecimal(partial, z, product.type, result)) {
      const auto& failed = !a->Read(row, x) ? *pair->left : !b->Read(row, y) ? *pair->right : !c->Read(row, z) ? *factor :
                           !MultiplyDecimal(x, y, pair->type, partial) ? *pair : product;
      ThrowAt(failed.place, ErrorCode::Invalid, FailureMessage(failed));
    }
    sum.Add(result);
    ++valid;
  }
  if (valid > UINT64_MAX - state.count) throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
  state.count += valid;
  return true;
}

namespace {
// Bind() can produce distinct nodes for the same operand of two aggregates.
bool SameDecimalOperand(const BoundExpr& a, const BoundExpr& b) {
  CheckStack();
  if (&a == &b) return true;
  if (a.type != b.type || a.op != b.op || a.type.id() != TypeId::Decimal128) return false;
  switch (a.op) {
    case Op::Column: return a.column == b.column;
    case Op::Literal: return a.decimal == b.decimal;
    case Op::Add: case Op::Subtract: case Op::Multiply:
      return SameDecimalOperand(*a.left, *b.left) && SameDecimalOperand(*a.right, *b.right);
    default: return false;
  }
}
}

bool AccumulateConditionalTotal(KernelScratch& scratch, const BoundPlan& plan,
    std::span<const Column> input, uint64_t begin, uint64_t count, Selection selection,
    std::span<Accumulator> states, std::span<DecimalSum> sums, EvaluateOperand evaluate) {
  const auto& values = plan.values;
  if (values[0]->op != Op::Sum || values[1]->op != Op::Sum ||
      values[0]->type.id() != TypeId::Decimal128 || values[0]->type != values[1]->type)
    return false;
  const size_t conditional = values[0]->left->op == Op::IfElse ? 0 : 1;
  const size_t total = 1 - conditional;
  const auto& branch = *values[conditional]->left;
  const auto& operand = *values[total]->left;
  if (branch.op != Op::IfElse || branch.type != operand.type ||
      branch.otherwise->op != Op::Literal ||
      (branch.otherwise->type.id() == TypeId::Decimal128 ? branch.otherwise->decimal != 0 :
       branch.otherwise->value != 0) || !SameDecimalOperand(*branch.right, operand)) return false;

  scratch.next = 0;
  const auto test = evaluate(scratch, *branch.left, input, begin, count, selection, false);
  const auto value = evaluate(scratch, operand, input, begin, count, selection, true);
  uint64_t valid_total = 0, valid_conditional = 0;
  const auto rows = selection ? selection->size() : count;
  for (size_t i = 0; i < rows; ++i) {
    const auto row = selection ? (*selection)[i] : i;
    // The total reads the value on every row, so its failure comes first.
    if (value.errors && bits::GetBit(value.errors, row)) ThrowFailure(scratch, operand, input, begin, count, row);
    if (test.errors && bits::GetBit(test.errors, row)) ThrowFailure(scratch, *branch.left, input, begin, count, row);
    const bool selected = (!test.validity || bits::GetBit(test.validity, test.offset + row)) && ReadLane(test, row);
    if (value.validity && !bits::GetBit(value.validity, value.offset + row)) {
      valid_conditional += !selected;  // ELSE 0 contributes even if the operand is null.
      continue;
    }
    const auto amount = ReadLane(value, row);
    sums[total].Add(amount);
    if (selected) sums[conditional].Add(amount);
    ++valid_total;
    ++valid_conditional;
  }
  if (valid_total > UINT64_MAX - states[total].count ||
      valid_conditional > UINT64_MAX - states[conditional].count)
    throw EngineError(ErrorCode::Invalid, "decimal sum row count overflow");
  states[total].count += valid_total;
  states[conditional].count += valid_conditional;
  return true;
}
}
