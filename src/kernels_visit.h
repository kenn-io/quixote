// SPDX-License-Identifier: MIT
#pragma once
#include "expression_reuse.h"
#include "kernels_ext.h"
#include "quixote/error.h"
#include "vendor/arrow/bit_util.h"
#include <bit>
#include <cstring>

namespace quixote::detail {
template <class Fn>
void VisitDecimals(const Vector& vector, Fn fn) {
  if (vector.kind == Vector::DecimalScalar) fn([value = vector.decimal](uint64_t) { return value; });
  else if (vector.kind == Vector::Decimal32) {
    fn([data = vector.values + vector.offset * 4](uint64_t row) {
      int32_t value; std::memcpy(&value, data + row * 4, 4); return Int128(value);
    });
  } else if (vector.kind == Vector::Decimal64) {
    fn([data = vector.values + vector.offset * 8](uint64_t row) {
      int64_t value; std::memcpy(&value, data + row * 8, 8); return Int128(value);
    });
  } else {
    fn([data = vector.values + vector.offset * 16](uint64_t row) {
      Int128 value; std::memcpy(&value, data + row * 16, 16); return value;
    });
  }
}

template <class Fn>
void VisitInt64(const Vector& vector, Fn fn) {
  if (vector.kind == Vector::Scalar) fn([value = vector.scalar](uint64_t) { return value; });
  else fn([data = vector.values + vector.offset * 8](uint64_t row) {
    int64_t value;
    std::memcpy(&value, data + row * 8, 8);
    return value;
  });
}

template <class Fn>
void VisitValues(const Vector& vector, Fn fn) {
  if (vector.kind == Vector::Bitmap) {
    fn([data = reinterpret_cast<const uint8_t*>(vector.values), offset = vector.offset](uint64_t row) {
      return static_cast<int64_t>(bits::GetBit(data, offset + row));
    });
  } else if (vector.kind == Vector::Integers32) {
    fn([data = vector.values + vector.offset * 4](uint64_t row) {
      int32_t value;
      std::memcpy(&value, data + row * 4, 4);
      return static_cast<int64_t>(value);
    });
  } else VisitInt64(vector, fn);
}

template <class Fn>
void VisitTypedValues(Type type, const Vector& vector, Fn fn) {
  if (type.id() == TypeId::Decimal128) VisitDecimals(vector, fn);
  else if (vector.kind >= Vector::Int8 || vector.kind == Vector::DecimalScalar)
    fn([&](uint64_t row) { return static_cast<int64_t>(ReadLane(vector, row)); });
  else VisitValues(vector, fn);
}

template <class Fn>
void VisitValidity(const Vector& vector, Fn fn) {
  if (!vector.validity) fn([](uint64_t) { return true; });
  else fn([valid = vector.validity, offset = vector.offset](uint64_t row) {
    return bits::GetBit(valid, offset + row);
  });
}

template <class Fn>
void VisitBinaryValidity(const Vector& left, const Vector& right, Fn fn) {
  if (!left.validity) VisitValidity(right, fn);
  else if (!right.validity) VisitValidity(left, fn);
  else fn([&](uint64_t row) {
    return bits::GetBit(left.validity, left.offset + row) && bits::GetBit(right.validity, right.offset + row);
  });
}

template <class Fn>
void VisitRows(bool filtered, std::span<const uint32_t> selection, Fn fn) {
  if (filtered) fn([data = selection.data()](uint64_t row) { return data[row]; });
  else fn([](uint64_t row) { return row; });
}

struct ArithmeticErrors {
  uint8_t* rows = nullptr;
  bool failed = false;
  void Mark(uint64_t row) noexcept {
    failed = true;
    if (rows) bits::SetBitTo(rows, row, true);
  }
};

template <class Left, class Right, class Fn>
void VisitComparison(Op op, Left lhs, Right rhs, Fn fn) {
  if (op == Op::Less) fn([=](uint64_t row) { return lhs(row) < rhs(row); });
  else if (op == Op::LessEqual) fn([=](uint64_t row) { return lhs(row) <= rhs(row); });
  else if (op == Op::NotEqual) fn([=](uint64_t row) { return lhs(row) != rhs(row); });
  else fn([=](uint64_t row) { return lhs(row) == rhs(row); });
}

// Select the operation once per batch. Keep lane width independent of the
// consumer so a new projection or reduction does not instantiate every
// pair of decimal encodings.
template <class Fn>
void VisitDecimalBinary(const BoundExpr& expr, const Vector& left, const Vector& right,
                        ArithmeticErrors& errors, Fn fn) {
  const auto op = expr.op;
  const auto lhs_scale = expr.left->type.scale(), rhs_scale = expr.right->type.scale();
  const auto result = expr.type;
  const auto lhs = [&](uint64_t row) { return ReadLane(left, row); };
  const auto rhs = [&](uint64_t row) { return ReadLane(right, row); };
  if (op == Op::Add) fn([=, &errors](uint64_t row) {
    Int128 value = 0;
    if (!AddDecimal(lhs(row), lhs_scale, rhs(row), rhs_scale, result, value)) errors.Mark(row);
    return value;
  });
  else if (op == Op::Subtract) fn([=, &errors](uint64_t row) {
    Int128 value = 0;
    if (!SubtractDecimal(lhs(row), lhs_scale, rhs(row), rhs_scale, result, value)) errors.Mark(row);
    return value;
  });
  else if (op == Op::Multiply) fn([=, &errors](uint64_t row) {
    Int128 value = 0;
    if (!MultiplyDecimal(lhs(row), rhs(row), result, value)) errors.Mark(row);
    return value;
  });
  else if (lhs_scale == rhs_scale) {
    VisitComparison(op, lhs, rhs, fn);
  } else {
    VisitComparison(op, [=](uint64_t row) {
      return CompareDecimal(lhs(row), lhs_scale, rhs(row), rhs_scale);
    }, [](uint64_t) { return 0; }, fn);
  }
}

template <class Fn>
void VisitIntegerBinary(const BoundExpr& expr, const Vector& left, const Vector& right, Fn fn) {
  const auto op = expr.op;
  const auto operand_type = expr.left->type;
  // Boolean inputs can be bit-packed or computed; dates and time32 values can be 32-bit
  // columns or sign-extended literals. Neither supports arithmetic here.
  if (operand_type == Type::Date32 || operand_type.id() == TypeId::kTime32 || operand_type == Type::Boolean) {
    const auto lane = [&](const Vector& value, uint64_t row) {
      return static_cast<int32_t>(ReadLane(value, row));
    };
    VisitComparison(op, [&](uint64_t row) { return lane(left, row); },
                    [&](uint64_t row) { return lane(right, row); }, fn);
    return;
  }
  // Keep dense and broadcast int64 inputs specialized in the fused loop.
  VisitInt64(left, [&](auto lhs) {
    VisitInt64(right, [&](auto rhs) {
      if (op == Op::Add) fn([=](uint64_t row) {
        return std::bit_cast<int64_t>(static_cast<uint64_t>(lhs(row)) + static_cast<uint64_t>(rhs(row)));
      });
      else if (op == Op::Subtract) fn([=](uint64_t row) {
        return std::bit_cast<int64_t>(static_cast<uint64_t>(lhs(row)) - static_cast<uint64_t>(rhs(row)));
      });
      else if (op == Op::Multiply) fn([=](uint64_t row) {
        return std::bit_cast<int64_t>(static_cast<uint64_t>(lhs(row)) * static_cast<uint64_t>(rhs(row)));
      });
      else VisitComparison(op, lhs, rhs, fn);
    });
  });
}

inline bool IsBooleanOperator(Op op) noexcept {
  return op == Op::And || op == Op::Or || op == Op::Not ||
         op == Op::IsNull || op == Op::IsNotNull;
}

// The first row whose value failed. With `strict`, a row where either side is null does not count.
std::optional<uint64_t> FirstError(const Vector& left, const Vector& right, uint64_t count, Selection selection,
                                   bool strict);
// What went wrong when `expr` itself failed and its operands did not.
std::string FailureMessage(const BoundExpr& expr);
// Reports the failure of `expr` on `row`, named for the operator inside it that
// failed, and with its place. A failed row carries only a flag, so this evaluates the row again,
// operand by operand, down to the deepest operator that fails.
[[noreturn]] void ThrowFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                               uint64_t begin, uint64_t count, uint64_t row);
Vector Evaluate(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                uint64_t begin, uint64_t count, Selection selection, bool narrow_decimals = false);

// Fuse strict roots with their consumers; only nested expressions and the
// three-valued operators need temporary vectors. Report failures at the root.
template <class Fn>
void VisitExpression(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch,
                     uint64_t begin, uint64_t count, Selection selection, Fn fn) {
  scratch.next = 0;
  ArithmeticErrors errors;
  const bool repeats = scratch.reuse && scratch.reuse->Repeats(expr, {begin, count, selection, false}) != RepeatedParts::kNone;
  if (repeats || expr.op == Op::Column || expr.op == Op::Literal || expr.op == Op::TypedNull || IsBooleanOperator(expr.op) || expr.op >= Op::IfElse || ExtendedOp(expr)) {
    const auto vector = Evaluate(scratch, expr, batch, begin, count, selection);
    if (const auto row = FirstError(vector, {}, count, selection, false))
      ThrowFailure(scratch, expr, batch, begin, count, *row);
    VisitTypedValues(expr.type, vector, [&](auto get) { VisitValidity(vector, [&](auto valid) { fn(get, valid); }); });
  } else {
    const auto left = Evaluate(scratch, *expr.left, batch, begin, count, selection);
    const auto right = Evaluate(scratch, *expr.right, batch, begin, count, selection);
    if (const auto row = FirstError(left, right, count, selection, true))
      ThrowFailure(scratch, expr, batch, begin, count, *row);
    auto consume = [&](auto get) {
      VisitBinaryValidity(left, right, [&](auto valid) { fn(get, valid); });
    };
    if (expr.can_overflow)
      if (const auto row = FindOverflow(expr, left, right, count, selection, nullptr))
        ThrowFailure(scratch, expr, batch, begin, count, *row);
    if (expr.left->type.id() == TypeId::Decimal128) VisitDecimalBinary(expr, left, right, errors, consume);
    else VisitIntegerBinary(expr, left, right, consume);
  }
  if (errors.failed) ThrowAt(expr.place, ErrorCode::Invalid, FailureMessage(expr));
}
}  // namespace quixote::detail
