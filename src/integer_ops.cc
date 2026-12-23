// SPDX-License-Identifier: MIT
// Operators on whole numbers, and their quotients as DOUBLE, in blocks. Each block has its operands as 64-bit
// lanes, whatever their type, so one loop for an operator serves all types. The loops of EvaluateExtended and
// EvaluateExprOp choose operator and type for each row instead, and take whatever this one leaves.
#include <algorithm>
#include <array>
#include <bit>
#include <limits>

#include "kernels_ext.h"

namespace quixote::detail {
namespace {
// Three blocks lie on the stack, under expressions that can be nested deeply; see stack_guard.h.
constexpr uint64_t kBlock = 256;
using Block = std::array<int64_t, kBlock>;

// The rows of one block: `count` from `begin` on, or those in `selected`.
struct Rows {
  uint64_t begin, count;
  const uint32_t* selected;
  uint64_t operator[](uint64_t i) const { return selected ? selected[i] : begin + i; }
};

bool HasLanes(const Type& type) { return type.integer_bits() && type != Type::UInt64; }

template <class T>
void Load(const Vector& from, const Rows& rows, Block& to) {
  if (rows.selected) for (uint64_t i = 0; i < rows.count; ++i) to[i] = LoadLane<T>(from, rows.selected[i]);
  else for (uint64_t i = 0; i < rows.count; ++i) to[i] = LoadLane<T>(from, rows.begin + i);
}
void Load(const Vector& from, const Rows& rows, Block& to) {
  switch (from.kind) {
    case Vector::Scalar: std::fill_n(to.begin(), rows.count, from.scalar); break;
    case Vector::Int8: Load<int8_t>(from, rows, to); break;
    case Vector::Int16: Load<int16_t>(from, rows, to); break;
    case Vector::Integers32: Load<int32_t>(from, rows, to); break;
    case Vector::UInt8: Load<uint8_t>(from, rows, to); break;
    case Vector::UInt16: Load<uint16_t>(from, rows, to); break;
    case Vector::UInt32: Load<uint32_t>(from, rows, to); break;
    default: Load<int64_t>(from, rows, to); break;
  }
}
bool CanLoad(const Vector& from) {
  switch (from.kind) {
    case Vector::Scalar: case Vector::Int8: case Vector::Int16: case Vector::Integers32: case Vector::UInt8:
    case Vector::UInt16: case Vector::UInt32: case Vector::Integers: return !from.errors;
    default: return false;
  }
}

// The least and the greatest value of a type with lanes.
struct Range { int64_t least, greatest; };
Range RangeOf(const Type& type) {
  const int bits = type.integer_bits();
  if (type.is_unsigned_integer()) return {0, static_cast<int64_t>(UINT64_MAX >> (64 - bits))};
  const auto greatest = static_cast<int64_t>(UINT64_MAX >> (65 - bits));
  return {-greatest - 1, greatest};
}

// Both are defined for all operands, as a lane under a null can have any value: a processor stops the process
// for a division by zero and for the smallest value divided by -1. Processors also take several times longer
// for 64-bit divisors than for 32-bit ones, and most numbers are small.
int64_t Quotient(int64_t a, int64_t b) {
  if (b == 0) return 0;
  if (b == -1) return static_cast<int64_t>(-static_cast<uint64_t>(a));
  return (a | b) >> 31 ? a / b : static_cast<uint32_t>(a) / static_cast<uint32_t>(b);
}
int64_t Remainder(int64_t a, int64_t b) {
  if (b == 0 || b == -1) return 0;
  return (a | b) >> 31 ? a % b : static_cast<uint32_t>(a) % static_cast<uint32_t>(b);
}

// Calls run(value) or run(value, fails), where value(a, b) is the lane of a result and fails(a, b) says that
// there is none. A value must be defined for all operands, because a null has any in storage.
template <class Run>
bool VisitOperator(const BoundExpr& expr, const Run& run) {
  // A shift has a wider result than its first operand if the count is wider: a TINYINT column shifted by a
  // BIGINT has room for 63 bits.
  const bool by_result = expr.op == Op::ShiftLeft || expr.op == Op::ShiftRight || expr.op == Op::BitwiseNot || expr.op == Op::Abs;
  if (by_result && !HasLanes(expr.type)) return false;
  const auto& type = by_result ? expr.type : expr.left->type;
  const auto [least, greatest] = RangeOf(type);
  const int bits = type.integer_bits();
  // A narrow result keeps its low bits.
  const auto wrap = [shift = 64 - bits, whole = type.is_unsigned_integer()](uint64_t word) {
    return whole ? static_cast<int64_t>(word << shift >> shift) : static_cast<int64_t>(word << shift) >> shift;
  };
  switch (expr.op) {
    case Op::Cast: {
      if (expr.type == Type::Float64)
        return run([](int64_t a, int64_t) { return std::bit_cast<int64_t>(static_cast<double>(a)); });
      const auto same = [](int64_t a, int64_t) { return a; };
      if (expr.type == Type::UInt64) return run(same, [](int64_t a, int64_t) { return a < 0; });
      if (!HasLanes(expr.type)) return false;
      const auto to = RangeOf(expr.type);
      if (to.least <= least && to.greatest >= greatest) return run(same);
      return run(same, [to](int64_t a, int64_t) { return a < to.least || a > to.greatest; });
    }
    case Op::Modulo:
      return run(Remainder, [](int64_t, int64_t b) { return b == 0; });
    case Op::IntDivide:
      return run(Quotient, [least, whole = type.is_unsigned_integer()](int64_t a, int64_t b) {
        return b == 0 || (!whole && b == -1 && a == least);
      });
    case Op::Negate: return run([wrap](int64_t a, int64_t) { return wrap(-static_cast<uint64_t>(a)); });
    case Op::Add: return run([wrap](uint64_t a, uint64_t b) { return wrap(a + b); });
    case Op::Subtract: return run([wrap](uint64_t a, uint64_t b) { return wrap(a - b); });
    case Op::Multiply: return run([wrap](uint64_t a, uint64_t b) { return wrap(a * b); });
    case Op::Less: return run([](int64_t a, int64_t b) { return int64_t{a < b}; });
    case Op::LessEqual: return run([](int64_t a, int64_t b) { return int64_t{a <= b}; });
    case Op::Equal: return run([](int64_t a, int64_t b) { return int64_t{a == b}; });
    case Op::NotEqual: return run([](int64_t a, int64_t b) { return int64_t{a != b}; });
    case Op::Abs:
      return run([](int64_t a, int64_t) { return a < 0 ? static_cast<int64_t>(-static_cast<uint64_t>(a)) : a; },
                 [least](int64_t a, int64_t) { return a < 0 && a == least; });
    case Op::Sign: return run([](int64_t a, int64_t) { return int64_t{a > 0} - int64_t{a < 0}; });
    case Op::BitwiseAnd: return run([](int64_t a, int64_t b) { return a & b; });
    case Op::BitwiseOr: return run([](int64_t a, int64_t b) { return a | b; });
    case Op::BitwiseXor: return run([](int64_t a, int64_t b) { return a ^ b; });
    case Op::BitwiseNot: return run([wrap](uint64_t a, int64_t) { return wrap(~a); });
    case Op::ShiftLeft: {
      // Nothing may leave the type.
      const auto fails = [bits, room = bits - !type.is_unsigned_integer()](int64_t a, int64_t b) {
        return a < 0 || b < 0 || (a && (b >= bits || a >> (room - b) != 0));
      };
      return run([fails](int64_t a, int64_t b) { return a && !fails(a, b) ? a << b : 0; }, fails);
    }
    case Op::ShiftRight: return run([bits](int64_t a, int64_t b) { return b < 0 || b >= bits ? 0 : a >> b; });
    default: return false;
  }
}

// A quotient is a DOUBLE for whole numbers too.
void Divide(const Type& left, const Type& right, uint64_t count, Block& a, Block& b, int64_t* to) {
  for (auto [type, lanes] : {std::pair{&left, &a}, std::pair{&right, &b}})
    if (type->integer_bits())
      for (uint64_t i = 0; i < count; ++i) (*lanes)[i] = std::bit_cast<int64_t>(static_cast<double>((*lanes)[i]));
  for (uint64_t i = 0; i < count; ++i)
    to[i] = std::bit_cast<int64_t>(std::bit_cast<double>(a[i]) / std::bit_cast<double>(b[i]));
}
}  // namespace

bool EvaluateIntegers(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count,
                      Selection selection, int64_t* values, uint8_t* validity, uint8_t* errors, bool& failed) {
  const auto number = [](const Type& type) { return HasLanes(type) || type == Type::Float64; };
  const bool divide = expr.op == Op::Divide && number(expr.left->type) && number(expr.right->type);
  if (!CanLoad(left) || (!divide && !HasLanes(expr.left->type))) return false;
  if (expr.right && (!CanLoad(right) || (!divide && !HasLanes(expr.right->type)))) return false;
  const auto valid = [&](uint64_t row) {
    return (!left.validity || bits::GetBit(left.validity, left.offset + row)) &&
           (!right.validity || bits::GetBit(right.validity, right.offset + row));
  };
  // Out here, so that a compiler does not make room for them once for each operator.
  Block a, b{}, result;
  // Calls block(rows, a, b, result) for each block, and puts the results in their places.
  const auto each = [&](const auto& block) {
    const auto total = selection ? selection->size() : count;
    for (uint64_t at = 0; at < total; at += kBlock) {
      const Rows rows{at, std::min(kBlock, total - at), selection ? selection->data() + at : nullptr};
      Load(left, rows, a);
      if (expr.right) Load(right, rows, b);
      if (validity) for (uint64_t i = 0; i < rows.count; ++i) bits::SetBitTo(validity, rows[i], valid(rows[i]));
      auto* to = selection ? result.data() : values + at;
      block(rows, a, b, to);
      if (selection) for (uint64_t i = 0; i < rows.count; ++i) values[rows.selected[i]] = to[i];
    }
    return true;
  };
  if (divide) return each([&](const Rows& rows, Block& a, Block& b, int64_t* to) {
    Divide(expr.left->type, expr.right->type, rows.count, a, b, to);
  });
  const bool null_instead = expr.op == Op::Cast && (expr.value & 2);  // TRY_CAST
  return VisitOperator(expr, [&](const auto& value, const auto&... fails) {
    return each([&](const Rows& rows, const Block& a, const Block& b, int64_t* to) {
      for (uint64_t i = 0; i < rows.count; ++i) to[i] = value(a[i], b[i]);
      (..., [&] {
        bool any = false;
        for (uint64_t i = 0; i < rows.count; ++i) any |= fails(a[i], b[i]);
        if (!any) return;
        for (uint64_t i = 0; i < rows.count; ++i) {
          if (!fails(a[i], b[i]) || !valid(rows[i])) continue;
          if (null_instead) {
            to[i] = 0;
            bits::SetBitTo(validity, rows[i], false);
          } else {
            bits::SetBitTo(errors, rows[i], true);
            failed = true;
          }
        }
      }());
    });
  });
}
}  // namespace quixote::detail
