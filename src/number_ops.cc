// SPDX-License-Identifier: MIT
// Operators on integers, dates and floating-point numbers in blocks, and times as numbers. Each block has its operands as 64-bit lanes,
// whatever their type, so one loop for an operator serves all types of integers, and one FLOAT or DOUBLE. The
// loops of EvaluateExtended and EvaluateExprOp choose operator and type for each row instead, and take
// whatever this one leaves.
#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>

#include "kernels_ext.h"
#include "lane_status.h"
#include "masked_reduce.h"
#include "simd_filter.h"
#include "temporal.h"

namespace quixote::detail {
namespace {
template <class T>
void Load(const Vector& from, const LaneRows& rows, LaneBlock& to) {
  if (rows.selected) for (uint64_t i = 0; i < rows.count; ++i) to[i] = LoadLane<T>(from, rows.selected[i]);
  else for (uint64_t i = 0; i < rows.count; ++i) to[i] = LoadLane<T>(from, rows.begin + i);
}
}  // namespace

void LoadLanes(const Vector& from, const LaneRows& rows, LaneBlock& to) {
  switch (from.kind) {
    case Vector::Scalar: std::fill_n(to.begin(), rows.count, from.scalar); break;
    // A constant UInt64.
    case Vector::DecimalScalar: std::fill_n(to.begin(), rows.count, static_cast<int64_t>(from.decimal)); break;
    case Vector::Int8: Load<int8_t>(from, rows, to); break;
    case Vector::Int16: Load<int16_t>(from, rows, to); break;
    case Vector::Integers32: Load<int32_t>(from, rows, to); break;
    case Vector::UInt8: Load<uint8_t>(from, rows, to); break;
    case Vector::UInt16: Load<uint16_t>(from, rows, to); break;
    case Vector::UInt32: Load<uint32_t>(from, rows, to); break;
    default: Load<int64_t>(from, rows, to); break;
  }
}

namespace {
bool HasLanes(const Type& type) { return type.integer_bits() && type != Type::UInt64; }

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

// Whether each lane is one of the numbers of a list. The branches of a search would be hard to predict, so all lanes
// take the same steps.
void FindInList(const InList& list, const LaneBlock& lanes, uint64_t count, int64_t* found) {
  const auto& numbers = list.integers;
  // Numbers beyond a BIGINT are in no lane.
  const Int128 least = INT64_MIN, greatest = INT64_MAX;
  if (!list.bits.empty() && numbers.front() >= least && numbers.back() <= greatest) {
    const auto first = static_cast<uint64_t>(numbers.front()), bits = uint64_t{list.bits.size()} * 64;
    const auto* words = list.bits.data();
    for (uint64_t i = 0; i < count; ++i) {
      const auto at = static_cast<uint64_t>(lanes[i]) - first;
      const auto known = at < bits ? at : 0;
      found[i] = (at < bits) & (words[known / 64] >> (known % 64) & 1);
    }
    return;
  }
  const auto begin = std::ranges::lower_bound(numbers, least), end = std::ranges::upper_bound(numbers, greatest);
  if (begin == end) {
    std::fill_n(found, count, 0);
    return;
  }
  const auto* sorted = &*begin;
  std::array<uint64_t, kLaneBlock> at{};
  for (uint64_t left = end - begin; left > 1;) {
    const auto half = left / 2;
    for (uint64_t i = 0; i < count; ++i) at[i] += static_cast<int64_t>(sorted[at[i] + half - 1]) < lanes[i] ? half : 0;
    left -= half;
  }
  for (uint64_t i = 0; i < count; ++i) found[i] = static_cast<int64_t>(sorted[at[i]]) == lanes[i];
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

// The lane of a floating-point number has its bits, those of a FLOAT as an INTEGER.
template <class Float>
Float FromLane(int64_t lane) {
  if constexpr (sizeof(Float) == 4) return std::bit_cast<float>(static_cast<int32_t>(lane));
  else return std::bit_cast<double>(lane);
}
int64_t ToLane(float value) { return std::bit_cast<int32_t>(value); }
int64_t ToLane(double value) { return std::bit_cast<int64_t>(value); }

// NaN is equal to itself and greater than every number, as in FloatCompare.
template <class Float>
bool FloatLess(Float x, Float y) { return (x < y) | ((x == x) & (y != y)); }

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
      if (expr.type == Type::Float64) return run([](int64_t a, int64_t) { return ToLane(static_cast<double>(a)); });
      // Apple's Clang 17 converts a block by way of DOUBLE. That is exact for up to 32 bits, and rounds twice for 64.
      if (expr.type == Type::Float32)
        return bits < 64 && run([](int64_t a, int64_t) { return ToLane(static_cast<float>(a)); });
      const auto same = [](int64_t a, int64_t) { return a; };
      if (expr.type == Type::UInt64) return run(same, [](int64_t a, int64_t) { return a < 0; });
      if (!HasLanes(expr.type)) return false;
      const auto to = RangeOf(expr.type);
      if (to.least <= least && to.greatest >= greatest) return run(same);
      return run(same, [to](int64_t a, int64_t) { return a < to.least || a > to.greatest; });
    }
    case Op::Divide:  // a DOUBLE for whole numbers too
      return run([](int64_t a, int64_t b) { return ToLane(static_cast<double>(a) / static_cast<double>(b)); });
    case Op::Modulo:
      return run(Remainder, [](int64_t, int64_t b) { return b == 0; });
    case Op::IntDivide:
      return run(Quotient, [least, whole = type.is_unsigned_integer()](int64_t a, int64_t b) {
        return b == 0 || (!whole && b == -1 && a == least);
      });
    case Op::Negate: {
      const auto value = [wrap](int64_t a, int64_t) { return wrap(-static_cast<uint64_t>(a)); };
      return expr.can_overflow ? run(value, [least](int64_t a, int64_t) { return a == least; }) : run(value);
    }
    case Op::Add: case Op::Subtract: case Op::Multiply: {
      // Two numbers of up to 32 bits have an exact result in 64. Those of 64 bits are checked in FindOverflow. A null can
      // have any 64 bits, so the result is computed without a sign.
      const auto outside = [least, greatest](uint64_t result) {
        const auto x = static_cast<int64_t>(result);
        return (x < least) | (x > greatest);
      };
      const bool exact = expr.can_overflow && bits < 64;
      if (expr.op == Op::Add) {
        const auto value = [wrap](uint64_t a, uint64_t b) { return wrap(a + b); };
        return exact ? run(value, [outside](uint64_t a, uint64_t b) { return outside(a + b); }) : run(value);
      }
      if (expr.op == Op::Subtract) {
        const auto value = [wrap](uint64_t a, uint64_t b) { return wrap(a - b); };
        return exact ? run(value, [outside](uint64_t a, uint64_t b) { return outside(a - b); }) : run(value);
      }
      const auto value = [wrap](uint64_t a, uint64_t b) { return wrap(a * b); };
      if (exact && type == Type::UInt32)
        return run(value, [](uint64_t a, uint64_t b) { return a * b > UINT32_MAX; });
      return exact ? run(value, [outside](uint64_t a, uint64_t b) { return outside(a * b); }) : run(value);
    }
    case Op::Less: return run([](int64_t a, int64_t b) { return int64_t{a < b}; });
    case Op::LessEqual: return run([](int64_t a, int64_t b) { return int64_t{a <= b}; });
    case Op::Equal: return run([](int64_t a, int64_t b) { return int64_t{a == b}; });
    case Op::NotEqual: return run([](int64_t a, int64_t b) { return int64_t{a != b}; });
    case Op::Abs:
      return run([](int64_t a, int64_t) { return a < 0 ? static_cast<int64_t>(-static_cast<uint64_t>(a)) : a; },
                 [least](int64_t a, int64_t) { return a < 0 && a == least; });
    case Op::Sign: return run([](int64_t a, int64_t) { return int64_t{a > 0} - int64_t{a < 0}; });
    case Op::Round: case Op::RoundEven: case Op::Trunc: {  // to tens or more, see Bind()
      if (expr.value < -19) return run([](int64_t, int64_t) { return int64_t{0}; });
      const Reciprocal tens(static_cast<uint64_t>(DecimalPower(static_cast<int>(-expr.value))));
      const auto round = [&](const auto& goes_up) {
        const auto magnitude = [tens, goes_up](int64_t a) {
          const auto sign = static_cast<uint64_t>(a >> 63), whole = (static_cast<uint64_t>(a) ^ sign) - sign;
          const auto quotient = tens.Quotient(whole);
          return (quotient + goes_up(quotient, whole - quotient * tens.divisor)) * tens.divisor;
        };
        const auto value = [magnitude](int64_t a, int64_t) {
          const auto sign = static_cast<uint64_t>(a >> 63);
          return static_cast<int64_t>((magnitude(a) ^ sign) - sign);
        };
        if (expr.op == Op::Trunc) return run(value);
        return run(value, [magnitude, greatest = static_cast<uint64_t>(greatest)](int64_t a, int64_t) { return magnitude(a) > greatest + (a < 0); });
      };
      if (expr.op == Op::RoundEven) return round([half = tens.divisor / 2](uint64_t quotient, uint64_t rest) { return rest + (quotient & 1) > half; });
      return round([half = expr.op == Op::Round ? tens.divisor / 2 : tens.divisor](uint64_t, uint64_t rest) { return rest >= half; });
    }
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

// The same for the days between two DATE, and for a DATE and a number of days, whose sum may leave the type.
template <class Run>
bool VisitDays(const BoundExpr& expr, const Run& run) {
  // Without a sign, as a computed DATE under a null can be any 64-bit number. A sum that wraps around lands far
  // from all dates.
  if (expr.op == Op::DateDiffDays) return run([](uint64_t a, uint64_t b) { return static_cast<int64_t>(a - b); });
  const auto sum = [](uint64_t a, uint64_t b) { return static_cast<int64_t>(a + b); };
  return run(sum, [sum](uint64_t a, uint64_t b) { return sum(a, b) < INT32_MIN || sum(a, b) > INT32_MAX; });
}

// The same for operators that read floating-point numbers. Each result is that of one operation, so that no
// compiler joins two of them.
template <class Float, class Run>
bool VisitFloatOperator(const BoundExpr& expr, const Run& run) {
  const auto number = [&](const auto& value) {
    return run([value](int64_t a, int64_t b) { return ToLane(value(FromLane<Float>(a), FromLane<Float>(b))); });
  };
  const auto truth = [&](const auto& value) {
    return run([value](int64_t a, int64_t b) { return int64_t{value(FromLane<Float>(a), FromLane<Float>(b))}; });
  };
  const auto less = [](Float x, Float y) { return FloatLess(x, y); };
  const auto equal = [](Float x, Float y) { return (x == y) | ((x != x) & (y != y)); };
  switch (expr.op) {
    case Op::Add: return number([](Float x, Float y) { return x + y; });
    case Op::Subtract: return number([](Float x, Float y) { return x - y; });
    case Op::Multiply: return number([](Float x, Float y) { return x * y; });
    case Op::Divide: return number([](Float x, Float y) { return x / y; });
    case Op::Negate: return number([](Float x, Float) { return -x; });
    case Op::Modulo: return number([](Float x, Float y) { return std::fmod(x, y); });
    case Op::IntDivide:
      return run([](int64_t a, int64_t b) { return ToLane(FromLane<Float>(a) / FromLane<Float>(b)); },
                 [](int64_t, int64_t b) { return FromLane<Float>(b) == 0; });
    case Op::Less: return truth(less);
    case Op::LessEqual: return truth([less](Float x, Float y) { return !less(y, x); });
    case Op::Equal: return truth(equal);
    case Op::NotEqual: return truth([equal](Float x, Float y) { return !equal(x, y); });
    case Op::Abs: return number([](Float x, Float) { return std::abs(x); });
    case Op::Floor: return number([](Float x, Float) { return std::floor(x); });
    case Op::Ceil: return number([](Float x, Float) { return std::ceil(x); });
    case Op::Sign: return run([](int64_t a, int64_t) {
      const auto x = FromLane<Float>(a);
      return int64_t{x > 0} - int64_t{x < 0};
    });
    case Op::Cast: {
      if constexpr (sizeof(Float) == 4) {
        if (expr.type == Type::Float64)
          return run([](int64_t a, int64_t) { return ToLane(static_cast<double>(FromLane<float>(a))); });
      } else if (expr.type == Type::Float32) {
        return run([](int64_t a, int64_t) { return ToLane(static_cast<float>(FromLane<double>(a))); },
                   [](int64_t a, int64_t) {
                     const auto x = FromLane<double>(a);
                     return std::isfinite(x) && !std::isfinite(static_cast<float>(x));
                   });
      }
      if (!HasLanes(expr.type)) return false;
      const auto to = RangeOf(expr.type);
      const auto convert = [&](const auto& whole) {
        // NaN is not in the range either. The end of a BIGINT is a DOUBLE, but its greatest value is not.
        const auto fits = [least = static_cast<double>(to.least), end = 2 * static_cast<double>(to.greatest / 2 + 1)](double x) {
          return x >= least && x < end;
        };
        return run([whole, fits](int64_t a, int64_t) {
          const auto x = whole(static_cast<double>(FromLane<Float>(a)));
          return fits(x) ? static_cast<int64_t>(x) : 0;
        }, [whole, fits](int64_t a, int64_t) { return !fits(whole(static_cast<double>(FromLane<Float>(a)))); });
      };
      if (expr.value & kCastTruncates) return convert([](double x) { return std::trunc(x); });
      return convert([](double x) { return RoundHalfToEven(x); });
    }
    default: return false;
  }
}

// By how much a cast multiplies the stored number of a time, or 0 if it does something else. A time or a length is a number of ticks,
// also as a BIGINT, and a time zone does not change it. A finer unit has more ticks. A coarser one has to round, which the slower loop does.
int64_t TicksFactor(const BoundExpr& expr) {
  if (expr.op != Op::Cast) return 0;
  const auto &from = expr.left->type, &to = expr.type;
  const bool from_time = from.id() == TypeId::Timestamp, to_time = to.id() == TypeId::Timestamp;
  if ((from_time && to == Type::Int64) || (from == Type::Int64 && to_time)) return 1;
  if ((from.is_duration() && to == Type::Int64) || (from == Type::Int64 && to.is_duration())) return 1;
  if (from.is_duration() && to.is_duration()) return TicksPerSecond(to.unit()) / TicksPerSecond(from.unit());
  if (!to_time || (!from_time && from != Type::Date32)) return 0;
  const auto ticks = TicksPerSecond(to.unit());
  return from_time ? ticks / TicksPerSecond(from.unit()) : 86400 * ticks;
}
}  // namespace

bool KeepsLanes(const BoundExpr& cast) { return TicksFactor(cast) == 1; }

bool EvaluateBetween(const BoundExpr& expr, const Vector& value, const Vector& low, const Vector& high, uint64_t count,
                     Selection selection, KernelScratch::Slot& out, Vector& result) {
  const auto &type = expr.left->type, &low_type = expr.right->type, &high_type = expr.otherwise->type;
  const auto all = [&](const auto& has) { return has(type) && has(low_type) && has(high_type); };
  const bool decimals = all([&](const Type& t) { return t.id() == TypeId::Decimal128 && t.scale() == type.scale(); });
  const bool same = all([&](const Type& t) { return t == type; });
  const bool numbers = all(HasLanes) || (same && (type.is_floating() || type.is_date() || type.has_unit()));
  // SYMMETRIC is rare.
  if (expr.value || value.errors || low.errors || high.errors) return false;
  if (!decimals && !(numbers && CanLoad(value) && CanLoad(low) && CanLoad(high))) return false;
  const auto load = [&](const Vector& from, const LaneRows& rows, LaneBlock& to) {
    if (decimals) return LoadDecimals(from, rows, to);
    LoadLanes(from, rows, to);
    return true;
  };
  const bool nulls = value.validity || low.validity || high.validity;
  if (nulls) out.validity.assign((count + 7) / 8, 0);
  result.validity = nulls ? out.validity.data() : nullptr;
  LaneBlock x, from, to, inside;
  const auto run = [&](const auto& less) {
    const auto total = selection ? selection->size() : count;
    for (uint64_t at = 0; at < total; at += kLaneBlock) {
      const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
      if (!load(value, rows, x) || !load(low, rows, from) || !load(high, rows, to)) return false;
      auto* const results = selection ? inside.data() : out.values.data() + at;
      for (uint64_t i = 0; i < rows.count; ++i) results[i] = !less(x[i], from[i]) & !less(to[i], x[i]);
      if (nulls) {
        for (uint64_t i = 0; i < rows.count; ++i) {
          // One comparison without a NULL is enough if it is false.
          const auto row = rows[i];
          const bool present = IsValid(value, row), a = present && IsValid(low, row), b = present && IsValid(high, row);
          bits::SetBitTo(out.validity.data(), row, (a & b) | (a & less(x[i], from[i])) | (b & less(to[i], x[i])));
          results[i] &= a & b;
        }
      }
      if (selection) for (uint64_t i = 0; i < rows.count; ++i) out.values[rows[i]] = inside[i];
    }
    return true;
  };
  if (type == Type::Float64) return run([](int64_t a, int64_t b) { return FloatLess(FromLane<double>(a), FromLane<double>(b)); });
  if (type == Type::Float32) return run([](int64_t a, int64_t b) { return FloatLess(FromLane<float>(a), FromLane<float>(b)); });
  return run([](int64_t a, int64_t b) { return a < b; });
}

bool EvaluateNumbers(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count,
                      Selection selection, int64_t* values, uint8_t* validity, uint8_t* errors, bool& failed) {
  if (!CanLoad(left) || (expr.right && !CanLoad(right))) return false;
  const auto& type = expr.left->type;
  const auto& other = expr.right ? expr.right->type : type;
  // If a list has a NULL, a row without a match is NULL. The loop for single rows tells that.
  const bool in_list = expr.op == Op::IsIn && !expr.membership->integers.empty() && !expr.membership->has_null && type != Type::UInt64;
  const bool days = type == Type::Date32 && (expr.op == Op::DateDiffDays ? other == Type::Date32 : expr.op == Op::DateAddDays);
  const auto ticks = TicksFactor(expr);
  if (!in_list && !days && !ticks && !(HasLanes(type) && HasLanes(other)) && !(type.is_floating() && type == other)) return false;
  const auto valid = [&](uint64_t row) {
    return (!left.validity || bits::GetBit(left.validity, left.offset + row)) &&
           (!right.validity || bits::GetBit(right.validity, right.offset + row));
  };
  const auto write_validity = [&](const LaneRows& rows) {
    if (rows.selected) {
      for (uint64_t i = 0; i < rows.count; ++i) bits::SetBitTo(validity, rows[i], valid(rows[i]));
      return;
    }
    for (uint64_t row = rows.begin, end = row + rows.count; row < end; row += 64) {
      const auto n = static_cast<unsigned>(std::min<uint64_t>(64, end - row));
      auto word = UINT64_MAX >> (64 - n);
      for (const auto* side : {&left, &right})
        if (side->validity) word &= ValidityMask(side->validity, side->offset + row, n);
      std::memcpy(validity + row / 8, &word, (n + 7) / 8);
    }
  };
  // Out here, so that a compiler does not make room for them once for each operator.
  LaneBlock a, b, result;
  // Calls block(rows, a, b, result) for each block, and puts the results in their places. An operator with one
  // operand gets it as `b` too, and does not look.
  const auto each = [&](const auto& block) {
    const auto total = selection ? selection->size() : count;
    for (uint64_t at = 0; at < total; at += kLaneBlock) {
      const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
      LoadLanes(left, rows, a);
      if (expr.right) LoadLanes(right, rows, b);
      if (validity) write_validity(rows);
      auto* to = selection ? result.data() : values + at;
      block(rows, a, expr.right ? b : a, to);
      if (selection) for (uint64_t i = 0; i < rows.count; ++i) values[rows.selected[i]] = to[i];
    }
    return true;
  };
  if (in_list)
    return each([&](const LaneRows& rows, const LaneBlock& a, const LaneBlock&, int64_t* to) { FindInList(*expr.membership, a, rows.count, to); });
  const bool null_instead = expr.op == Op::Cast && (expr.value & kCastTries);
  const auto run = [&](const auto& value, const auto&... fails) {
    return each([&](const LaneRows& rows, const LaneBlock& a, const LaneBlock& b, int64_t* to) {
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
  };
  if (ticks == 1) return run([](int64_t a, int64_t) { return a; });
  if (ticks)  // Without a sign, as a null can have any number.
    return run([ticks](uint64_t a, uint64_t) { return static_cast<int64_t>(a * static_cast<uint64_t>(ticks)); },
               [least = INT64_MIN / ticks, most = INT64_MAX / ticks](int64_t a, int64_t) { return (a < least) | (a > most); });
  if (days) return VisitDays(expr, run);
  if (type == Type::Float32) return VisitFloatOperator<float>(expr, run);
  return type == Type::Float64 ? VisitFloatOperator<double>(expr, run) : VisitOperator(expr, run);
}

std::optional<uint64_t> FindOverflow(const BoundExpr& expr, const Vector& left, const Vector& right, uint64_t count,
                                     Selection selection, uint8_t* errors) {
  const auto total = selection ? selection->size() : count;
  const bool is_unsigned = expr.type == Type::UInt64, product = expr.op == Op::Multiply, subtract = expr.op == Op::Subtract;
  const auto exact = [&](int64_t lane) { return is_unsigned ? Int128(static_cast<uint64_t>(lane)) : Int128(lane); };
  const auto fails = [&](int64_t a, int64_t b) {
    Int128 result;
    if (product && __builtin_mul_overflow(exact(a), exact(b), &result)) return true;
    if (!product) result = subtract ? exact(a) - exact(b) : exact(a) + exact(b);
    return is_unsigned ? result < 0 || result > UINT64_MAX : result < INT64_MIN || result > INT64_MAX;
  };
  LaneBlock space_a, space_b;
  const auto lanes = [&](const Vector& from, const LaneRows& rows, LaneBlock& space) -> const int64_t* {
    if (from.kind == Vector::Scalar) {
      if (!rows.begin) space.fill(from.scalar);  // A constant is written once.
      return space.data();
    }
    if (from.kind != Vector::UInt64) return LanesOf(from, rows, space);
    for (uint64_t i = 0; i < rows.count; ++i) space[i] = LoadLane<int64_t>(from, rows[i]);
    return space.data();
  };
  std::optional<uint64_t> first;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    const auto* const a = lanes(left, rows, space_a);
    const auto* const b = lanes(right, rows, space_b);
    const auto *x = reinterpret_cast<const std::byte*>(a), *y = reinterpret_cast<const std::byte*>(b);
    if (product) {
      // Most numbers are small. Then it is enough to know how many bits they have.
      const auto [bits_a, bits_b] = Magnitudes(is_unsigned, x, y, rows.count);
      if (std::bit_width(bits_a) + std::bit_width(bits_b) < 63) continue;
    } else if (!AnyOverflow(subtract, is_unsigned, x, y, rows.count)) {
      continue;
    }
    // A null can have any number.
    for (uint64_t i = 0; i < rows.count; ++i) {
      const auto row = rows[i];
      if (!fails(a[i], b[i]) || !IsValid(left, row) || !IsValid(right, row)) continue;
      if (!first) first = row;
      if (!errors) return first;
      bits::SetBitTo(errors, row, true);
    }
  }
  return first;
}
}  // namespace quixote::detail
