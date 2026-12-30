// SPDX-License-Identifier: MIT
// ABS, FLOOR, CEIL, ROUND, ROUND_EVEN and TRUNC of decimals and floating-point numbers, and functions of one or two numbers
// that give a DOUBLE, in blocks. A loop that chooses the function and the type for each row took 2 to 8 times as long.
#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <numbers>

#include "decimal.h"
#include "kernels_ext.h"
#include "lane_status.h"

namespace quixote::detail {
namespace {
// One row. The blocks below give the same, and leave to these what they cannot do.
bool DecimalMath(const BoundExpr& expr, Int128 value, Int128& output) {
  if (expr.op == Op::Abs) {
    if (value < 0 && __builtin_sub_overflow(Int128{0}, value, &value)) return false;
    output = value;
  } else {
    const auto digits = TakesDigits(expr.op) ? expr.value : 0;
    const auto drop = expr.left->type.scale() - digits;
    if (drop <= 0) output = value;
    else if (drop > 38) output = 0;  // Nothing is left of any 128-bit number, however few digits its type has.
    else {
      const auto divisor = DecimalPower(drop);
      output = value / divisor;
      const auto remainder = value % divisor;
      if (expr.op == Op::Floor) output -= remainder < 0;
      else if (expr.op == Op::Ceil) output += remainder > 0;
      else if (expr.op == Op::Round) {
        output += (remainder >= divisor / 2) - (remainder <= -divisor / 2);
        if (digits < 0 && __builtin_mul_overflow(output, DecimalPower(-digits), &output)) return false;
      } else {
        if (expr.op == Op::RoundEven) {
          const auto odd = output & 1;
          output += (remainder + odd > divisor / 2) - (remainder - odd < -divisor / 2);
        }
        if (digits < 0 && __builtin_mul_overflow(output, DecimalPower(-digits), &output)) return false;
      }
    }
  }
  return FitsDecimal(output, expr.type);
}

template<typename Float>
Float FloatMath(Op op, Float x, int64_t digits, double factor) {
  if (op == Op::Abs) return std::abs(x);
  if (op == Op::Floor) return std::floor(x);
  if (op == Op::Ceil) return std::ceil(x);
  if (!std::isfinite(x) || x == 0.) return x;
  if (op == Op::Trunc) {
    if (digits == 0) return std::trunc(x);
    if (digits > 323 || (digits > 0 && std::trunc(x) == x)) return x;
    if (digits < -308) return std::copysign(Float{0}, x);
    const double ax = std::abs(static_cast<double>(x));
    if (digits > 0) {
      if (digits <= 308) {
        const double scale = digits <= 22 ? static_cast<double>(DecimalPower(static_cast<int>(digits)))
                                          : std::pow(10.0, static_cast<double>(digits));
        const double scaled = ax * scale;
        if (!std::isfinite(scaled)) return x;
        return std::copysign(static_cast<Float>(std::trunc(scaled) / scale), x);
      }
      const double s1 = 1e160;
      const double s2 = std::pow(10.0, static_cast<double>(digits - 160));
      const double scaled = (ax * s1) * s2;
      if (!std::isfinite(scaled)) return x;
      return std::copysign(static_cast<Float>((std::trunc(scaled) / s2) / s1), x);
    }
    const int64_t shift = -digits;
    const double scale = shift <= 22 ? static_cast<double>(DecimalPower(static_cast<int>(shift)))
                                     : std::pow(10.0, static_cast<double>(shift));
    return std::copysign(static_cast<Float>(std::trunc(ax / scale) * scale), x);
  }
  const bool to_even = op == Op::RoundEven;
  if (digits == 0) return to_even ? std::copysign(static_cast<Float>(RoundHalfToEven(std::abs(x))), x) : std::round(x);
  // At 324 places the decimal quantum is smaller than the least binary64 spacing.
  if (digits > 323 || (digits > 0 && std::trunc(x) == x)) return x;
  if (digits < -308) return std::copysign(0., x);

  const double magnitude = std::abs(x);
  if (factor != 0.) {
    const double scaled = magnitude * factor;
    // Below 2^52 every half-integer is representable. A rounded product
    // can conceal which side of a tie it fell on only if it lands on the tie.
    if (scaled < 0x1p52 && scaled - std::floor(scaled) != .5)
      return std::copysign(std::round(scaled) / factor, x);
  }
  char text[656];  // Carry, 309 integer digits, point, 324 places, exponent and NUL.
  text[0] = '0';
  char* first = text + 1;
  char* end;
  bool round_up;
  if (digits > 0) {
    // Multiplying by 5^digits cannot cancel a power of two in the denominator.
    // Thus x * 10^digits is integral or exactly halfway iff x * 2^digits is.
    double integral;
    const double fraction = std::modf(std::ldexp(magnitude, static_cast<int>(digits)), &integral);
    if (fraction == 0.) return x;
    round_up = fraction == .5;
    // Fixed formatting rounds to nearest. For an exact tie, keep the trailing
    // five so we can round away from zero ourselves.
    const int places = static_cast<int>(digits) + round_up;
    end = std::to_chars(first, std::end(text), magnitude, std::chars_format::fixed, places).ptr;
    char* point = end - places - 1;
    std::memmove(point, point + 1, digits);
    end = point + digits;
    if (round_up && to_even) round_up = (end[-1] - '0') % 2;
  } else {
    // Only the integer digits decide which multiple of ten is nearest.
    end = std::to_chars(first, std::end(text), std::trunc(magnitude), std::chars_format::fixed, 0).ptr;
    if (-digits > end - first) return std::copysign(0., x);
    end += digits;
    round_up = *end >= '5';
    // In the middle there is nothing behind the five, neither before the point nor after it.
    if (to_even && *end == '5' && std::trunc(magnitude) == magnitude && std::all_of(end + 1, end - digits, [](char c) { return c == '0'; }))
      round_up = (end[-1] - '0') % 2;
  }
  if (round_up) {
    char* digit = end - 1;
    while (*digit == '9') {
      *digit = '0';
      --digit;
    }
    ++*digit;
  }
  // An integer coefficient and exponent need no locale-specific decimal point.
  *end++ = 'e';
  end = std::to_chars(end, std::end(text), -digits).ptr;
  *end = '\0';
  if constexpr (std::is_same_v<Float, float>) return std::copysign(std::strtof(text, nullptr), x);
  else return std::copysign(std::strtod(text, nullptr), x);
}

double Apply(MathFunction function, double x) {
  switch (function) {
    case MathFunction::Sin: return std::sin(x);
    case MathFunction::Cos: return std::cos(x);
    case MathFunction::Tan: return std::tan(x);
    case MathFunction::Cot: return 1.0 / std::tan(x);
    case MathFunction::Asin: return std::asin(x);
    case MathFunction::Acos: return std::acos(x);
    case MathFunction::Atan: return std::atan(x);
    case MathFunction::Sinh: return std::sinh(x);
    case MathFunction::Cosh: return std::cosh(x);
    case MathFunction::Tanh: return std::tanh(x);
    case MathFunction::Asinh: return std::asinh(x);
    case MathFunction::Acosh: return std::acosh(x);
    case MathFunction::Atanh: return std::atanh(x);
    case MathFunction::Cbrt: return std::cbrt(x);
    case MathFunction::Degrees: return x * (180.0 / std::numbers::pi);
    case MathFunction::Radians: return x * (std::numbers::pi / 180.0);
  }
  return x;
}

}  // namespace

void LoadDoubles(const Vector& from, const Type& type, const LaneRows& rows, Doubles& to) {
  LaneBlock lanes;
  if (type.id() == TypeId::Decimal128) {
    // Both operands of the division are exact, so it rounds the exact quotient once.
    const auto scale = type.scale();
    bool exact = scale <= 22 && LoadDecimals(from, rows, lanes);
    if (exact) {
      uint64_t large = 0;
      ForAll(rows.count, [&](uint64_t i) { large |= static_cast<uint64_t>(lanes[i]) + (uint64_t{1} << 53); });
      exact = large < uint64_t{1} << 54;
    }
    if (!exact) return ForAll(rows.count, [&](uint64_t i) { to[i] = DecimalToFloat64(ReadLane(from, rows[i]), scale); });
    const auto power = static_cast<double>(DecimalPower(scale));
    return ForAll(rows.count, [&](uint64_t i) { to[i] = static_cast<double>(lanes[i]) / power; });
  }
  LoadLanes(from, rows, lanes);
  if (type == Type::Float64) ForAll(rows.count, [&](uint64_t i) { to[i] = std::bit_cast<double>(lanes[i]); });
  else if (type == Type::Float32) ForAll(rows.count, [&](uint64_t i) { to[i] = Float32Value(lanes[i]); });
  else if (type == Type::UInt64) ForAll(rows.count, [&](uint64_t i) { to[i] = static_cast<double>(static_cast<uint64_t>(lanes[i])); });
  else ForAll(rows.count, [&](uint64_t i) { to[i] = static_cast<double>(lanes[i]); });
}

namespace {
// The part of a number from 0 to below 2^52 before the point. A larger number has nothing behind it.
constexpr double kNoFraction = 0x1p52;
inline double NearestEven(double magnitude) { return magnitude + kNoFraction - kNoFraction; }
inline double Whole(double magnitude) {
  const double nearest = NearestEven(magnitude);
  return nearest - (nearest > magnitude ? 1. : 0.);
}

// What decides whether the whole part of a number moves away from zero.
template <Op op>
inline bool MovesAway(double x, double fraction) {
  if constexpr (op == Op::Floor) return (x < 0.) & (fraction > 0.);
  if constexpr (op == Op::Ceil) return (x > 0.) & (fraction > 0.);
  return op == Op::Round && fraction >= .5;
}
template <Op op>
void ToWhole(Doubles& values, uint64_t count) {
  ForAll(count, [&](uint64_t i) {
    const double x = values[i], magnitude = std::fabs(x), whole = Whole(magnitude);
    const double places = op == Op::RoundEven ? NearestEven(magnitude) : whole + (MovesAway<op>(x, magnitude - whole) ? 1. : 0.);
    const double moved = std::copysign(places, x);
    values[i] = magnitude < kNoFraction ? moved : x;  // Not for a NaN either.
  });
}

// ROUND, ROUND_EVEN and TRUNC to `digits` places, from 1 to 22, whose power of ten is exact. As in FloatMath, a product that
// is a tie, or too large, does not decide. A FLOAT has so few bits that up to 12 digits its product is exact. Its
// quotient is rounded twice, to a DOUBLE and to a FLOAT. A search of all FLOATs found none where that matters.
template <class Float, Op op>
void ToPlaces(Doubles& values, uint64_t count, int64_t digits) {
  constexpr bool narrow = std::is_same_v<Float, float>;
  const double factor = static_cast<double>(DecimalPower(static_cast<int>(digits)));
  Doubles from = values;
  uint64_t undecided = 0;
  std::array<uint64_t, kLaneBlock> unsure;
  ForAll(count, [&](uint64_t i) {
    const double x = from[i], magnitude = std::fabs(x);
    const bool stays = !(magnitude < kNoFraction) | (Whole(magnitude) == magnitude);
    const double scaled = magnitude * factor;
    const double whole = Whole(scaled), fraction = scaled - whole;
    const double places = op == Op::RoundEven ? NearestEven(scaled) : whole + (op == Op::Round && (narrow ? fraction >= .5 : fraction > .5) ? 1. : 0.);
    const double result = places / factor;
    bool sure = scaled < kNoFraction;
    if constexpr (op != Op::Trunc && !narrow) sure &= fraction != .5;
    values[i] = stays ? x : std::copysign(result, x);
    unsure[i] = !stays & !sure;
    undecided |= unsure[i];
  });
  if (undecided) ForAll(count, [&](uint64_t i) {
    if (unsure[i]) values[i] = FloatMath<Float>(op, static_cast<Float>(from[i]), digits, narrow ? 0. : factor);
  });
}

template <class Float>
void Round(const BoundExpr& expr, Doubles& values, uint64_t count) {
  const auto digits = TakesDigits(expr.op) ? expr.value : 0;
  constexpr int64_t most = std::is_same_v<Float, float> ? 12 : 22;
  switch (expr.op) {
    case Op::Abs: return ForAll(count, [&](uint64_t i) { values[i] = std::fabs(values[i]); });
    case Op::Floor: return ToWhole<Op::Floor>(values, count);
    case Op::Ceil: return ToWhole<Op::Ceil>(values, count);
    case Op::Round:
      if (!digits) return ToWhole<Op::Round>(values, count);
      if (digits > 0 && digits <= most) return ToPlaces<Float, Op::Round>(values, count, digits);
      break;
    case Op::RoundEven:
      if (!digits) return ToWhole<Op::RoundEven>(values, count);
      if (digits > 0 && digits <= most) return ToPlaces<Float, Op::RoundEven>(values, count, digits);
      break;
    default:
      if (!digits) return ToWhole<Op::Trunc>(values, count);
      if (digits > 0 && digits <= 22) return ToPlaces<Float, Op::Trunc>(values, count, digits);
  }
  ForAll(count, [&](uint64_t i) { values[i] = FloatMath<Float>(expr.op, static_cast<Float>(values[i]), digits, 0.); });
}

void Apply(const BoundExpr& expr, Doubles& values, const Doubles& others, uint64_t count) {
  const auto all = [&](const auto& fn) { ForAll(count, [&](uint64_t i) { values[i] = fn(values[i]); }); };
  switch (expr.op) {
    case Op::Sqrt: return all([](double x) { return std::sqrt(x); });
    case Op::Ln: return all([](double x) { return std::log(x); });
    case Op::Log10: return all([](double x) { return std::log10(x); });
    case Op::Log2: return all([](double x) { return std::log2(x); });
    case Op::Exp: return all([](double x) { return std::exp(x); });
    case Op::Power: return ForAll(count, [&](uint64_t i) { values[i] = std::pow(values[i], others[i]); });
    case Op::Atan2: return ForAll(count, [&](uint64_t i) { values[i] = std::atan2(values[i], others[i]); });
    default: return all([function = static_cast<MathFunction>(expr.value)](double x) { return Apply(function, x); });
  }
}

// ABS and rounding of decimals. Returns whether a result has too many digits for its type, which then is not
// smaller than `bound`. The results are magnitudes, beside the signs in `values`.
template <Op op>
bool Round(LaneBlock& values, uint64_t count, int drop, int64_t digits, uint64_t bound, std::array<uint64_t, kLaneBlock>& results) {
  const Reciprocal tenths(static_cast<uint64_t>(DecimalPower(std::max(drop, 1))));
  const auto back = digits < 0 ? static_cast<uint64_t>(DecimalPower(static_cast<int>(-digits))) : 1;
  uint64_t too_large = 0;
  ForAll(count, [&](uint64_t i) {
    const auto sign = static_cast<uint64_t>(values[i] >> 63);
    const auto magnitude = (static_cast<uint64_t>(values[i]) ^ sign) - sign;
    auto result = magnitude;
    if (drop > 0) {
      result = tenths.Quotient(magnitude);
      const auto rest = magnitude - result * tenths.divisor;
      if constexpr (op == Op::Round) result += rest >= tenths.divisor / 2;
      if constexpr (op == Op::RoundEven) result += rest + (result & 1) > tenths.divisor / 2;
      if constexpr (op == Op::Floor) result += (sign != 0) & (rest != 0);
      if constexpr (op == Op::Ceil) result += (sign == 0) & (rest != 0);
      result *= back;
    }
    results[i] = result;
    too_large |= result >= bound;
  });
  return too_large;
}
bool Round(Op op, LaneBlock& values, uint64_t count, int drop, int64_t digits, uint64_t bound, std::array<uint64_t, kLaneBlock>& results) {
  switch (op) {
    case Op::Floor: return Round<Op::Floor>(values, count, drop, digits, bound, results);
    case Op::Ceil: return Round<Op::Ceil>(values, count, drop, digits, bound, results);
    case Op::Round: return Round<Op::Round>(values, count, drop, digits, bound, results);
    case Op::RoundEven: return Round<Op::RoundEven>(values, count, drop, digits, bound, results);
    default: return Round<Op::Trunc>(values, count, op == Op::Abs ? 0 : drop, digits, bound, results);
  }
}
}  // namespace

bool LoadDecimals(const Vector& from, const LaneRows& rows, LaneBlock& to) {
  const auto load = [&]<class T>() { ForAll(rows.count, [&](uint64_t i) { to[i] = LoadLane<T>(from, rows[i]); }); return true; };
  switch (from.kind) {
    case Vector::DecimalScalar: std::fill_n(to.begin(), rows.count, static_cast<int64_t>(from.decimal)); return to[0] == from.decimal;
    case Vector::Decimal32: return load.template operator()<int32_t>();
    case Vector::Decimal64: return load.template operator()<int64_t>();
    default: break;
  }
  int64_t wide = 0;
  ForAll(rows.count, [&](uint64_t i) {
    std::array<int64_t, 2> lane;
    static_assert(std::endian::native == std::endian::little);
    std::memcpy(&lane, from.values + (from.offset + rows[i]) * sizeof(lane), sizeof(lane));
    to[i] = lane[0];
    wide |= lane[1] ^ (lane[0] >> 63);
  });
  return !wide;
}

bool EvaluateMath(const BoundExpr& expr, const Vector& from, const Vector& right, uint64_t count, Selection selection,
                  KernelScratch::Slot& out, Vector& result) {
  const bool rounds = expr.op == Op::Abs || expr.op == Op::Floor || expr.op == Op::Ceil || TakesDigits(expr.op);
  const bool applies = expr.op == Op::Sqrt || expr.op == Op::Ln || expr.op == Op::Log10 || expr.op == Op::Log2 ||
                       expr.op == Op::Exp || expr.op == Op::MathFunction || expr.op == Op::Power || expr.op == Op::Atan2;
  const auto& type = expr.left->type;
  const bool decimal = rounds && type.id() == TypeId::Decimal128;
  if (!applies && !decimal && !(rounds && type.is_floating())) return false;

  LaneStatus status(from, right, count, decimal, out, result);
  // Decimals of up to 18 digits stay in 64 bits. They use the storage of other decimals, so that a slot does not
  // keep memory for both.
  const bool wide = decimal && expr.type.precision() > 18;
  if (decimal) out.decimals.resize(wide ? count : (count + 1) / 2);
  else out.values.resize(count);
  auto* const to = decimal ? reinterpret_cast<std::byte*>(out.decimals.data()) : reinterpret_cast<std::byte*>(out.values.data());
  const auto store = [&](uint64_t row, auto lane) { std::memcpy(to + row * sizeof(lane), &lane, sizeof(lane)); };
  result.kind = !decimal ? Vector::Integers : wide ? Vector::Decimal128 : Vector::Decimal64;
  result.values = to;
  const int64_t digits = TakesDigits(expr.op) ? expr.value : 0;
  const int64_t drop = decimal && expr.op != Op::Abs ? type.scale() - digits : 0;
  const auto bound = !decimal || expr.type.precision() > 19 ? UINT64_MAX : static_cast<uint64_t>(DecimalPower(expr.type.precision()));

  LaneBlock lanes;
  Doubles doubles, others;
  std::array<uint64_t, kLaneBlock> magnitudes;
  const auto total = selection ? selection->size() : count;
  for (uint64_t at = 0; at < total; at += kLaneBlock) {
    const LaneRows rows{at, std::min(kLaneBlock, total - at), selection ? selection->data() + at : nullptr};
    status.Begin(rows);
    if (!decimal) {
      LoadDoubles(from, type, rows, doubles);
      if (expr.op == Op::Power || expr.op == Op::Atan2) LoadDoubles(right, expr.right->type, rows, others);
      if (applies) Apply(expr, doubles, others, rows.count);
      else if (type == Type::Float32) Round<float>(expr, doubles, rows.count);
      else Round<double>(expr, doubles, rows.count);
      if (expr.type == Type::Float32) ForAll(rows.count, [&](uint64_t i) { store(rows[i], int64_t{std::bit_cast<int32_t>(static_cast<float>(doubles[i]))}); });
      else ForAll(rows.count, [&](uint64_t i) { store(rows[i], doubles[i]); });
      continue;
    }
    if (drop > 18 || digits < -18 || !LoadDecimals(from, rows, lanes)) {
      ForAll(rows.count, [&](uint64_t i) {
        Int128 value = 0;
        if (status.Needs(rows[i]) && !DecimalMath(expr, ReadLane(from, rows[i]), value)) status.Fail(rows[i]);
        if (wide) store(rows[i], value);
        else store(rows[i], static_cast<int64_t>(value));
      });
      continue;
    }
    // A null has any value in storage. That it is too large says nothing.
    if (Round(expr.op, lanes, rows.count, static_cast<int>(drop), digits, bound, magnitudes))
      ForAll(rows.count, [&](uint64_t i) { if (magnitudes[i] >= bound && status.Needs(rows[i])) status.Fail(rows[i]); });
    const auto with_sign = [&](auto zero) {
      ForAll(rows.count, [&](uint64_t i) {
        const auto sign = expr.op == Op::Abs ? zero : static_cast<decltype(zero)>(lanes[i] >> 63);
        store(rows[i], (magnitudes[i] ^ sign) - sign);
      });
    };
    if (wide) with_sign(UInt128{0});
    else with_sign(uint64_t{0});
  }
  return true;
}
}  // namespace quixote::detail
