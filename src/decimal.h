// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <string>
#include <string_view>
#include "quixote/batch.h"

namespace quixote::detail {
using Int128 = __int128_t;
using UInt128 = __uint128_t;
// MSVC's standard library does not specialize std::numeric_limits for these types;
// its primary template compiles and reports zero for every limit.
inline constexpr UInt128 kUInt128Max = ~UInt128{0};
inline constexpr Int128 kInt128Max = static_cast<Int128>(kUInt128Max >> 1);
inline constexpr Int128 kInt128Min = -kInt128Max - 1;
inline constexpr int kUInt128Digits10 = 38;
inline constexpr auto decimal_powers = [] {
  std::array<Int128, 39> powers{};
  powers[0] = 1;
  for (int i = 1; i <= 38; ++i) powers[i] = powers[i - 1] * 10;
  return powers;
}();
inline Int128 DecimalPower(int exponent) noexcept { return decimal_powers[exponent]; }
inline bool FitsDecimal(Int128 value, Type type) noexcept {
  const auto bound = DecimalPower(type.precision());
  return value > -bound && value < bound;
}
struct DecimalLiteral { Int128 value; Type type; };
DecimalLiteral ParseDecimal(std::string_view);
std::string DecimalString(Int128, int scale);
float DecimalToFloat32(Int128 coefficient, uint8_t scale);

// A number as the sum of two DOUBLEs, the first of them the nearest to it.
struct DoublePair { double high = 0, low = 0; };
inline constexpr auto decimal_power_pairs = [] {
  std::array<DoublePair, 39> pairs{};
  for (int i = 0; i <= 38; ++i) {
    const auto high = static_cast<double>(decimal_powers[i]);
    pairs[i] = {high, static_cast<double>(decimal_powers[i] - static_cast<Int128>(high))};
  }
  return pairs;
}();
inline constexpr auto decimal_power_inverses = [] {
  std::array<double, 39> inverses{};
  for (int i = 0; i <= 38; ++i) inverses[i] = 1 / decimal_power_pairs[i].high;
  return inverses;
}();
double WideDecimalToFloat64(Int128 coefficient, int scale) noexcept;
// The DOUBLE that is nearest to a decimal. Dividing the rounded digits by the power of ten would
// round twice, and miss it for a quarter of the numbers with more than 15 digits.
inline double DecimalToFloat64(Int128 coefficient, int scale) noexcept {
  constexpr int64_t exact = int64_t{1} << 53;
  // A DOUBLE holds these digits and this power of ten, so only the division rounds.
  if (coefficient >= -exact && coefficient <= exact && scale <= 22)
    return static_cast<double>(static_cast<int64_t>(coefficient)) / decimal_power_pairs[scale].high;
  return WideDecimalToFloat64(coefficient, scale);
}

// The one conversion of a FLOAT or DOUBLE to a decimal; false if there is no result. `round` gives the nearest decimal,
// and a half goes away from zero. Without it the exact value is cut off.
bool FloatToDecimal(double number, Type to, bool round, Int128& result) noexcept;

inline int CompareDecimal(Int128 left, int left_scale, Int128 right, int right_scale) noexcept {
  if (left_scale < right_scale) return -CompareDecimal(right, right_scale, left, left_scale);
  if (left_scale != right_scale) {
    const auto divisor = DecimalPower(left_scale - right_scale);
    const auto quotient = left / divisor;
    if (quotient != right) return quotient < right ? -1 : 1;
    const auto remainder = left % divisor;
    return (remainder > 0) - (remainder < 0);
  }
  return (left > right) - (left < right);
}
bool AddDecimalScaled(Int128 left, int left_scale, Int128 right, int right_scale,
                      Type result, Int128& out) noexcept;
inline bool AddDecimal(Int128 left, int left_scale, Int128 right, int right_scale,
                       Type result, Int128& out) noexcept {
  if (left_scale == right_scale)
    return !__builtin_add_overflow(left, right, &out) && FitsDecimal(out, result);
  return AddDecimalScaled(left, left_scale, right, right_scale, result, out);
}
inline bool SubtractDecimal(Int128 left, int left_scale, Int128 right, int right_scale,
                            Type result, Int128& out) noexcept {
  if (left_scale == right_scale)
    return !__builtin_sub_overflow(left, right, &out) && FitsDecimal(out, result);
  Int128 negated;
  return !__builtin_sub_overflow(Int128{0}, right, &negated) &&
         AddDecimalScaled(left, left_scale, negated, right_scale, result, out);
}
inline bool MultiplyDecimal(Int128 left, Int128 right, Type result, Int128& out) noexcept {
  return !__builtin_mul_overflow(left, right, &out) && FitsDecimal(out, result);
}

// Independent wide state keeps existing integer group payloads unchanged.
// A uint64 count of signed128 inputs needs at most192 bits, including partials.
struct DecimalSum {
  UInt128 low = 0, high = 0;
  void AddWords(UInt128 lo, UInt128 hi) noexcept {
    const auto next = low + lo;
    high += hi + (next < low);
    low = next;
  }
  void Add(Int128 value) noexcept { AddWords(static_cast<UInt128>(value), value < 0 ? ~UInt128{0} : 0); }
  void Merge(const DecimalSum& other) noexcept { AddWords(other.low, other.high); }
  void Subtract(const DecimalSum& other) noexcept {
    AddWords(~other.low, ~other.high);
    AddWords(1, 0);
  }
  // The sum as a decimal or an integer of that type. False if it does not fit.
  bool Get(Type, Int128&) const noexcept;
  // The nearest DOUBLE to the average of `count` decimals with this sum.
  double Average(uint64_t count, int scale) const noexcept;
  // The nearest integer to the average of `count` integers of 64 bits, and the even one of two that are as near.
  int64_t WholeAverage(uint64_t count) const noexcept;
};
}  // namespace quixote::detail
