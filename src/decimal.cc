// SPDX-License-Identifier: MIT
#include "decimal.h"
#include "cast_text.h"
#include "quixote/error.h"
#include <cmath>
#include <cstdlib>
#include <limits>

namespace quixote::detail {
bool AddDecimalScaled(Int128 left, int left_scale, Int128 right, int right_scale,
                      Type result, Int128& out) noexcept {
  if (left_scale < right_scale) { std::swap(left, right); std::swap(left_scale, right_scale); }
  const auto power = DecimalPower(left_scale - right_scale);
  Int128 whole, scaled;
  // Most operands can be aligned directly, avoiding a 128-bit division.
  if (!__builtin_mul_overflow(right, power, &scaled))
    return !__builtin_add_overflow(left, scaled, &out) && FitsDecimal(out, result);
  // Combine whole units before scaling so opposite operands can cancel. The
  // remainder is smaller than power, which divides the result's precision bound.
  // If scaling whole overflows int128, the remainder cannot bring the result
  // inside that (at most38-digit) bound.
  return !__builtin_add_overflow(right, left / power, &whole) &&
         !__builtin_mul_overflow(whole, power, &scaled) &&
         !__builtin_add_overflow(scaled, left % power, &out) && FitsDecimal(out, result);
}

DecimalLiteral ParseDecimal(std::string_view text) {
  bool negative = false, point = false, any = false, significant = false;
  if (!text.empty() && (text.front() == '-' || text.front() == '+')) {
    negative = text.front() == '-'; text.remove_prefix(1);
  }
  Int128 value = 0;
  int digits = 0, scale = 0;
  for (char c : text) {
    if (c == '.' && !point) { point = true; continue; }
    if (c < '0' || c > '9') throw EngineError(ErrorCode::Invalid, "invalid decimal literal");
    any = true;
    if (point && ++scale > 38) throw EngineError(ErrorCode::Invalid, "decimal literal scale exceeds38");
    significant |= c != '0';
    if (significant && ++digits > 38) throw EngineError(ErrorCode::Invalid, "decimal literal precision exceeds38");
    value = value * 10 + (c - '0');
  }
  if (!any) throw EngineError(ErrorCode::Invalid, "invalid decimal literal");
  return {negative ? -value : value, Type::Decimal128(std::max({digits, scale, 1}), scale)};
}

std::string DecimalString(Int128 value, int scale) {
  char text[48];
  return {text, FormatDecimal(value, scale, text)};
}

namespace {
// Reads coefficient * 10^-scale with strtof or strtod, which round once.
template <class Read>
auto ReadDigits(Int128 coefficient, int scale, Read read) {
  constexpr auto max_digits = kUInt128Digits10 + 1;
  std::array<char, 1 + max_digits + sizeof("e-255")> text;
  size_t first = text.size() - 1;
  text.back() = '\0';
  auto prepend_digits = [&](auto magnitude) {
    do {
      text.at(--first) = static_cast<char>('0' + magnitude % 10);
      magnitude /= 10;
    } while (magnitude);
  };
  prepend_digits(static_cast<unsigned>(scale));
  text.at(--first) = '-';
  text.at(--first) = 'e';
  auto magnitude = static_cast<UInt128>(coefficient);
  if (coefficient < 0) magnitude = UInt128{0} - magnitude;
  prepend_digits(magnitude);
  if (coefficient < 0) text.at(--first) = '-';
  return read(text.data() + first, nullptr);
}

// dividend / divisor as a DOUBLE. `sure` if no error of this calculation can have moved it to a
// neighbour of the nearest one. That leaves only quotients next to the middle of two DOUBLEs.
struct Rounded { double value; bool sure; };
Rounded Divide(DoublePair dividend, DoublePair divisor) noexcept {
  const double quotient = dividend.high / divisor.high;
  const double rest = std::fma(-quotient, divisor.high, dividend.high) + (dividend.low - quotient * divisor.low);
  const double more = rest / divisor.high, error = std::fabs(quotient) * 0x1p-98;
  return {quotient + more, quotient + (more - error) == quotient + (more + error)};
}

DoublePair Pair(Int128 decimal) noexcept {
  constexpr Int128 narrow = Int128{1} << 62;
  if (decimal > -narrow && decimal < narrow) {  // Converting 128 bits takes a function call.
    const auto value = static_cast<int64_t>(decimal);
    const auto high = static_cast<double>(value);
    return {high, static_cast<double>(value - static_cast<int64_t>(high))};
  }
  const auto high = static_cast<double>(decimal);
  return {high, static_cast<double>(decimal - static_cast<Int128>(high))};
}
}  // namespace

float DecimalToFloat32(Int128 coefficient, uint8_t scale) {
  // Keep every digit through strtof so a binary64 intermediate cannot round
  // away the deciding digit at a binary32 midpoint. No decimal point is needed.
  return ReadDigits(coefficient, scale, std::strtof);
}

double WideDecimalToFloat64(Int128 coefficient, int scale) noexcept {
  if (!scale) return static_cast<double>(coefficient);
  // Data from outside can have more than 38 digits.
  const auto limit = DecimalPower(38);
  if (coefficient > -limit && coefficient < limit) {
    const auto quotient = Divide(Pair(coefficient), decimal_power_pairs[scale]);
    if (quotient.sure) return quotient.value;
  }
  return ReadDigits(coefficient, scale, std::strtod);
}

double DecimalSum::Average(uint64_t count, int scale) const noexcept {
  const bool negative = (high >> 127) != 0;
  const UInt128 lower = negative ? -low : low, upper = negative ? ~high + (low == 0) : high;
  DoublePair sum;
  for (const auto word : {upper, lower}) {
    for (int shift = 96; shift >= 0; shift -= 32) {
      // sum * 2^32 + digits, with what the addition rounds off
      const double digits = static_cast<uint32_t>(word >> shift), before = sum.high * 0x1p32, after = before + digits;
      sum = {after, sum.low * 0x1p32 + (digits - (after - before))};
    }
  }
  const auto rows = Pair(count);
  const auto power = decimal_power_pairs[scale];
  const double units = rows.high * power.high;
  // If the average lies exactly between two DOUBLEs, this is exact too and takes the even one.
  const auto average = Divide(sum, {units, std::fma(rows.high, power.high, -units) + (rows.high * power.low + rows.low * power.high)});
  return negative ? -average.value : average.value;
}

bool DecimalSum::Get(Type type, Int128& value) const noexcept {
  const auto sign = low >> 127;
  if (high != (sign ? ~UInt128{0} : 0)) return false;
  value = std::bit_cast<Int128>(low);
  return FitsDecimal(value, type);
}
}  // namespace quixote::detail
