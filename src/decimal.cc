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

// Three pieces of the digits, each exact in a double, and their sum with what it rounds off.
DoublePair Split(Int128 value) noexcept {
  constexpr uint64_t mask = (uint64_t{1} << 48) - 1;
  const auto piece = [&](int shift) { return static_cast<double>(static_cast<int64_t>(static_cast<uint64_t>(value >> shift) & mask)); };
  const double top = static_cast<double>(static_cast<int64_t>(value >> 96)) * 0x1p96, middle = piece(48) * 0x1p48, bottom = piece(0);
  const double upper = top + middle, high = upper + bottom;
  return {high, (middle - (upper - top)) + (bottom - (high - upper))};
}

// What is left of the dividend after quotient * divisor.
double Rest(DoublePair dividend, DoublePair divisor, double quotient) noexcept {
  return std::fma(-quotient, divisor.high, dividend.high) + (dividend.low - quotient * divisor.low);
}
}  // namespace

float DecimalToFloat32(Int128 coefficient, uint8_t scale) {
  // Keep every digit through strtof so a binary64 intermediate cannot round
  // away the deciding digit at a binary32 midpoint. No decimal point is needed.
  return ReadDigits(coefficient, scale, std::strtof);
}

double WideDecimalToFloat64(Int128 coefficient, int scale) noexcept {
  if (!scale) return static_cast<double>(coefficient);
  const auto digits = Split(coefficient);
  // The quotient and a correction are good for about 30 digits.
  const auto& power = decimal_power_pairs[scale];
  const double inverse = decimal_power_inverses[scale], quotient = digits.high * inverse;
  const double more = Rest(digits, power, quotient) * inverse, error = std::fabs(quotient) * 0x1p-98;
  const double least = quotient + (more - error), most = quotient + (more + error);
  if (least == most) return least;
  // At or next to the middle of two values. At the middle, the number is a multiple of 2^-scale.
  const auto fives = DecimalPower(scale) >> scale;
  if (coefficient % fives == 0) return std::ldexp(static_cast<double>(coefficient / fives), -scale);
  return ReadDigits(coefficient, scale, std::strtod);
}

namespace {
// The magnitude of a number times 10^scale, from its bits. False if it is greater than `limit`.
bool ScaleExactly(double magnitude, int scale, bool round, UInt128 limit, UInt128& digits) noexcept {
  const auto bits = std::bit_cast<uint64_t>(magnitude), exponent = bits >> 52;
  const uint64_t mantissa = exponent ? (bits & ((uint64_t{1} << 52) - 1)) | uint64_t{1} << 52 : bits;
  // The number is mantissa * 5^scale / 2^drop. That product has up to 142 bits, and `high` holds those above the
  // lowest 64.
  const int drop = 1075 - static_cast<int>(std::max<uint64_t>(exponent, 1)) - scale;
  const auto fives = static_cast<UInt128>(DecimalPower(scale) >> scale);
  const UInt128 least = static_cast<UInt128>(mantissa) * static_cast<uint64_t>(fives);
  const UInt128 high = static_cast<UInt128>(mantissa) * static_cast<uint64_t>(fives >> 64) + (least >> 64);
  const auto low = static_cast<uint64_t>(least);
  bool half = false;  // the highest bit that is dropped
  if (drop > 142) {
    digits = 0;
  } else if (drop > 64) {
    digits = high >> (drop - 64);
    half = (high >> (drop - 65)) & 1;
  } else if (drop > 0) {
    if (high >> (63 + drop)) return false;
    digits = (high << (64 - drop)) | (drop < 64 ? low >> drop : 0);
    half = (low >> (drop - 1)) & 1;
  } else {
    if (high >> 63) return false;
    digits = (high << 64) | low;
    if (-drop > 126 || digits > limit >> -drop) return false;
    digits <<= -drop;
  }
  digits += round && half;
  return digits <= limit;
}
}  // namespace

bool FloatToDecimal(double number, Type to, bool round, Int128& result) noexcept {
  if (!std::isfinite(number)) return false;
  const double magnitude = std::fabs(number);
  // The DOUBLE 1e38 is a little less than 10^38. It still does not fit DECIMAL(38, 0) in SQL, as in DuckDB.
  if (round && magnitude >= decimal_power_pairs[to.precision() - to.scale()].high) return false;
  const auto limit = static_cast<UInt128>(DecimalPower(to.precision())) - 1;
  UInt128 digits = 0;
  bool exact = !round || to.scale() > 22;  // A DOUBLE does not hold a greater power of ten.
  if (!exact) {
    // The product is rounded once. That cannot move it past a half, but onto one. A number that is written with up to 15
    // digits then counts as a half: 0.015 is a little less, and becomes 0.02 as in DuckDB.
    const double power = decimal_power_pairs[to.scale()].high, product = magnitude * power;
    exact = product >= 0x1p52;  // There are no halves between such numbers.
    if (!exact) {
      const double twice = product * 2;
      const auto halves = static_cast<uint64_t>(twice);
      const bool half = (halves & 1) && static_cast<double>(halves) == twice;
      exact = half && !(product < 1e14 && product / power == magnitude);
      digits = (halves + 1) >> 1;
    }
  }
  if (exact ? !ScaleExactly(magnitude, to.scale(), round, limit, digits) : digits > limit) return false;
  result = number < 0 ? -static_cast<Int128>(digits) : static_cast<Int128>(digits);
  return true;
}

double DecimalSum::Average(uint64_t count, int scale) const noexcept {
  const auto narrow = std::bit_cast<Int128>(low);
  DoublePair sum;
  if (high == (narrow < 0 ? ~UInt128{0} : 0)) {
    sum = Split(narrow);
  } else {
    sum.high = static_cast<double>(static_cast<int64_t>(std::bit_cast<Int128>(high) >> 96));
    const auto append = [&](UInt128 word, int shift) {
      // sum * 2^32 + digits, with what the addition rounds off
      const double digits = static_cast<uint32_t>(word >> shift), before = sum.high * 0x1p32, after = before + digits;
      sum = {after, sum.low * 0x1p32 + (digits - (after - before))};
    };
    for (int shift = 64; shift >= 0; shift -= 32) append(high, shift);
    for (int shift = 96; shift >= 0; shift -= 32) append(low, shift);
  }
  const auto rows = Split(count);
  const auto& power = decimal_power_pairs[scale];
  const double units = rows.high * power.high, quotient = sum.high / units;
  if (sum.low == 0 && units <= 0x1p53) return quotient;  // Both are exact.
  const DoublePair divisor{units, std::fma(rows.high, power.high, -units) + (rows.high * power.low + rows.low * power.high)};
  // An average that lies exactly between two values comes out exactly here, and takes the even one.
  return quotient + Rest(sum, divisor, quotient) / units;
}

int64_t DecimalSum::WholeAverage(uint64_t count) const noexcept {
  const auto sum = std::bit_cast<Int128>(low);  // Fewer than 2^64 numbers of 64 bits.
  const auto rows = static_cast<Int128>(count);
  const auto whole = sum / rows, rest = sum % rows, twice = 2 * (rest < 0 ? -rest : rest);
  const bool away = twice > rows || (twice == rows && whole % 2 != 0);
  return static_cast<int64_t>(whole + (away ? (sum < 0 ? -1 : 1) : 0));
}

bool DecimalSum::Get(Type type, Int128& value) const noexcept {
  const auto sign = low >> 127;
  if (high != (sign ? ~UInt128{0} : 0)) return false;
  value = std::bit_cast<Int128>(low);
  if (const auto bits = type.integer_bits()) {
    const auto half = Int128{1} << (bits - 1);
    return type.is_unsigned_integer() ? value >= 0 && value < 2 * half : value >= -half && value < half;
  }
  return FitsDecimal(value, type);
}
}  // namespace quixote::detail
