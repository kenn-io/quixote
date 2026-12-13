// SPDX-License-Identifier: MIT
#include "decimal.h"
#include "quixote/error.h"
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
  const bool negative = value < 0;
  auto magnitude = static_cast<UInt128>(value);
  if (negative) magnitude = ~magnitude + 1;
  std::string digits;
  do { digits.push_back(char('0' + magnitude % 10)); magnitude /= 10; } while (magnitude);
  while (digits.size() <= static_cast<std::size_t>(scale)) digits.push_back('0');
  std::reverse(digits.begin(), digits.end());
  if (scale) digits.insert(digits.size() - scale, 1, '.');
  if (negative) digits.insert(0, 1, '-');
  return digits;
}

float DecimalToFloat32(Int128 coefficient, uint8_t scale) {
  // Keep every digit through strtof so a binary64 intermediate cannot round
  // away the deciding digit at a binary32 midpoint. No decimal point is needed.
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
  prepend_digits(scale);
  text.at(--first) = '-';
  text.at(--first) = 'e';
  auto magnitude = static_cast<UInt128>(coefficient);
  if (coefficient < 0) magnitude = UInt128{0} - magnitude;
  prepend_digits(magnitude);
  if (coefficient < 0) text.at(--first) = '-';
  return std::strtof(text.data() + first, nullptr);
}

bool DecimalSum::Get(Type type, Int128& value) const noexcept {
  const auto sign = low >> 127;
  if (high != (sign ? ~UInt128{0} : 0)) return false;
  value = std::bit_cast<Int128>(low);
  return FitsDecimal(value, type);
}
}  // namespace quixote::detail
