// SPDX-License-Identifier: MIT
#include "cast_text.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstring>
#include <optional>

#include "decimal.h"
#include "digits.h"
#include "kernels_ext.h"

namespace quixote::detail {
namespace {

struct ScaledNumber {
  bool negative = false;
  bool whole = true;  // written without a point or an exponent
  UInt128 magnitude = 0;
};

constexpr auto kPowersOfTen = [] {
  std::array<uint64_t, 19> powers{1};
  for (size_t i = 1; i < powers.size(); ++i) powers[i] = powers[i - 1] * 10;
  return powers;
}();

bool IsSpace(char c) { return c == ' ' || (c >= '\t' && c <= '\r'); }
bool IsDigit(char c) { return c >= '0' && c <= '9'; }

// Reads text * 10^scale without going through binary floating point. Nothing if it is
// not a number or has more than 38 digits.
std::optional<ScaledNumber> ParseScaled(std::string_view text, int scale, bool round) {
  const char *at = text.data(), *end = at + text.size();
  while (at < end && IsSpace(*at)) ++at;
  while (at < end && IsSpace(end[-1])) --end;
  if (at == end) return std::nullopt;

  ScaledNumber number;
  if (*at == '-' || *at == '+') number.negative = *at++ == '-';
  // Nearly all numbers have at most 18 digits after scaling. These are added up in `value` on the way. For others it can
  // overflow, and is not used.
  const char* const whole = at;
  uint64_t value = 0;
  for (uint64_t word; end - at >= 8; at += 8) {
    std::memcpy(&word, at, sizeof(word));
    if (((word & 0xf0f0f0f0f0f0f0f0) | ((word + 0x0606060606060606) & 0xf0f0f0f0f0f0f0f0) >> 4) != 0x3333333333333333) break;
    // Eight digits at once: pairs, then fours, then all.
    word = (word & 0x0f0f0f0f0f0f0f0f) * 2561 >> 8;
    word = (word & 0x00ff00ff00ff00ff) * 6553601 >> 16;
    value = value * 100'000'000 + ((word & 0x0000ffff0000ffff) * 42949672960001 >> 32);
  }
  for (; at < end && IsDigit(*at); ++at) value = value * 10 + static_cast<unsigned>(*at - '0');
  const size_t whole_size = at - whole;
  const char* fraction = at;
  size_t fraction_size = 0;
  int missing = scale;
  bool up = false;
  if (at < end && *at == '.') {
    number.whole = false;
    fraction = ++at;
    for (; missing && at < end && IsDigit(*at); ++at, --missing) value = value * 10 + static_cast<unsigned>(*at - '0');
    up = round && at < end && *at >= '5' && *at <= '9';
    while (at < end && IsDigit(*at)) ++at;
    fraction_size = at - fraction;
  }
  if (!whole_size && !fraction_size) return std::nullopt;
  if (at == end && whole_size + scale <= 18) {
    number.magnitude = value * kPowersOfTen[missing] + up;
    return number;
  }

  int64_t exponent = 0;
  if (at < end && (*at == 'e' || *at == 'E')) {
    number.whole = false;
    ++at;
    const bool negative = at < end && *at == '-';
    if (negative || (at < end && *at == '+')) ++at;
    if (at == end) return std::nullopt;
    for (; at < end && IsDigit(*at); ++at) {
      exponent = exponent * 10 + (*at - '0');
      if (exponent > (negative ? 32768 : 32767)) return std::nullopt;
    }
    if (negative) exponent = -exponent;
  }
  if (at != end) return std::nullopt;

  const size_t total = whole_size + fraction_size;
  const auto digit = [&](size_t i) { return i < whole_size ? whole[i] : fraction[i - whole_size]; };
  size_t leading = 0;
  while (leading < total && digit(leading) == '0') ++leading;
  if (leading == total) return number;
  // How many digits, from the first that is not zero, stay left of the scaled point.
  const int64_t kept = static_cast<int64_t>(whole_size) - static_cast<int64_t>(leading) + exponent + scale;
  if (kept > 38) return std::nullopt;
  if (kept < 0) return number;
  size_t next = leading;
  for (int64_t i = 0; i < kept; ++i, ++next)
    number.magnitude = number.magnitude * 10 + static_cast<unsigned>(next < total ? digit(next) - '0' : 0);
  if (round && next < total && digit(next) >= '5') ++number.magnitude;
  return number;
}

template <typename Float>
size_t FormatShortest(Float value, char* out) {
  const auto copy = [&](std::string_view text) {
    std::memcpy(out, text.data(), text.size());
    return text.size();
  };
  if (std::isnan(value)) return copy("nan");
  if (std::isinf(value)) return copy(value < 0 ? "-inf" : "inf");
  // The shortest digits in the form d.ddde-dd.
  char scientific[32];
  const auto end = std::to_chars(scientific, std::end(scientific), value, std::chars_format::scientific).ptr;
  const std::string_view text(scientific, static_cast<size_t>(end - scientific));
  const auto e = text.find('e');
  int exponent = 0;
  std::from_chars(text.data() + e + (text[e + 1] == '+' ? 2 : 1), end, exponent);
  if (exponent < -4 || exponent >= 16) return copy(text);

  char* at = out;
  std::string_view mantissa = text.substr(0, e);
  if (mantissa.front() == '-') {
    *at++ = '-';
    mantissa.remove_prefix(1);
  }
  char digits[24];
  int count = 0;
  for (const char c : mantissa) if (c != '.') digits[count++] = c;
  if (exponent < 0) {
    *at++ = '0';
    *at++ = '.';
    for (int i = -1; i > exponent; --i) *at++ = '0';
    for (int i = 0; i < count; ++i) *at++ = digits[i];
    return static_cast<size_t>(at - out);
  }
  for (int i = 0; i <= exponent; ++i) *at++ = i < count ? digits[i] : '0';
  *at++ = '.';
  if (count <= exponent + 1) *at++ = '0';
  for (int i = exponent + 1; i < count; ++i) *at++ = digits[i];
  return static_cast<size_t>(at - out);
}

}  // namespace

bool ParseSqlInteger(std::string_view text, const Type& target, Int128& out) {
  const auto number = ParseScaled(text, 0, true);
  if (!number) return false;
  if (number->negative && target.is_unsigned_integer() && (!number->whole || number->magnitude != 0)) return false;
  out = number->negative ? -static_cast<Int128>(number->magnitude) : static_cast<Int128>(number->magnitude);
  return FitsInteger(out, target);
}

bool ParseSqlDecimal(std::string_view text, const Type& target, bool round, Int128& out) {
  const auto number = ParseScaled(text, target.scale(), round);
  if (!number) return false;
  out = number->negative ? -static_cast<Int128>(number->magnitude) : static_cast<Int128>(number->magnitude);
  return FitsDecimal(out, target);
}

bool ParseSqlBoolean(std::string_view text, bool& out) {
  char lower[5];
  if (text.empty() || text.size() > sizeof(lower)) return false;
  for (size_t i = 0; i < text.size(); ++i) lower[i] = text[i] >= 'A' && text[i] <= 'Z' ? char(text[i] + 32) : text[i];
  const std::string_view word(lower, text.size());
  out = word == "true" || word == "t" || word == "yes" || word == "y" || word == "1";
  return out || word == "false" || word == "f" || word == "no" || word == "n" || word == "0";
}

size_t FormatDecimal(Int128 value, int scale, char* out) {
  constexpr auto kHalf = kEightDigits * kEightDigits;
  auto magnitude = static_cast<UInt128>(value);
  if (value < 0) magnitude = ~magnitude + 1;
  // All digits, with zeros in front.
  constexpr int kDigits = 40;
  char digits[kDigits];
  PutDigits(digits + 24, static_cast<uint64_t>(magnitude % kHalf), 16);
  magnitude /= kHalf;
  PutDigits(digits + 8, static_cast<uint64_t>(magnitude % kHalf), 16);
  PutDigits(digits, static_cast<uint64_t>(magnitude / kHalf), 8);
  // At least one digit stands before the point.
  int first = 0;
  while (first < kDigits - scale - 1 && digits[first] == '0') ++first;
  char* at = out;
  if (value < 0) *at++ = '-';
  at = std::copy(digits + first, digits + kDigits - scale, at);
  if (scale) *at++ = '.';
  return static_cast<size_t>(std::copy(digits + kDigits - scale, digits + kDigits, at) - out);
}

size_t FormatFloat(double value, char* out) { return FormatShortest(value, out); }
size_t FormatFloat(float value, char* out) { return FormatShortest(value, out); }

namespace {
int HexDigit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  return c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1;
}
}  // namespace

std::optional<size_t> ParsedBlobSize(std::string_view text) {
  size_t size = text.size();
  for (size_t i = 0; i < text.size(); ++i) {
    if (static_cast<unsigned char>(text[i]) >= 0x80) return std::nullopt;
    if (text[i] != '\\') continue;
    if (text.size() - i < 4 || text[i + 1] != 'x' || HexDigit(text[i + 2]) < 0 || HexDigit(text[i + 3]) < 0) return std::nullopt;
    size -= 3;
    i += 3;
  }
  return size;
}

void ParseBlob(std::string_view text, char* out) {
  for (size_t i = 0; i < text.size(); ++i) {
    if (text[i] != '\\') {
      *out++ = text[i];
      continue;
    }
    *out++ = static_cast<char>(HexDigit(text[i + 2]) << 4 | HexDigit(text[i + 3]));
    i += 3;
  }
}

namespace {
bool StandsForItself(char c) { return c >= 32 && c < 127 && c != '\\' && c != '\'' && c != '"'; }
}  // namespace

size_t FormattedBlobSize(std::string_view bytes) {
  size_t size = 0;
  for (const char c : bytes) size += StandsForItself(c) ? 1 : 4;
  return size;
}

void FormatBlob(std::string_view bytes, char* out) {
  constexpr char digits[] = "0123456789ABCDEF";
  for (const char c : bytes) {
    if (StandsForItself(c)) {
      *out++ = c;
      continue;
    }
    const auto byte = static_cast<unsigned char>(c);
    *out++ = '\\';
    *out++ = 'x';
    *out++ = digits[byte >> 4];
    *out++ = digits[byte & 15];
  }
}

}  // namespace quixote::detail
