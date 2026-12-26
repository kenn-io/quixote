// SPDX-License-Identifier: MIT
#pragma once
// Decimal digits of whole numbers, eight at a time in one 64-bit word. A function stores whole words, so it can write
// up to kDigitSlack bytes after its text.
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>

namespace quixote::detail {
inline constexpr size_t kDigitSlack = 7;
inline constexpr uint64_t kEightDigits = 100'000'000;
static_assert(std::endian::native == std::endian::little);

// The digits of a number below 10^8 as eight bytes from 0 to 9, the first one in the lowest byte. Each step splits all
// parts of the word in two: into four digits each, then two, then one.
constexpr uint64_t DigitBytes(uint64_t value) {
  value = value / 10'000 | value % 10'000 << 32;
  auto high = (value * 10'486 >> 20) & 0x0000'007f'0000'007f;
  value = high | (value - high * 100) << 16;
  high = (value * 103 >> 10) & 0x000f'000f'000f'000f;
  return high | (value - high * 10) << 8;
}
static_assert(DigitBytes(12'345'678) == 0x0807'0605'0403'0201 && DigitBytes(99'999'999) == 0x0909'0909'0909'0909);
inline constexpr uint64_t kZeroDigits = 0x3030'3030'3030'3030;
inline void PutWord(char* at, uint64_t word) { std::memcpy(at, &word, sizeof(word)); }

// The last `count` digits, from 1 to 8, of a number below 10^8.
inline void PutFewDigits(char* at, uint64_t value, int count) { PutWord(at, (DigitBytes(value) | kZeroDigits) >> (64 - 8 * count)); }

// A number with exactly `count` digits, from 1 to 24, and with zeros in front.
inline void PutDigits(char* at, uint64_t value, int count) {
  if (count > 16) {
    PutFewDigits(at, value / (kEightDigits * kEightDigits), count - 16);
    PutFewDigits(at + count - 16, value / kEightDigits % kEightDigits, 8);
  } else if (count > 8) {
    PutFewDigits(at, value / kEightDigits, count - 8);
  }
  if (count > 8) PutFewDigits(at + count - 8, value % kEightDigits, 8);
  else PutFewDigits(at, value, count);
}

// A number without zeros in front. Returns the end of its text.
inline char* PutNumber(char* at, uint64_t value) {
  const auto first = [&](uint64_t part) {
    const auto digits = DigitBytes(part);
    const auto zeros = std::countr_zero(digits | uint64_t{1} << 56) / 8;  // The last digit stays, also a zero.
    PutWord(at, (digits | kZeroDigits) >> (8 * zeros));
    at += 8 - zeros;
  };
  if (value < kEightDigits) {
    first(value);
    return at;
  }
  if (value < kEightDigits * kEightDigits) {
    first(value / kEightDigits);
  } else {
    first(value / (kEightDigits * kEightDigits));
    PutFewDigits(at, value / kEightDigits % kEightDigits, 8);
    at += 8;
  }
  PutFewDigits(at, value % kEightDigits, 8);
  return at + 8;
}
}  // namespace quixote::detail
