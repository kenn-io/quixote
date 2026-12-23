// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>

namespace quixote::detail {
// Whether the bytes are well-formed UTF-8: no truncated or overlong sequence,
// surrogate or value above U+10FFFF. More than size bytes may be readable.
// The end is then checked without a copy.
bool ValidUtf8(const uint8_t* data, size_t size, size_t readable = 0) noexcept;
bool ValidUtf8Scalar(const uint8_t* data, size_t size) noexcept;
bool ValidUtf8Avx2(const uint8_t* data, size_t size, size_t readable) noexcept;

// Whether each of these adjacent Parquet PLAIN strings is valid. A four-byte
// length precedes each one, at the given offset in the page, and end is where the
// last string ends. The page is readable up to limit.
//
// A length without a high bit in its bytes is four ASCII characters, so one check
// can run across it into the next string. A string that ends inside a character,
// or begins inside one, is an error by itself next to ASCII.
bool ValidPlainStrings(const uint8_t* page, const uint32_t* offsets, size_t count, size_t end, size_t limit) noexcept;
bool ValidPlainStringsAvx2(const uint8_t* page, const uint32_t* offsets, size_t count, size_t end, size_t limit) noexcept;

// Whether each of these adjacent strings is valid. String i spans ends[i] to
// ends[i + 1]. If all their bytes are valid together, a string is only invalid
// if it, or the one after it, begins inside a character. The values are readable
// up to limit.
template <class Offset>
bool ValidStrings(const uint8_t* values, const Offset* ends, size_t count, size_t limit) noexcept {
  if (!ValidUtf8(values + ends[0], static_cast<size_t>(ends[count] - ends[0]), limit - ends[0])) return false;
  bool split = false;
  for (size_t i = 0; i < count; ++i)
    split |= ends[i] != ends[i + 1] && (values[ends[i]] & 0xc0) == 0x80;
  return !split;
}
}
