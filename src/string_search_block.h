// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstring>
#include <string_view>

namespace quixote::detail {
// These are static because files with different instruction sets include them. A shared
// copy could come from the AVX2 file and run on a processor without it.
static inline char LowerAscii(char c) { return c >= 'A' && c <= 'Z' ? static_cast<char>(c + 32) : c; }

// With IgnoreCase, the needle is ASCII without upper-case letters.
template <bool IgnoreCase>
static inline bool LiteralAt(const char* text, std::string_view needle) {
  if constexpr (!IgnoreCase) return std::memcmp(text, needle.data(), needle.size()) == 0;
  for (size_t i = 0; i < needle.size(); ++i)
    if (LowerAscii(text[i]) != needle[i]) return false;
  return true;
}

template <bool IgnoreCase>
static inline size_t FindLiteralScalar(std::string_view text, std::string_view needle) {
  if (!IgnoreCase || needle.empty()) return text.find(needle);
  for (size_t i = 0; i + needle.size() <= text.size(); ++i)
    if (LowerAscii(text[i]) == needle.front() && LiteralAt<IgnoreCase>(text.data() + i, needle)) return i;
  return text.npos;
}

// The bit that differs between the cases of a letter, to set before comparing with it.
static inline char CaseBit(char lower) { return lower >= 'a' && lower <= 'z' ? 32 : 0; }

// Each mask bit selects a start whose first and last bytes match. Revisit
// the final partial block from the right so both loads stay inside the row.
template <size_t Width, bool IgnoreCase = false, class Mask>
inline size_t FindLiteralBlocks(std::string_view text, std::string_view needle, Mask mask) {
  if (needle.empty() || needle.size() > text.size()) return text.find(needle);
  const size_t starts = text.size() - needle.size() + 1;
  if (starts < Width) return FindLiteralScalar<IgnoreCase>(text, needle);
  const size_t last = starts - Width;
  for (size_t i = 0;; i = std::min(i + Width, last)) {
    auto candidates = mask(text.data() + i, text.data() + i + (needle.size() - 1));
    while (candidates) {
      const auto pos = i + std::countr_zero(candidates);
      if (needle.size() <= 2 || LiteralAt<IgnoreCase>(text.data() + pos, needle)) return pos;
      candidates &= candidates - 1;
    }
    if (i == last) return text.npos;
  }
}
}  // namespace quixote::detail
