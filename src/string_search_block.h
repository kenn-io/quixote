// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstring>
#include <string_view>

namespace quixote::detail {
// Each mask bit selects a start whose first and last bytes match. Revisit
// the final partial block from the right so both loads stay inside the row.
template <size_t Width, class Mask>
inline size_t FindLiteralBlocks(std::string_view text, std::string_view needle, Mask mask) {
  if (needle.empty() || needle.size() > text.size()) return text.find(needle);
  const size_t starts = text.size() - needle.size() + 1;
  if (starts < Width) return text.find(needle);
  const size_t last = starts - Width;
  for (size_t i = 0;; i = std::min(i + Width, last)) {
    auto candidates = mask(text.data() + i, text.data() + i + (needle.size() - 1));
    while (candidates) {
      const auto pos = i + std::countr_zero(candidates);
      if (needle.size() <= 2 || std::memcmp(text.data() + pos, needle.data(), needle.size()) == 0)
        return pos;
      candidates &= candidates - 1;
    }
    if (i == last) return text.npos;
  }
}
}  // namespace quixote::detail
