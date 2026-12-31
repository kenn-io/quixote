// SPDX-License-Identifier: MIT
#include "join_lookup.h"
#include "check.h"
#include <algorithm>
#include <array>

using namespace quixote::detail;

int main() {
  const std::array<uint32_t, 5> slots{3, UINT32_MAX, 0, 99, 7};
  for (const int64_t low : {INT64_MIN, INT64_MAX - 4, int64_t(-2)}) {
    const std::array<int64_t, 9> keys{low, low + 1, low + 2, low + 3, low + 4,
                                      INT64_MIN, INT64_MAX, low + 3, low};
    for (size_t n = 0; n <= keys.size(); ++n) {
      std::array<uint32_t, 10> out{};
      const bool any = LookupJoinSlots(slots, low, std::span(keys).first(n), out.data());
      for (size_t i = 0; i < n; ++i)
        CHECK(out[i] == (keys[i] >= low && keys[i] <= low + 4 ? slots[keys[i] - low] : UINT32_MAX));
      CHECK(out[n] == 0);
      CHECK(any == std::ranges::any_of(std::span(out).first(n), [](auto row) { return row != UINT32_MAX; }));
    }
    // Keys that lie outside, on both sides, in all four places that are looked up together, and beside others.
    for (unsigned inside = 0; inside < 16; ++inside) {
      std::array<int64_t, 4> four;
      std::array<uint32_t, 4> out{};
      for (unsigned i = 0; i < 4; ++i) {
        const auto beyond = static_cast<uint64_t>(low) + (i % 2 ? 5 + i : uint64_t{0} - 1 - i);
        four[i] = inside >> i & 1 ? low + i : static_cast<int64_t>(beyond);
      }
      CHECK(LookupJoinSlots(slots, low, four, out.data()) == ((inside & ~2u) != 0));  // There is a hole at the second one.
      for (unsigned i = 0; i < 4; ++i) CHECK(out[i] == (inside >> i & 1 ? slots[i] : UINT32_MAX));
    }
  }
}
