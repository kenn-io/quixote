// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <span>

namespace quixote::detail {
// One row ID per key in [low, low + slots.size()). Holes contain UINT32_MAX. Returns whether any key has a row.
bool LookupJoinSlots(std::span<const uint32_t> slots, int64_t low,
                     std::span<const int64_t> keys, uint32_t* out);

#if defined(QUIXOTE_HAS_JOIN_AVX2)
bool LookupJoinSlotsAvx2(std::span<const uint32_t> slots, int64_t low,
                         std::span<const int64_t> keys, uint32_t* out);
#endif
}
