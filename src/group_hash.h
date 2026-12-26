// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstddef>
#include <cstdint>

namespace quixote::detail {
// Null keys are staged as zero, whose hash is also zero.
void HashGroupKeys(const int64_t* values, size_t count, uint32_t* hashes);

// The upper half of a product, mixed once more. Tables look for the place of a key by the first or by the last bits, and
// both have to depend on all bits of the key. In the product alone the lower bits know nothing of the upper bits of the
// key, and even its first bits are nearly the same for many multiples of some numbers. Both steps can be undone, so
// two keys share a hash only if the upper halves of their products are the same.
// The versions in group_hash.cc and group_hash_avx2.cc have to give the same values.
inline uint32_t HashNumericGroupKey(int64_t value, bool valid) {
  if (!valid) return 0;
  auto high = static_cast<uint32_t>((static_cast<uint64_t>(value) * 11400714785074694791ULL) >> 32);
  high = (high ^ high >> 15) * 0x85ebca6bU;
  return high ^ high >> 16;
}
}
