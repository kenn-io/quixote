// SPDX-License-Identifier: MIT
#include "join_lookup.h"
#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace quixote::detail {
bool LookupJoinSlots(std::span<const uint32_t> slots, int64_t low,
                     std::span<const int64_t> keys, uint32_t* out) {
  uint32_t all = UINT32_MAX;
#if defined(QUIXOTE_HAS_JOIN_AVX2)
  if (__builtin_cpu_supports("avx2")) return LookupJoinSlotsAvx2(slots, low, keys, out);
#elif defined(__aarch64__) && defined(__ARM_NEON)
  auto found = vdup_n_u32(UINT32_MAX);
  const auto bound = vdupq_n_u64(slots.size());
  while (keys.size() >= 2) {
    auto offsets = vreinterpretq_u64_s64(vsubq_s64(vld1q_s64(keys.data()), vdupq_n_s64(low)));
    const auto in_range = vcltq_u64(offsets, bound);
    offsets = vandq_u64(offsets, in_range);
    const uint32x2_t rows{slots[offsets[0]], slots[offsets[1]]};
    const auto result = vorr_u32(rows, vmvn_u32(vmovn_u64(in_range)));
    found = vand_u32(found, result);
    vst1_u32(out, result);
    out += 2;
    keys = keys.subspan(2);
  }
  all = vget_lane_u32(found, 0) & vget_lane_u32(found, 1);
#endif
  for (auto key : keys) {
    const auto offset = uint64_t(key) - uint64_t(low);
    *out = offset < slots.size() ? slots[offset] : UINT32_MAX;
    all &= *out++;
  }
  return all != UINT32_MAX;
}
}
