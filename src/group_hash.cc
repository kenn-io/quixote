// SPDX-License-Identifier: Apache-2.0
#include "group_hash.h"
#include "group_probe.h"
#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace quixote::detail {
#if defined(QUIXOTE_HAS_GROUP_HASH_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
size_t ProbeGroupSlotsAvx2(const uint32_t*, uint32_t, uint32_t*, size_t);
size_t HashGroupKeysAvx2(const int64_t*, size_t, uint32_t*);
#endif
void HashGroupKeys(const int64_t* values, size_t count, uint32_t* hashes) {
  size_t i = 0;
#if defined(QUIXOTE_HAS_GROUP_HASH_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2")) i = HashGroupKeysAvx2(values, count, hashes);
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  constexpr uint64_t prime = 11400714785074694791ULL;
  for (; i + 4 <= count; i += 4) {
    const auto a = vreinterpretq_u64_s64(vld1q_s64(values + i));
    const auto b = vreinterpretq_u64_s64(vld1q_s64(values + i+2));
    const auto lo = vcombine_u32(vmovn_u64(a), vmovn_u64(b));
    const auto hi = vcombine_u32(vshrn_n_u64(a, 32), vshrn_n_u64(b, 32));
    const auto cross = vmlaq_n_u32(vmulq_n_u32(lo, prime >> 32), hi, uint32_t(prime));
    const auto carry = vcombine_u32(vshrn_n_u64(vmull_n_u32(vget_low_u32(lo), uint32_t(prime)), 32),
                                    vshrn_n_u64(vmull_n_u32(vget_high_u32(lo), uint32_t(prime)), 32));
    const auto high = vaddq_u32(cross, carry);
    const auto mixed = vmulq_n_u32(veorq_u32(high, vshrq_n_u32(high, 15)), 0x85ebca6bU);
    vst1q_u32(hashes + i, veorq_u32(mixed, vshrq_n_u32(mixed, 16)));
  }
#endif
  for (; i < count; ++i) hashes[i] = HashNumericGroupKey(values[i], true);
}
void ProbeGroupSlots(const uint32_t* slots, uint32_t mask, uint32_t* hashes, size_t count) {
  size_t i = 0;
#if defined(QUIXOTE_HAS_GROUP_HASH_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (mask <= INT32_MAX && __builtin_cpu_supports("avx2"))
    i = ProbeGroupSlotsAvx2(slots, mask, hashes, count);
#elif defined(__aarch64__) && defined(__ARM_NEON) && !defined(QUIXOTE_MASKS_PORTABLE)
  const auto masks = vdupq_n_u32(mask);
  for (; i + 4 <= count; i += 4) {
    const auto indices = vandq_u32(vld1q_u32(hashes + i), masks);
    const uint32x4_t ids{slots[vgetq_lane_u32(indices, 0)], slots[vgetq_lane_u32(indices, 1)],
                         slots[vgetq_lane_u32(indices, 2)], slots[vgetq_lane_u32(indices, 3)]};
    vst1q_u32(hashes + i, ids);
  }
#endif
  for (; i < count; ++i) hashes[i] = slots[hashes[i] & mask];
}

}
