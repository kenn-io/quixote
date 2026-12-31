// SPDX-License-Identifier: MIT
#include "join_lookup.h"
#include <immintrin.h>

namespace quixote::detail {
bool LookupJoinSlotsAvx2(std::span<const uint32_t> slots, int64_t low,
                         std::span<const int64_t> keys, uint32_t* out) {
  auto found = _mm_set1_epi32(-1);
  const auto lower = _mm256_set1_epi64x(low);
  const auto upper = _mm256_set1_epi64x(low + static_cast<int64_t>(slots.size() - 1));
  while (keys.size() >= 4) {
    const auto k = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(keys.data()));
    const auto outside = _mm256_or_si256(_mm256_cmpgt_epi64(lower, k), _mm256_cmpgt_epi64(k, upper));
    // Often a few keys are looked up by many rows, most of them far away. Gathering would load four slots for nothing.
    if (_mm256_testc_si256(outside, _mm256_set1_epi64x(-1))) {
      _mm_storeu_si128(reinterpret_cast<__m128i*>(out), _mm_set1_epi32(-1));
      out += 4;
      keys = keys.subspan(4);
      continue;
    }
    const auto offset = _mm256_andnot_si256(outside, _mm256_sub_epi64(k, lower));
    const auto rows = _mm256_i64gather_epi32(reinterpret_cast<const int*>(slots.data()), offset, 4);
    const auto flags = _mm256_permutevar8x32_epi32(outside, _mm256_setr_epi32(0,2,4,6,0,0,0,0));
    const auto result = _mm_or_si128(rows, _mm256_castsi256_si128(flags));
    found = _mm_and_si128(found, result);
    _mm_storeu_si128(reinterpret_cast<__m128i*>(out), result);
    out += 4;
    keys = keys.subspan(4);
  }
  uint32_t all = _mm_test_all_ones(found) ? UINT32_MAX : 0;
  for (auto key : keys) {
    const auto offset = uint64_t(key) - uint64_t(low);
    *out = offset < slots.size() ? slots[offset] : UINT32_MAX;
    all &= *out++;
  }
  return all != UINT32_MAX;
}
}
