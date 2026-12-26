// SPDX-License-Identifier: Apache-2.0
#include <cstddef>
#include <cstdint>
#include <immintrin.h>

namespace quixote::detail {
size_t HashGroupKeysAvx2(const int64_t* values, size_t count, uint32_t* hashes) {
  constexpr uint64_t prime = 11400714785074694791ULL;
  const auto low = _mm256_set1_epi32(static_cast<int>(prime));
  const auto high = _mm256_set1_epi32(static_cast<int>(prime >> 32));
  size_t i = 0;
  for (; i + 4 <= count; i += 4) {
    const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(values + i));
    const auto carry = _mm256_srli_epi64(_mm256_mul_epu32(v, low), 32);
    const auto cross = _mm256_add_epi32(_mm256_mullo_epi32(v, high),
                                        _mm256_mullo_epi32(_mm256_srli_epi64(v, 32), low));
    const auto result = _mm256_castsi256_si128(_mm256_permutevar8x32_epi32(
        _mm256_add_epi32(cross, carry), _mm256_setr_epi32(0, 2, 4, 6, 0, 0, 0, 0)));
    const auto mixed = _mm_mullo_epi32(_mm_xor_si128(result, _mm_srli_epi32(result, 15)),
                                       _mm_set1_epi32(static_cast<int>(0x85ebca6bU)));
    _mm_storeu_si128(reinterpret_cast<__m128i*>(hashes + i), _mm_xor_si128(mixed, _mm_srli_epi32(mixed, 16)));
  }
  return i;
}
size_t ProbeGroupSlotsAvx2(const uint32_t* slots, uint32_t mask, uint32_t* hashes, size_t count) {
  const auto masks = _mm256_set1_epi32(static_cast<int>(mask));
  size_t i = 0;
  for (; i + 8 <= count; i += 8) {
    const auto hash = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(hashes + i));
    const auto indices = _mm256_and_si256(hash, masks);
    const auto ids = _mm256_i32gather_epi32(reinterpret_cast<const int*>(slots), indices, 4);
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(hashes + i), ids);
  }
  return i;
}

}
