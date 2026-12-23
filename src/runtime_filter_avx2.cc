// SPDX-License-Identifier: MIT
#include "runtime_filter.h"
#include <immintrin.h>

namespace quixote::detail {
namespace {
template <bool Bitmap, bool FullRange = false>
uint64_t Mask(const RuntimeFilter& f, const std::byte* p, unsigned width, unsigned count) {
  const auto low = _mm256_set1_epi64x(f.low), high = _mm256_set1_epi64x(f.high);
  const auto extent = _mm256_set1_epi64x(f.index_mask() * 64 + 63);
  // Bias unsigned deltas into signed order for the AVX2 bounds check.
  const auto sign = _mm256_set1_epi64x(INT64_MIN);
  const auto origin = Bitmap && !FullRange ? _mm256_xor_si256(low, sign) : low;
  const auto last = _mm256_xor_si256(_mm256_sub_epi64(high, low), sign);
  const auto ones = _mm256_set1_epi64x(-1);
  unsigned i = 0;
  uint64_t result = 0;
  for (; i + 4 <= count; i += 4, p += 4 * width) {
    const auto key = width == 8 ? _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p)) :
        _mm256_cvtepi32_epi64(_mm_loadu_si128(reinterpret_cast<const __m128i*>(p)));
    __m256i match;
    const auto x = _mm256_sub_epi64(key, origin);
    if constexpr (Bitmap) {
      const auto outside = FullRange ? _mm256_setzero_si256() : _mm256_cmpgt_epi64(x, last);
      const auto index = _mm256_srli_epi64(_mm256_andnot_si256(outside, _mm256_and_si256(x, extent)), 6);
      const auto words = _mm256_i64gather_epi64(reinterpret_cast<const long long*>(f.words().data()), index, 8);
      auto bit_key = x;
      if constexpr (FullRange) {
        const auto segment = _mm256_srl_epi64(x, _mm_cvtsi64_si128(f.fold_shift()));
        bit_key = _mm256_xor_si256(x, _mm256_mul_epu32(segment, _mm256_set1_epi64x(RuntimeFilter::kFoldStride)));
      }
      const auto shift = _mm256_andnot_si256(bit_key, _mm256_set1_epi64x(63));
      match = _mm256_andnot_si256(outside, _mm256_sllv_epi64(words, shift));
    } else {
      match = _mm256_andnot_si256(_mm256_or_si256(_mm256_cmpgt_epi64(low, key),
                                                  _mm256_cmpgt_epi64(key, high)), ones);
      if (!f.words().empty()) {
        auto hash = _mm256_mul_epu32(_mm256_xor_si256(x, _mm256_srli_epi64(x, 32)),
                                    _mm256_set1_epi64x(0x9e3779b1));
        hash = _mm256_xor_si256(hash, _mm256_srli_epi64(hash, 31));
        const auto idx = _mm256_and_si256(_mm256_srli_epi64(hash, 12), _mm256_set1_epi64x(f.index_mask()));
        const auto words = _mm256_i64gather_epi64(reinterpret_cast<const long long*>(f.words().data()), idx, 8);
        auto bit = [](__m256i v) {
          return _mm256_sllv_epi64(_mm256_set1_epi64x(1), _mm256_and_si256(v, _mm256_set1_epi64x(63)));
        };
        const auto bits = _mm256_or_si256(bit(hash), bit(_mm256_srli_epi64(hash, 6)));
        match = _mm256_and_si256(match, _mm256_cmpeq_epi64(_mm256_and_si256(words, bits), bits));
      }
    }
    result |= uint64_t(_mm256_movemask_pd(_mm256_castsi256_pd(match))) << i;
  }
  return i == count ? result : result | (RuntimeMaskScalar(f, p, width, count - i) << i);
}
}  // namespace

uint64_t RuntimeMaskAvx2(const RuntimeFilter& f, const std::byte* p, unsigned width, unsigned count) {
  if (f.fold_shift()) return Mask<true, true>(f, p, width, count);
  return f.bitmap() ? Mask<true>(f, p, width, count) : Mask<false>(f, p, width, count);
}
}  // namespace quixote::detail
