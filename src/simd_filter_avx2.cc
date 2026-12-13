// SPDX-License-Identifier: MIT
#include "simd_filter.h"
#include <immintrin.h>

namespace quixote::detail {
uint64_t RangeMaskAvx2(const RangeColumn& col, const std::byte* data, unsigned count) noexcept {
  uint64_t mask = 0;
  if (col.width == 4) {
    const auto lo = _mm256_set1_epi32(col.lower), hi = _mm256_set1_epi32(col.upper);
    auto outside = [&](unsigned i) -> uint64_t {
      const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i * 4));
      const auto out = _mm256_or_si256(_mm256_cmpgt_epi32(lo, v), _mm256_cmpgt_epi32(v, hi));
      return _mm256_movemask_ps(_mm256_castsi256_ps(out));
    };
    if (count == 64) {
      // Use constant shifts and invert once for a complete mask word.
      auto half = [&](unsigned i) {
        return outside(i) | outside(i + 8) << 8 | outside(i + 16) << 16 | outside(i + 24) << 24;
      };
      return ~(half(0) | half(32) << 32);
    }
    for (unsigned i = 0; i + 8 <= count; i += 8) mask |= (255 ^ outside(i)) << i;
  } else {
    const auto lo = _mm256_set1_epi64x(col.lower), hi = _mm256_set1_epi64x(col.upper);
    for (unsigned i = 0; i + 4 <= count; i += 4) {
      const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i * 8));
      const auto outside = _mm256_or_si256(_mm256_cmpgt_epi64(lo, v), _mm256_cmpgt_epi64(v, hi));
      mask |= uint64_t(15 ^ _mm256_movemask_pd(_mm256_castsi256_pd(outside))) << i;
    }
  }
  return mask;
}

uint64_t PairMaskAvx2(const std::byte* a, const std::byte* b, unsigned width, unsigned n, bool less) noexcept {
  uint64_t mask = 0;
  unsigned lanes = 32 / width;
  for (unsigned i = 0; i + lanes <= n; i += lanes) {
    auto x = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(a + width*i));
    auto y = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(b + width*i));
    if (width == 4) {
      auto bits = less ? _mm256_cmpgt_epi32(y,x) : _mm256_cmpeq_epi32(x,y);
      mask |= uint64_t(_mm256_movemask_ps(_mm256_castsi256_ps(bits))) << i;
    } else {
      auto bits = less ? _mm256_cmpgt_epi64(y,x) : _mm256_cmpeq_epi64(x,y);
      mask |= uint64_t(_mm256_movemask_pd(_mm256_castsi256_pd(bits))) << i;
    }
  }
  return mask;
}

uint64_t DictionaryMaskAvx2(const std::byte* ids, unsigned n, std::span<const uint32_t> members) noexcept {
  uint64_t mask = 0;
  for (unsigned i = 0; i + 8 <= n; i += 8) {
    auto index = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(ids + 4*i));
    auto words = _mm256_set1_epi32(members.front());
    auto shift = index;
    if (members.size() > 1) {
      auto valid = _mm256_cmpgt_epi32(index, _mm256_set1_epi32(-1));
      words = _mm256_mask_i32gather_epi32(_mm256_setzero_si256(),
          reinterpret_cast<const int*>(members.data()), _mm256_srli_epi32(index, 5), valid, 4);
      shift = _mm256_and_si256(index, _mm256_set1_epi32(31));
    }
    auto flags = _mm256_srlv_epi32(words, shift);
    mask |= uint64_t(_mm256_movemask_ps(_mm256_castsi256_ps(_mm256_slli_epi32(flags, 31)))) << i;
  }
  return mask;
}

bool NarrowProductsAvx2(const std::byte* a, unsigned aw, const std::byte* b, unsigned bw,
                        bool subtract, int32_t constant, int64_t* products) noexcept {
  auto load = [](const std::byte* data, unsigned width) {
    if (width == 4)
      return _mm256_cvtepi32_epi64(_mm_loadu_si128(reinterpret_cast<const __m128i*>(data)));
    return _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data));
  };
  const auto left = load(a, aw);
  auto right = load(b, bw);
  const auto fits = [](__m256i v) {
    auto extended = _mm256_blend_epi32(v, _mm256_slli_epi64(_mm256_srai_epi32(v, 31), 32), 0xaa);
    return _mm256_movemask_pd(_mm256_castsi256_pd(_mm256_cmpeq_epi64(v, extended))) == 15;
  };
  if ((aw == 8 && !fits(left)) || (bw == 8 && !fits(right))) return false;
  if (subtract) {
    right = _mm256_sub_epi64(_mm256_set1_epi64x(constant), right);
    if (!fits(right)) return false;
  }
  _mm256_storeu_si256(reinterpret_cast<__m256i*>(products), _mm256_mul_epi32(left, right));
  return true;
}
}
