// SPDX-License-Identifier: MIT
#include "masked_reduce.h"
#include "kernels.h"
#include "overflow_lanes.h"
#include <cstring>
#include <immintrin.h>

namespace quixote::detail {
namespace {
uint64_t Horizontal(__m256i value) noexcept {
  const auto halves = _mm_add_epi64(_mm256_castsi256_si128(value), _mm256_extracti128_si256(value, 1));
  return static_cast<uint64_t>(_mm_cvtsi128_si64(_mm_add_epi64(halves, _mm_srli_si128(halves, 8))));
}

template <bool Less>
SelectedSum Reduce(const std::byte* predicate, const std::byte* left,
    const std::byte* right, uint64_t rows, int64_t value) noexcept {
  // As in SumInt64Avx2 below. A row that is not selected adds only the bias.
  const auto bias = _mm256_set1_epi64x(INT64_MIN), low_half = _mm256_set1_epi64x(UINT32_MAX);
  auto low0 = _mm256_setzero_si256(), low1 = _mm256_setzero_si256();
  auto high0 = _mm256_setzero_si256(), high1 = _mm256_setzero_si256();
  auto count0 = _mm256_setzero_si256(), count1 = _mm256_setzero_si256();
  const auto scalar = _mm256_set1_epi64x(value);
  uint64_t row = 0;
  for (; rows - row >= 8; row += 8) {
    const auto p0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(predicate + row * 8));
    const auto p1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(predicate + (row + 4) * 8));
    const auto a0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(left + row * 8));
    const auto a1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(left + (row + 4) * 8));
    const auto b0 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(right + row * 8));
    const auto b1 = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(right + (row + 4) * 8));
    const auto mask0 = Less ? _mm256_cmpgt_epi64(scalar, p0) : _mm256_cmpeq_epi64(p0, scalar);
    const auto mask1 = Less ? _mm256_cmpgt_epi64(scalar, p1) : _mm256_cmpeq_epi64(p1, scalar);
    const auto v0 = _mm256_and_si256(mask0, _mm256_add_epi64(a0, b0));
    const auto v1 = _mm256_and_si256(mask1, _mm256_add_epi64(a1, b1));
    low0 = _mm256_add_epi64(low0, _mm256_and_si256(v0, low_half));
    low1 = _mm256_add_epi64(low1, _mm256_and_si256(v1, low_half));
    high0 = _mm256_add_epi64(high0, _mm256_srli_epi64(_mm256_xor_si256(v0, bias), 32));
    high1 = _mm256_add_epi64(high1, _mm256_srli_epi64(_mm256_xor_si256(v1, bias), 32));
    count0 = _mm256_sub_epi64(count0, mask0);
    count1 = _mm256_sub_epi64(count1, mask1);
  }
  SelectedSum result{(Int128(Horizontal(_mm256_add_epi64(high0, high1))) << 32) + Horizontal(_mm256_add_epi64(low0, low1)) -
                         (Int128(row) << 63),
                     Horizontal(_mm256_add_epi64(count0, count1))};
  for (; row < rows; ++row) {
    int64_t p;
    std::memcpy(&p, predicate + row * 8, 8);
    if (Less ? p < value : p == value) {
      uint64_t a, b;
      std::memcpy(&a, left + row * 8, 8);
      std::memcpy(&b, right + row * 8, 8);
      result.sum += std::bit_cast<int64_t>(a + b);
      ++result.count;
    }
  }
  return result;
}
}

// Dispatch leaves each incomplete vector to the portable loop.
int64_t SumInt16Avx2(const std::byte* data, uint32_t rows) noexcept {
  auto total = _mm256_setzero_si256();
  const auto ones = _mm256_set1_epi16(1);
  for (size_t i = 0; i < rows; i += 16) {
    const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i * 2));
    const auto pairs = _mm256_madd_epi16(v, ones);
    const auto lo = _mm256_cvtepi32_epi64(_mm256_castsi256_si128(pairs));
    const auto hi = _mm256_cvtepi32_epi64(_mm256_extracti128_si256(pairs, 1));
    total = _mm256_add_epi64(total, _mm256_add_epi64(lo, hi));
  }
  return std::bit_cast<int64_t>(Horizontal(total));
}

Int128 SumInt64Avx2(const std::byte* data, uint32_t rows, bool unsigned_values) noexcept {
  // Bias signed lanes into [0, 2^64). Each 32-bit half sums exactly into
  // 64 bits across the batch. Recombine and remove the bias in 128 bits.
  const auto bias = _mm256_set1_epi64x(unsigned_values ? 0 : INT64_MIN);
  const auto mask = _mm256_set1_epi64x(UINT32_MAX);
  auto lo = _mm256_setzero_si256(), hi = _mm256_setzero_si256();
  for (size_t i = 0; i < rows; i += 4) {
    const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i * 8));
    lo = _mm256_add_epi64(lo, _mm256_and_si256(v, mask));
    hi = _mm256_add_epi64(hi, _mm256_srli_epi64(_mm256_xor_si256(v, bias), 32));
  }
  const Int128 sum = (Int128(Horizontal(hi)) << 32) + Horizontal(lo);
  return unsigned_values ? sum : sum - (Int128(rows) << 63);
}

std::pair<int32_t, int32_t> MinMaxInt32Avx2(const std::byte* data, uint32_t rows) noexcept {
  auto low = _mm256_set1_epi32(INT32_MAX), high = _mm256_set1_epi32(INT32_MIN);
  for (size_t i = 0; i < rows; i += 8) {
    const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i * 4));
    low = _mm256_min_epi32(low, v);
    high = _mm256_max_epi32(high, v);
  }
  int32_t mins[8], maxes[8];
  std::memcpy(mins, &low, sizeof(low));
  std::memcpy(maxes, &high, sizeof(high));
  return {*std::min_element(mins, mins + 8), *std::max_element(maxes, maxes + 8)};
}

SelectedSum FilterSumInt64Avx2(const std::byte* predicate, const std::byte* left,
    const std::byte* right, uint64_t rows, int64_t value, bool less) noexcept {
  return less ? Reduce<true>(predicate, left, right, rows, value)
              : Reduce<false>(predicate, left, right, rows, value);
}

bool AnyOverflowAvx2(bool subtract, bool is_unsigned, const std::byte* left, const std::byte* right, size_t rows) noexcept {
  return AnyLeaves<Lanes32>(subtract, is_unsigned, left, right, rows);
}
std::pair<uint64_t, uint64_t> MagnitudesAvx2(bool is_unsigned, const std::byte* left, const std::byte* right, size_t rows) noexcept {
  return is_unsigned ? AllBits<Lanes32, true>(left, right, rows) : AllBits<Lanes32, false>(left, right, rows);
}
}
