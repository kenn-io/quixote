// SPDX-License-Identifier: MIT
#include "rle_avx2.h"
#include "rle_unpack.h"
#include <bit>
#include <cstring>
#include <immintrin.h>
#include <utility>

namespace quixote::detail::parquet_scan {
template<unsigned Width>
static void UnpackIndices(const uint8_t* data, uint32_t* output, size_t groups) {
  // Eight indices occupy Width bytes. Load a power-of-two window at
  // each end for the two independent four-index shuffles. They can overlap
  // and neither needs padding, even for a single group.
  constexpr unsigned bytes = std::bit_floor(Width);
  using Lanes = PackedIndexLanes<Width, Width - bytes>;
  auto load = [](const uint8_t* p) {
    __m128i value{};
    std::memcpy(&value, p, bytes);
    return value;
  };
  const auto shuffle = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(Lanes::bytes.data()));
  const auto shifts = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(Lanes::shifts.data()));
  const auto mask = _mm256_set1_epi32((1 << Width) - 1);
  for (size_t i = 0; i < groups; ++i) {
    const auto* block = data + i * Width;
    const auto low = load(block);
    __m256i indices;
    if constexpr (Width == 8) indices = _mm256_cvtepu8_epi32(low);
    else if constexpr (Width == 16) indices = _mm256_cvtepu16_epi32(low);
    else {
      const auto input = _mm256_set_m128i(load(block + (Width - bytes)), low);
      const auto words = _mm256_shuffle_epi8(input, shuffle);
      indices = _mm256_and_si256(_mm256_srlv_epi32(words, shifts), mask);
    }
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + i * 8), indices);
  }
}
void UnpackIndicesAvx2(const uint8_t* input, uint32_t* output, size_t groups, unsigned width) {
  static constexpr auto unpackers = []<size_t... I>(std::index_sequence<I...>) {
    return std::array{&UnpackIndices<I + 1>...};
  }(std::make_index_sequence<kMaxAvx2IndexWidth>{});
  unpackers[width - 1](input, output, groups);
}

bool DictionaryIdsValidAvx2(std::span<const uint32_t> ids, uint32_t size) noexcept {
  auto maximum = _mm256_setzero_si256();
  while (ids.size() >= 8) {
    maximum = _mm256_max_epu32(maximum, _mm256_loadu_si256(reinterpret_cast<const __m256i*>(ids.data())));
    ids = ids.subspan(8);
  }
  const auto bound = _mm256_set1_epi32(size);
  auto invalid = _mm256_cmpeq_epi32(_mm256_max_epu32(maximum, bound), maximum);
  if (_mm256_movemask_epi8(invalid)) return false;
  for (auto id : ids) if (id >= size) return false;
  return true;
}

void GatherAvx2(const std::byte* dictionary, const uint32_t* indices, std::byte* output,
                size_t count, unsigned width) {
  size_t i = 0;
  // Dictionary lengths are positive signed 32-bit Parquet page counts.
  if (width == 4) {
    for (; i + 8 <= count; i += 8) {
      const auto index = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(indices + i));
      const auto values = _mm256_i32gather_epi32(reinterpret_cast<const int*>(dictionary), index, 4);
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + 4 * i), values);
    }
  } else {
    for (; i + 4 <= count; i += 4) {
      const auto index = _mm_loadu_si128(reinterpret_cast<const __m128i*>(indices + i));
      const auto values = _mm256_i32gather_epi64(reinterpret_cast<const long long*>(dictionary), index, 8);
      _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + 8 * i), values);
    }
  }
  for (; i < count; ++i)
    std::memcpy(output + i * width, dictionary + size_t(indices[i]) * width, width);
}
}
