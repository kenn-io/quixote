// SPDX-License-Identifier: MIT
#include "selection_avx2.h"
#include <array>
#include <cstring>
#include <immintrin.h>

namespace quixote::detail {
namespace {
constexpr auto compact_indices = [] {
  std::array<std::array<uint32_t, 4>, 16> indices{};
  for (unsigned mask = 0; mask < 16; ++mask) {
    unsigned selected = 0;
    for (unsigned lane = 0; lane < 4; ++lane) {
      if (mask & (1U << lane)) indices[mask][selected++] = lane;
    }
  }
  return indices;
}();

template <bool Less, bool Nullable>
uint64_t Compact(const std::byte* data, uint64_t count, int64_t value,
                 std::byte* output, const uint8_t* validity, uint64_t offset) {
  uint64_t row = 0, selected = 0;
  auto scalar_lane = [&] {
    int64_t lane;
    std::memcpy(&lane, data + row * 8, 8);
    const uint32_t index = row;
    std::memcpy(output + 4 * selected, &index, 4);
    bool keep = Less ? lane < value : lane == value;
    if constexpr (Nullable) keep &= (validity[(offset + row) / 8] >> ((offset + row) % 8)) & 1;
    selected += keep;
  };
  if constexpr (Nullable)
    for (; row < count && (offset + row) % 4; ++row) scalar_lane();
  const auto scalar = _mm256_set1_epi64x(value);
  if constexpr (!Less) {
    // An absent key needs no validity reads, index lookups or stores.
    // Resume ordinary compaction at the first possible match so mixed
    // batches keep the branch-free loop.
    auto equal = [&](uint64_t i) {
      return _mm256_cmpeq_epi64(scalar,
          _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + i * 8)));
    };
    for (; row + 16 <= count; row += 16) {
      const auto a = _mm256_or_si256(equal(row), equal(row + 4));
      const auto b = _mm256_or_si256(equal(row + 8), equal(row + 12));
      if (_mm256_movemask_pd(_mm256_castsi256_pd(_mm256_or_si256(a, b)))) break;
    }
  }
  for (; row + 4 <= count; row += 4) {
    const auto values = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + row * 8));
    const auto flags = Less ? _mm256_cmpgt_epi64(scalar, values)
                            : _mm256_cmpeq_epi64(values, scalar);
    auto mask = _mm256_movemask_pd(_mm256_castsi256_pd(flags));
    if constexpr (Nullable) mask &= validity[(offset + row) / 8] >> ((offset + row) % 8);
    const auto offsets = _mm_loadu_si128(
        reinterpret_cast<const __m128i*>(compact_indices[mask].data()));
    const auto indices = _mm_add_epi32(offsets, _mm_set1_epi32(static_cast<int>(row)));
    // selected <= row, so the full store stays within the count-sized output.
    _mm_storeu_si128(reinterpret_cast<__m128i*>(output + 4 * selected), indices);
    selected += _mm_popcnt_u32(mask);
  }
  for (; row < count; ++row) scalar_lane();
  return selected;
}
}

uint64_t SelectInt64Avx2(const std::byte* data, uint64_t count, int64_t value,
                       bool less, std::byte* output, const uint8_t* validity, uint64_t offset) {
  if (validity)
    return less ? Compact<true, true>(data, count, value, output, validity, offset)
                : Compact<false, true>(data, count, value, output, validity, offset);
  return less ? Compact<true, false>(data, count, value, output, nullptr, 0)
              : Compact<false, false>(data, count, value, output, nullptr, 0);
}
}
