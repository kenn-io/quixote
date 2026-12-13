// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <immintrin.h>

namespace quixote::detail {
namespace {
constexpr auto compact = [] {
  std::array<std::array<uint32_t, 8>, 16> result{};
  for (unsigned mask = 0; mask < 16; ++mask) {
    unsigned out = 0;
    for (unsigned lane = 0; lane < 4; ++lane) {
      if (mask & (1U << lane)) {
        result[mask][out++] = lane * 2;
        result[mask][out++] = lane * 2 + 1;
      }
    }
  }
  return result;
}();
template <bool Less>
uint64_t SelectMasks(const std::byte* data, uint64_t rows, int64_t value, uint64_t* masks) {
  uint64_t selected = 0;
  const auto scalar = _mm256_set1_epi64x(value);
  for (uint64_t base = 0; base < rows; base += 64) {
    const auto count = std::min(uint64_t{64}, rows - base);
    uint64_t lane = 0, mask = 0;
    for (; lane + 4 <= count; lane += 4) {
      const auto v = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(data + (base + lane) * 8));
      const auto keep = Less ? _mm256_cmpgt_epi64(scalar, v) : _mm256_cmpeq_epi64(scalar, v);
      mask |= uint64_t(_mm256_movemask_pd(_mm256_castsi256_pd(keep))) << lane;
    }
    for (; lane < count; ++lane) {
      int64_t v;
      std::memcpy(&v, data + (base + lane) * 8, 8);
      mask |= uint64_t(Less ? v < value : v == value) << lane;
    }
    masks[base / 64] = mask;
    selected += std::popcount(mask);
  }
  return selected;
}
}
uint64_t SelectInt64MasksAvx2(const std::byte* data, uint64_t rows, int64_t value,
                              bool less, uint64_t* masks) noexcept {
  return less ? SelectMasks<true>(data, rows, value, masks) : SelectMasks<false>(data, rows, value, masks);
}
void AddMaskedInt64Avx2(const std::byte* left, const std::byte* right, uint64_t rows,
                        const uint64_t* masks, uint64_t selected, std::byte* __restrict output) noexcept {
  uint64_t out = 0;
  const auto add = [&](uint64_t row) {
    return _mm256_add_epi64(
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(left + row * 8)),
        _mm256_loadu_si256(reinterpret_cast<const __m256i*>(right + row * 8)));
  };
  for (uint64_t base = 0; base < rows; base += 64) {
    const auto mask = masks[base / 64];
    if (!mask) continue;
    if (mask == UINT64_MAX) {
      auto end = base + 64;
      while (rows - end >= 64 && masks[end / 64] == UINT64_MAX) end += 64;
      const auto dense = end - base;
      for (uint64_t lane = 0; lane < dense; lane += 4)
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + (out + lane) * 8), add(base + lane));
      out += dense;
      base = end - 64;
      continue;
    }
    const auto count = std::min(uint64_t{64}, rows - base);
    uint64_t lane = 0;
    // Sparse words are cheaper to walk by set bit. For denser words an
    // empty nibble can store four disposable lanes without advancing out.
    if (std::popcount(mask) > 8) {
      // At most one output per input, even if all remaining lanes match.
      const auto limit = std::min(count, selected - out);
      for (; lane + 4 <= limit; lane += 4) {
        const auto nibble = (mask >> lane) & 15;
        const auto order = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(compact[nibble].data()));
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + out * 8),
                            _mm256_permutevar8x32_epi32(add(base + lane), order));
        out += std::popcount(nibble);
      }
    }
    auto tail = lane < 64 ? mask >> lane : 0;
    while (tail) {
      const auto index = base + lane + std::countr_zero(tail);
      uint64_t a, b;
      std::memcpy(&a, left + index * 8, 8);
      std::memcpy(&b, right + index * 8, 8);
      const auto value = a + b;
      std::memcpy(output + out++ * 8, &value, 8);
      tail &= tail - 1;
    }
  }
}
}  // namespace quixote::detail
