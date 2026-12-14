// SPDX-License-Identifier: MIT
#pragma once

#include <cstring>
#include <span>
#if defined(__x86_64__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#include "decimal.h"
#include "kernels_output.h"

namespace quixote::detail::vortex {
// Vortex exports 16-byte decimals. For precision <= 18 the low word is
// the signed coefficient, also for negative values. Arrow may be unaligned.
#if defined(__x86_64__)
[[gnu::target("avx2")]] inline size_t NarrowAvx2(const std::byte* src, std::byte* dst, size_t rows) {
  size_t i = 0;
  for (; i + 4 <= rows; i += 4) {
    const auto a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i * 16));
    const auto b = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i * 16 + 32));
    const auto low = _mm256_permute4x64_epi64(_mm256_unpacklo_epi64(a, b), 0xd8);
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i * 8), low);
  }
  return i;
}
#endif

inline void NarrowValues(const std::byte* src, std::byte* dst, size_t rows) {
  size_t i = 0;
#if defined(__x86_64__)
  if (__builtin_cpu_supports("avx2")) i = NarrowAvx2(src, dst, rows);
#elif defined(__aarch64__)
  for (; i + 2 <= rows; i += 2) {
    uint64x2_t a, b;
    std::memcpy(&a, src + i * 16, 16);
    std::memcpy(&b, src + i * 16 + 16, 16);
    const auto low = vuzp1q_u64(a, b);
    std::memcpy(dst + i * 8, &low, 16);
  }
#endif
  for (; i < rows; ++i) std::memcpy(dst + i * 8, src + i * 16, 8);
}

inline Column NarrowDecimal(const std::shared_ptr<QueryBudget>& budget, const Field& field, const Column& column,
                            size_t rows, std::span<const uint32_t> selection = {}) {
  if (!rows) return {};
  const auto* src = column.values.data() + column.offset * 16;
  const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  // The schema can allow nulls even when this batch has none. An all-ones
  // bitmap disables dense decimal arithmetic in the consuming operators.
  OutputColumn out(budget, {"", field.type, valid != nullptr, {}}, rows, 8);
  bool has_nulls = false;
  if (!valid && selection.empty()) {
    NarrowValues(src, out.data, rows);
  } else if (!valid) {
    for (size_t i = 0; i < rows; ++i)
      std::memcpy(out.data + i * 8, src + size_t(selection[i]) * 16, 8);
  } else {
    for (size_t i = 0; i < rows; ++i) {
      const auto row = selection.empty() ? i : selection[i];
      const bool present = bits::GetBit(valid, column.offset + row);
      has_nulls |= !present;
      bits::SetBitTo(out.valid, i, present);
      if (present) std::memcpy(out.data + i * 8, src + row * 16, 8);
      else std::memset(out.data + i * 8, 0, 8);
    }
  }
  auto result = out.Finish();
  if (!has_nulls) result.validity = {};
  result.value_width = 8;
  return result;
}
}  // namespace quixote::detail::vortex
