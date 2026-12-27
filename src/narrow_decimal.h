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

namespace quixote::detail {
// Arrow has decimals of 16 bytes. For precision <= 18 the low word is
// the signed coefficient, also for negative values. Arrow may be unaligned.
// The high word then only repeats the sign. If it does not, `fit` becomes false.
#if defined(__x86_64__)
[[gnu::target("avx2")]] inline size_t NarrowAvx2(const std::byte* src, std::byte* dst, size_t rows, bool& fit) {
  size_t i = 0;
  auto lost = _mm256_setzero_si256();
  for (; i + 4 <= rows; i += 4) {
    const auto a = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i * 16));
    const auto b = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(src + i * 16 + 32));
    const auto low = _mm256_unpacklo_epi64(a, b), high = _mm256_unpackhi_epi64(a, b);
    lost = _mm256_or_si256(lost, _mm256_xor_si256(high, _mm256_cmpgt_epi64(_mm256_setzero_si256(), low)));
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(dst + i * 8), _mm256_permute4x64_epi64(low, 0xd8));
  }
  fit &= _mm256_testz_si256(lost, lost) != 0;
  return i;
}
#endif

inline void NarrowValue(const std::byte* src, std::byte* dst, bool& fit) {
  Int128 value;
  std::memcpy(&value, src, 16);
  const auto low = static_cast<int64_t>(value);
  fit &= low == value;
  std::memcpy(dst, &low, 8);
}

inline void NarrowValues(const std::byte* src, std::byte* dst, size_t rows, bool& fit) {
  size_t i = 0;
#if defined(__x86_64__)
  if (__builtin_cpu_supports("avx2")) i = NarrowAvx2(src, dst, rows, fit);
#elif defined(__aarch64__)
  auto lost = vdupq_n_u64(0);
  for (; i + 2 <= rows; i += 2) {
    uint64x2_t a, b;
    std::memcpy(&a, src + i * 16, 16);
    std::memcpy(&b, src + i * 16 + 16, 16);
    const auto low = vuzp1q_u64(a, b), high = vuzp2q_u64(a, b);
    lost = vorrq_u64(lost, veorq_u64(high, vcltzq_s64(vreinterpretq_s64_u64(low))));
    std::memcpy(dst + i * 8, &low, 16);
  }
  fit &= (vgetq_lane_u64(lost, 0) | vgetq_lane_u64(lost, 1)) == 0;
#endif
  for (; i < rows; ++i) NarrowValue(src + i * 16, dst + i * 8, fit);
}

// `format` is that of the file, for the error.
inline Column NarrowDecimal(const std::shared_ptr<QueryBudget>& budget, const Field& field, const Column& column,
                            const char* format, size_t rows, std::span<const uint32_t> selection = {}) {
  if (!rows) return {};
  const auto* src = column.values.data() + column.offset * 16;
  const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  // The schema can allow nulls even when this batch has none. An all-ones
  // bitmap disables dense decimal arithmetic in the consuming operators.
  OutputColumn out(budget, {"", field.type, valid != nullptr, {}}, rows, 8);
  bool has_nulls = false, fit = true;
  if (!valid && selection.empty()) {
    NarrowValues(src, out.data, rows, fit);
  } else if (!valid) {
    for (size_t i = 0; i < rows; ++i) NarrowValue(src + size_t(selection[i]) * 16, out.data + i * 8, fit);
  } else {
    for (size_t i = 0; i < rows; ++i) {
      const auto row = selection.empty() ? i : selection[i];
      const bool present = bits::GetBit(valid, column.offset + row);
      has_nulls |= !present;
      bits::SetBitTo(out.valid, i, present);
      if (present) NarrowValue(src + row * 16, out.data + i * 8, fit);
      else std::memset(out.data + i * 8, 0, 8);
    }
  }
  if (!fit)
    throw EngineError(ErrorCode::Invalid, std::string(format) + " column \"" + field.name + "\" has a value with more digits than its type " +
                                          field.type.ToString() + " allows");
  auto result = out.Finish();
  if (!has_nulls) result.validity = {};
  result.value_width = 8;
  return result;
}
}  // namespace quixote::detail
