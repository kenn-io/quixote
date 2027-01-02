// SPDX-License-Identifier: MIT
#include "masked_reduce.h"
#include "kernels.h"
#include "overflow_lanes.h"
#include <cstring>
#if defined(__aarch64__) && !defined(QUIXOTE_MASKS_PORTABLE)
#include <arm_neon.h>
#endif

namespace quixote::detail {
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
int64_t SumInt16Avx2(const std::byte*, uint32_t) noexcept;
Int128 SumInt64Avx2(const std::byte*, uint32_t, bool) noexcept;
std::pair<int32_t, int32_t> MinMaxInt32Avx2(const std::byte*, uint32_t) noexcept;
SelectedSum FilterSumInt64Avx2(const std::byte*, const std::byte*, const std::byte*,
    uint64_t, int64_t, bool) noexcept;
bool AnyOverflowAvx2(bool, bool, const std::byte*, const std::byte*, size_t) noexcept;
std::pair<uint64_t, uint64_t> MagnitudesAvx2(bool, const std::byte*, const std::byte*, size_t) noexcept;
#endif

int64_t SumInt16(const std::byte* data, uint32_t rows) noexcept {
  int64_t sum = 0;
  uint32_t i = 0;
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (rows >= 16 && __builtin_cpu_supports("avx2")) {
    i = rows - rows % 16;
    sum = SumInt16Avx2(data, i);
  }
#endif
  for (; i < rows; ++i) {
    int16_t value;
    std::memcpy(&value, data + size_t(i) * 2, 2);
    sum += value;
  }
  return sum;
}

Int128 SumInt64(const std::byte* data, uint32_t rows, bool unsigned_values) noexcept {
  Int128 sum = 0;
  uint32_t i = 0;
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (rows >= 4 && __builtin_cpu_supports("avx2")) {
    i = rows - rows % 4;
    sum = SumInt64Avx2(data, i, unsigned_values);
  }
#endif
  for (; i < rows; ++i) {
    uint64_t value;
    std::memcpy(&value, data + size_t(i) * 8, 8);
    sum += unsigned_values ? Int128(value) : Int128(std::bit_cast<int64_t>(value));
  }
  return sum;
}

std::pair<int32_t, int32_t> MinMaxInt32(const std::byte* data, uint32_t rows) noexcept {
  std::pair<int32_t, int32_t> result{INT32_MAX, INT32_MIN};
  uint32_t i = 0;
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (rows >= 8 && __builtin_cpu_supports("avx2")) {
    i = rows - rows % 8;
    result = MinMaxInt32Avx2(data, i);
  }
#endif
  for (; i < rows; ++i) {
    int32_t value;
    std::memcpy(&value, data + size_t(i) * 4, 4);
    result.first = std::min(result.first, value);
    result.second = std::max(result.second, value);
  }
  return result;
}

namespace {
template <bool Less>
SelectedSum Reduce(const std::byte* predicate, const std::byte* left,
    const std::byte* right, uint64_t rows, int64_t value) noexcept {
  SelectedSum result;
  uint64_t row = 0;
#if defined(__aarch64__) && !defined(QUIXOTE_MASKS_PORTABLE)
  // The 32-bit halves add up on their own, and cannot overflow within a batch.
  auto low0 = vdupq_n_u64(0), low1 = vdupq_n_u64(0);
  auto high0 = vdupq_n_s64(0), high1 = vdupq_n_s64(0);
  const auto low_half = vdupq_n_u64(UINT32_MAX);
  auto count0 = vdupq_n_u64(0), count1 = vdupq_n_u64(0);
  const auto scalar = vdupq_n_s64(value);
  for (; rows - row >= 4; row += 4) {
    int64x2_t p0, p1;
    uint64x2_t a0, a1, b0, b1;
    std::memcpy(&p0, predicate + row * 8, 16);
    std::memcpy(&p1, predicate + (row + 2) * 8, 16);
    std::memcpy(&a0, left + row * 8, 16);
    std::memcpy(&a1, left + (row + 2) * 8, 16);
    std::memcpy(&b0, right + row * 8, 16);
    std::memcpy(&b1, right + (row + 2) * 8, 16);
    const auto mask0 = Less ? vcltq_s64(p0, scalar) : vceqq_s64(p0, scalar);
    const auto mask1 = Less ? vcltq_s64(p1, scalar) : vceqq_s64(p1, scalar);
    const auto v0 = vandq_u64(mask0, vaddq_u64(a0, b0)), v1 = vandq_u64(mask1, vaddq_u64(a1, b1));
    low0 = vaddq_u64(low0, vandq_u64(v0, low_half));
    low1 = vaddq_u64(low1, vandq_u64(v1, low_half));
    high0 = vsraq_n_s64(high0, vreinterpretq_s64_u64(v0), 32);
    high1 = vsraq_n_s64(high1, vreinterpretq_s64_u64(v1), 32);
    count0 = vsubq_u64(count0, mask0);
    count1 = vsubq_u64(count1, mask1);
  }
  result.sum = Int128(vaddvq_s64(vaddq_s64(high0, high1))) * (Int128{1} << 32) + vaddvq_u64(vaddq_u64(low0, low1));
  result.count = vaddvq_u64(vaddq_u64(count0, count1));
#endif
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

SelectedSum FilterSumInt64(const std::byte* predicate, const std::byte* left,
    const std::byte* right, uint64_t rows, int64_t value, bool less) noexcept {
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2"))
    return FilterSumInt64Avx2(predicate, left, right, rows, value, less);
#endif
  return less ? Reduce<true>(predicate, left, right, rows, value)
              : Reduce<false>(predicate, left, right, rows, value);
}

bool AnyOverflow(bool subtract, bool is_unsigned, const std::byte* left, const std::byte* right, size_t rows) noexcept {
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2")) return AnyOverflowAvx2(subtract, is_unsigned, left, right, rows);
#endif
  return AnyLeaves<Lanes16>(subtract, is_unsigned, left, right, rows);
}

std::pair<uint64_t, uint64_t> Magnitudes(bool is_unsigned, const std::byte* left, const std::byte* right, size_t rows) noexcept {
#if defined(QUIXOTE_HAS_MASKED_REDUCE_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2")) return MagnitudesAvx2(is_unsigned, left, right, rows);
#endif
  return is_unsigned ? AllBits<Lanes16, true>(left, right, rows) : AllBits<Lanes16, false>(left, right, rows);
}

bool SupportsMaskedReduction(const BoundPlan& plan) noexcept {
  if (!plan.aggregate || !plan.keys.empty() || plan.values.size() != 1 || plan.predicates.size() != 1)
    return false;
  const auto& predicate = *plan.predicates[0];
  const auto& aggregate = *plan.values[0];
  if (aggregate.op != Op::Sum || aggregate.type != Type::Int64) return false;
  const auto& value = *aggregate.left;
  return (predicate.op == Op::Less || predicate.op == Op::Equal) && !predicate.nullable &&
      predicate.left->op == Op::Column && predicate.left->type == Type::Int64 &&
      predicate.right->op == Op::Literal && predicate.right->type == Type::Int64 &&
      value.op == Op::Add && !value.nullable && value.left->op == Op::Column &&
      value.right->op == Op::Column && value.left->type == Type::Int64 &&
      value.right->type == Type::Int64;
}
}
