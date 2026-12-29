// SPDX-License-Identifier: MIT
#include "masked_projection.h"
#include "masked_reduce.h"
#include "kernels_visit.h"
#include "profile.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#if defined(__aarch64__) && !defined(QUIXOTE_MASKS_PORTABLE)
#include <arm_neon.h>
#endif

namespace quixote::detail {
#if defined(QUIXOTE_HAS_MASKED_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
uint64_t SelectInt64MasksAvx2(const std::byte*, uint64_t, int64_t, bool, uint64_t*) noexcept;
void AddMaskedInt64Avx2(const std::byte*, const std::byte*, uint64_t,
                        const uint64_t*, uint64_t, std::byte* __restrict) noexcept;
#endif
namespace {
template <bool Less>
uint64_t SelectMasks(const std::byte* data, uint64_t rows, int64_t value, uint64_t* masks) {
  uint64_t selected = 0;
  for (uint64_t base = 0; base < rows; base += 64) {
    const auto count = std::min(uint64_t{64}, rows - base);
    uint64_t mask = 0, lane = 0;
#if defined(__aarch64__) && !defined(QUIXOTE_MASKS_PORTABLE)
    const auto scalar = vdupq_n_s64(value);
    uint64x2_t weights_a{1, 2}, weights_b{4, 8};
    auto bits_a = vdupq_n_u64(0), bits_b = vdupq_n_u64(0);
    for (; lane + 4 <= count; lane += 4) {
      int64x2_t a, b;
      std::memcpy(&a, data + (base + lane) * 8, 16);
      std::memcpy(&b, data + (base + lane + 2) * 8, 16);
      const auto c0 = Less ? vcltq_s64(a, scalar) : vceqq_s64(a, scalar);
      const auto c1 = Less ? vcltq_s64(b, scalar) : vceqq_s64(b, scalar);
      bits_a = vorrq_u64(bits_a, vandq_u64(c0, weights_a));
      bits_b = vorrq_u64(bits_b, vandq_u64(c1, weights_b));
      weights_a = vshlq_n_u64(weights_a, 4);
      weights_b = vshlq_n_u64(weights_b, 4);
    }
    const auto bits = vorrq_u64(bits_a, bits_b);
    mask = vgetq_lane_u64(bits, 0) | vgetq_lane_u64(bits, 1);
#endif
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
#if defined(__aarch64__) && !defined(QUIXOTE_MASKS_PORTABLE)
constexpr auto compact = [] {
  std::array<std::array<uint8_t, 32>, 16> result{};
  for (unsigned mask = 0; mask < 16; ++mask) {
    unsigned out = 0;
    for (unsigned lane = 0; lane < 4; ++lane)
      if (mask & (1U << lane))
        for (unsigned byte = 0; byte < 8; ++byte) result[mask][out++] = lane * 8 + byte;
  }
  return result;
}();
#endif
}

[[gnu::noinline]] uint64_t SelectInt64Masks(const std::byte* data, uint64_t rows, int64_t value,
                          bool less, uint64_t* masks) noexcept {
#if defined(QUIXOTE_HAS_MASKED_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2") && __builtin_cpu_supports("popcnt"))
    return SelectInt64MasksAvx2(data, rows, value, less, masks);
#endif
  return less ? SelectMasks<true>(data, rows, value, masks) : SelectMasks<false>(data, rows, value, masks);
}

[[gnu::noinline]] void AddMaskedInt64(const std::byte* left, const std::byte* right, uint64_t rows,
                    const uint64_t* masks, [[maybe_unused]] uint64_t selected, std::byte* __restrict output) noexcept {
#if defined(QUIXOTE_HAS_MASKED_AVX2) && !defined(QUIXOTE_MASKS_PORTABLE)
  if (__builtin_cpu_supports("avx2") && __builtin_cpu_supports("popcnt")) {
    AddMaskedInt64Avx2(left, right, rows, masks, selected, output);
    return;
  }
#endif
  uint64_t out = 0;
  for (uint64_t base = 0; base < rows; base += 64) {
    const auto mask = masks[base / 64];
    if (!mask) continue;
    if (mask == UINT64_MAX) {
      auto end = base + 64;
      while (rows - end >= 64 && masks[end / 64] == UINT64_MAX) end += 64;
      const auto dense = end - base;
      for (uint64_t lane = 0; lane < dense; ++lane) {
        uint64_t a, b;
        std::memcpy(&a, left + (base + lane) * 8, 8);
        std::memcpy(&b, right + (base + lane) * 8, 8);
        const auto v = a + b;
        std::memcpy(output + (out + lane) * 8, &v, 8);
      }
      out += dense;
      base = end - 64;
      continue;
    }
    uint64_t lane = 0;
#if defined(__aarch64__) && !defined(QUIXOTE_MASKS_PORTABLE)
    const auto count = std::min(uint64_t{64}, rows - base);
    for (; lane + 4 <= count && selected - out >= 4; lane += 4) {
      const auto nibble = (mask >> lane) & 15;
      if (!nibble) continue;
      uint64x2_t a, b, c, d;
      std::memcpy(&a, left + (base + lane) * 8, 16);
      std::memcpy(&b, left + (base + lane + 2) * 8, 16);
      std::memcpy(&c, right + (base + lane) * 8, 16);
      std::memcpy(&d, right + (base + lane + 2) * 8, 16);
      const uint8x16x2_t values{{vreinterpretq_u8_u64(vaddq_u64(a, c)),
                                vreinterpretq_u8_u64(vaddq_u64(b, d))}};
      const auto lo = vqtbl2q_u8(values, vld1q_u8(compact[nibble].data()));
      const auto hi = vqtbl2q_u8(values, vld1q_u8(compact[nibble].data() + 16));
      std::memcpy(output + out * 8, &lo, 16);
      std::memcpy(output + out * 8 + 16, &hi, 16);
      out += std::popcount(nibble);
    }
#endif
    auto tail = lane < 64 ? mask >> lane : 0;
    while (tail) {
      const auto index = base + lane + std::countr_zero(tail);
      uint64_t a, b;
      std::memcpy(&a, left + index * 8, 8);
      std::memcpy(&b, right + index * 8, 8);
      const auto v = a + b;
      std::memcpy(output + out++ * 8, &v, 8);
      tail &= tail - 1;
    }
  }
}

bool SupportsMaskedProjection(const BoundPlan& plan) noexcept {
  if (plan.aggregate || !plan.keys.empty() || plan.values.size() != 1 || plan.predicates.size() != 1)
    return false;
  const auto& p = *plan.predicates[0];
  const auto& v = *plan.values[0];
  return (p.op == Op::Less || p.op == Op::Equal) && !p.nullable &&
      p.left->op == Op::Column && p.left->type == Type::Int64 &&
      p.right->op == Op::Literal && p.right->type == Type::Int64 &&
      v.op == Op::Add && !v.nullable && v.left->op == Op::Column && v.right->op == Op::Column &&
      v.left->type == Type::Int64 && v.right->type == Type::Int64;
}

uint64_t SelectProjectionMasks(const BoundPlan& plan, std::span<const Column> input,
    uint64_t begin, uint64_t count, std::pmr::vector<uint64_t>& masks, ProfileSlot* filter) {
  ProfileScope predicate_scope(filter);
  if (!count) return 0;
  const auto words = count / 64 + (count % 64 != 0);
  if (masks.capacity() < words) { masks.clear(); masks.reserve(words); }
  masks.resize(words);
  const auto& p = *plan.predicates[0];
  const auto& predicate = input[p.left->column];
  return SelectInt64Masks(predicate.values.data() + (predicate.offset + begin) * 8,
      count, p.right->value, p.op == Op::Less, masks.data());
}

void CheckMaskedSums(const BoundExpr& sum, const std::byte* left, const std::byte* right, uint64_t rows, const uint64_t* masks) {
  if (!AnyOverflow(false, false, left, right, rows)) return;
  for (uint64_t base = 0; base < rows; base += 64) {
    for (auto mask = masks[base / 64]; mask; mask &= mask - 1) {
      int64_t a, b, result;
      std::memcpy(&a, left + (base + std::countr_zero(mask)) * 8, 8);
      std::memcpy(&b, right + (base + std::countr_zero(mask)) * 8, 8);
      if (__builtin_add_overflow(a, b, &result)) ThrowAt(sum.place, ErrorCode::Invalid, FailureMessage(sum));
    }
  }
}

std::optional<Batch> ProjectMasked(const std::shared_ptr<QueryBudget>& budget,
    const BoundPlan& plan, std::span<const Column> input, uint64_t begin, uint64_t count,
    std::pmr::vector<uint64_t>& masks, ProfileSlot* filter) {
  const auto selected = SelectProjectionMasks(plan, input, begin, count, masks, filter);
  if (!selected) return {};
  auto values = MutableBuffer::Allocate(budget, CheckedSize(selected, 8));
  const auto& expr = *plan.values[0];
  const auto& left = input[expr.left->column];
  const auto& right = input[expr.right->column];
  const auto* const x = left.values.data() + (left.offset + begin) * 8;
  const auto* const y = right.values.data() + (right.offset + begin) * 8;
  CheckMaskedSums(expr, x, y, count, masks.data());
  AddMaskedInt64(x, y, count, masks.data(), selected, values.data());
  const std::array<Column, 1> columns{{{std::move(values).Freeze(), {}, 0}}};
  return MakeBatch(budget, plan.schema, selected, columns);
}
}  // namespace quixote::detail
