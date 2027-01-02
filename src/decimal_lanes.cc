// SPDX-License-Identifier: MIT
#include "decimal_lanes.h"
#include "kernels_ext.h"
#include "simd_filter.h"
#if defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace quixote::detail {
namespace {
bool Lanes(const Vector& v, int scale_delta, DecimalLanes& out) {
  if (v.errors) return false;
  if (v.kind == Vector::DecimalScalar) {
    Int128 scaled;
    if (__builtin_mul_overflow(v.decimal, DecimalPower(scale_delta), &scaled) ||
        scaled < INT64_MIN || scaled > INT64_MAX) return false;
    out = {nullptr, 0, static_cast<int64_t>(scaled)};
    return true;
  }
  if (scale_delta) return false;
  unsigned width;
  switch (v.kind) {
    case Vector::Decimal32: width = 4; break;
    case Vector::Decimal64: width = 8; break;
    case Vector::Decimal128: width = 16; break;
    default: return false;
  }
  out = {v.values + width * v.offset, width, 0};
  return true;
}

// The rows that are NULL in neither operand.
void BothValid(const Vector& left, const Vector& right, size_t count, std::pmr::vector<uint8_t>& out) {
  out.resize((count + 7) / 8);
  for (size_t at = 0; at < count; at += 64) {
    const auto n = std::min<size_t>(64, count - at);
    uint64_t word = UINT64_MAX;
    for (const auto* v : {&left, &right})
      if (v->validity) word &= ValidityMask(v->validity, v->offset + at, static_cast<unsigned>(n));
    std::memcpy(out.data() + at / 8, &word, (n + 7) / 8);
  }
}

#if defined(__aarch64__)
struct Neon {
  using U = uint64x2_t;
  using S = int64x2_t;
  template <int width>
  static U Load(DecimalLanes v, size_t row, U& invalid) {
    const unsigned bytes = width < 0 ? v.width : width;
    if (!bytes) return vdupq_n_u64(v.literal);
    const auto* data = v.data + row * bytes;
    if (bytes == 4) {
      int32x2_t narrow;
      std::memcpy(&narrow, data, sizeof(narrow));
      return vreinterpretq_u64_s64(vmovl_s32(narrow));
    }
    U x;
    std::memcpy(&x, data, sizeof(x));
    if (bytes == 8) return x;
    U y;
    std::memcpy(&y, data + sizeof(x), sizeof(y));
    const auto low = vuzp1q_u64(x, y);
    const auto high = vuzp2q_u64(x, y);
    invalid |= std::bit_cast<U>(std::bit_cast<S>(high) != (std::bit_cast<S>(low) >> 63));
    return low;
  }
  static U Multiply32(U x, U y) {
    return vreinterpretq_u64_s64(vmull_s32(vmovn_s64(std::bit_cast<S>(x)), vmovn_s64(std::bit_cast<S>(y))));
  }
  static bool AnyNegative(U x) {
    return vmaxvq_u32(vreinterpretq_u32_u64(x >> 63)) != 0;
  }
};
#endif
}  // namespace

bool TryDecimal64(const BoundExpr& expr, const Vector& left, const Vector& right,
                  size_t count, KernelScratch::Slot& slot) {
  const auto op = expr.op;
  if (op != Op::Add && op != Op::Subtract && op != Op::Multiply) return false;
  DecimalLanes a, b;
  const auto scale = expr.type.scale();
  if (!Lanes(left, op == Op::Multiply ? 0 : scale - expr.left->type.scale(), a) ||
      !Lanes(right, op == Op::Multiply ? 0 : scale - expr.right->type.scale(), b)) return false;
  const bool wide = expr.type.precision() >= 19;
  const int64_t max = wide ? INT64_MAX : static_cast<int64_t>(DecimalPower(expr.type.precision()) - 1);
  const int64_t min = wide ? INT64_MIN : -max;
  slot.values.resize(count);
  const bool nulls = left.validity || right.validity;
  if (nulls) BothValid(left, right, count, slot.validity);
  for (size_t i = 0; i < count;) {
    [[maybe_unused]] const auto rest = std::span<int64_t>(slot.values).subspan(i);
#if defined(QUIXOTE_HAS_DECIMAL_AVX2)
    if (__builtin_cpu_supports("avx2")) i += DecimalLanesAvx2(op, a.From(i), b.From(i), min, max, rest);
#elif defined(__aarch64__)
    i += DecimalBlocks<Neon>::Apply(op, a.From(i), b.From(i), min, max, rest);
#endif
    // These are the last few rows, or a number in the next block does not fit. That can be one in the place of a NULL. The
    // blocks go on behind it.
    for (const auto end = std::min(count, i + kDecimalBlock); i < end; ++i) {
      if (nulls && !bits::GetBit(slot.validity.data(), i)) {
        slot.values[i] = 0;
        continue;
      }
      int64_t x, y;
      if (!a.Get(i, x) || !b.Get(i, y)) return false;
      int64_t result;
      const bool overflow = op == Op::Add ? __builtin_add_overflow(x, y, &result) :
          op == Op::Subtract ? __builtin_sub_overflow(x, y, &result) : __builtin_mul_overflow(x, y, &result);
      if (overflow || result < min || result > max) return false;
      slot.values[i] = result;
    }
  }
  return true;
}
}
