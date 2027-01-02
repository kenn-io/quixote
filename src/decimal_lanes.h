// SPDX-License-Identifier: MIT
#pragma once
#include "expression.h"
#include <algorithm>
#include <bit>
#include <cstring>

namespace quixote::detail {
// So many rows are computed before the numbers are checked.
constexpr size_t kDecimalBlock = 32;

// Physical decimal lanes may be unaligned. Width zero broadcasts a literal.
struct DecimalLanes {
  const std::byte* data;
  unsigned width;
  int64_t literal;
  DecimalLanes From(size_t row) const { return {width ? data + row * width : data, width, literal}; }
  bool Get(size_t row, int64_t& result) const {
    switch (width) {
      case 0: result = literal; break;
      case 4: {
        int32_t v;
        std::memcpy(&v, data + row * 4, 4);
        result = v;
        break;
      }
      case 8: std::memcpy(&result, data + row * 8, 8); break;
      default: {
        Int128 v;
        std::memcpy(&v, data + row * 16, 16);
        if (v < INT64_MIN || v > INT64_MAX) return false;
        result = static_cast<int64_t>(v);
      }
    }
    return true;
  }
};

size_t DecimalLanesAvx2(Op, DecimalLanes, DecimalLanes, int64_t min, int64_t max,
                        std::span<int64_t> out);

// Shared block arithmetic for AVX2 and NEON. The backend supplies unaligned
// loads, widening products of the low 32 bits and a sign-bit reduction.
template <class Simd>
struct DecimalBlocks {
  using U = typename Simd::U;
  using S = typename Simd::S;
  static constexpr size_t lanes = sizeof(U) / sizeof(int64_t);

  static U Outside32(U x) {
    return std::bit_cast<U>((x + uint64_t{0x80000000}) >> 32 != 0);
  }

  // Split x at bit 32. The low product uses a signed low word, so its
  // sign bit contributes an extra y to the high word. The exact high word
  // fits in int64 and must itself fit in int32 for the full product to fit.
  template <int B>
  static U WideProduct(U a, U b, U& invalid) {
    if constexpr (B != 4) {
      const auto swap = Outside32(b) & (a ^ b);
      a ^= swap;
      b ^= swap;
      invalid |= Outside32(b);
    }
    const auto low = Simd::Multiply32(a, b);
    const auto high = Simd::Multiply32(a >> 32, b)
        + std::bit_cast<U>(std::bit_cast<S>(low) >> 32)
        + ((U{} - ((a >> 31) & 1)) & b);
    invalid |= Outside32(high);
    return (high << 32) | (low & uint64_t{UINT32_MAX});
  }

  template <Op op, int A, int B, bool wide = false>
  static size_t Run(DecimalLanes a, DecimalLanes b, int64_t min, int64_t max,
                    std::span<int64_t> out) {
    const size_t end = out.size() - out.size() % lanes;
    for (size_t first = 0; first < end;) {
      const size_t next = std::min(first + kDecimalBlock, end);
      U invalid{}, biased_inputs{};
      for (size_t i = first; i < next; i += lanes) {
        const auto x = Simd::template Load<A>(a, i, invalid);
        const auto y = Simd::template Load<B>(b, i, invalid);
        U value;
        if constexpr (op == Op::Multiply) {
          if constexpr (wide) {
            value = WideProduct<B>(x, y, invalid);
          } else {
            if constexpr (A != 4) biased_inputs |= x + uint64_t{0x80000000};
            if constexpr (B != 4) biased_inputs |= y + uint64_t{0x80000000};
            value = Simd::Multiply32(x, y);
          }
        } else if constexpr (op == Op::Add) {
          value = x + y;
          invalid |= (value ^ x) & ~(x ^ y);
        } else {
          value = x - y;
          invalid |= (value ^ x) & (x ^ y);
        }
        const auto signed_value = std::bit_cast<S>(value);
        invalid |= std::bit_cast<U>((signed_value < min) | (signed_value > max));
        std::memcpy(out.data() + i, &value, sizeof(value));
      }
      if constexpr (op == Op::Multiply && !wide)
        invalid |= std::bit_cast<U>((biased_inputs >> 32) != 0);
      if (Simd::AnyNegative(invalid)) return first;
      first = next;
    }
    return end;
  }

  template <Op op, bool wide = false>
  static size_t DispatchWidths(DecimalLanes a, DecimalLanes b, int64_t min, int64_t max,
                               std::span<int64_t> out) {
    // Specialize the physical columns and broadcast forms used by Parquet
    // expressions. Other combinations share the general unaligned loader.
    if (a.width == 8 && b.width == 8) return Run<op, 8, 8, wide>(a, b, min, max, out);
    if (a.width == 0 && b.width == 8) return Run<op, 0, 8, wide>(a, b, min, max, out);
    if (a.width == 8 && b.width == 0) return Run<op, 8, 0, wide>(a, b, min, max, out);
    if (a.width == 4 && b.width == 8) return Run<op, 4, 8, wide>(a, b, min, max, out);
    if (a.width == 8 && b.width == 4) return Run<op, 8, 4, wide>(a, b, min, max, out);
    return Run<op, -1, -1, wide>(a, b, min, max, out);
  }

  static size_t Apply(Op op, DecimalLanes a, DecimalLanes b, int64_t min, int64_t max,
                      std::span<int64_t> out) {
    if (op == Op::Add) return DispatchWidths<Op::Add>(a, b, min, max, out);
    if (op == Op::Subtract) return DispatchWidths<Op::Subtract>(a, b, min, max, out);
    if (a.width != 8 && b.width == 8) std::swap(a, b);
    const auto done = DispatchWidths<Op::Multiply>(a, b, min, max, out);
    if (out.size() - done < lanes) return done;
    return done + DispatchWidths<Op::Multiply, true>(a.From(done), b.From(done), min, max, out.subspan(done));
  }
};
}
