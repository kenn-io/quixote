// SPDX-License-Identifier: MIT
#include "gzip_codec.h"
#include <immintrin.h>

namespace quixote::detail::parquet_gzip {
// Gopal et al., "Fast CRC Computation for Generic Polynomials Using PCLMULQDQ Instruction", Intel 2009. The constants are
// powers of x modulo the polynomial of Gzip, with the bits in the other order.
void FoldCrcPclmul(uint32_t crc, const std::byte* p, size_t size, std::byte* rest) noexcept {
  const auto load = [&](size_t at) { return _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + at)); };
  // The remainder of `x` followed by as many bytes as `by` stands for, with other bytes added in the end.
  const auto fold = [](__m128i x, __m128i by, __m128i next) {
    return _mm_xor_si128(next, _mm_xor_si128(_mm_clmulepi64_si128(x, by, 0x00), _mm_clmulepi64_si128(x, by, 0x11)));
  };
  const auto by_64 = _mm_set_epi64x(0x1c6e41596, 0x154442bd4), by_16 = _mm_set_epi64x(0x0ccaa009e, 0x1751997d0);
  auto a = _mm_xor_si128(load(0), _mm_cvtsi32_si128(static_cast<int>(crc))), b = load(16), c = load(32), d = load(48);
  size_t at = 64;
  for (; size - at >= 64; at += 64) {
    a = fold(a, by_64, load(at));
    b = fold(b, by_64, load(at + 16));
    c = fold(c, by_64, load(at + 32));
    d = fold(d, by_64, load(at + 48));
  }
  a = fold(fold(fold(a, by_16, b), by_16, c), by_16, d);
  for (; size - at >= 16; at += 16) a = fold(a, by_16, load(at));
  _mm_storeu_si128(reinterpret_cast<__m128i*>(rest), a);
}
}  // namespace quixote::detail::parquet_gzip
