// SPDX-License-Identifier: MIT
#include "utf8_check_block.h"
#include <immintrin.h>

namespace quixote::detail {
namespace {
struct Avx2 {
  using Vec = __m256i;
  static constexpr size_t size = 32;
  static Vec Zero() { return _mm256_setzero_si256(); }
  static Vec Splat(uint8_t v) { return _mm256_set1_epi8(static_cast<char>(v)); }
  static Vec Load(const uint8_t* p) { return _mm256_loadu_si256(reinterpret_cast<const Vec*>(p)); }
  static Vec And(Vec a, Vec b) { return _mm256_and_si256(a, b); }
  static Vec Or(Vec a, Vec b) { return _mm256_or_si256(a, b); }
  static Vec Xor(Vec a, Vec b) { return _mm256_xor_si256(a, b); }
  static Vec Low(Vec v) { return _mm256_and_si256(v, _mm256_set1_epi8(15)); }
  static Vec High(Vec v) { return Low(_mm256_srli_epi16(v, 4)); }
  static Vec Lookup(const uint8_t* table, Vec index) {
    return _mm256_shuffle_epi8(_mm256_broadcastsi128_si256(_mm_load_si128(reinterpret_cast<const __m128i*>(table))), index);
  }
  static Vec SubtractClamped(Vec a, uint8_t b) { return _mm256_subs_epu8(a, Splat(b)); }
  template <int N> static Vec Previous(Vec now, Vec before) {
    return _mm256_alignr_epi8(now, _mm256_permute2x128_si256(before, now, 0x21), 16 - N);
  }
  // Nonzero if one of the last three bytes starts a character that needs more.
  static Vec Incomplete(Vec v) {
    const auto most = _mm256_setr_epi8(-1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1, -1,
        -1, -1, -1, -1, -1, -1, static_cast<char>(0xf0 - 1), static_cast<char>(0xe0 - 1), static_cast<char>(0xc0 - 1));
    return _mm256_subs_epu8(v, most);
  }
  static Vec AtLeast(Vec v, uint8_t b) { return _mm256_cmpeq_epi8(_mm256_max_epu8(v, Splat(b)), v); }
  static Vec Equal(Vec v, uint8_t b) { return _mm256_cmpeq_epi8(v, Splat(b)); }
  // As signed numbers the bytes 80 to BF are the smallest.
  static Vec Continuation(Vec v) { return _mm256_cmpgt_epi8(Splat(0xc0), v); }
  static bool AnyHighBit(Vec v) { return _mm256_movemask_epi8(v) != 0; }
  static bool Any(Vec v) { return !_mm256_testz_si256(v, v); }
};
}
bool ValidUtf8Avx2(const uint8_t* data, size_t size, size_t readable) noexcept { return utf8_block::Valid<Avx2>(data, size, readable); }
bool ValidUtf8WithoutAvx2(uint8_t excluded, const uint8_t* data, size_t begin, size_t size) noexcept {
  return utf8_block::ValidWithout<Avx2>(excluded, data, begin, size);
}
bool ValidPlainStringsAvx2(const uint8_t* page, const uint32_t* offsets, size_t count, size_t end, size_t limit) noexcept {
  return utf8_block::ValidPlain<Avx2>(page, offsets, count, end, limit);
}
}
