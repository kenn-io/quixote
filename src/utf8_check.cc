// SPDX-License-Identifier: MIT
#include "utf8_check_block.h"
#if defined(__aarch64__)
#include <arm_neon.h>
#endif

namespace quixote::detail {
bool ValidUtf8Scalar(const uint8_t* data, size_t size) noexcept {
  for (size_t i = 0; i < size;) {
    const auto first = data[i];
    if (first < 0x80) { ++i; continue; }
    // The second byte's range excludes overlong forms, surrogates and values
    // above U+10FFFF.
    const int more = first >= 0xc2 && first <= 0xdf ? 1 : (first & 0xf0) == 0xe0 ? 2 : first >= 0xf0 && first <= 0xf4 ? 3 : 0;
    if (!more || size - i <= static_cast<size_t>(more)) return false;
    const uint8_t low = first == 0xe0 ? 0xa0 : first == 0xf0 ? 0x90 : 0x80;
    const uint8_t high = first == 0xed ? 0x9f : first == 0xf4 ? 0x8f : 0xbf;
    if (data[i + 1] < low || data[i + 1] > high) return false;
    for (int k = 2; k <= more; ++k)
      if ((data[i + k] & 0xc0) != 0x80) return false;
    i += more + 1;
  }
  return true;
}

#if defined(__aarch64__)
namespace {
struct Neon {
  using Vec = uint8x16_t;
  static constexpr size_t size = 16;
  static Vec Zero() { return vdupq_n_u8(0); }
  static Vec Splat(uint8_t v) { return vdupq_n_u8(v); }
  static Vec Load(const uint8_t* p) { return vld1q_u8(p); }
  static Vec And(Vec a, Vec b) { return vandq_u8(a, b); }
  static Vec Or(Vec a, Vec b) { return vorrq_u8(a, b); }
  static Vec Xor(Vec a, Vec b) { return veorq_u8(a, b); }
  static Vec Low(Vec v) { return vandq_u8(v, vdupq_n_u8(15)); }
  static Vec High(Vec v) { return vshrq_n_u8(v, 4); }
  static Vec Lookup(const uint8_t* table, Vec index) { return vqtbl1q_u8(vld1q_u8(table), index); }
  static Vec SubtractClamped(Vec a, uint8_t b) { return vqsubq_u8(a, vdupq_n_u8(b)); }
  template <int N> static Vec Previous(Vec now, Vec before) { return vextq_u8(before, now, 16 - N); }
  static Vec Incomplete(Vec v) {
    static constexpr uint8_t most[16] = {255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 0xf0 - 1, 0xe0 - 1, 0xc0 - 1};
    return vqsubq_u8(v, vld1q_u8(most));
  }
  static Vec AtLeast(Vec v, uint8_t b) { return vcgeq_u8(v, vdupq_n_u8(b)); }
  static Vec Equal(Vec v, uint8_t b) { return vceqq_u8(v, vdupq_n_u8(b)); }
  // As signed numbers the bytes 80 to BF are the smallest.
  static Vec Continuation(Vec v) { return vcltq_s8(vreinterpretq_s8_u8(v), vdupq_n_s8(-64)); }
  static bool AnyHighBit(Vec v) { return vmaxvq_u8(v) >= 0x80; }
  static bool Any(Vec v) { return vmaxvq_u8(v) != 0; }
};
}
#endif

bool ValidUtf8(const uint8_t* data, size_t size, [[maybe_unused]] size_t readable) noexcept {
#if defined(QUIXOTE_HAS_UTF8_AVX2)
  static const bool avx2 = __builtin_cpu_supports("avx2");
  if (avx2) return ValidUtf8Avx2(data, size, readable);
#elif defined(__aarch64__)
  return utf8_block::Valid<Neon>(data, size, readable);
#endif
  return ValidUtf8Scalar(data, size);
}

bool Utf8BlocksAreFast() noexcept {
#if defined(QUIXOTE_HAS_UTF8_AVX2)
  static const bool avx2 = __builtin_cpu_supports("avx2");
  return avx2;
#elif defined(__aarch64__)
  return true;
#else
  return false;
#endif
}

bool ValidUtf8Without(uint8_t excluded, const uint8_t* data, size_t begin, size_t size) noexcept {
#if defined(QUIXOTE_HAS_UTF8_AVX2)
  if (Utf8BlocksAreFast()) return ValidUtf8WithoutAvx2(excluded, data, begin, size);
#elif defined(__aarch64__)
  return utf8_block::ValidWithout<Neon>(excluded, data, begin, size);
#endif
  return begin == size || (!std::memchr(data + begin, excluded, size - begin) && ValidUtf8Scalar(data + begin, size - begin));
}

bool ValidPlainStrings(const uint8_t* page, const uint32_t* offsets, size_t count, size_t end,
                       [[maybe_unused]] size_t limit) noexcept {
#if defined(QUIXOTE_HAS_UTF8_AVX2)
  static const bool avx2 = __builtin_cpu_supports("avx2");
  if (avx2) return ValidPlainStringsAvx2(page, offsets, count, end, limit);
#elif defined(__aarch64__)
  return utf8_block::ValidPlain<Neon>(page, offsets, count, end, limit);
#endif
  for (size_t i = 0; i < count; ++i) {
    const size_t start = offsets[i] + 4;
    if (!ValidUtf8Scalar(page + start, (i + 1 < count ? offsets[i + 1] : end) - start)) return false;
  }
  return true;
}
}
