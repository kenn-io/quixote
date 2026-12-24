// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string_view>

namespace quixote::detail {
// The hash of a text, the same on all platforms. All 64 bits are well mixed: callers choose slots by the low
// ones and partitions by the high ones. It is for one process: do not write it to a file that another one reads.
//
// The construction and the constants are those of wyhash (final version 3) by Wang Yi, in the public domain
// (https://github.com/wangyi-fudan/wyhash). A text of up to 16 bytes needs two reads, which can overlap, and
// no loop. No read goes beyond the end of the text.
//
// Collisions can be built on purpose, as with the function of the standard library: 8 bytes that equal k1 or the
// state make the product zero. The tables compare the texts, so that costs time and never gives a wrong result.
inline uint64_t HashText64(std::string_view text) noexcept {
  constexpr uint64_t k0 = UINT64_C(0xa0761d6478bd642f), k1 = UINT64_C(0xe7037ed1a0b428db),
                     k2 = UINT64_C(0x8ebc6af09c88c6e3), k3 = UINT64_C(0x589965cc75374cc3);
  // Each bit of a 128-bit product depends on many bits of both factors.
  const auto fold = [](uint64_t a, uint64_t b) noexcept {
    const auto product = static_cast<__uint128_t>(a) * b;
    return static_cast<uint64_t>(product) ^ static_cast<uint64_t>(product >> 64);
  };
  const auto word = [](const char* at) noexcept {
    uint64_t value;
    std::memcpy(&value, at, sizeof(value));
    return value;
  };
  const auto half = [](const char* at) noexcept {
    uint32_t value;
    std::memcpy(&value, at, sizeof(value));
    return uint64_t{value};
  };
  const auto byte = [](char value) noexcept { return uint64_t{static_cast<unsigned char>(value)}; };

  const char* at = text.data();
  const std::size_t size = text.size();
  uint64_t state = k0, first = 0, last = 0;
  if (size > 16) {
    auto left = size;
    if (left > 48) {
      uint64_t second = state, third = state;
      do {
        state = fold(word(at) ^ k1, word(at + 8) ^ state);
        second = fold(word(at + 16) ^ k2, word(at + 24) ^ second);
        third = fold(word(at + 32) ^ k3, word(at + 40) ^ third);
        at += 48;
        left -= 48;
      } while (left > 48);
      state ^= second ^ third;
    }
    for (; left > 16; at += 16, left -= 16) state = fold(word(at) ^ k1, word(at + 8) ^ state);
    // The last 16 bytes. Some of them can have been read before.
    first = word(at + left - 16);
    last = word(at + left - 8);
  } else if (size >= 8) {
    first = word(at);
    last = word(at + size - 8);
  } else if (size >= 4) {
    first = half(at);
    last = half(at + size - 4);
  } else if (size) {
    first = byte(at[0]) << 16 | byte(at[size / 2]) << 8 | byte(at[size - 1]);
  }
  const auto product = static_cast<__uint128_t>(first ^ k1) * (last ^ state);
  return fold(static_cast<uint64_t>(product) ^ k0 ^ size, static_cast<uint64_t>(product >> 64) ^ k1);
}
inline std::size_t HashText(std::string_view text) noexcept { return static_cast<std::size_t>(HashText64(text)); }
}  // namespace quixote::detail
