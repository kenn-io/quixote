// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <string_view>

namespace quixote::detail {
inline uint64_t MixHash64(uint64_t value) noexcept {
  value ^= value >> 33;
  value *= UINT64_C(0xff51afd7ed558ccd);
  value ^= value >> 33;
  value *= UINT64_C(0xc4ceb9fe1a85ec53);
  return value ^ (value >> 33);
}

// Word-at-a-time 64-bit string hash. Processes 32 bytes per step across four
// independent lanes to hide 64-bit multiply latency on large strings and spill
// frames, then mixes every input bit into all 64 output bits (including low
// bits used for hash partitioning).
inline uint64_t HashText64(std::string_view text) noexcept {
  constexpr uint64_t kMul = UINT64_C(0xc6a4a7935bd1e995);
  constexpr uint64_t kSeed0 = UINT64_C(0x9e3779b97f4a7c15);
  constexpr uint64_t kSeed1 = UINT64_C(0xbf58476d1ce4e5b9);
  constexpr uint64_t kSeed2 = UINT64_C(0x94d049bb133111eb);
  constexpr uint64_t kSeed3 = UINT64_C(0xd6e8feb86659fd93);

  auto read_word = [](const char* p) noexcept {
    uint64_t word;
    std::memcpy(&word, p, sizeof(word));
    return word;
  };

  const char* p = text.data();
  std::size_t n = text.size();
  uint64_t h = static_cast<uint64_t>(n) * kMul;

  if (n >= 32) {
    uint64_t h0 = h ^ kSeed0;
    uint64_t h1 = h ^ kSeed1;
    uint64_t h2 = h ^ kSeed2;
    uint64_t h3 = h ^ kSeed3;
    do {
      uint64_t w0 = read_word(p) * kMul;
      uint64_t w1 = read_word(p + 8) * kMul;
      uint64_t w2 = read_word(p + 16) * kMul;
      uint64_t w3 = read_word(p + 24) * kMul;
      h0 = (h0 ^ (w0 ^ (w0 >> 47))) * kMul;
      h1 = (h1 ^ (w1 ^ (w1 >> 47))) * kMul;
      h2 = (h2 ^ (w2 ^ (w2 >> 47))) * kMul;
      h3 = (h3 ^ (w3 ^ (w3 >> 47))) * kMul;
      p += 32;
      n -= 32;
    } while (n >= 32);
    h = (h ^ MixHash64(h0)) * kMul;
    h = (h ^ MixHash64(h1)) * kMul;
    h = (h ^ MixHash64(h2)) * kMul;
    h = (h ^ MixHash64(h3)) * kMul;
  }

  while (n >= 8) {
    uint64_t w = read_word(p) * kMul;
    w ^= w >> 47;
    h = (h ^ (w * kMul)) * kMul;
    p += 8;
    n -= 8;
  }

  if (n > 0) {
    uint64_t tail = 0;
    std::memcpy(&tail, p, n);
    h = (h ^ tail) * kMul;
  }

  return MixHash64(h ^ kSeed0);
}

// Hash of string bytes for buckets and partitions chosen by low bits.
// libstdc++ and libc++ hash strings with fast word-at-a-time functions.
// MSVC's library uses byte-at-a-time FNV-1a, which is slow on large strings
// and leaves low bits dependent only on the low bits of each byte.
inline std::size_t HashText(std::string_view text) noexcept {
#if defined(_MSVC_STL_VERSION)
  return static_cast<std::size_t>(HashText64(text));
#else
  return std::hash<std::string_view>{}(text);
#endif
}
}  // namespace quixote::detail
