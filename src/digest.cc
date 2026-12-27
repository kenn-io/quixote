// SPDX-License-Identifier: MIT
#include "digest.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>

namespace quixote::detail {
namespace {
// floor(2^32 * |sin(i + 1)|), as RFC 1321 defines the constant of step i.
constexpr std::array<uint32_t, 64> kMd5Sines = {
    0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a,
    0xa8304613, 0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be,
    0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340,
    0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
    0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8,
    0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c,
    0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
    0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
    0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92,
    0xffeff47d, 0x85845dd1, 0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1,
    0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
};
constexpr int kMd5Shifts[4][4] = {{7, 12, 17, 22}, {5, 9, 14, 20}, {4, 11, 16, 23}, {6, 10, 15, 21}};

void Md5Block(const char* block, std::array<uint32_t, 4>& state) {
  uint32_t words[16];
  for (int i = 0; i < 16; ++i) {
    words[i] = 0;
    for (int b = 3; b >= 0; --b) words[i] = words[i] << 8 | static_cast<unsigned char>(block[4 * i + b]);
  }
  auto [a, b, c, d] = state;
  for (int i = 0; i < 64; ++i) {
    uint32_t mix;
    int word;
    switch (i / 16) {
      case 0: mix = (b & c) | (~b & d); word = i; break;
      case 1: mix = (d & b) | (~d & c); word = (5 * i + 1) % 16; break;
      case 2: mix = b ^ c ^ d; word = (3 * i + 5) % 16; break;
      default: mix = c ^ (b | ~d); word = 7 * i % 16; break;
    }
    const uint32_t sum = a + mix + kMd5Sines[i] + words[word];
    a = d;
    d = c;
    c = b;
    b += std::rotl(sum, kMd5Shifts[i / 16][i % 4]);
  }
  state[0] += a;
  state[1] += b;
  state[2] += c;
  state[3] += d;
}
}  // namespace

void HexBytes(std::string_view bytes, char* dst) {
  constexpr std::string_view digits = "0123456789ABCDEF";
  for (unsigned char byte : bytes) {
    *dst++ = digits[byte >> 4];
    *dst++ = digits[byte & 15];
  }
}

size_t HexNumber(uint64_t value, char* dst) {
  // bit_width() gives an int, or the type of its argument with the library of GCC 12 and before.
  const auto size = std::max<size_t>(1, (std::bit_width(value) + 3) / 4);
  for (size_t i = size; i-- > 0; value >>= 4) dst[i] = "0123456789ABCDEF"[value & 15];
  return size;
}

void Md5Digest(std::string_view bytes, char* dst) {
  std::array<uint32_t, 4> state = {0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476};
  const uint64_t bits = static_cast<uint64_t>(bytes.size()) * 8;
  for (; bytes.size() >= 64; bytes.remove_prefix(64)) Md5Block(bytes.data(), state);
  // The last block holds a one bit, zeros and the length in bits. It takes a second
  // block when fewer than eight bytes are left for the length.
  char last[128] = {};
  if (!bytes.empty()) std::memcpy(last, bytes.data(), bytes.size());
  last[bytes.size()] = static_cast<char>(0x80);
  const size_t size = bytes.size() < 56 ? 64 : 128;
  for (int i = 0; i < 8; ++i) last[size - 8 + i] = static_cast<char>(bits >> (8 * i));
  for (size_t at = 0; at < size; at += 64) Md5Block(last + at, state);
  for (uint32_t word : state) {
    for (int i = 0; i < 4; ++i, word >>= 8) {
      *dst++ = "0123456789abcdef"[word >> 4 & 15];
      *dst++ = "0123456789abcdef"[word & 15];
    }
  }
}
}  // namespace quixote::detail
