// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

// The loops of AnyOverflow and Magnitudes, for vectors of any length. Each file that includes this compiles them for its
// own instructions, so they must not be shared between files.
namespace quixote::detail {
namespace {
typedef uint64_t Lanes16 __attribute__((vector_size(16)));
typedef uint64_t Lanes32 __attribute__((vector_size(32)));

// Has its highest bit set in each lane whose sum or difference leaves the type.
template <bool subtract, bool is_unsigned, class Lanes>
[[gnu::always_inline]] inline Lanes Leaves(Lanes a, Lanes b) {
  const Lanes result = subtract ? a - b : a + b;
  if (subtract) return is_unsigned ? (~a & b) | (~(a ^ b) & result) : (a ^ b) & (a ^ result);
  return is_unsigned ? (a & b) | ((a | b) & ~result) : (a ^ result) & (b ^ result);
}
// The bits of a number, or for a negative one those of -x - 1.
template <bool is_unsigned, class Lanes>
[[gnu::always_inline]] inline Lanes Bits(Lanes x) {
  return is_unsigned ? x : x ^ (Lanes{} - (x >> 63));
}
template <class Lanes>
[[gnu::always_inline]] inline uint64_t AnyBits(Lanes x) {
  uint64_t lanes[sizeof(Lanes) / 8], any = 0;
  std::memcpy(lanes, &x, sizeof(x));
  for (const auto lane : lanes) any |= lane;
  return any;
}
template <class Lanes>
[[gnu::always_inline]] inline Lanes LoadLanesAt(const std::byte* data, size_t row) {
  Lanes lanes;
  std::memcpy(&lanes, data + row * 8, sizeof(lanes));
  return lanes;
}

template <class Lanes, bool subtract, bool is_unsigned>
bool AnyLeaves(const std::byte* a, const std::byte* b, size_t rows) {
  constexpr size_t kLanes = sizeof(Lanes) / 8;
  Lanes any{};
  size_t row = 0;
  for (; row + kLanes <= rows; row += kLanes)
    any |= Leaves<subtract, is_unsigned>(LoadLanesAt<Lanes>(a, row), LoadLanesAt<Lanes>(b, row));
  uint64_t bits = AnyBits(any);
  for (; row < rows; ++row)
    bits |= Leaves<subtract, is_unsigned>(LoadLanesAt<uint64_t>(a, row), LoadLanesAt<uint64_t>(b, row));
  return bits >> 63;
}
template <class Lanes>
bool AnyLeaves(bool subtract, bool is_unsigned, const std::byte* a, const std::byte* b, size_t rows) {
  if (subtract) return is_unsigned ? AnyLeaves<Lanes, true, true>(a, b, rows) : AnyLeaves<Lanes, true, false>(a, b, rows);
  return is_unsigned ? AnyLeaves<Lanes, false, true>(a, b, rows) : AnyLeaves<Lanes, false, false>(a, b, rows);
}

template <class Lanes, bool is_unsigned>
std::pair<uint64_t, uint64_t> AllBits(const std::byte* a, const std::byte* b, size_t rows) {
  constexpr size_t kLanes = sizeof(Lanes) / 8;
  Lanes x{}, y{};
  size_t row = 0;
  for (; row + kLanes <= rows; row += kLanes) {
    x |= Bits<is_unsigned>(LoadLanesAt<Lanes>(a, row));
    y |= Bits<is_unsigned>(LoadLanesAt<Lanes>(b, row));
  }
  std::pair result{AnyBits(x), AnyBits(y)};
  for (; row < rows; ++row) {
    result.first |= Bits<is_unsigned>(LoadLanesAt<uint64_t>(a, row));
    result.second |= Bits<is_unsigned>(LoadLanesAt<uint64_t>(b, row));
  }
  return result;
}
}  // namespace
}  // namespace quixote::detail
