// SPDX-License-Identifier: MIT
#pragma once
#include "utf8_check.h"
#include <algorithm>
#include <cstring>

// The lookup algorithm of Keiser and Lemire, "Validating UTF-8 In Less Than One
// Instruction Per Byte" (2021). Three table lookups on the nibbles of adjacent
// bytes classify every two-byte error. Longer sequences then only need the count
// of their continuation bytes.
// Like the simdutf library, which implements the algorithm for many processors,
// this works on blocks of 64 bytes and leaves ASCII blocks early.
namespace quixote::detail::utf8_block {
inline constexpr uint8_t too_short = 1, too_long = 2, overlong_3 = 4, too_large = 8, surrogate = 16,
                         overlong_2 = 32, too_large_1000 = 64, overlong_4 = 64, two_conts = 128;
inline constexpr uint8_t carry = too_short | too_long | two_conts;
alignas(16) inline constexpr uint8_t first_high[16] = {
    too_long, too_long, too_long, too_long, too_long, too_long, too_long, too_long,
    two_conts, two_conts, two_conts, two_conts, too_short | overlong_2, too_short,
    too_short | overlong_3 | surrogate, too_short | too_large | too_large_1000 | overlong_4};
alignas(16) inline constexpr uint8_t first_low[16] = {
    carry | overlong_3 | overlong_2 | overlong_4, carry | overlong_2, carry, carry, carry | too_large,
    carry | too_large | too_large_1000, carry | too_large | too_large_1000, carry | too_large | too_large_1000,
    carry | too_large | too_large_1000, carry | too_large | too_large_1000, carry | too_large | too_large_1000,
    carry | too_large | too_large_1000, carry | too_large | too_large_1000,
    carry | too_large | too_large_1000 | surrogate, carry | too_large | too_large_1000, carry | too_large | too_large_1000};
alignas(16) inline constexpr uint8_t second_high[16] = {
    too_short, too_short, too_short, too_short, too_short, too_short, too_short, too_short,
    too_long | overlong_2 | two_conts | overlong_3 | too_large_1000 | overlong_4,
    too_long | overlong_2 | two_conts | overlong_3 | too_large,
    too_long | overlong_2 | two_conts | surrogate | too_large, too_long | overlong_2 | two_conts | surrogate | too_large,
    too_short, too_short, too_short, too_short};

// Bytes from 32 - n on keep the first n bytes of a vector.
alignas(32) inline constexpr uint8_t keep[64] = {
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255};
// Bytes from 32 - n on clear them.
alignas(32) inline constexpr uint8_t clear[64] = {
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255};
inline constexpr size_t block = 64;

template <class V>
struct Checker {
  using Vec = typename V::Vec;
  static constexpr size_t vectors = block / V::size;
  Vec error = V::Zero(), previous = V::Zero();
  void Add(const Vec* input) {
    auto all = input[0];
    for (size_t i = 1; i < vectors; ++i) all = V::Or(all, input[i]);
    if (!V::AnyHighBit(all)) {
      // ASCII needs only the check that no character is open before it.
      error = V::Or(error, V::Incomplete(previous));
      previous = V::Zero();
      return;
    }
    auto longer = V::SubtractClamped(previous, 0xdf);
    for (size_t i = 0; i < vectors; ++i) longer = V::Or(longer, V::SubtractClamped(input[i], 0xdf));
    const bool short_text = !V::Any(longer);
    for (size_t i = 0; i < vectors; ++i) {
      error = V::Or(error, short_text ? TwoByteErrors(input[i]) : Errors(input[i]));
      previous = input[i];
    }
  }
  // For text whose characters have at most two bytes. A continuation byte must
  // follow every first byte and nothing else. C0 and C1 begin overlong forms.
  // Like Errors, report them at the second byte, which may be in another block.
  Vec TwoByteErrors(Vec input) const {
    const auto prev1 = V::template Previous<1>(input, previous);
    return V::Or(V::Xor(V::Continuation(input), V::AtLeast(prev1, 0xc0)), V::Equal(V::And(prev1, V::Splat(0xfe)), 0xc0));
  }
  Vec Errors(Vec input) const {
    const auto prev1 = V::template Previous<1>(input, previous);
    const auto special = V::And(V::And(V::Lookup(first_high, V::High(prev1)), V::Lookup(first_low, V::Low(prev1))),
                                V::Lookup(second_high, V::High(input)));
    const auto third = V::SubtractClamped(V::template Previous<2>(input, previous), 0xe0 - 0x80);
    const auto fourth = V::SubtractClamped(V::template Previous<3>(input, previous), 0xf0 - 0x80);
    return V::Xor(V::And(V::Or(third, fourth), V::Splat(0x80)), special);
  }
  bool Valid() const { return !V::Any(V::Or(error, V::Incomplete(previous))); }
};

template <class V>
bool Valid(const uint8_t* data, size_t size, size_t readable) noexcept {
  Checker<V> checker;
  typename V::Vec input[block / V::size];
  size_t i = 0;
  for (; i + block <= size; i += block) {
    for (size_t k = 0; k < block; k += V::size) input[k / V::size] = V::Load(data + i + k);
    checker.Add(input);
  }
  if (const auto left = size - i) {
    // Zeros follow the last byte, in place or in a copy at the end of the memory.
    alignas(V::size) uint8_t tail[block] = {};
    const bool in_place = i + block <= readable;
    if (!in_place) std::memcpy(tail, data + i, left);
    for (size_t k = 0; k < block; k += V::size)
      input[k / V::size] = in_place ? V::And(V::Load(data + i + k), V::Load(keep + 32 - (left > k ? std::min(left - k, V::size) : 0)))
                                    : V::Load(tail + k);
    checker.Add(input);
  }
  return checker.Valid();
}

// The last block ends where the text does. So only the first one can have bytes that do not count.
template <class V>
bool ValidWithout(uint8_t excluded, const uint8_t* data, size_t begin, size_t size) noexcept {
  Checker<V> checker;
  auto found = V::Zero();
  typename V::Vec input[block / V::size];
  // Looks at each block at once: a text can go on for long after the first byte that decides.
  const auto fails = [&] {
    for (const auto& v : input) found = V::Or(found, V::Equal(v, excluded));
    checker.Add(input);
    return V::Any(V::Or(found, checker.error));
  };
  if (const auto left = (size - begin) % block) {
    alignas(V::size) uint8_t copy[block] = {};
    const auto* from = copy;
    if (begin + left >= block) from = data + begin + left - block;
    else std::memcpy(copy + block - left, data + begin, left);
    const size_t before = block - left;
    for (size_t k = 0; k < block; k += V::size)
      input[k / V::size] = V::And(V::Load(from + k), V::Load(clear + 32 - (before > k ? std::min(before - k, V::size) : 0)));
    if (fails()) return false;
    begin += left;
  }
  for (; begin < size; begin += block) {
    for (size_t k = 0; k < block; k += V::size) input[k / V::size] = V::Load(data + begin + k);
    if (fails()) return false;
  }
  return checker.Valid();
}

template <class V>
bool ValidPlain(const uint8_t* page, const uint32_t* offsets, size_t count, size_t end, size_t limit) noexcept {
  if (!count) return true;
  bool valid = true;
  size_t run = offsets[0];
  for (size_t i = 0; i < count; ++i) {
    const size_t next = i + 1 < count ? offsets[i + 1] : end;
    if (!((next - offsets[i] - 4) & 0x80808080)) continue;
    valid &= Valid<V>(page + run, offsets[i] - run, limit - run);
    run = offsets[i] + 4;
  }
  return valid & Valid<V>(page + run, end - run, limit - run);
}
}
