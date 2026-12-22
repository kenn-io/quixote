// SPDX-License-Identifier: MIT
#pragma once
#include "utf8_check.h"
#include <cstring>

// The lookup algorithm of Keiser and Lemire, "Validating UTF-8 In Less Than One
// Instruction Per Byte" (2021). Three table lookups on the nibbles of adjacent
// bytes classify every two-byte error. Longer sequences then only need the count
// of their continuation bytes.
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

template <class V>
struct Checker {
  using Vec = typename V::Vec;
  Vec error = V::Zero(), previous = V::Zero(), incomplete = V::Zero();
  void Add(Vec input) {
    const auto prev1 = V::template Previous<1>(input, previous);
    const auto special = V::And(V::And(V::Lookup(first_high, V::High(prev1)), V::Lookup(first_low, V::Low(prev1))),
                                V::Lookup(second_high, V::High(input)));
    const auto third = V::SubtractClamped(V::template Previous<2>(input, previous), 0xe0 - 0x80);
    const auto fourth = V::SubtractClamped(V::template Previous<3>(input, previous), 0xf0 - 0x80);
    error = V::Or(error, V::Xor(V::And(V::Or(third, fourth), V::Splat(0x80)), special));
    incomplete = V::Incomplete(input);
    previous = input;
  }
  void Block(const uint8_t* p) {
    // Four vectors at a time. Text without a high bit needs only the check that
    // the block before it did not end inside a character.
    Vec v[4];
    for (int i = 0; i < 4; ++i) v[i] = V::Load(p + i * V::size);
    if (!V::AnyHighBit(V::Or(V::Or(v[0], v[1]), V::Or(v[2], v[3])))) {
      error = V::Or(error, incomplete);
      incomplete = V::Zero();
      previous = v[3];
      return;
    }
    for (const auto& part : v) Add(part);
  }
  bool Valid() const { return !V::Any(V::Or(error, incomplete)); }
};

template <class V>
bool Valid(const uint8_t* data, size_t size) noexcept {
  constexpr size_t block = 4 * V::size;
  Checker<V> checker;
  size_t i = 0;
  for (; i + block <= size; i += block) checker.Block(data + i);
  if (i < size) {
    alignas(V::size) uint8_t tail[block] = {};
    std::memcpy(tail, data + i, size - i);
    checker.Block(tail);
  }
  return checker.Valid();
}
}
