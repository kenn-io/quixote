// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <vector>

#include "grouping.h"

namespace quixote::detail {

// How often each number of a partition occurs, for a partition whose rows are all there. A number lies beside its count, so
// a row reads one place of the memory. SwissTable reads three: its own block, and the number and the count of the group it
// finds there. docs/design/group-index.md says when each of them is used.
class NumberCounts {
 public:
  // The place of a number comes from the upper bits of its hash.
  static uint32_t Hash(int64_t number) {
    return static_cast<uint32_t>(MixRadixHash64(RadixStepHash(0, RadixNumericLaneHash(number, true))));
  }

  // A hash of 32 bits can choose from 2^32 slots.
  static constexpr size_t kMostNumbers = size_t{1} << 31;

  // What a table for so many numbers takes.
  static size_t Bytes(size_t numbers) { return SlotsFor(numbers) * sizeof(Slot); }

  // Too small a guess of how many numbers come costs time only.
  NumberCounts(std::pmr::memory_resource* resource, size_t numbers) : slots_(SlotsFor(numbers), resource) {}

  // Makes room for so many more numbers. Call it before they come.
  void Expect(size_t numbers) {
    const size_t size = SlotsFor(numbers_ + numbers);
    if (size <= slots_.size()) return;
    std::pmr::vector<Slot> last(size, slots_.get_allocator());
    last.swap(slots_);
    numbers_ = 0;
    for (const auto& slot : last) if (slot.count) Add(Hash(slot.number), slot.number, slot.count);
  }

  void Prefetch(uint32_t hash) const { __builtin_prefetch(slots_.data() + Place(hash), 1); }

  // `count` is not zero.
  void Add(uint32_t hash, int64_t number, uint64_t count) {
    size_t at = Place(hash);
    while (slots_[at].count && slots_[at].number != number) at = (at + 1) & (slots_.size() - 1);
    numbers_ += !slots_[at].count;
    slots_[at].number = number;
    slots_[at].count += count;
  }

  size_t size() const { return numbers_; }

  // The two calls below go through so many slots at most, from `at` on, and move it. The numbers stay where they are
  // meanwhile, unless one is added. Both return whether there are more slots.

  // Calls `take` with each number that occurs at least so many times, and with its count.
  bool Each(size_t& at, size_t slots, uint64_t least, auto take) const {
    const size_t end = slots_.size() - at > slots ? at + slots : slots_.size();
    for (; at < end; ++at) if (slots_[at].count >= least) take(slots_[at].number, slots_[at].count);
    return at < slots_.size();
  }

  // Adds up how many numbers have each count. The first place is not for numbers, and the last one is for all counts from
  // there on.
  using ByCount = std::array<uint32_t, 64>;  // A partition has fewer groups than that can count.
  bool CountNumbers(size_t& at, size_t slots, ByCount& numbers) const {
    const size_t end = slots_.size() - at > slots ? at + slots : slots_.size();
    // Most counts are small, so neighbors add to different arrays: the next one need not wait for the last. A free slot
    // counts too, because a test for it would often guess wrong.
    std::array<ByCount, 4> parts{};
    for (; at < end; ++at) ++parts[at % 4][std::min<uint64_t>(slots_[at].count, numbers.size() - 1)];
    for (size_t i = 0; i < numbers.size(); ++i) numbers[i] += parts[0][i] + parts[1][i] + parts[2][i] + parts[3][i];
    return at < slots_.size();
  }

 private:
  struct Slot { int64_t number = 0; uint64_t count = 0; };  // It is free if the count is zero.

  // At most three quarters of the slots are taken.
  static size_t SlotsFor(size_t numbers) { return std::bit_ceil(std::max<size_t>(1024, numbers + numbers / 3 + 1)); }
  size_t Place(uint32_t hash) const { return hash >> (32 - std::countr_zero(slots_.size())); }

  std::pmr::vector<Slot> slots_;
  size_t numbers_ = 0;
};

}  // namespace quixote::detail
