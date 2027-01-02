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

// How many rows of a partition have each hash of 32 bits. Keys can share a hash, so this is the most rows that one of them can
// have. It takes eight bytes for each hash, where a group takes many times that. A hash can also have a mark.
class HashCounts {
 public:
  static size_t Bytes(size_t hashes) { return SlotsFor(hashes) * sizeof(Slot); }
  // Too small a guess of how many hashes come costs time only.
  HashCounts(std::pmr::memory_resource* resource, size_t hashes) : slots_(SlotsFor(hashes), resource) {}

  // Makes room for so many more hashes. Call it before they come, and before any has a mark.
  void Expect(size_t hashes) {
    const size_t size = SlotsFor(hashes_ + hashes);
    if (size <= slots_.size()) return;
    std::pmr::vector<Slot> last(size, slots_.get_allocator());
    last.swap(slots_);
    hashes_ = 0;
    for (const auto& slot : last) if (slot.count()) Add(slot.hash, slot.count());
  }
  void Prefetch(uint32_t hash) const { __builtin_prefetch(slots_.data() + Place(hash), 1); }
  // `count` is not zero. kMany stands for that and all larger counts.
  static constexpr uint32_t kMany = UINT32_MAX >> 1;
  void Add(uint32_t hash, uint64_t count) {
    auto& slot = slots_[Find(hash)];
    hashes_ += !slot.count();
    slot.hash = hash;
    slot.word = (slot.word & kMark) | static_cast<uint32_t>(std::min(slot.count() + count, uint64_t{kMany}));
  }
  bool Marked(uint32_t hash) const { return slots_[Find(hash)].word & kMark; }

  // The two calls below go through so many slots at most, from `at` on, and move it. Both return whether there are more.

  // Adds up how many hashes have each count. The first place is not for hashes, and the last one is for all counts from there on.
  using ByCount = std::array<uint32_t, 1024>;
  bool CountHashes(size_t& at, size_t slots, ByCount& hashes) const {
    const size_t end = slots_.size() - at > slots ? at + slots : slots_.size();
    for (; at < end; ++at) ++hashes[std::min<size_t>(slots_[at].count(), hashes.size() - 1)];
    return at < slots_.size();
  }
  // Marks each hash for which `mark` returns true for it and its count.
  bool Mark(size_t& at, size_t slots, auto mark) {
    const size_t end = slots_.size() - at > slots ? at + slots : slots_.size();
    for (; at < end; ++at) {
      auto& slot = slots_[at];
      if (const uint32_t count = slot.count()) slot.word = count | (mark(slot.hash, count) ? kMark : 0);
    }
    return at < slots_.size();
  }

 private:
  static constexpr uint32_t kMark = kMany + 1;
  // No bit fields: to clear a table of them, GCC 14 goes over it three times at -O3, and it is often larger than the cache.
  struct Slot {
    uint32_t hash = 0;
    uint32_t word = 0;  // The count, and above it the mark. The slot is free if the count is zero.
    uint32_t count() const { return word & kMany; }
  };
  // At most three quarters of the slots are taken.
  static size_t SlotsFor(size_t hashes) { return std::bit_ceil(std::max<size_t>(1024, hashes + hashes / 3 + 1)); }
  size_t Place(uint32_t hash) const { return hash >> (32 - std::countr_zero(slots_.size())); }
  // The slot of a hash, or the free one where it belongs.
  size_t Find(uint32_t hash) const {
    size_t at = Place(hash);
    while (slots_[at].count() && slots_[at].hash != hash) at = (at + 1) & (slots_.size() - 1);
    return at;
  }
  std::pmr::vector<Slot> slots_;
  size_t hashes_ = 0;
};

}  // namespace quixote::detail
