// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory_resource>

#include "quixote/error.h"
#include "raw_array.h"

// Hash tables that find the rows which a set does not have yet: see DistinctParts. Most are for one pass. They are filled with
// the rows of the set and then see the new ones, and the next pass forgets all of it and uses the same memory.
namespace quixote::detail {

// Rows come in blocks of at most so many.
inline constexpr size_t kDistinctBlockRows = 256;

// All bits of a hash are well mixed. The top ones choose a partition, at most so many of them, and those after them a slot.
inline constexpr unsigned kPartitionHashBits = 10;
inline uint64_t HashNumber(uint64_t number) noexcept {
  const auto product = static_cast<__uint128_t>(number ^ 0xa0761d6478bd642fULL) * 0xe7037ed1a0b428dbULL;
  return static_cast<uint64_t>(product) ^ static_cast<uint64_t>(product >> 64);
}
inline uint64_t HashPair(uint64_t key, uint64_t value) noexcept { return HashNumber(HashNumber(key) + value); }

// The slots of both tables below. Every other one stays empty, so most rows find their place at the first look. In a dense table
// it is one in four.
template <class Slot>
class DistinctSlots {
 public:
  explicit DistinctSlots(std::pmr::memory_resource* resource, bool dense = false) : slots_(resource), dense_(dense) {}
  static uint64_t BytesFor(size_t rows) { return 2 * std::max(rows, kFewest) * sizeof(Slot); }
  // So many rows have room.
  size_t room() const { return dense_ ? slots_.size() / 4 * 3 : slots_.size() / 2; }
  uint64_t bytes() const { return slots_.capacity() * sizeof(Slot); }
  // Until the next Reset it has no room.
  void Release() { slots_.Release(); }

 protected:
  void Clear(size_t rows) {
    const size_t slots = dense_ ? std::max(rows, kFewest) / 3 * 4 + 4 : 2 * std::max(rows, kFewest);
    if (slots > slots_.capacity()) slots_ = RawArray<Slot>(slots_.resource());  // The old and the new ones are never there together.
    slots_.resize_uninitialized(slots);
    std::memset(slots_.data(), 0, slots * sizeof(Slot));
  }
  size_t First(uint64_t hash) const {
    return static_cast<size_t>(static_cast<__uint128_t>(hash << kPartitionHashBits) * slots_.size() >> 64);
  }
  size_t After(size_t at) const { return at + 1 == slots_.size() ? 0 : at + 1; }
  // A table that is larger than the cache waits for memory with nearly each row, unless it asks for several slots ahead.
  template <class Hash>
  void Prefetch(size_t count, Hash hash_at) const {
    if (slots_.size() * sizeof(Slot) < kPrefetchFrom) return;
    for (size_t i = 0; i < count; ++i) __builtin_prefetch(slots_.data() + First(hash_at(i)), 1);
  }

  RawArray<Slot> slots_;

 private:
  const bool dense_;
  static constexpr size_t kFewest = 1024, kPrefetchFrom = 256 << 10;
};

// A slot has the number itself, so a look reads one place in memory. Zero is an empty slot.
class NumberLookup : public DistinctSlots<int64_t> {
 public:
  using DistinctSlots::DistinctSlots;
  void Reset(size_t rows) {
    Clear(rows);
    zero_ = false;
  }
  // Adds a block of numbers that are all new.
  void AddDifferent(const int64_t* numbers, size_t count) {
    Prefetch(count, [&](size_t i) { return HashNumber(numbers[i]); });
    for (size_t i = 0; i < count; ++i) {
      const int64_t number = numbers[i];
      size_t at = First(HashNumber(number));
      while (slots_[at]) at = After(at);
      slots_[at] = number;  // A zero changes nothing here.
      zero_ |= !number;
    }
  }
  // Moves the new ones to the front of the block and returns how many these are.
  size_t AddNew(int64_t* numbers, size_t count) {
    Prefetch(count, [&](size_t i) { return HashNumber(numbers[i]); });
    auto* const slots = slots_.data();
    std::array<int64_t, kDistinctBlockRows> later;
    size_t found = 0, left = 0;
    bool zero = false;
    // Nobody can predict whether a number is new, so there is no branch for it.
    for (size_t i = 0; i < count; ++i) {
      const int64_t number = numbers[i];
      auto& slot = slots[First(HashNumber(number))];
      const int64_t there = slot;
      slot = there ? there : number;
      numbers[found] = number;
      found += !there & (number != 0);
      later[left] = number;
      left += (there != 0) & (there != number) & (number != 0);
      zero |= !number;
    }
    for (size_t i = 0; i < left; ++i) {
      const int64_t number = later[i];
      size_t at = First(HashNumber(number));
      do at = After(at);
      while (slots[at] && slots[at] != number);
      if (slots[at]) continue;
      slots[at] = number;
      numbers[found++] = number;
    }
    if (zero && !zero_) numbers[found++] = 0;
    zero_ |= zero;
    return found;
  }

 private:
  bool zero_ = false;
};

// For rows of two words. A slot has 32 bits of the hash and the place of the row, so only rows that are probably equal are read.
// `Row` says how to hash and to compare them.
template <class Row>
class RowLookup : public DistinctSlots<uint64_t> {
 public:
  explicit RowLookup(std::pmr::memory_resource* resource, bool dense = false) : DistinctSlots(resource, dense), blocks_(resource) {}
  void Reset(size_t rows) {
    Clear(rows);
    blocks_.resize(0);
  }
  // As for numbers. All blocks stay where they are until the next Reset.
  void AddDifferent(const Row* rows, size_t count) {
    const uint64_t place = AddBlock(rows);
    Prefetch(count, [&](size_t i) { return rows[i].Hash(); });
    for (size_t i = 0; i < count; ++i) {
      const uint64_t hash = rows[i].Hash();
      size_t at = First(hash);
      while (slots_[at]) at = After(at);
      slots_[at] = Slot(hash, place + i);
    }
  }
  size_t AddNew(Row* rows, size_t count) {
    const uint64_t place = AddBlock(rows);
    Prefetch(count, [&](size_t i) { return rows[i].Hash(); });
    auto* const slots = slots_.data();
    std::array<Row, kDistinctBlockRows> later;
    std::array<uint64_t, kDistinctBlockRows> later_hashes;
    size_t found = 0, left = 0;
    for (size_t i = 0; i < count; ++i) {
      const Row row = rows[i];
      const uint64_t hash = row.Hash();
      auto& slot = slots[First(hash)];
      const uint64_t there = slot;
      slot = there ? there : Slot(hash, place + found);
      rows[found] = row;
      found += !there;
      later[left] = row;
      later_hashes[left] = hash;
      left += there != 0;
    }
    for (size_t i = 0; i < left; ++i) {
      const Row row = later[i];
      const uint64_t hash = later_hashes[i];
      for (size_t at = First(hash);; at = After(at)) {
        const uint64_t there = slots[at];
        if (!there) {
          slots[at] = Slot(hash, place + found);
          rows[found++] = row;
          break;
        }
        if (there >> 32 == static_cast<uint32_t>(hash) && At(static_cast<uint32_t>(there)).Equals(row)) break;
      }
    }
    return found;
  }

  // For a table that stays when the pass is over. The rows that were new move behind the others of the set. Both places count all
  // rows that the blocks before them can have.
  void Move(uint64_t hash, size_t from, size_t to) {
    size_t at = First(hash);
    while (slots_[at] != Slot(hash, from + 1)) at = After(at);
    slots_[at] = Slot(hash, to + 1);
  }
  // Then these are the blocks from `first` on, `count` in all.
  void SetBlocks(size_t first, size_t count, auto block) {
    blocks_.resize(first);
    for (size_t i = first; i < count; ++i) blocks_.push_back(block(i));
  }

 private:
  static uint64_t Slot(uint64_t hash, uint64_t place) { return hash << 32 | place; }
  const Row& At(uint32_t place) const { return blocks_[(place - 1) / kDistinctBlockRows][(place - 1) % kDistinctBlockRows]; }
  // The place of its first row. They count from one, because zero is an empty slot.
  uint64_t AddBlock(const Row* rows) {
    if (blocks_.size() == UINT32_MAX / kDistinctBlockRows) throw EngineError(ErrorCode::ResourceLimit, "too many distinct values");
    blocks_.push_back(rows);
    return (blocks_.size() - 1) * kDistinctBlockRows + 1;
  }
  RawArray<const Row*> blocks_;
};

}  // namespace quixote::detail
