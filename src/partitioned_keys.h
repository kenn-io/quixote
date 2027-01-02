// SPDX-License-Identifier: MIT
#pragma once
#include <bit>
#include <span>
#include <vector>

#include "raw_array.h"
#include "swiss_table.h"

namespace quixote::detail {
// The first and the last row of the build side that has a key.
struct Chain { uint32_t first, last; };

// Makes the table for the keys of a join's build side with several threads. The rows are divided by the upper
// bits of their hashes, so that each part has all rows of its keys and needs no lock:
//  1. Sort: a task for each range of rows sorts them by part.
//  2. Build: a task for each part makes a table for its keys, and links the rows that share one.
//  3. Merge: a task for each part puts its table into the one table that the join looks keys up in.
// Each step needs the one before to be finished. A part visits its rows in the order of the input, so the rows of a key
// are linked in that order, as if one thread had inserted all of them.
class PartitionedKeys {
 public:
  static constexpr uint32_t kNone = UINT32_MAX;
  static constexpr uint32_t kBatch = SwissTable::kMiniBatchLength;

  explicit PartitionedKeys(std::pmr::memory_resource* r) : entries_(r), starts_(r), parts_(r), ranges_(r) {}

  // Each range is given by its end. The parts are 2 to the power of `bits`.
  void Begin(std::span<const uint32_t> range_ends, int bits) {
    bits_ = bits;
    ranges_.assign(range_ends.begin(), range_ends.end());
    entries_.resize_uninitialized(ranges_.back());
    starts_.assign(ranges_.size() << bits, 0);
    parts_.reserve(size_t{1} << bits);
    for (size_t part = 0; part < size_t{1} << bits; ++part) parts_.emplace_back(entries_.resource());
  }
  size_t ranges() const { return ranges_.size(); }
  size_t parts() const { return parts_.size(); }

  // `hashes` has the hash of each row of the range, or zero for a row that no key can match.
  void Sort(size_t range, std::span<const uint32_t> hashes) {
    const uint32_t first = Begins(range);
    auto* const ends = &starts_[range * parts_.size()];
    for (const auto hash : hashes)
      if (hash) ++ends[PartOf(hash)];
    // From here on `ends` has the beginning of each part, and in the end that of the next one.
    uint32_t sum = first;
    for (size_t part = 0; part < parts_.size(); ++part) sum += std::exchange(ends[part], sum);
    for (uint32_t i = 0; i < hashes.size(); ++i)
      if (hashes[i]) entries_[ends[PartOf(hashes[i])]++] = {hashes[i], first + i};
  }

  // `same(a, b)` tells whether two rows have the same keys, and `over()` whether the query has ended. `next`
  // receives for each row the following one with its keys. Without it, only the first row of each is kept.
  template <class Scratch, class Same, class Over>
  void Build(size_t index, Scratch& s, uint32_t* next, Same same, Over over) {
    auto& part = parts_[index];
    struct Rows {
      Part& part;
      Same& same;
      const Entry* entries;
    };
    const auto equal = [](int n, const uint16_t* selection, const uint32_t* groups, uint32_t* mismatches,
                          uint16_t* out, void* opaque) {
      const auto& rows = *static_cast<Rows*>(opaque);
      uint32_t missed = 0;
      for (int i = 0; i < n; ++i) {
        const uint16_t lane = selection ? selection[i] : i;
        if (!rows.same(rows.entries[lane].row, rows.part.chains[groups[lane]].first)) out[missed++] = lane;
      }
      *mismatches = missed;
    };
    const auto append = [](int n, const uint16_t* selection, void* opaque) {
      const auto& rows = *static_cast<Rows*>(opaque);
      for (int i = 0; i < n; ++i) rows.part.chains.push_back({rows.entries[selection[i]].row, kNone});
    };
    for (size_t range = 0; range < ranges_.size(); ++range) {
      const auto* const ends = &starts_[range * parts_.size()];
      for (auto at = index ? ends[index - 1] : Begins(range); at < ends[index];) {
        if (over()) return;
        const auto n = std::min(kBatch, ends[index] - at);
        Rows rows{part, same, entries_.data() + at};
        for (uint32_t i = 0; i < n; ++i) s.hashes[i] = rows.entries[i].hash << bits_;
        part.table.prefetch_blocks(n, s.hashes.data());
        part.table.early_filter(n, s.hashes.data(), s.matches.data(), s.slots.data());
        part.table.find(n, s.hashes.data(), s.matches.data(), s.slots.data(), s.groups.data(), &s.workspace,
                        equal, &rows);
        uint32_t absent = 0;
        for (uint32_t i = 0; i < n; ++i)
          if (!swiss_util::GetBit(s.matches.data(), i)) s.absent[absent++] = i;
        part.table.map_new_keys(absent, s.absent.data(), s.hashes.data(), s.slots.data(), s.groups.data(), &s.workspace,
                                equal, append, &rows);
        for (uint32_t i = 0; next && i < n; ++i) {
          auto& chain = part.chains[s.groups[i]];
          const auto row = rows.entries[i].row;
          if (chain.last != kNone) {
            next[chain.last] = row;
            part.has_duplicates = true;
          }
          chain.last = row;
        }
        at += n;
      }
    }
  }

  // See SwissTable::init_for_merge.
  void BeginMerge(SwissTable& table, RawArray<Chain>& chains, uint64_t most_bytes) {
    entries_.Release();
    uint32_t groups = 0;
    for (auto& part : parts_) {
      part.first_group = groups;
      groups += part.table.num_inserted();
    }
    table.init_for_merge(groups, bits_, most_bytes);
    chains.resize_uninitialized(groups);
  }
  void Merge(size_t index, SwissTable& table, RawArray<Chain>& chains) {
    auto& part = parts_[index];
    std::copy(part.chains.begin(), part.chains.end(), chains.begin() + part.first_group);
    std::pmr::vector<Chain>(part.chains.get_allocator()).swap(part.chains);
    table.merge_part(part.table, index, bits_, part.first_group, part.overflow);
    part.table.cleanup();
  }
  void FinishMerge(SwissTable& table) {
    for (const auto& part : parts_) table.insert_overflow(part.overflow);
    Release();
  }

  bool HasDuplicates() const {
    return std::ranges::any_of(parts_, [](const Part& p) { return p.has_duplicates; });
  }

  // Frees all memory, also in the middle of the work.
  void Release() {
    entries_.Release();
    const auto r = entries_.resource();
    std::pmr::vector<uint32_t>(r).swap(starts_);
    std::pmr::vector<uint32_t>(r).swap(ranges_);
    std::pmr::vector<Part>(r).swap(parts_);
  }

 private:
  struct Entry { uint32_t hash, row; };
  struct Part {
    explicit Part(std::pmr::memory_resource* r) : table(r), chains(r), overflow(r) {}
    SwissTable table;
    std::pmr::vector<Chain> chains;
    std::pmr::vector<SwissTable::Overflow> overflow;
    uint32_t first_group = 0;
    bool has_duplicates = false;
  };
  uint32_t Begins(size_t range) const { return range ? ranges_[range - 1] : 0; }
  size_t PartOf(uint32_t hash) const { return hash >> (32 - bits_); }

  int bits_ = 0;
  RawArray<Entry> entries_;            // of each range, sorted by part
  std::pmr::vector<uint32_t> starts_;  // of each range, where each part ends in entries_
  std::pmr::vector<Part> parts_;
  std::pmr::vector<uint32_t> ranges_;
};
}  // namespace quixote::detail
