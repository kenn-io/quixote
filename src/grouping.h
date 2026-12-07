// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.
#pragma once
#include "kernels.h"
#include <algorithm>
#include <map>
#include "group_hash.h"
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
#include "swiss_table.h"
#endif

namespace quixote::detail {
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
using GroupHash = uint32_t;
inline uint32_t CombineGroupHashes(uint32_t previous, uint32_t hash) {
  return previous ^ (hash + 0x9e3779b9u + (previous << 6) + (previous >> 2));
}
#else
using GroupHash = uint64_t;

// Integer multiply/byte-swap and combine adapted from Arrow Hashing64 at the
// clean pin. Nulls use a distinct hash input; equality still checks validity.
inline uint64_t HashGroupKey(uint64_t previous, int64_t value, bool valid) {
  uint64_t hash = 0x9e3779b97f4a7c15ULL;
  if (valid) {
    const uint64_t x = static_cast<uint64_t>(value) * 11400714785074694791ULL;
    hash = __builtin_bswap64(x);
  }
  return previous ^ (hash + 0x9e3779b9UL + (previous << 6) + (previous >> 2));
}
#endif

// The lookup table stores one 64-bit lane per key. Wider values use local
// dictionary IDs, translated by value when contexts merge or spill. A decimal
// of at most 18 digits fits the lane and is its own key.
inline bool InternedGroupKey(Type type) {
  return type.has_byte_offsets() || (type.id() == TypeId::Decimal128 && type.precision() > 18);
}

struct GroupScratch {
  explicit GroupScratch(std::pmr::memory_resource* r) : keys(r), valid(r), hashes(r), ids(r) {}
  std::pmr::vector<int64_t> keys;
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<GroupHash> hashes;
  std::pmr::vector<uint32_t> ids;
};

// Dense payloads are independent of SwissTable slot order.
// Only the owning execution context mutates this state until final merging.
struct Vector;
struct SumFilter;
class GroupState {
 public:
  GroupState(std::pmr::memory_resource*, const BoundPlan& plan,
             std::pmr::memory_resource* key_storage);
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  void Map(std::span<const int64_t> keys, std::span<const uint8_t> valid,
           std::span<const uint32_t> hashes, std::span<uint32_t> ids);
#else
  uint32_t FindOne(int64_t value, uint8_t valid) {
    const auto hash = HashGroupKey(0, value, valid);
    if (slots_.empty()) Grow();
    auto slot = hash & (slots_.size() - 1);
    while (slots_[slot]) {
      const auto id = slots_[slot] - 1;
      if (keys_[id] == value && valid_[id] == valid) return id;
      slot = (slot + 1) & (slots_.size() - 1);
    }
    return Insert({&value, 1}, {&valid, 1}, hash, slot);
  }
  uint32_t FindOrInsert(std::span<const int64_t> key, std::span<const uint8_t> valid, uint64_t hash) {
    if (slots_.empty()) Grow();
    auto slot = hash & (slots_.size() - 1);
    while (slots_[slot]) {
      const auto id = slots_[slot] - 1;
      if (key_count_ == 1) {
        if (keys_[id] == key[0] && valid_[id] == valid[0]) return id;
      } else if (hashes_[id] == hash && std::equal(key.begin(), key.end(), Key(id).begin()) &&
                 std::equal(valid.begin(), valid.end(), Valid(id).begin())) return id;
      slot = (slot + 1) & (slots_.size() - 1);
    }
    return Insert(key, valid, hash, slot);
  }
#endif
  static constexpr size_t small_groups = 16;
  bool ReuseDecimalColumn(size_t aggregate);
  void AddDecimals(size_t aggregate, const Vector&, std::span<const uint32_t> ids);
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  // A nonempty, index-free integer state has strictly increasing, non-null keys.
  std::span<const int64_t> OrderedKeys() const {
    return slots_.empty() && distinct_bits_.empty() ? std::span<const int64_t>(keys_) : std::span<const int64_t>{};
  }
  bool CoversDistinct(const GroupState& other) const {
    return !distinct_bits_.empty() && (other.size() == 0 ||
        (!other.distinct_bits_.empty() && distinct_base_ == other.distinct_base_ &&
         distinct_bits_.size() >= other.distinct_bits_.size()));
  }
  bool BufferDistinct(std::span<const Column>, uint64_t begin, uint64_t count, Selection, size_t row_limit);
  void AppendPacked(std::span<const uint64_t> words) {
    packed_rows_.insert(packed_rows_.end(), words.begin(), words.end());
  }
  bool PackDistinct(const GroupState& source, std::span<const uint32_t> rows,
                    std::pmr::vector<uint64_t>& tuples);
  void CountPackedPrefixes(std::span<uint64_t> tuples, size_t tuple_width);
  void CountPrefixes(const GroupState& distinct, size_t begin);
  bool AccumulateNarrowSum(std::span<const Column>, uint64_t begin, uint64_t count, bool filtered);
  void ExpandOrderedSums();
  void PruneOrderedRange(size_t begin, const SumFilter&);
  bool compact_sums() const { return compact_sums_; }
  int64_t OrderedSum(size_t id) const { return static_cast<int64_t>(accumulators_[id].sum); }
  bool AccumulateDense(std::span<const Column>, uint64_t begin, uint64_t count, Selection, uint64_t byte_limit);
  void MoveBitmapTo(GroupState& empty);
  void MaterializeDistinct();
  Batch EmitDistinct(const std::shared_ptr<QueryBudget>&, size_t begin, size_t words) const;
  size_t DistinctWords() const { return distinct_bits_.size(); }
  void MergeDistinctWords(const GroupState&, size_t begin, size_t count);
  // Counter overflow found while merging a range: key offset and amount.
  using DenseCarries = std::pmr::vector<std::pair<size_t, uint64_t>>;
  // Merges `count` bitmap words of `other` from `begin`. It writes only that
  // range, so threads may merge disjoint ranges at once. Returns how many keys
  // became present and appends the overflow; pass both to FinishDistinctRange
  // while no other thread uses this state.
  size_t MergeDistinctRange(const GroupState& other, size_t begin, size_t count, DenseCarries& carries);
  void FinishDistinctRange(size_t added, const DenseCarries& carries);
  int64_t InternKey(std::string_view text);
  struct KeyRange { int64_t low, high; size_t begin, end; };
  std::span<const KeyRange> KeyRanges() const { return ranges_; }
  bool MapFixedKeys(std::span<const Column>, uint64_t begin, uint64_t count, Selection);
  bool MapBytePairs(std::span<const Column>, uint64_t begin, uint64_t count, Selection);
#endif
  using Buckets = std::pmr::vector<std::pmr::vector<uint32_t>>;
  void Partition(std::size_t begin, std::size_t count, Buckets&, size_t prefix = 0) const;
  static const Schema& SpillSchema(const BoundPlan&);
  size_t SpillExtent() const;
  Batch EncodePartials(const std::shared_ptr<QueryBudget>&, const Schema& frame_schema, size_t& position, size_t max_rows,
                       size_t byte_target, size_t prefix = 0) const;
  static void PartitionPartials(const Batch&, unsigned level, Buckets&);
  void MergePartials(const Batch&);
  void Merge(const GroupState&, std::size_t begin, std::size_t count,
             std::span<const uint32_t> selected = {});
  void MergeRow(size_t destination, const GroupState& source, size_t row);
  void Reset();
  void DropLookup();
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  std::size_t size() const { return keys_.size() / key_count_; }
#else
  std::size_t size() const { return compact_sums_ ? keys_.size() : distinct_bits_.empty() ? hashes_.size() + packed_rows_.size() : distinct_count_; }
#endif
  std::span<const int64_t> Key(std::size_t id) const { return std::span(keys_).subspan(id * key_count_, key_count_); }
  std::span<const uint8_t> Valid(std::size_t id) const { return std::span(valid_).subspan(id * key_count_, key_count_); }
  std::span<Accumulator> accumulators() { return accumulators_; }
  std::span<const Accumulator> accumulators() const { return accumulators_; }
  DecimalSum& Decimal(std::size_t id, std::size_t aggregate) {
    return decimal_sums_[id * decimal_count_ + decimal_indices_[aggregate]];
  }
  const DecimalSum& Decimal(std::size_t id, std::size_t aggregate) const {
    return decimal_sums_[id * decimal_count_ + decimal_indices_[aggregate]];
  }
  GroupScratch scratch;
  StringPool strings;
  AggregateStorage aggregate_storage;
  const BoundPlan& plan;
 private:
#if defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  struct Lookup {
    explicit Lookup(std::pmr::memory_resource* resource)
        : table(resource), temp(resource, 8 * SwissTable::kMiniBatchLength) {}
    SwissTable table;
    swiss_util::TempVectorStack temp;
  };

  void MapMinibatch(std::span<const int64_t> keys, std::span<const uint8_t> valid,
                    std::span<const uint32_t> hashes, std::span<uint32_t> ids);
  std::optional<Lookup> lookup_;
#else
  uint32_t Insert(std::span<const int64_t>, std::span<const uint8_t>, uint64_t hash, std::size_t slot);
  uint32_t Append(std::span<const int64_t>, std::span<const uint8_t>, uint64_t hash);
  void Grow();
#endif
  std::pmr::memory_resource* resource_;
  std::size_t key_count_, aggregate_count_;
  std::pmr::vector<int64_t> keys_;
  std::pmr::vector<uint8_t> valid_;
  std::pmr::vector<Accumulator> accumulators_;
  std::pmr::vector<GroupHash> hashes_;
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
  std::pmr::vector<uint32_t> slots_;
  std::pmr::vector<uint64_t> distinct_bits_;
  std::pmr::vector<uint16_t> dense_counts_;
  // Only keys reaching 65536 contributions need a high part.
  std::pmr::map<size_t, uint64_t> count_carries_;
  uint64_t DenseCount(size_t offset) const {
    const uint64_t low = dense_counts_[offset];
    if (count_carries_.empty()) return low;
    const auto it = count_carries_.find(offset);
    return it == count_carries_.end() ? low : low + it->second;
  }
  int64_t distinct_base_ = 0;
  size_t distinct_count_ = 0;
  // Deferred distinct tuples follow the indexed rows in Partition and Merge.
  std::pmr::vector<uint64_t> packed_rows_;
  bool compact_sums_ = false;
  std::pmr::vector<KeyRange> ranges_;
  struct InternEntry {
    uint32_t id = 0, length = 0;
    char bytes[24]{};
  };
  std::pmr::vector<InternEntry> intern_cache_;
#endif
  std::pmr::vector<std::size_t> decimal_indices_;
  std::pmr::vector<DecimalSum> decimal_sums_;
  std::size_t decimal_count_ = 0;
};
// Keep the downstream predicate in place. For sparse HAVING results the
// group publisher can avoid constructing rows that the next stage discards.
struct SumFilter {
  Int128 constant;
  unsigned outcomes;  // bits for sum less than, equal to, or greater than the constant

  bool Accepts(Int128 value) const {
    const int comparison = (value > constant) - (value < constant);
    return outcomes & (1u << (1 + comparison));
  }
  static std::optional<SumFilter> Bind(const BoundPlan&, const BoundPlan*);
  std::optional<Batch> Reduce(const std::shared_ptr<QueryBudget>&, BudgetResource*,
                              const GroupState&, size_t begin, size_t count) const;
};
}  // namespace quixote::detail
