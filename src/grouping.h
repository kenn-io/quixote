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
#include "key_runs.h"
#include "short_texts.h"
#include "small_keys.h"
#include <algorithm>
#include <atomic>
#include <bit>
#include <functional>
#include <map>
#include <memory_resource>
#include <optional>
#include "group_hash.h"
#include "growth_room.h"
#include "swiss_table.h"

namespace quixote::detail {
inline uint64_t MixRadixHash64(uint64_t h) noexcept {
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdULL;
  h ^= h >> 33;
  return h;
}
inline uint64_t RadixStepHash(uint64_t previous, uint64_t lane_hash) noexcept {
  return previous ^ (lane_hash + 0x9e3779b97f4a7c15ULL + (previous << 6) + (previous >> 2));
}
inline uint64_t RadixNumericLaneHash(int64_t value, bool valid) noexcept {
  if (!valid) return 0x9e3779b97f4a7c15ULL;
  return __builtin_bswap64(static_cast<uint64_t>(value) * 11400714785074694791ULL);
}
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

// The lookup table stores one 64-bit lane per key. Wider values use local
// dictionary IDs, translated by value when contexts merge or spill. A decimal
// of at most 18 digits fits the lane and is its own key.
inline bool InternedGroupKey(Type type) {
  return type.has_byte_offsets() || (type.id() == TypeId::Decimal128 && type.precision() > 18);
}

// The strings that a text key's dictionary entries have in the pool of a state. A row looks its entry up here, and
// only the first row of an entry hashes and compares the text.
struct EntryStrings {
  explicit EntryStrings(std::pmr::memory_resource* r) : ids(r) {}
  // The address of a dictionary can be that of an earlier one, but a weak pointer tells them apart, and does not
  // keep the text of one that the scan is done with.
  std::weak_ptr<const NestedColumns> dictionary;
  std::pmr::vector<uint32_t> ids;  // From one; zero for an entry that no row had yet.
};

// The entries of a dictionary in the order of their texts, for MIN and MAX of a column whose rows are numbers of them.
struct EntryRanks {
  static constexpr uint16_t kNull = UINT16_MAX;
  EntryRanks(std::pmr::memory_resource* r, size_t place) : place(place), of_entry(r), entry_of(r) {}
  size_t place;  // Of the column in the input.
  std::weak_ptr<const NestedColumns> dictionary;
  uint64_t rows = 0;  // That have asked for it so far. It takes many to make up for the sort.
  bool given_up = false;  // There was no memory for it, or nobody can read all entries.
  std::pmr::vector<uint16_t> of_entry, entry_of;  // Empty before that.
};

struct GroupScratch {
  explicit GroupScratch(std::pmr::memory_resource* r)
      : keys(r), valid(r), hashes(r), rows_with_key(r), ids(r), entries(r), short_texts(r), small_keys(r), ranks(r), best_ranks(r) {}
  std::pmr::vector<int64_t> keys;
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<GroupHash> hashes;
  std::pmr::vector<uint32_t> rows_with_key;  // Of a batch for AccumulateDense, if it has others too.
  // After AccumulateGroups, the group of each row that it grouped, in the order of the selection.
  std::pmr::vector<uint32_t> ids;
  std::pmr::vector<EntryStrings> entries;  // Of each key, if a scan has handed over a dictionary.
  // That of a key if it is for the dictionary of `column`. See EntriesOf.
  EntryStrings* KnownEntries(size_t key, const Column& column) {
    if (key >= entries.size()) return nullptr;
    auto& known = entries[key];
    return !known.dictionary.owner_before(column.children) && !column.children.owner_before(known.dictionary) ? &known : nullptr;
  }
  std::pmr::vector<ShortTexts> short_texts;  // Of each key, if it comes as plain text.
  SmallKeys small_keys;
  std::pmr::vector<EntryRanks> ranks;  // Of each column with a dictionary that MIN or MAX reads.
  struct BestRank { uint32_t rank, rows; };
  std::pmr::vector<BestRank> best_ranks;  // Of each group in a batch.
  RunGauge run_gauge{64};  // When to look for neighboring rows with the same keys. A look reads 1,024 rows of a batch.
  // Whether two keys are single bytes or take few values, which both have a faster way than runs. The first batch finds
  // out.
  bool fast_pairs = true;
};

// A context can defer grouping high-cardinality integer rows until replay.
// Its partitions hold ordinary spill frames, so the groups already accumulated
// and the rows that follow them share the same merge and disk fallback.
// That is for queries with a spill directory which keep all groups, or whose
// rows may not all fit in memory. Where a query keeps few groups and there is
// room for all rows, RadixGroupState::Defer is faster and takes less memory.
class NumericPartitions {
 public:
  static bool Supports(const BoundPlan&);
  NumericPartitions(std::pmr::memory_resource*, std::shared_ptr<QueryBudget>, const BoundPlan&, size_t count);
  void Append(std::span<const Column>, uint64_t begin, uint64_t count, Selection);
  void Append(const Batch& partials);
  void Finish();
  // What so many more rows can allocate at most, whatever their keys are.
  uint64_t GrowthBytes(uint64_t rows) const;
  // What a frame takes, however many rows it has.
  uint64_t FrameBytes() const { return capacity_ + (max_rows_ + 1) * sizeof(int32_t); }

  struct Partition {
    explicit Partition(std::pmr::memory_resource* resource) : frames(resource) {}
    std::pmr::vector<Batch> frames;
    MutableBuffer storage;
    std::byte* data = nullptr;
    size_t bytes = 0, rows = 0;
  };
  std::pmr::vector<Partition> partitions;

 private:
  void Add(std::string_view key, std::span<const std::byte> record);
  void Seal(Partition&);
  static constexpr size_t max_keys = 2, max_values = 4, default_max_rows = 8192;
  const std::shared_ptr<QueryBudget> budget_;
  const BoundPlan& plan_;
  const size_t max_rows_;
  const size_t capacity_;
};

// Optional test overrides and counters for exercising direct integer
// partitioning and disk transitions deterministically on small fixtures.
// All overrides default to zero (production thresholds).
struct NumericPartitionTestHooks {
  std::atomic<uint64_t> headroom_per_context{0};
  std::atomic<size_t> max_rows{0};
  std::atomic<uint64_t> flush_bytes{0};
  std::atomic<uint64_t> replay_budget_cap{0};
  std::atomic<size_t> numeric_activations{0};
  std::atomic<size_t> input_flushes{0};
  std::atomic<size_t> buffered_disk_fallbacks{0};
  std::atomic<size_t> first_set_files{0}, last_set_files{0};  // what the sets of distinct aggregates were divided into when they first went to disk
  std::atomic<size_t> set_writes{0};                          // how often they went there
  std::atomic<size_t> set_reads{0};                           // how many tasks read them back
};
NumericPartitionTestHooks& NumericPartitionHooks();

// Test counters for observing PrepareMerge headroom-triggered spills.
struct PrepareMergeTestHooks {
  std::atomic<size_t> serial_headroom_spills{0};
  std::atomic<size_t> parallel_headroom_spills{0};
  std::atomic<size_t> tables{0};  // How many contexts had groups, in the last merge.
  std::atomic<size_t> empty_sources{0};  // How many without groups have come to a merge of all contexts.
  std::atomic<size_t> places{0};  // How many contexts could group at the same time, in the end, if that began with one.
  std::atomic<size_t> joined{0};  // How many contexts have given rows to PairCounts.
  // All contexts begin a table, however little memory there is. For tests that say which of them gets which rows.
  std::atomic<bool> all_begin{false};
};
PrepareMergeTestHooks& PrepareMergeHooks();
// Counts the frames of groups that other contexts than the first one have written to disk.
std::atomic<size_t>& ParallelSpillFrames();
// Lets a test hold a context that has collected the values of a batch and has not yet looked at what the next one can add.
std::function<void()>& AfterCollecting();
// The decoded text a scan can hold of a column with 32-bit offsets. A test
// sets less, to let a small budget keep a large table.
std::atomic<uint64_t>& LargestTextBatch();

struct Vector;
struct SumFilter;
struct GroupDistinctSummary;
struct GroupTopK {
  static constexpr size_t max_rows = 128;
  struct CountFilter {
    int64_t constant = 0;
    uint32_t aggregate = UINT32_MAX;
    bool swapped = false, inclusive = false;
    explicit operator bool() const { return aggregate != UINT32_MAX; }
    bool Accepts(int64_t count) const {
      return count == constant ? inclusive : (count < constant) != swapped;
    }
  };
  uint32_t column;
  uint16_t rows;
  bool descending, nulls_first, keep_ties = false;
  CountFilter having{};
};

// Dense payloads are independent of SwissTable slot order.
// Only the owning execution context mutates this state until final merging.
// The key of the distinct tuples that a count must find valid, or SIZE_MAX.
size_t CountedKey(const BoundPlan& count);

class GroupState {
 public:
  GroupState(std::pmr::memory_resource*, const BoundPlan& plan,
             std::pmr::memory_resource* key_storage);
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
  void PrefetchSlot(uint64_t hash) const {
    if (!slots_.empty()) __builtin_prefetch(slots_.data() + (hash & (slots_.size() - 1)), 0, 1);
  }
  // The group in the first slot for `hash`, which PrefetchSlot has loaded.
  void PrefetchGroup(uint64_t hash) const {
    if (slots_.empty()) return;
    const size_t slot = slots_[hash & (slots_.size() - 1)];
    if (!slot) return;
    // A single key is compared without its hash.
    if (key_count_ > 1) __builtin_prefetch(hashes_.data() + slot - 1, 0, 1);
    __builtin_prefetch(keys_.data() + (slot - 1) * key_count_, 0, 1);
    __builtin_prefetch(valid_.data() + (slot - 1) * key_count_, 0, 1);
    // The batch is short enough that this is still in a cache when its rows are
    // added up.
    if (aggregate_count_) __builtin_prefetch(accumulators_.data() + (slot - 1) * aggregate_count_, 1, 1);
  }
  // Appending. Interning a string key costs several cache misses once the
  // pool is large, and it only pays when the string is often there. Where
  // nearly every row brings a new string the lookup finds nothing, and the
  // merge looks the same string up again in its destination. So a state can
  // append: it stores such a string under a new ID without a lookup, and the
  // row as a new group, unless the row before it has the same key. The state
  // may then hold several groups with one key, and the pipeline must merge it
  // into new states before output: see PrepareMerge. It appends only once
  // that merge is certain to run anyway.
  //
  // The choice is made for each string key column. A column with few values
  // stays interned: its lookups stay in cache and one copy serves every row.
  // Only string keys read straight from a column qualify; integer keys
  // measured no gain.
  void AllowAppending();
  bool MayAppend() const { return !append_text_.empty(); }
  // The pipeline calls this once the contexts hold enough groups that the
  // merge into new states will run whether or not this state appends.
  void MergeIsCertain() { merge_certain_ = true; }
  bool Appending() const { return appending_; }
  bool HasAppended() const { return appended_; }
  // Whether the `text`-th string key column appends.
  bool AppendsText(size_t text) const { return append_text_[text]; }
  // A key whose hash falls in this sixteenth of the hash space is sampled:
  // every row with it is looked up, in both modes. So the share of sampled
  // rows that bring a new string measures, without bias, how many rows of
  // the whole input do. Rows of other keys cannot tell, because an appended
  // string looks new again when a later row is looked up.
  static bool Sampled(uint64_t key_hash) { return key_hash * 0x9e3779b97f4a7c15ULL >> 60 == 0; }
  // The hash of group `id`'s key by value: the same for equal keys in any
  // state, whatever IDs the pool gave their strings.
  uint64_t KeyHash(size_t id) const;
  // How many entries of the aggregate storage each group can take.
  size_t StoredNumbers() const;
  size_t StoredTexts() const;
  // Counts the sampled runs in one batch of ordinary lookups. `groups` and
  // `strings` are the sizes of the state and its pool ahead of the batch.
  void ObserveLookups(std::span<const uint32_t> ids, size_t groups, size_t strings);
  // Counts `runs` runs, `sampled` of them with a sampled key, in which
  // `added[text]` strings were new to each string key column. It chooses each
  // column's mode again once enough sampled runs are counted, and stops
  // appending when the sampled keys stop arriving.
  void ObserveSample(size_t runs, size_t sampled, std::span<const uint32_t> added);
  // Looks a key up for an appending state and records a group it starts.
  uint32_t FindInterned(std::span<const int64_t> key, std::span<const uint8_t> valid, uint64_t hash, bool sampled);
  // Stores a key with an appended string as a new group.
  uint32_t AppendGroup(std::span<const int64_t> key, std::span<const uint8_t> valid, uint64_t hash);
  static constexpr size_t small_groups = 16;
  // `accumulating` is the plan whose rows are being added. It differs from
  // `plan` where it has distinct aggregates, which read no rows.
  bool ReuseDecimalColumn(const BoundPlan& accumulating, size_t aggregate);
  void AddDecimals(size_t aggregate, const Vector&, std::span<const uint32_t> ids);
  // A nonempty, index-free integer state has strictly increasing, non-null keys.
  std::span<const int64_t> OrderedKeys() const {
    return slots_.empty() && distinct_bits_.empty() ? std::span<const int64_t>(keys_) : std::span<const int64_t>{};
  }
  bool CoversDistinct(const GroupState& other) const {
    if (distinct_bits_.empty() || other.size() == 0) return !distinct_bits_.empty();
    return !other.distinct_bits_.empty() && other.distinct_base_ >= distinct_base_ &&
        WordsBefore(other) <= distinct_bits_.size() &&
        other.distinct_bits_.size() <= distinct_bits_.size() - WordsBefore(other);
  }
  // How many words these arrays have before the first one of `other`, whose range they cover. Arrays with several blocks
  // start at a multiple of a block, so their blocks lie on one another.
  size_t WordsBefore(const GroupState& other) const {
    return (uint64_t(other.distinct_base_) - uint64_t(distinct_base_)) / 64;
  }
  bool BufferDistinct(std::span<const Column>, uint64_t begin, uint64_t count, Selection, size_t row_limit);
  // Each context interns the texts of packed tuples and so does the merge.
  // That costs more than a sort saves where most tuples bring a new text.
  bool RepeatsTexts() const { return strings.size() <= 1024 + packed_rows_.size() / 4; }
  void AppendPacked(std::span<const uint64_t> words) {
    packed_rows_.insert(packed_rows_.end(), words.begin(), words.end());
  }
  bool PackDistinct(const GroupState& source, std::span<const uint32_t> rows,
                    std::pmr::vector<uint64_t>& tuples);
  void CountPackedPrefixes(std::span<uint64_t> tuples, size_t tuple_width);
  void CountPrefixes(const GroupState& distinct, size_t begin, size_t end);
  // After CountPrefixes of some tuples: how many prefixes all of them may have.
  uint64_t EstimatePrefixes() const;
  bool AccumulateNarrowSum(std::span<const Column>, uint64_t begin, uint64_t count, bool filtered);
  void ExpandOrderedSums();
  // Is called before the sums of keys in order become a table, which takes several times as much. It can take them with PutAside().
  const std::function<void()>* before_expanding = nullptr;
  void PruneOrderedRange(size_t begin, const SumFilter&);
  bool compact_sums() const { return compact_sums_; }
  int64_t OrderedSum(size_t id) const { return static_cast<int64_t>(accumulators_[id].sum); }
  // Arrays that start take `byte_limit` at most, and `wider_limit` when they become wider, if it is given.
  bool AccumulateDense(std::span<const Column>, uint64_t begin, uint64_t count, Selection, uint64_t byte_limit,
                       size_t contexts, uint64_t input_rows = 0, std::optional<uint64_t> wider_limit = {});
  // Moves the bitmap, or the sums of keys in order, to an empty state. The groups of this one begin anew.
  void PutAside(GroupState& empty);
  void MaterializeDistinct();
  // The keys of so many words of the bitmap, with their counts. `rows` is how many there are, if the caller has counted.
  Batch EmitDistinct(const std::shared_ptr<QueryBudget>&, size_t begin, size_t words, std::optional<size_t> rows = {}) const;
  size_t DistinctWords() const { return distinct_bits_.size(); }
  size_t DistinctRows(size_t begin, size_t words) const;
  // A merge claim covers one block of 16-bit key offsets.
  static constexpr size_t kDenseBlockWords = (size_t{1} << 16) / 64;
  // A batch from the arrays costs far more than the words that it covers if only a few keys come from a wide range. So it
  // goes on until it has enough keys. But it ends after so many words, so that others can help and a cancelled query stops
  // soon.
  static constexpr size_t kDenseStepWords = 64 * kDenseBlockWords;
  // `begin` and `count` are words of these arrays. The arrays of the other can lack them.
  void MergeDistinctWords(const GroupState&, size_t begin, size_t count);
  // Counter overflow found while merging a range: key offset and amount.
  using DenseCarries = std::pmr::vector<std::pair<size_t, uint64_t>>;
  // Merge `count` bitmap words of `other` from `begin`. A worker can expand
  // a whole target block, so parallel claims must own disjoint blocks. Whoever
  // has the first word also merges the group of NULL, and nobody else reads it.
  // Returns how many keys became present and appends the overflow. Pass
  // both to FinishDistinctRange while no other thread uses this state.
  size_t MergeDistinctRange(const GroupState& other, size_t begin, size_t count, DenseCarries& carries);
  void FinishDistinctRange(size_t added, const DenseCarries& carries);
  // The most memory that MaterializeDistinct or ExpandOrderedSums and a few new groups take at once. The arrays for the rows
  // double then, one after the other, and the lookup has at least two places for each.
  uint64_t MaterializePeak() const {
    const uint64_t rows = size() + 1;
    return 3 * rows * (sizeof(int64_t) + sizeof(uint8_t) + sizeof(GroupHash) + aggregate_count_ * sizeof(Accumulator) + decimal_count_ * sizeof(DecimalSum)) +
        std::bit_ceil(2 * rows) * sizeof(uint32_t);
  }
  // Whether AddToDense can take the groups of a state that has them in a hash table: no key outside.
  bool FitsDense(const GroupState& hashed) const;
  void AddToDense(const GroupState& hashed);
  // What AddToDense can allocate at most for so many groups: the blocks of counters that are not there yet, and for
  // each count that needs more than 16 bits an entry in a map.
  size_t DenseBytesToCome(size_t groups) const {
    if (dense_counts_.empty()) return 0;
    const auto blocks = dense_counts_.size() == 1 ? 0 :
        std::ranges::count_if(dense_counts_, [](const auto& block) { return block.size() != kBlockKeys; });
    constexpr size_t kEntryBytes = 64;
    return blocks * kBlockKeys * sizeof(uint16_t) + groups * kEntryBytes;
  }
  int64_t InternKey(std::string_view text);
  uint32_t MapTextKey(uint32_t& null_group, int64_t key, uint8_t valid);
  struct KeyRange { int64_t low, high; size_t begin, end; };
  std::span<const KeyRange> KeyRanges() const { return ranges_; }
  bool MapFixedKeys(std::span<const Column>, uint64_t begin, uint64_t count, Selection);
  bool MapBytePairs(std::span<const Column>, uint64_t begin, uint64_t count, Selection);
  using Buckets = std::pmr::vector<std::pmr::vector<uint32_t>>;
  uint32_t PartitionHash(std::span<const int64_t> keys, std::span<const uint8_t> valid) const;
  // Rows whose first `prefix` keys agree go to one bucket, unless the hash of
  // those keys is in `heavy`: then all of their keys decide.
  void Partition(std::size_t begin, std::size_t count, Buckets&, size_t prefix = 0,
                 std::span<const uint32_t> heavy = {}) const;
  // Adds the hashes of the first `prefix` keys of every `step`th row.
  void SamplePrefixes(size_t prefix, size_t step, std::pmr::vector<uint32_t>& hashes) const;
  size_t PackedRows() const {
    return packed_rows_.size();
  }
  static const Schema& SpillSchema(const BoundPlan&);
  size_t SpillExtent() const;
  // The most that `rows` more groups can allocate at once, beside their texts
  // and what aggregates of a list or a struct store. Nothing if the groups are
  // not held one entry each.
  std::optional<size_t> GrowthBytes(size_t rows) const;
  // The values that Op::Collect keeps, in one string for each group. A string doubles when it is full, and its old bytes are there
  // until the new ones are. Those of a small string stay in the GroupKeyStorage.
  struct CollectedRoom {
    uint64_t more = 0;     // The most by which the state grows with so many bytes of values in so many rows, beside NextBlock().
    uint64_t largest = 0;  // What the largest string takes.
    uint64_t merged = 0;   // The most that strings take to which the values of these are appended.
  };
  // Nothing if there are so many strings that it takes long to look at each.
  std::optional<CollectedRoom> RoomForCollected(uint64_t next_bytes, size_t rows) const;
  Batch EncodePartials(const std::shared_ptr<QueryBudget>&, const Schema& frame_schema, size_t& position, size_t max_rows,
                       size_t byte_target, size_t prefix = 0) const;
  Batch EncodeSelectedPartials(const std::shared_ptr<QueryBudget>&, const Schema& frame_schema,
                               std::span<const uint32_t> rows) const;
  // The end of the longest range of groups from `begin` that EncodeSelectedPartials
  // encodes in at most `max_bytes`: at least one group, and none from `end` on.
  size_t FitPartials(size_t begin, size_t end, size_t max_bytes) const;
  static void PartitionPartials(const Batch&, unsigned level, Buckets&);
  // What it takes to add `rows` groups to the arrays of a partition, without the bytes of texts. With `tight` the arrays grow
  // as ReserveMore lets them.
  ArrayGrowth GrowthOfPartition(size_t rows, bool tight) const;
  // Makes room for the keys and aggregates of this many groups.
  void Reserve(size_t groups);
  // Makes room for that many more groups, growing by an eighth and not to twice the
  // size. That copies more and wastes less.
  void ReserveMore(size_t groups);
  // The memory of those arrays.
  size_t ReservedBytes() const;
  // How many bytes the texts in the keys of a group have, as the average of the latest few.
  size_t KeyTextBytes() const;
  // The average over groups from all parts of the table.
  size_t AverageKeyText() const;
  // What the groups take, without the room that is left in their arrays.
  uint64_t FilledBytes() const;
  // Gives back the room of the groups that KeepTopK dropped. The texts of all groups lie together, so for theirs the others
  // have to be copied. That happens only for few groups, because it is one long step.
  void ShrinkToFit(size_t most_groups = 32768);
  // When set for text key `c`, Key(id)[c] stores a canonical uint32_t code in key_dictionaries_[c] instead of a StringPool ID.
  void SetKeyDictionaries(std::vector<std::shared_ptr<const NestedColumns>> dicts) { key_dictionaries_ = std::move(dicts); }
  const std::vector<std::shared_ptr<const NestedColumns>>& KeyDictionaries() const noexcept { return key_dictionaries_; }
  bool HasKeyDictionaries() const noexcept { return !key_dictionaries_.empty(); }
  const Column* KeyDictionary(size_t c) const noexcept {
    return c < key_dictionaries_.size() && key_dictionaries_[c] ? &key_dictionaries_[c]->columns.front() : nullptr;
  }
  std::string_view KeyText(size_t c, int64_t lane) const;
  uint64_t KeyTextHash(size_t c, int64_t lane) const;
  void AppendCountedGroup(int64_t key, bool valid, uint64_t count);
  // With an empty lookup, reserve only if every partial and any retained
  // winners of disjoint partitions fit as separate groups.
  void ReserveReplay(uint64_t rows, uint64_t bytes);
  void MergePartials(const Batch&);
  // The hash that the rows with these keys have in the lookup of this table. Of a text it is the number that the table has given it.
  uint64_t HashKeys(std::span<const int64_t> keys, std::span<const uint8_t> valid) const;
  // Adds one operand's reductions of its distinct values, by group, to the
  // aggregates of their slots: the summary's groups from `begin` to `end`.
  void AddDistinct(const GroupDistinctSummary&, size_t begin = 0, size_t end = SIZE_MAX);
  void MergePartialsWithSwiss(const Batch&, SwissTable&, swiss_util::TempVectorStack&);
  void MergePartialsTextKey(const Batch&, uint32_t& null_group);
  void MapKeysWithSwiss(SwissTable&, swiss_util::TempVectorStack&, std::span<const int64_t> keys,
                        std::span<const uint8_t> valid, std::span<const uint32_t> hashes,
                        std::span<uint32_t> ids);
  uint64_t RadixKeyHash(size_t id, size_t first_keys = SIZE_MAX) const;  // Of all keys, or of so many.
  // The keys of a group, also if it is a packed row. There can be several of these with the same keys.
  void ReadKeys(size_t id, std::span<int64_t> keys, std::span<uint8_t> valid) const;
  // Looks up groups of `source` in this partition, whose lookup is `table`: sets `found` of each one whose key is here too.
  // Its hash is the lower half of its RadixKeyHash. Several threads can ask at once.
  void FindGroups(const SwissTable& table, swiss_util::TempVectorStack&, const GroupState& source, std::span<const uint32_t> ids,
                  std::span<const uint32_t> hashes, std::span<uint8_t> found) const;
  // Of a partition without aggregates and without a lookup: moves those of the groups from `begin` to `end` that are not marked
  // behind the first `kept` ones. Returns how many are there now. KeepFirst() ends this.
  size_t MoveGroups(std::span<const uint8_t> marked, size_t begin, size_t end, size_t kept);
  void KeepFirst(size_t groups);
  // Removes the groups for which `dropped` returns true, in steps of at most so many groups. Begin with zero for `next` and `kept`,
  // and call it until it returns true. The state must not get more rows after that.
  bool DropGroups(size_t& next, size_t& kept, size_t most, const std::function<bool(size_t group)>& dropped);
  // Which group here has the same keys as this one of the other state. Makes it if there is none.
  int64_t FindOrAdd(const GroupState& other, size_t id);
  // Takes the texts that the keys of the other state have, for groups with its first keys.
  void TakeTexts(GroupState& other);
  void Merge(const GroupState&, std::size_t begin, std::size_t count,
             std::span<const uint32_t> selected = {});
  void MergeRow(size_t destination, const GroupState& source, size_t row);
  // Finds or adds the keys of these groups of `source`, and writes which group each of them is here. Unlike
  // Merge, this leaves the aggregates to the caller. Neither state may hold its groups in a packed form.
  void MapGroups(const GroupState& source, std::span<const uint32_t> rows, std::span<uint32_t> ids);
  void Reset();
  void DropLookup();
  // After DropLookup, while this context still owns the entire partition.
  // Returns false if another step is needed before publication.
  bool KeepTopK(const GroupTopK&, size_t step_rows = 32768);
  std::size_t size() const {
    return partition_indexed_ ? (key_count_ ? keys_.size() / key_count_ : 0)
         : compact_sums_ ? keys_.size()
         : distinct_bits_.empty() ? hashes_.size() + packed_rows_.size()
         : distinct_count_ + null_group_;
  }
  std::span<const int64_t> Key(std::size_t id) const { return std::span(keys_).subspan(id * key_count_, key_count_); }
  std::span<const uint8_t> Valid(std::size_t id) const { return std::span(valid_).subspan(id * key_count_, key_count_); }
  std::span<Accumulator> accumulators() { return accumulators_; }
  std::span<const Accumulator> accumulators() const { return accumulators_; }
  // Of all groups, with the wide parts of decimal sums.
  size_t AccumulatorBytes() const { return accumulators_.size() * sizeof(Accumulator) + decimal_sums_.size() * sizeof(DecimalSum); }
  DecimalSum& Decimal(std::size_t id, std::size_t aggregate) {
    return decimal_sums_[id * decimal_count_ + decimal_indices_[aggregate]];
  }
  // The slot of the first group, and how many lie between two groups.
  std::pair<DecimalSum*, std::size_t> DecimalSlots(std::size_t aggregate) {
    return {decimal_sums_.data() + decimal_indices_[aggregate], decimal_count_};
  }
  const DecimalSum& Decimal(std::size_t id, std::size_t aggregate) const {
    return decimal_sums_[id * decimal_count_ + decimal_indices_[aggregate]];
  }
  GroupScratch scratch;
  StringPool strings;
  AggregateStorage aggregate_storage;
  KeptStrings kept_strings;  // of aggregate_storage
  const BoundPlan& plan;
 private:
  void ReleaseTexts(size_t most_groups);
  size_t EncodePartial(size_t row, std::byte* destination, uint8_t width, bool brief) const;
  uint32_t Insert(std::span<const int64_t>, std::span<const uint8_t>, uint64_t hash, std::size_t slot);
  uint32_t Append(std::span<const int64_t>, std::span<const uint8_t>, uint64_t hash);
  void Grow();
  // Enters all groups into an empty lookup.
  void Index(std::pmr::vector<uint32_t>& slots) const;
  void MergePartialPayload(size_t id, std::string_view record, uint8_t width, size_t single_bytes,
                           size_t short_bytes, std::optional<GroupState>& full);
  std::pmr::memory_resource* resource_;
  std::size_t key_count_, aggregate_count_;
  std::pmr::vector<int64_t> keys_;
  std::pmr::vector<uint8_t> valid_;
  std::pmr::vector<Accumulator> accumulators_;
  std::pmr::vector<GroupHash> hashes_;
  std::pmr::vector<uint32_t> slots_;
  // Appended groups that are not in slots_. While any exist, slots_ is not empty.
  uint32_t unindexed_ = 0;
  std::pmr::vector<uint64_t> distinct_bits_;
  // A single vector holds direct counters for the whole domain. With many
  // contexts, split a wide domain into blocks. Each starts as a list of
  // repeats beyond the first contribution in distinct_bits_. A full-sized
  // block holds direct counters, including zeros for null-only groups.
  static constexpr size_t kBlockKeys = kDenseBlockWords * 64;
  using CountBlock = std::pmr::vector<uint16_t>;
  std::pmr::vector<CountBlock> dense_counts_;
  void ExpandBlock(size_t index);
  void MergeCountBlock(const GroupState&, size_t begin, size_t words, DenseCarries&);
  struct CountReader {
    explicit CountReader(const GroupState& group) : group(group), counts(group.resource_) {}
    uint64_t Get(size_t offset);
    // All the memory that Get can ask for.
    void Reserve() { if (group.dense_counts_.size() > 1) counts.reserve(kBlockKeys); }
    const GroupState& group;
    CountBlock counts;
    size_t cached = SIZE_MAX;
  };
  // Only keys reaching 65536 contributions need a high part.
  std::pmr::map<size_t, uint64_t> count_carries_;
  uint64_t WithCarries(size_t offset, uint64_t low) const {
    if (count_carries_.empty()) return low;
    const auto it = count_carries_.find(offset);
    return it == count_carries_.end() ? low : low + it->second;
  }
  int64_t distinct_base_ = 0;
  size_t distinct_count_ = 0;
  // NULL has no place in the arrays, so its group lies beside them. Neither is in use without arrays.
  bool null_group_ = false;
  uint64_t null_count_ = 0;
  // Whether the hash table has the group of NULL and no other.
  bool HasOnlyNull() const { return hashes_.size() == 1 && packed_rows_.empty() && !valid_.empty() && !valid_.front(); }
  // Of the batch that these arrays were last refused for: its rows, the groups that there must be more of before it is
  // worth to ask again, and the range of all keys as far as it was known. No rows if the arrays were not tried or cannot
  // come any more.
  size_t refused_rows_ = 0, refused_groups_ = 0;
  int64_t refused_low_ = 0, refused_high_ = 0;
  template <class Read>
  bool ChooseDense(int64_t low, int64_t high, size_t rows, uint64_t all_rows, uint64_t byte_limit, size_t contexts, Read);
  // The arrays start with the groups that the hash table has.
  void StartDense(size_t words, bool blocks);
  // Makes the arrays longer, and moves their first key down to `base`.
  void WidenDense(int64_t base, size_t words, bool blocks);
  bool FitsCounters() const;
  // Deferred distinct tuples follow the indexed rows in Partition and Merge.
  std::pmr::vector<uint64_t> packed_rows_;
  bool compact_sums_ = false;
  std::pmr::vector<KeyRange> ranges_;
  struct InternEntry {
    uint32_t id = 0, length = 0;
    char bytes[24]{};
  };
  std::pmr::vector<InternEntry> intern_cache_;
  bool merge_certain_ = false, appending_ = false, appended_ = false;
  // Whether each group's key is sampled, once the pool is large enough to
  // append. Then, for each string key column: its mode, and the new strings
  // in the sampled runs counted since the modes were last chosen.
  std::pmr::vector<uint8_t> sampled_;
  std::pmr::vector<uint8_t> append_text_;
  std::pmr::vector<uint32_t> text_added_;
  uint32_t sample_runs_ = 0, window_runs_ = 0;
  // The partition's SwissTable or string pool supplies group IDs.
  // These dense payloads have neither per-group hashes nor packed rows.
  bool partition_indexed_ = false;
  std::pmr::vector<std::size_t> decimal_indices_;
  std::pmr::vector<DecimalSum> decimal_sums_;
  std::size_t decimal_count_ = 0;
  // A secondary sort key can require every group at the primary cutoff.
  // First find the cutoff, then compact in source order in bounded steps.
  size_t top_cursor_ = 0, top_output_ = SIZE_MAX;
  std::vector<std::shared_ptr<const NestedColumns>> key_dictionaries_;
};

// How many groups these states have together, or a little more. Many of them can have the same ones, so of a sample of the keys
// each counts once. The sample takes at most `room` bytes from `resource`. If that is too little, or `stop` says that nobody
// waits for the answer any more, it is the sum of them all. Never less than the largest state has, and never more than the sum.
uint64_t DifferentGroups(std::span<const GroupState* const> states, uint64_t room, std::pmr::memory_resource* resource,
                         const std::function<bool()>& stop);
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
static_assert(sizeof(GroupTopK) <= sizeof(SumFilter));

// Small strings and lookups share larger blocks, which go back together at the end. An oversized key must not set the size of
// the next block when a small string comes after it.
class GroupKeyStorage final : public std::pmr::memory_resource {
 public:
  // What takes so much has memory of its own, and gives it back.
  static constexpr size_t kLarge = 4096;
  explicit GroupKeyStorage(std::pmr::memory_resource* upstream) : upstream_(upstream) {}
  GroupKeyStorage(const GroupKeyStorage&) = delete;
  ~GroupKeyStorage() {
    while (last_) {
      auto* const block = last_;
      last_ = block->before;
      upstream_->deallocate(block, block->bytes, alignof(std::max_align_t));
    }
  }
  // The size of the next block. Growth in small steps, so that a state never needs half of its memory once more at once.
  size_t NextBlock() const { return std::max<size_t>(1024, bytes_ / 16); }

 private:
  struct alignas(std::max_align_t) Block {
    Block* before;
    size_t bytes;
  };
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (bytes >= kLarge || alignment > alignof(std::max_align_t)) return upstream_->allocate(bytes, alignment);
    void* at = next_;
    if (!std::align(alignment, bytes, at, left_)) {
      const size_t size = std::max(NextBlock(), sizeof(Block) + bytes);
      last_ = new (upstream_->allocate(size, alignof(std::max_align_t))) Block{last_, size};
      bytes_ += size;
      at = last_ + 1;
      left_ = size - sizeof(Block);
    }
    next_ = static_cast<std::byte*>(at) + bytes;
    left_ -= bytes;
    return at;
  }
  void do_deallocate(void* p, size_t bytes, size_t alignment) override {
    if (bytes >= kLarge || alignment > alignof(std::max_align_t)) upstream_->deallocate(p, bytes, alignment);
  }
  bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }
  std::pmr::memory_resource* upstream_;
  Block* last_ = nullptr;
  std::byte* next_ = nullptr;
  size_t left_ = 0, bytes_ = 0;
};

struct GroupSlice {
  size_t source, begin, end;
  // A dense range counts bitmap words and holds one block or its second half.
  bool dense_words = false;
  uint32_t dense_rows = 0;
};

struct GroupContext;

// Combine equal endpoints of sorted groups. On success, slices name the finished groups in key order.
// If either bound would be exceeded, the original states can still go through the ordinary merge.
bool MergeOrderedGroups(std::span<GroupContext> groups, size_t max_slices, uint64_t max_copy_bytes,
                        std::pmr::vector<GroupSlice>& slices);

struct GroupContext {
  std::optional<GroupKeyStorage> key_storage;
  std::optional<GroupState> state;
  std::optional<size_t> range_begin;
  size_t readers = 0;
  // The groups, or words of a bitmap, that no output batch has yet. The
  // context that publishes the last of them frees the state.
  size_t unpublished = 0;
  // Set when these groups were merged into another context's and wait to be
  // freed: dense counts, or the input of a parallel merge.
  bool release = false;
  // Set while a context frees the input of a parallel merge outside the lock.
  bool releasing = false;
  // This context's group count after its last batch. Other contexts read it
  // under the pipeline's lock; the state itself belongs to its context.
  uint32_t settled = 0;
  uint32_t batches = 0;
  uint64_t input_rows = 0;
  // The rows that this context has read since then, before any filter. All contexts count them once they are in its groups.
  uint64_t new_read = 0;
  // For the GroupCensus: the groups that it has, the rows that this context has read
  // since, before any filter, and those that were left to group.
  size_t counted = 0;
  uint64_t read_rows = 0, kept_rows = 0;
  // Whether the state held its groups as a bitmap after this context's last
  // batch: one bit and a small count for each, where the ordinary form has a
  // full entry. Read by other contexts under the pipeline's lock, like `settled`.
  bool bitmap = false;
  size_t pairs_seen = 0;  // See Pipeline::LookAtKeys.
  bool takes_part = false;  // Whether this context has one of the places for those that group. See Pipeline::MayGroup.
  // See Pipeline::ExpectTable: the rows that it has grouped, its groups and their bytes, how many keys there seem to be in all, which is
  // infinite if nobody can say it, and which share of the rows of its last step started a group.
  uint64_t grouped_rows = 0, table_groups = 0, table_bytes = 0;
  double keys = 0, new_share = 0;
  // Its rows and groups when it had half as many, and whether these said how many groups it has now.
  uint64_t half_rows = 0, half_groups = 0;
  bool as_expected = false;

  void Init(std::pmr::memory_resource* resource, const BoundPlan& plan) {
    state.emplace(resource, plan, &key_storage.emplace(resource));
  }
  void Reset() {
    range_begin.reset();
    state.reset();
    key_storage.reset();
    batches = 0;
    input_rows = 0;
    counted = 0;
    read_rows = kept_rows = 0;
    grouped_rows = table_groups = table_bytes = half_rows = half_groups = 0;
    keys = new_share = 0;
    as_expected = false;
    bitmap = false;
  }
};

// Numeric quantiles collect each group's values as a single binary value.
// The workers own the pieces until the last output batch has been made.
class GroupNumberMerge {
 public:
  // Zero keeps the ordinary merge, which releases workers one by one.
  static size_t BatchBytes(std::span<const GroupContext>, size_t limit);
  GroupNumberMerge(BudgetResource*, std::span<const GroupContext>, GroupState& target,
                   size_t batch_bytes, const QueryState*);
  Batch Output(const std::shared_ptr<QueryBudget>&, BudgetResource*, const GroupState&,
               size_t begin, const QueryState*) const;

 private:
  std::span<const std::string_view> Pieces(size_t group) const {
    return std::span(pieces_).subspan(offsets_[group], offsets_[group + 1] - offsets_[group]);
  }
  size_t batch_bytes_;
  std::pmr::vector<uint32_t> offsets_;
  std::pmr::vector<std::string_view> pieces_;
};
}  // namespace quixote::detail
