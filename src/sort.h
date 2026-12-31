// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cmath>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <ranges>
#include <span>
#include <vector>
#include "batch.h"

namespace quixote::detail {
struct SortRow { std::size_t batch; uint64_t row; };

// NaN is the largest value and equals itself; -0.0 equals 0.0 (see FloatCompare).
inline uint64_t FloatWord(double value) {
  constexpr uint64_t kSignBit = uint64_t{1} << 63;
  if (std::isnan(value)) return UINT64_MAX;
  if (value == 0) return kSignBit;
  const auto bits = std::bit_cast<uint64_t>(value);
  return bits & kSignBit ? ~bits : bits | kSignBit;
}

// MakeSortPipeline snapshots these sizes on the submitting thread. Tests can
// shrink the steps for one submission without changing any worker's state.
struct SortStepRows {
  std::size_t order = 65536, output = 32768;
  // The largest limits for which one context keeps a heap, and each of 20 contexts one of its own. With a larger limit the
  // sort looks for a bound in a sample of this size (see SortState::Cut). There one context takes in all batches, so heaps
  // pay up to larger limits the more contexts there are.
  std::size_t heap = 2048, heaps = 8192, sample = 4096;
  // It does so when it has this many times as many rows as the limit. A bound then leaves out nine of ten.
  std::size_t cut = 16;
  // The largest limit for which a sort uses a heap to stay off the disk.
  std::size_t spill_heap = 16384;
  // The bytes for each context that a sort leaves free while it takes in rows, if it can write to disk.
  std::size_t free = 16 << 20;
};
// The rows in a sample, one of every `stride`. Each lies somewhere else in its stretch of rows. Otherwise a key that repeats
// at the same distance could show the sample only one of its values.
inline uint64_t SampledRow(uint64_t index, double stride) {
  uint64_t mixed = (index + 1) * 0x9e3779b97f4a7c15ULL;
  mixed = (mixed ^ (mixed >> 30)) * 0xbf58476d1ce4e5b9ULL;
  mixed = (mixed ^ (mixed >> 27)) * 0x94d049bb133111ebULL;
  return static_cast<uint64_t>((double(index) + double(mixed >> 32) * 0x1p-32) * stride);
}
inline thread_local SortStepRows sort_step_rows;
// The least memory of a query in which each context keeps a heap of its own, if the sort can use the disk. With texts it takes
// four times as much, as nobody knows how long they are. Each sort reads it once. Tests set less.
std::atomic<uint64_t>& HeapsBytes();

Batch MaterializeRows(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource,
                      const Schema& schema, std::span<const Batch> batches,
                      std::span<const SortRow> rows, bool preserve_narrow_decimals = false);

// One context owns both indexes. Every step sorts one small run or emits at
// most one merge quantum; neither a full sort nor a full merge holds a worker.
class RowOrder {
 public:
  static constexpr std::size_t run_rows = 2048;
  explicit RowOrder(std::pmr::memory_resource* resource) : rows(resource), scratch_(resource) {}
  std::pmr::vector<SortRow> rows;
  // Takes all the memory that it needs for so many rows.
  void Reserve(std::size_t count) {
    rows.reserve(count);
    if (count > run_rows) scratch_.reserve(count);
  }

  template <class Before>
  bool Step(Before before) {
    if (run_ < rows.size()) {
      const auto end = run_ + std::min(run_rows, rows.size() - run_);
      std::sort(rows.begin() + run_, rows.begin() + end, before);
      run_ = end;
      return rows.size() <= run_rows;
    }
    if (rows.size() <= run_rows) return true;
    // Reserve uninitialized capacity once. Appending initializes at most a
    // quantum of rows per invocation, including during the first merge pass.
    if (scratch_.capacity() < rows.size()) scratch_.reserve(rows.size());
    std::size_t remaining = merge_rows;
    while (remaining && scratch_.size() < rows.size()) {
      if (!pair_) {
        left_ = base_;
        middle_ = left_ + std::min(width_, rows.size() - left_);
        right_ = middle_;
        end_ = right_ + std::min(width_, rows.size() - right_);
        pair_ = true;
      }
      while (remaining && (left_ < middle_ || right_ < end_)) {
        if (right_ == end_ || (left_ < middle_ && !before(rows[right_], rows[left_])))
          scratch_.push_back(rows[left_++]);
        else scratch_.push_back(rows[right_++]);
        --remaining;
      }
      if (left_ == middle_ && right_ == end_) { base_ = end_; pair_ = false; }
    }
    if (scratch_.size() != rows.size()) return false;
    rows.swap(scratch_);
    scratch_.clear();
    base_ = 0;
    if (width_ >= rows.size() - width_) {
      std::pmr::vector<SortRow>(scratch_.get_allocator()).swap(scratch_);
      return true;
    }
    width_ *= 2;
    return false;
  }

 private:
  static constexpr std::size_t merge_rows = 32768;
  std::pmr::vector<SortRow> scratch_;
  std::size_t run_ = 0, width_ = run_rows, base_ = 0;
  std::size_t left_ = 0, middle_ = 0, right_ = 0, end_ = 0;
  bool pair_ = false;
};

// Orders rows by sort keys without comparing them pairwise. For the first key
// it copies an order-preserving 8-byte word of each row's value next to the
// row's index and sorts the words with a stable radix sort. Rows whose words
// are equal form a run; a run is ordered the same way on the next word of a
// long value or on the next key, and only rows that tie get there.
//
// A word is unsigned and compares the way the key orders its values: a null
// flag first for a column that has a validity buffer, then the value. A string
// takes one word for every seven bytes, with the low byte saying whether it
// ends in that word. A descending key inverts its value words.
//
// Integer keys that follow one another share a word where their values leave
// room: each takes the bits its range of values needs, less its smallest
// value, with a bit for null. Rows that tie on the first of them are then
// ordered by the rest in the same passes, without going back to the columns.
//
// Every pass is stable, so rows equal on every key keep their source order.
// In parallel, slices share the passes over long ranges, level by level: the
// whole index first, then all long runs of rows that tie on its word at once,
// and so on. Each slice orders the shorter runs that begin in it on its own.
//
// The sort uses two index entries per row and, for slices, a histogram each.
// Slices also find the least and greatest value of the keys that may share a
// word. When the entire key and source position fit in 64 bits, both parallel
// buffers move a single word per row.
// Each step or slice visits at most `quantum` rows or batches.
class KeyOrder {
 public:
  struct Key { std::size_t column; Type type; bool descending, nulls_first; };
  struct Entry { uint64_t word; uint32_t batch, row; };
  enum class Status : uint8_t { Working, Parallel, Sorted, TooLarge };
  // Whether every key has a type this sorts.
  static bool Supports(std::span<const Key> keys);
  // `batch_numbers` orders the batches: the source order is by batch number, then row.
  KeyOrder(std::pmr::memory_resource* resource, std::span<const Key> keys, std::span<const Batch> batches,
           std::span<const uint64_t> batch_numbers, std::size_t quantum = SortStepRows{}.order);
  ~KeyOrder();
  KeyOrder(const KeyOrder&) = delete;
  KeyOrder& operator=(const KeyOrder&) = delete;
  // TooLarge leaves any existing prefix of the input index alone for the
  // comparison sort. Otherwise release it after inspecting the batches,
  // and expose the ordered index on Sorted.
  // On Parallel, run each slice in any order until it returns true, before
  // the next Step. Each call visits at most about quantum rows.
  Status Step(std::pmr::vector<SortRow>& input_index, bool parallel = false);
  // Takes the index for so many rows and as much again to move them, before the first step. All steps are serial then.
  void Reserve(std::size_t count);
  // Valid from Sorted until destruction. Only batch and row are meaningful
  // for output, since different runs may have finished on different words.
  std::size_t size() const { return count_; }
  // Forgets all but the first `count` rows, from Sorted on.
  void Keep(std::size_t count);
  Entry operator[](std::size_t i) const { return compact_ ? Decode(compact_[i]) : entries_[i]; }
  // Select the representation once per output chunk. Spill runs are
  // always serial and use the wide index.
  bool compact() const { return compact_ != nullptr; }
  std::span<const Entry> wide_rows() const { return {entries_, count_}; }
  auto compact_rows(std::size_t begin, std::size_t count) const {
    return std::span<const uint64_t>(compact_ + begin, count) |
           std::views::transform([this](uint64_t value) { return Decode(value); });
  }
  std::size_t slices() const { return active_; }
  // Whether it has all the memory that it takes.
  bool has_index() const { return compact_scratch_ || scratch_; }
  bool RunSlice(std::size_t slice);

 private:
  // Rows to order by word `part` of `key`.
  struct Range { std::size_t begin, end; uint32_t key, part; };
  enum class Kind : uint8_t { Signed, Unsigned, Float32, Float64, WideDecimal, Text };
  struct KeyState {
    Key key;
    Kind kind;
    bool has_nulls;
    // For an integer key that may share a word: the least and greatest words of its values, and the bits
    // the difference takes.
    bool measured = false;
    uint64_t low = UINT64_MAX, high = 0;
    uint8_t bits = 0;
    // On the first key of a shared word, the number of keys in it. For each of them, where its bits start.
    uint8_t packed = 0, shift = 0;
  };
  enum class Phase : uint8_t { Inspect, Measure, Number, OrderBatches, Build, Walk, Fill, Count, Scatter, Copy, Find, Runs, Done };

  static uint64_t IntegerWord(const KeyState& state, const Column& column, uint64_t row);
  static void Measure(KeyState& state, const Column& column, uint64_t begin, uint64_t end);
  void Pack();
  // Calls visit(batch, row, count) for these rows of the source order.
  template <class Visit>
  void VisitRows(std::size_t begin, std::size_t end, Visit visit) const;
  void MeasureSlice(std::size_t slice);

  uint64_t Word(const Entry& entry, uint32_t key, uint32_t part) const;
  uint64_t SharedWord(const Entry& entry, uint32_t key) const;
  bool Advance(uint32_t& key, uint32_t& part, uint64_t word) const;
  // Whether equal words of this part leave no key to compare.
  bool Last(uint32_t key, uint32_t part) const;

  // The radix passes over one word, from the lowest digit that differs.
  struct Passes {
    std::array<uint8_t, 9> shifts{};
    std::size_t next = 0, count = 0;
    void Set(uint64_t differing, uint8_t skip_bits = 0);
  };
  // Orders the runs of a range on its own, depth first. While a run is ordered
  // by further words, the rest of its range waits. That rest begins where the run
  // ends, and its place in the scratch index is free, so it keeps the rest's end,
  // key and part. No list of waiting ranges has to grow.
  struct Walk {
    enum class Phase : uint8_t { Next, Small, Fill, Count, Scatter, Copy, Runs, Done };
    Phase phase = Phase::Done;
    std::size_t end = 0;  // Where the last range ends.
    Range range{};
    std::size_t position = 0, run_begin = 0;
    uint64_t first_word = 0, last_word = 0, differing = 0;
    bool ordered = true, in_scratch = false;
    Passes passes;
    std::array<std::size_t, 256> offsets{};
  };
  void Begin(Walk& walk, const Range& range) const;
  Entry* Scratch(Entry*& scratch) const;
  // Whether the walk is done. Otherwise the budget is used up.
  bool Continue(Walk& walk, Entry* entries, Entry*& scratch, std::size_t& budget) const;
  void FinishPasses(Walk& walk) const;
  void SortSmall(const Range& range, Entry* entries) const;

  // A long range whose passes the slices share, and what Fill found in it.
  struct Shared {
    Range range{};
    std::size_t first_slice = 0;
    uint64_t first_word = 0, base = 0, suffix_mask = 0;
    uint64_t differing = 0, low = 0, high = 0;
    bool ordered = false, suffix_ordered = false;
    bool in_scratch = false, has_runs = false;  // Whether to look for runs that need another word.
    Passes passes;
    bool passing() const { return passes.next < passes.count; }
  };
  struct Slice {
    Walk walk;  // Its offsets serve the shared passes as well.
    std::size_t shared = 0, begin = 0, end = 0;
    uint64_t differing = 0, low = 0, high = 0;
    bool ordered = false, suffix_ordered = false;
    std::size_t first = 0, last = 0;  // Where the first and the last run of the slice begin.
  };
  Status AdvanceSlices();
  Status Round(Phase phase);
  void AddRange(const Range& range);
  Status NextPass();
  Status FindRuns();
  Status NextLevel();
  Status Finish();
  void AllocateIndex();
  template <class T>
  void FillSlice(Slice& slice, T* entries);
  template <class T>
  void PassSlice(Slice& slice, const T* source, T* target);
  // The position occupies the low bits and never participates in ordering.
  uint64_t Encode(Entry e) const {
    return (e.word << position_bits_) | (uint64_t{e.batch} << row_bits_) | e.row;
  }
  Entry Decode(uint64_t value) const {
    return {value >> position_bits_, uint32_t((value & ((uint64_t{1} << position_bits_) - 1)) >> row_bits_),
            uint32_t(value & ((uint64_t{1} << row_bits_) - 1))};
  }
  uint8_t row_bits_ = 0, position_bits_ = 0;
  uint64_t* compact_ = nullptr;
  uint64_t* compact_scratch_ = nullptr;
  std::pmr::vector<Slice> slices_;
  // The ranges of this level, and the long runs in them that make the next one.
  std::pmr::vector<Shared> level_;
  std::pmr::vector<Range> next_level_;
  std::size_t active_ = 0, digit_ = 0, prefix_ = 0, shared_ = 0;
  bool filled_ = false;

  std::pmr::memory_resource* resource_;
  std::pmr::vector<KeyState> keys_;
  std::span<const Batch> batches_;
  std::span<const uint64_t> batch_numbers_;
  std::size_t quantum_, count_ = 0, reserved_ = 0;
  Entry* entries_ = nullptr;
  Entry* scratch_ = nullptr;
  // The batches in source order, when they did not arrive in it.
  Entry* batch_order_ = nullptr;
  Entry* batch_scratch_ = nullptr;
  // For slices: the batches that have rows, in source order, each with the number
  // of rows before it. And for each slice and key, the least and greatest word
  // that MeasureSlice found.
  struct Start { uint64_t row; uint32_t batch; };
  bool split_ = false;
  std::pmr::vector<Start> starts_;
  std::pmr::vector<std::pair<uint64_t, uint64_t>> ranges_;
  Phase phase_ = Phase::Inspect;
  Walk walk_;      // Everything, without slices.
  std::size_t position_ = 0, run_begin_ = 0, build_batch_ = 0, measure_key_ = 0;
  bool in_order_ = true;
};
}  // namespace quixote::detail
