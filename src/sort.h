// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <span>
#include <vector>
#include "batch.h"

namespace quixote::detail {
struct SortRow { std::size_t batch; uint64_t row; };

Batch MaterializeRows(const std::shared_ptr<QueryBudget>& budget, std::pmr::memory_resource* resource,
                      const Schema& schema, std::span<const Batch> batches,
                      std::span<const SortRow> rows);

// One context owns both indexes. Every step sorts one small run or emits at
// most one merge quantum; neither a full sort nor a full merge holds a worker.
class RowOrder {
 public:
  static constexpr std::size_t run_rows = 2048;
  explicit RowOrder(std::pmr::memory_resource* resource) : rows(resource), scratch_(resource) {}
  std::pmr::vector<SortRow> rows;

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
// Every pass is stable and the rows start in source order, so rows equal on
// every key keep that order. One step does at most `quantum` row visits.
class KeyOrder {
 public:
  struct Key { std::size_t column; Type type; bool descending, nulls_first; };
  // Whether every key has a type this sorts and every batch fits a 32-bit row number.
  static bool Supports(std::span<const Key> keys, std::span<const Batch> batches);
  // `batch_numbers` orders the batches: the source order is by batch number, then row.
  KeyOrder(std::pmr::memory_resource* resource, std::span<const Key> keys, std::span<const Batch> batches,
           std::span<const uint64_t> batch_numbers, std::size_t quantum = std::size_t{1} << 16);
  ~KeyOrder();
  KeyOrder(const KeyOrder&) = delete;
  KeyOrder& operator=(const KeyOrder&) = delete;
  // `rows` holds one entry for each row of the batches, in any order. Its
  // storage is released at the first step. True once `rows` is in key order.
  bool Step(std::pmr::vector<SortRow>& rows);

 private:
  struct Entry { uint64_t word; uint32_t batch, row; };
  struct Range { std::size_t begin, end; uint32_t key, part; };
  enum class Kind : uint8_t { Signed, Unsigned, Float32, Float64, WideDecimal, Text };
  struct KeyState { Key key; Kind kind; bool has_nulls; };
  enum class Phase : uint8_t { Start, Build, Next, Fill, Count, Scatter, Runs, Emit, Done };

  uint64_t Word(const Entry& entry, uint32_t key, uint32_t part) const;
  bool Advance(uint32_t& key, uint32_t& part, uint64_t word) const;
  void CloseRun(std::size_t begin, std::size_t end);
  void SortSmall(const Range& range);
  void BeginPass();

  std::pmr::memory_resource* resource_;
  std::pmr::vector<KeyState> keys_;
  std::span<const Batch> batches_;
  std::pmr::vector<uint32_t> batch_order_;
  std::pmr::vector<Range> pending_;
  std::size_t quantum_, count_ = 0;
  Entry* entries_ = nullptr;
  Entry* scratch_ = nullptr;
  Phase phase_ = Phase::Start;
  Range range_{};
  std::size_t position_ = 0, run_begin_ = 0, build_batch_ = 0;
  uint64_t first_word_ = 0, differing_ = 0;
  std::array<uint8_t, 9> passes_{};
  std::size_t pass_ = 0, pass_count_ = 0;
  bool in_scratch_ = false;
  std::array<std::size_t, 256> offsets_{};
};
}  // namespace quixote::detail
