// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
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
}  // namespace quixote::detail
