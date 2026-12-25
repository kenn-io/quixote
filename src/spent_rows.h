// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "runtime.h"
#include <atomic>
#include <mutex>
#include <optional>
#include <span>
#include <vector>

namespace quixote::detail {
// Rows of the application that an operator is done with. When the last reference to them goes, a release function can
// run, which can wait for what other contexts do, or cancel the query. So whoever lets go of such rows with a lock, or
// while others wait for its step, puts them here. They go at the end of the step: then it holds no lock, its results
// are out, and the others have been woken. Rows of the query go at once, because others can need their memory.
class SpentRows {
 public:
  void Take(std::optional<Batch>& batch, const QueryBudget& budget) {
    if (batch) Take(std::span(&*batch, 1), budget);
    batch.reset();
  }
  // Keeps those that are of the application, and leaves the batches as they are.
  void Take(std::span<const Batch> batches, const QueryBudget& budget) {
    for (const auto& batch : batches) {
      if (!IsForeign(batch, budget)) continue;
      std::lock_guard lock(mutex_);
      batches_.push_back(batch);
      any_.store(true, std::memory_order_relaxed);
    }
  }
  void Take(Column column, const QueryBudget& budget) {
    if (column.ChargedTo(budget)) return;
    std::lock_guard lock(mutex_);
    columns_.push_back(std::move(column));
    any_.store(true, std::memory_order_relaxed);
  }
  // At the end of a step, without a lock.
  void Free(QueryState& query) {
    if (!any_.load(std::memory_order_relaxed)) return;
    std::vector<Batch> batches;
    std::vector<Column> columns;
    {
      std::lock_guard lock(mutex_);
      batches.swap(batches_);
      columns.swap(columns_);
      any_.store(false, std::memory_order_relaxed);
    }
    query.Wake();
  }

 private:
  std::atomic<bool> any_{false};
  std::mutex mutex_;  // Only taken for rows of the application.
  std::vector<Batch> batches_;
  std::vector<Column> columns_;
};
}  // namespace quixote::detail
