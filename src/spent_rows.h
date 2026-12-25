// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "runtime.h"
#include <span>
#include <utility>
#include <vector>

namespace quixote::detail {
// When the last reference to rows of the application goes, their release function runs. It can wait for what other
// contexts do, or cancel the query. So a step of an operator must not let go of such rows while it holds a lock, or
// while others wait for it. It has one of these around it, and Keep() holds on to the rows until the step is over: then
// it has no lock, its results are out, and the others have been woken.
//
// Every context that lets go of a reference keeps the rows in its own step, since nobody knows whose is the last one.
// Rows of the query go at once, because others can need their memory.
class SpentRows {
 public:
  explicit SpentRows(QueryState& query) : query_(query), outer_(std::exchange(current_, this)) {}
  SpentRows(const SpentRows&) = delete;
  SpentRows& operator=(const SpentRows&) = delete;
  ~SpentRows() {
    current_ = outer_;
    if (!batches_.empty() || !columns_.empty()) query_.Wake();
  }

  static void Keep(const Batch& batch, const QueryBudget& budget) {
    if (current_ && IsForeign(batch, budget)) current_->batches_.push_back(batch);
  }
  static void Keep(const Column& column, const QueryBudget& budget) {
    if (current_ && !column.ChargedTo(budget)) current_->columns_.push_back(column);
  }

 private:
  static inline thread_local SpentRows* current_ = nullptr;
  QueryState& query_;
  SpentRows* const outer_;
  std::vector<Batch> batches_;
  std::vector<Column> columns_;
};
}  // namespace quixote::detail
