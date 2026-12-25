// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "pipeline.h"
#include "runtime.h"
#include <exception>
#include <optional>
#include <utility>
#include <vector>

namespace quixote::detail {
// When the last reference to rows of the application goes, their release function runs. It can wait for what other
// contexts do, or cancel the query. So a step of an operator must not let go of such rows while it holds a lock, or
// while others wait for it. Run() runs a step, and Keep() holds on to the rows until the step is over: then it has no
// lock, its results are out, and the others have been woken.
//
// Every context that lets go of a reference keeps the rows in its own step, since nobody knows whose is the last one.
// It does so before it works with them: they go with an exception as well. Memory of the query goes at once, because
// others can need it.
class SpentRows {
 public:
  template <class Step>
  static auto Run(QueryState& query, const Step& step) {
    const SpentRows spent(query);
    try { return step(); }
    catch (...) {
      // A release function can also wait until the query is cancelled. The runtime hears of the error only after it.
      if (!query.IsTerminal()) query.Fail(std::current_exception());
      throw;
    }
  }

  // Takes the next batch from a channel, whose lock the caller has, for this step to work with.
  static std::optional<Batch> Take(OutputState& channel, const QueryBudget& budget, bool* wake_producer = nullptr) {
    auto batch = channel.TakeBatch(wake_producer);
    if (batch) Keep(*batch, budget);
    return batch;
  }
  static void Keep(const Batch& batch, const QueryBudget& budget) {
    if (current_) for (const auto& column : Columns(batch)) Keep(column, budget);
  }
  static void Keep(const Column& column, const QueryBudget& budget) {
    if (!current_) return;
    for (const auto* buffer : {&column.values, &column.validity, &column.offsets})
      if (!buffer->ChargedTo(budget)) current_->buffers_.push_back(*buffer);
    if (column.children) for (const auto& child : column.children->columns) Keep(child, budget);
  }

 private:
  explicit SpentRows(QueryState& query) : query_(query), outer_(std::exchange(current_, this)) {}
  SpentRows(const SpentRows&) = delete;
  SpentRows& operator=(const SpentRows&) = delete;
  ~SpentRows() {
    current_ = outer_;
    if (!buffers_.empty()) query_.Wake();
  }

  static inline thread_local SpentRows* current_ = nullptr;
  QueryState& query_;
  SpentRows* const outer_;
  std::vector<Buffer> buffers_;
};
}  // namespace quixote::detail
