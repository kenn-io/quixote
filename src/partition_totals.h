// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <functional>
#include <memory>

#include "pipeline.h"

namespace quixote::detail {
// When PartitionTotals leaves its rows to the sort. Tests set less.
struct PartitionTotalsLimits {
  // The most partitions that a context may expect after its first rows. Later it may find up to twice as many. Zero for a
  // number that depends on the contexts and the keys.
  std::atomic<size_t> partitions{0};
  // How many rows these first ones are. With fewer in the first batch, there is no such look ahead.
  std::atomic<uint64_t> sample{4096};
  // For tests: with this row of the input, counted from one, memory gets short, or with the largest number when all rows are
  // grouped. Zero if it never does.
  std::atomic<uint64_t> failing_row{0};
  // For tests: what a context calls when it has taken a batch, so that several can wait until each has one.
  std::atomic<const std::function<void()>*> on_batch{nullptr};
};
PartitionTotalsLimits& TotalsLimits();

// Windows whose functions add up whole partitions, such as sum(x) OVER (PARTITION BY k), need no sort. This stage stands in
// front of the sort. It groups the rows, keeps the batches with the number of the group of each row, and then gives them out
// in the order of the input, with the results of their groups. The sort and the window behind it get no rows and end.
//
// With too many partitions, or if memory gets short, it gives the sort all rows as they came. So it has to be able to do that
// until it has the result of each group, and gives out nothing before.
class PartitionTotals {
 public:
  // Null if a function depends on the order of the rows, or if the stages have more to do than that.
  static std::shared_ptr<PartitionTotals> For(const Schema& input, const BoundPlan& sort, std::shared_ptr<const BoundPlan> window,
                                              size_t contexts);
  virtual ~PartitionTotals() = default;
  // The channel that it reads, that of the sort, and the output of the window. Before the first call of Invoke.
  virtual void Connect(std::shared_ptr<OutputState> input, std::shared_ptr<OutputState> sort) = 0;
  virtual void SetOutput(std::shared_ptr<OutputState> window) = 0;
  virtual InvokeResult Invoke(QueryState& query, size_t index) = 0;
};
}  // namespace quixote::detail
