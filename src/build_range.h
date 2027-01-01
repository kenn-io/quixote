// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "join.h"
#include "one_row.h"

namespace quixote::detail {
class QueryBudget;

// A join with a condition such as l.ts BETWEEN r.ts - 5 AND r.ts + 5 keeps its right rows in memory. If these are few, no left row can have a partner
// whose value lies before the first or after the last of all these ranges. So the scan on the left, which starts after the right rows are known,
// gets this as a condition. The join still tests each pair.
class BuildRange {
 public:
  // Nothing if the join has no such condition, or if left rows without a partner come out of it.
  static std::shared_ptr<BuildRange> Make(const JoinPlan& join, std::shared_ptr<std::atomic<bool>> gate);
  // Adds what is known later about the left rows.
  void AddTo(WaitingConditions& conditions) const;
  // With all right rows, before the gate opens. Without it, the scan reads all left rows.
  void Set(std::span<const Batch> rows, uint64_t count, const std::shared_ptr<QueryBudget>& budget);

 private:
  struct Bound {
    std::shared_ptr<const BoundExpr> left;  // what it says something about
    size_t right;                           // the expression of the right rows
    bool upper;                             // whether `left` is at most the largest of them, and not at least the smallest
    Int128 add;
  };
  explicit BuildRange(std::shared_ptr<std::atomic<bool>> gate) : values_(std::make_shared<OnlyRow>(std::move(gate))) {}

  std::shared_ptr<OnlyRow> values_;
  std::vector<Bound> bounds_;
  BoundPlan right_;  // The expressions of the right rows.
};
}  // namespace quixote::detail
