// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "batch.h"
#include "expression.h"

namespace quixote::detail {
class QueryBudget;

// The row of the smaller side of a join, if there turns out to be just one, such as that of a subquery whose value is compared with a
// column. Each run of a query has its own. The join sets it before it opens the gate that its other side waits for, and nobody
// reads it before.
class OnlyRow {
 public:
  // Tells which columns are wanted. While the stages of a run are made.
  void Want(size_t column) { values_.emplace_back(column, nullptr); }
  void Set(const Schema& schema, std::span<const Column> columns);
  // A constant, or null if the join has no row or several, or if the value is too long to be worth it.
  std::shared_ptr<const BoundExpr> Value(size_t column) const;

 private:
  std::vector<std::pair<size_t, std::shared_ptr<const BoundExpr>>> values_;
};

// Conditions that rows have to pass further up in the plan, and that need the values of such rows. A scan that starts after these are
// known tests a copy of the conditions. The conditions themselves stay where they are, so a copy that says less, or none, only
// costs time. But a row that fails a condition has to come there. So behind one that can fail there are only copies if its own is
// complete, and is computed first: copies are missing at the end of the list, and never in the middle.
struct WaitingConditions {
  // A column from this one on stands for one of `values`.
  static constexpr size_t kFirstValue = SIZE_MAX / 2;
  struct Value {
    std::shared_ptr<const OnlyRow> row;
    size_t column;
  };
  std::vector<std::shared_ptr<const BoundExpr>> exprs;  // In the order in which rows come to them.
  std::vector<Value> values;
  bool closed = false;  // Nothing comes behind these.

  bool empty() const { return exprs.empty(); }
  // Adds the next condition, or what it says about other rows. Everything that gets into the list, on the way down and when the
  // values are known, comes through here.
  enum class Copy { Complete, Weaker };
  void Add(const BoundExpr& condition, std::shared_ptr<const BoundExpr> copy, Copy says);
  // The conditions with constants in place of the values. Nothing if no row can pass, because a value is NULL or does not pass itself.
  std::optional<std::vector<std::shared_ptr<const BoundExpr>>> WithConstants(const std::shared_ptr<QueryBudget>& budget) const;
};
// Whether a condition with such columns cannot fail on a row if what it computes of the values alone does not fail. A conversion of a
// column that is compared with a value counts as the column: see OnColumn(). WithConstants() finds out if that is so for the value.
bool FailsOnlyByValues(const std::shared_ptr<const BoundExpr>& condition);
}  // namespace quixote::detail
