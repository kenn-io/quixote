// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// What becomes of the conditions of a join. One that reads one table alone, or none, has the same answer for all partners of a row. So
// it is tested once for each row, and not for each pair, unless it can fail: a row without a partner must not make a query fail that
// works today. Nor may an error go: where the side itself computes something that can fail, its conditions stay with the pairs as well.
struct JoinConditions {
  using Exprs = std::vector<std::shared_ptr<const BoundExpr>>;
  // On the columns of a side. A row that does not pass cannot come out, so it goes before the join.
  Exprs left_filter, right_filter;
  // The same for a side of which each row comes out. One that does not pass gets a missing key in the join, and so it has no partner:
  // no join takes two missing keys for equal ones. SQL says IS NOT DISTINCT FROM with other keys.
  Exprs left_key, right_key;
  Exprs pairs;  // On the columns of both. The join tests them for each pair.
  bool settled = false;  // Whether there was one that always holds. It is gone.
};
JoinConditions SortConditions(const JoinPlan& join);

// Puts the filters below the joins. They can go on from there, into a scan or below a grouping.
void FilterBelowJoins(JoinChild& root, std::vector<SharedProducer>& producers);
// Gives the rows that do not pass a missing key. That is a new column: the old key stays for all who read it. This runs after the
// conditions on a key have gone from one side to the other, because nobody recognizes the key in the new column, and before
// PruneColumns, which drops the old key if nobody reads it. The new keys may take a quarter of the memory limit. The conditions of a join
// for which that is too little stay with its pairs.
void LeaveKeysOut(JoinChild& root, std::vector<SharedProducer>& producers, size_t contexts, uint64_t limit);
}  // namespace quixote::detail
