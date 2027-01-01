// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>
#include "one_row.h"
#include "shared_subplan.h"

namespace quixote::detail {
// Moves the conditions above a UNION ALL of files into its branches, if the scans there can skip a good part of the rows.
void MoveFiltersIntoUnions(JoinChild& root, std::vector<SharedProducer>& producers);
// Copies conditions on the keys of a grouping to the tables and files below it, so that rows of groups that nobody
// wants are not grouped. The conditions themselves stay where they are. Only those are copied that are sure to drop
// enough rows for the time that they take.
void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers);
// What conditions on the rows of these stages, the last one first, say about the rows that the stages read.
WaitingConditions BelowStages(std::span<const std::shared_ptr<const BoundPlan>> stages, WaitingConditions conditions);
// The conditions on the left rows of a join: those from further up, those of `above`, the stage that reads the join, and its own. They
// can compare a left row with the only right one, if the left side starts after `row` is known. Without a `row` it does not.
WaitingConditions BesideRow(const JoinPlan& join, const BoundPlan& above, const WaitingConditions& later, const std::shared_ptr<OnlyRow>& row);
// The conditions from further up that say something about a right row of a join alone. The right side can start after their values are
// known, too.
WaitingConditions OnRightRows(const JoinPlan& join, const BoundPlan& above, const WaitingConditions& later);
// Whether these conditions drop enough of the rows that pass the `own` ones of a stage, so that it saves time to test them in the stage
// and not only later.
bool DropsMany(const Input& input, const std::vector<std::shared_ptr<const BoundExpr>>& own, const std::vector<std::shared_ptr<const BoundExpr>>& conditions);
// Which share of the rows that pass the `own` conditions passes these as well, by some rows of a table in memory. Nothing for others.
std::optional<double> ShareInMemory(const Input& input, const std::vector<std::shared_ptr<const BoundExpr>>& own, const std::vector<std::shared_ptr<const BoundExpr>>& conditions);
// A grouping of fewer rows takes no longer than to look for a better plan. Tests set less.
std::atomic<uint64_t>& RowsWorthFiltering();
}  // namespace quixote::detail
