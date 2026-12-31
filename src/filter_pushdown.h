// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Moves the conditions above a UNION ALL of files into its branches, if the scans there can skip a good part of the rows.
void MoveFiltersIntoUnions(JoinChild& root, std::vector<SharedProducer>& producers);
// Copies conditions on the keys of a grouping to the tables and files below it, so that rows of groups that nobody
// wants are not grouped. The conditions themselves stay where they are. Only those are copied that are sure to drop
// enough rows for the time that they take.
void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers);
// A grouping of fewer rows takes no longer than to look for a better plan. Tests set less.
std::atomic<uint64_t>& RowsWorthFiltering();
}  // namespace quixote::detail
