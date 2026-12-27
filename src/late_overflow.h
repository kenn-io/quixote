// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// A column of a subquery that can overflow, such as a + b, is an error only on a row that the query needs. A join above the
// subquery can drop rows. So this computes such a column above the join, from the columns that it reads. It runs before
// PruneColumns, which removes what nobody reads any more. Plans without such a column stay as they are.
void ComputeOverflowsAboveJoins(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
