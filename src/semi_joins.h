// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Makes a semi-join of each inner join that is only asked which rows of one side have a partner, as below IN, EXISTS
// or DISTINCT. Such a join gives a row once, and not again for each partner. It has to run after PruneColumns, which
// finds the columns that nobody reads.
void UseSemiJoins(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
