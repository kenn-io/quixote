// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Copies conditions on the keys of a grouping to the tables and files below it, so that rows of groups that nobody
// wants are not grouped. The conditions themselves stay where they are. Only those are copied that are sure to drop
// enough rows for the time that they take.
void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
