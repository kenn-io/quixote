// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Copies conditions on the keys of a grouping to below it, as far down as they can go, so that rows of groups
// that nobody wants are not grouped. The conditions themselves stay where they are.
void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
