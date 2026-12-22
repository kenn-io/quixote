// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Prune unused columns top-down across joins, set operations, unary stages,
// and shared producers, preserving root output schemas and throwing expressions.
// Also gives each table of a host its narrowed source for this execution.
void PruneColumns(JoinChild& root, std::vector<SharedProducer>& producers);
}  // namespace quixote::detail
