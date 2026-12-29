// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// Prune unused columns top-down across joins, set operations, unary stages,
// and shared producers, preserving root output schemas. What nobody reads is
// not computed, so it cannot fail. Only scalar subqueries are still checked.
// Also gives each table of a host its narrowed source for this execution.
void PruneColumns(JoinChild& root, std::vector<SharedProducer>& producers);
// SQL projects a temporary join key beside the original column. Both names
// refer to the same input slot, even when only the original is selected.
bool IsKeyAlias(const BoundPlan& plan, size_t column, size_t key);
}  // namespace quixote::detail
