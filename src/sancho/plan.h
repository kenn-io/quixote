// SPDX-License-Identifier: MIT
// What Sancho computes with a query of the engine.
#pragma once
#include "quixote/query.h"
#include "sancho/core.h"
#include "sql/planner_internal.h"

namespace quixote::sancho {
// The rows of the last table, in its order. The inputs are tables that SQL finds by the same names.
Query Plan(sql::PlannerState& catalog, const Core& core);
}  // namespace quixote::sancho
