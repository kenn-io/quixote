// SPDX-License-Identifier: MIT
// What Sancho computes with a query of the engine.
#pragma once
#include <string_view>

#include "plan_work.h"
#include "quixote/query.h"
#include "sancho/core.h"
#include "sql/planner_internal.h"

namespace quixote::sancho {
// Parses and checks a program, which needs no tables. Each line and each column of a table counts for `work`, the limit that the
// caller has installed for this thread. It is also what answers a cancel.
Core Read(std::string_view program, const std::map<std::string, quixote::Value>& params, detail::PlanWork& work);
// The rows of the last table, in its order. The inputs are tables that SQL finds by the same names. `text` is the program, for
// the errors of that.
Query Plan(sql::PlannerState& catalog, const sql::SqlText& text, const Core& core);
}  // namespace quixote::sancho
