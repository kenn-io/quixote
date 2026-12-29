// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "sql/ast.h"

namespace quixote::sql {

// "days" and "DAY" as "day", for the ten units the engine adds and counts.
std::optional<std::string> TryNormalizeIntervalUnit(std::string_view raw);

// The text of INTERVAL '1 year 2 months' or INTERVAL '1 day 02:03:04' as Interval nodes
// to add in turn: months, then days, then time, as DuckDB and PostgreSQL do.
std::vector<ExprAst> ParseIntervalText(std::string_view text, Position pos);

// Whether an argument is INTERVAL ... or -INTERVAL ..., which has no value of its own.
bool IsInterval(const ExprAst& arg);

// The value of INTERVAL ..., -INTERVAL ... or a string with the text of one. Fails for any
// other expression; `what` names the function in the error.
struct IntervalValue { __int128 months = 0, days = 0, micros = 0; };
IntervalValue ReadInterval(const ExprAst& ast, const std::string& what);

}  // namespace quixote::sql
