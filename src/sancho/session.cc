// SPDX-License-Identifier: MIT
#include "active_statement.h"
#include "sancho/plan.h"

namespace quixote {
Query Session::Sancho(std::string_view program, const std::map<std::string, Query>& tables) const {
  return detail::ActiveStatement::Plan(*this, [&](const detail::ActiveStatement& active) {
    sql::StatementState statement(active, program.size());
    const std::vector<sql::BoundParam> parameters;
    // While it lives, each line and each column of a table counts as work, which has a limit and can be cancelled.
    sql::PlannerState catalog{*this, statement, tables, parameters};
    catalog.plan_work.message =
        "Sancho error: the program is too large to plan: its tables pass on too many columns. Write `keep` with the "
        "columns that are needed instead of `keep all`, or use fewer lines that build on one another";
    return sancho::Plan(catalog, sancho::Check(sancho::Parse(program)));
  });
}
}  // namespace quixote
