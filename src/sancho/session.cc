// SPDX-License-Identifier: MIT
#include "active_statement.h"
#include "sancho/plan.h"

namespace quixote {
Query Session::Sancho(std::string_view program, const std::map<std::string, Query>& tables) const {
  return detail::ActiveStatement::Plan(*this, [&](const detail::ActiveStatement& active) {
    const auto core = sancho::Check(sancho::Parse(program));
    sql::StatementState statement(active, program.size());
    const std::vector<sql::BoundParam> parameters;
    sql::PlannerState catalog{*this, statement, tables, parameters};
    return sancho::Plan(catalog, core);
  });
}
}  // namespace quixote
