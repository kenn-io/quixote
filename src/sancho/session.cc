// SPDX-License-Identifier: MIT
#include "active_statement.h"
#include "sancho/plan.h"

namespace quixote {
sancho::Core sancho::Read(std::string_view program, const std::map<std::string, quixote::Value>& params, detail::PlanWork& work) {
  work.message =
      "Sancho error: the program is too large to plan: its tables pass on too many columns. Write `keep` with the "
      "columns that are needed instead of `keep all`, or use fewer lines that build on one another";
  return Check(Parse(program), params);
}

Query Session::Sancho(std::string_view program, const std::map<std::string, Value>& params, const std::map<std::string, Query>& tables) const {
  return detail::ActiveStatement::Plan(*this, [&](const detail::ActiveStatement& active) {
    const auto text = std::make_shared<const sql::SqlText>(std::string(program));
    sql::StatementState statement(active, text);
    const std::vector<sql::BoundParam> none;
    sql::PlannerState catalog{*this, statement, tables, none};
    return sancho::Plan(catalog, *text, sancho::Read(program, params, catalog.plan_work));
  });
}

std::vector<SanchoMistake> Session::CheckSancho(std::string_view program, const std::map<std::string, Value>& params,
                                                const std::map<std::string, Query>& tables) const {
  try {
    (void)Sancho(program, params, tables);
  } catch (const sancho::Mistake& mistake) {
    return {mistake.parts()};
  }
  return {};
}
}  // namespace quixote
