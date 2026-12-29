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

std::string sancho::ProgramText::Describe(uint64_t at, const std::string& message) const {
  if (at & kPlace) at = SqlText::At((at & ~kPlace) >> 32, static_cast<uint32_t>(at)).offset;
  // What stands behind is advice for SQL, and a number of 64 bits has another name here.
  auto text = message.substr(0, message.find("; cast "));
  if (const auto type = text.rfind("int64"); type != text.npos) text.replace(type, 5, "an int");
  auto error = SqlText::Describe(at, text);
  const auto put = [&](std::string_view sql, std::string_view here) {
    if (const auto found = error.substr(0, error.find(text)).find(sql); found != error.npos) error.replace(found, sql.size(), here);
  };
  put(" of the statement behind '", " of the program behind '");
  put("SQL error", "Sancho error");
  return error;
}

Query Session::Sancho(std::string_view program, const std::map<std::string, Value>& params, const std::map<std::string, Query>& tables) const {
  return detail::ActiveStatement::Plan(*this, [&](const detail::ActiveStatement& active) {
    const auto text = std::make_shared<const sancho::ProgramText>(program);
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
