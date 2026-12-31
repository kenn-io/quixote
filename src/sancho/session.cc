// SPDX-License-Identifier: MIT
#include "active_statement.h"
#include "sancho/plan.h"

namespace quixote {
sancho::Core sancho::Read(ProgramText& program, const std::map<std::string, quixote::Value>& params, detail::PlanWork& work) {
  work.message =
      "Sancho error: the program is too large to plan: its tables pass on too many columns. Write `keep` with the "
      "columns that are needed instead of `keep all`, or use fewer lines and functions that build on one another";
  const UsesScope scope(program.uses());
  auto parsed = Parse(program.sql(), program.uses());
  return Check(std::move(parsed), program.uses(), params);
}

std::string sancho::ProgramText::Describe(uint64_t at, const std::string& message) const {
  std::string functions;
  if (at & kPlace) {
    auto line = (at & ~kPlace) >> 32, column = at & UINT32_MAX;
    if (at & kUsed) {
      line = at >> 20 & (kSmall - 1), column = at & (kSmall - 1);
      functions = InFunctions(UsesOf(uses_, static_cast<std::uint32_t>(at >> 40 & (4 * kSmall - 1))));
    }
    at = SqlText::At(line, column).offset;
  }
  // What stands behind is advice for SQL, and a number of 64 bits has another name here.
  auto text = message.substr(0, message.find("; cast "));
  if (const auto type = text.rfind("int64"); type != text.npos) text.replace(type, 5, "an int");
  text += functions;
  auto error = SqlText::Describe(at, text);
  const auto put = [&](std::string_view sql, std::string_view here) {
    if (const auto found = error.substr(0, error.find(text)).find(sql); found != error.npos) error.replace(found, sql.size(), here);
  };
  put(" of the statement behind '", " of the program behind '");
  put("SQL error", "Sancho error");
  return error;
}

namespace {
Query PlanProgram(const Session& session, const detail::ActiveStatement& active, std::string_view program, const std::map<std::string, Value>& params, const std::map<std::string, Query>& tables) {
  const auto text = std::make_shared<sancho::ProgramText>(program);
  const sancho::UsesScope uses(text->uses());
  sql::StatementState statement(active, text);
  const std::vector<sql::BoundParam> none;
  sql::PlannerState catalog{session, statement, tables, none};
  return sancho::Plan(catalog, *text, sancho::Read(*text, params, catalog.plan_work));
}
}  // namespace

Query Session::Sancho(std::string_view program, const std::map<std::string, Value>& params, const std::map<std::string, Query>& tables) const {
  return detail::ActiveStatement::Plan(*this, [&](const auto& active) { return PlanProgram(*this, active, program, params, tables); });
}

std::vector<SanchoMistake> Session::CheckSancho(std::string_view program, const std::map<std::string, Value>& params,
                                                const std::map<std::string, Query>& tables) const {
  return detail::ActiveStatement::Plan(*this, [&](const auto& active) {
    std::vector<SanchoMistake> mistakes;
    try {
      (void)PlanProgram(*this, active, program, params, tables);
    } catch (const sancho::Mistake& mistake) {
      active.CheckHost();  // It can be the one of another program, which a catalog of the application has read for its answer.
      mistakes.push_back(mistake.parts());
    }
    return mistakes;
  });
}
}  // namespace quixote
