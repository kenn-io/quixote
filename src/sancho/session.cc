// SPDX-License-Identifier: MIT
#include "active_statement.h"
#include "sancho/plan.h"

namespace quixote {
sancho::Core sancho::Read(ProgramText& program, const std::map<std::string, quixote::Value>& params, detail::PlanWork& work) {
  work.message =
      "Sancho error: the program is too large to plan: its tables pass on too many columns. Write `keep` with the "
      "columns that are needed instead of `keep all`, or use fewer lines and functions that build on one another";
  const UsesScope scope(program.uses(), program.files());
  auto parsed = Parse(program.files(), program.uses());
  return Check(std::move(parsed), program.uses(), params);
}

std::string sancho::ProgramText::Describe(uint64_t at, const std::string& message) const {
  const UsesScope scope(uses_, files_);
  std::string functions;
  std::size_t in_all = 0;  // The line in the text of all files, or 0.
  if (at & kPlace) {
    auto line = (at & ~kPlace) >> 32, column = at & UINT32_MAX;
    if (at & kUsed) {
      line = at >> 20 & (kSmall - 1), column = at & (kSmall - 1);
      functions = InFunctions(UsesOf(uses_, static_cast<std::uint32_t>(at >> 40 & (4 * kSmall - 1))), FileOf(line).file);
    }
    in_all = line;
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
  if (in_all && files_.files.size() > 1) {
    const auto [line, file] = FileOf(in_all);
    put("SQL error at line " + std::to_string(in_all) + ",", "Sancho error" + (file ? " in " + *file : std::string()) + " at line " + std::to_string(line) + ",");
    const auto shown = "\nLINE " + std::to_string(in_all) + ":";
    if (const auto found = error.rfind(shown); found != error.npos) {
      const auto number = std::to_string(line);
      const auto shorter = std::to_string(in_all).size() - number.size();
      error.replace(found, shown.size(), "\nLINE " + number + ":");
      if (const auto mark = error.find('\n', found + 1); mark != error.npos) error.erase(mark + 1, shorter);  // It stays below its place.
    }
  }
  put("SQL error", "Sancho error");
  return Shown(std::move(error));
}

namespace {
Query PlanProgram(const Session& session, const detail::ActiveStatement& active, std::string_view program, const std::map<std::string, Value>& params, const std::map<std::string, Query>& tables,
                  const std::map<std::string, std::string>& files) {
  const auto text = std::make_shared<sancho::ProgramText>(sancho::Gather(program, files, [&] { active.Check(); }));
  const sancho::UsesScope uses(text->uses(), text->files());
  sql::StatementState statement(active, text);
  const std::vector<sql::BoundParam> none;
  sql::PlannerState catalog{session, statement, tables, none};
  return sancho::Plan(catalog, *text, sancho::Read(*text, params, catalog.plan_work));
}
}  // namespace

Query Session::Sancho(std::string_view program, const std::map<std::string, Value>& params, const std::map<std::string, Query>& tables, const std::map<std::string, std::string>& files) const {
  return detail::ActiveStatement::Plan(*this, [&](const auto& active) { return PlanProgram(*this, active, program, params, tables, files); });
}

std::vector<SanchoMistake> Session::CheckSancho(std::string_view program, const std::map<std::string, Value>& params,
                                                const std::map<std::string, Query>& tables, const std::map<std::string, std::string>& files) const {
  return detail::ActiveStatement::Plan(*this, [&](const auto& active) {
    std::vector<SanchoMistake> mistakes;
    try {
      (void)PlanProgram(*this, active, program, params, tables, files);
    } catch (const sancho::Mistake& mistake) {
      active.CheckHost();  // It can be the one of another program, which a catalog of the application has read for its answer.
      mistakes.push_back(mistake.parts());
    }
    return mistakes;
  });
}
}  // namespace quixote
