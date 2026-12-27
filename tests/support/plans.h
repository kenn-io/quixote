// SPDX-License-Identifier: MIT
#pragma once
// What the planner makes of a statement, seen in EXPLAIN and in the profile. A program lists its statements with what has to
// hold, runs them with Check(), and says at the end whether any was wrong.
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "utf8.h"

namespace plans {
using namespace quixote;

inline int wrong = 0;

inline int Count(std::string_view text, std::string_view part) {
  int n = 0;
  for (auto at = text.find(part); at != text.npos; at = text.find(part, at + part.size())) ++n;
  return n;
}

struct Plan {
  std::string sql;
  std::map<std::string, int> shown = {};               // How often EXPLAIN has these texts.
  std::optional<std::vector<uint64_t>> built = {};     // The rows that each join keeps in memory, sorted.
  std::optional<std::vector<std::string>> kinds = {};  // The kind of each join, sorted.
  std::optional<int> scans = {};                       // Of tables.
  std::optional<std::vector<std::string>> rows = {};   // The answer, as ShowRow() writes it.
  std::optional<int> joins = {};
  std::optional<uint64_t> most_built = {}, most_joined = {};  // No join keeps or gives more rows.
  std::string same_as = {};                            // Another statement with this plan.
};

// The planner numbers the names that it makes. Two plans can have others for the same.
inline std::string Explain(Session& session, const std::string& sql) {
  auto text = session.Sql(sql).Explain();
  std::map<std::string, std::string> names;
  std::string out;
  for (size_t at = 0; at < text.size();) {
    auto end = at + 2;
    if (text.compare(at, 2, "__") == 0) {
      while (end < text.size() && text[end] >= 'a' && text[end] <= 'z') ++end;
      const auto digits = end;
      while (end < text.size() && text[end] >= '0' && text[end] <= '9') ++end;
      if (digits > at + 2 && end > digits) {
        out += names.emplace(text.substr(at, end - at), "#" + std::to_string(names.size())).first->second;
        at = end;
        continue;
      }
    }
    out += text[at++];
  }
  return out;
}

inline std::vector<std::string> ShowRows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

inline void Check(Session& session, const std::vector<Plan>& plans) {
  for (const auto& plan : plans) {
    const auto query = session.Sql(plan.sql);
    const auto text = query.Explain();
    std::string why;
    const auto need = [&](bool right, const std::string& what) { if (!right) why += (why.empty() ? "" : ", ") + what; };
    for (const auto& [part, times] : plan.shown) need(Count(text, part) == times, "'" + part + "' is not there " + std::to_string(times) + " times");
    const auto explained = *session.Execute("EXPLAIN " + plan.sql).table;
    need(*detail::StringAt(detail::Columns(FirstBatch(explained))[0], 0) == text, "EXPLAIN has another text");
    if (!plan.same_as.empty()) need(Explain(session, plan.sql) == Explain(session, plan.same_as), "not the plan of " + plan.same_as);
    std::vector<uint64_t> built;
    std::vector<std::string> kinds;
    int scans = 0;
    uint64_t most_joined = 0;
    if (plan.built || plan.kinds || plan.scans || plan.rows || plan.joins || plan.most_built || plan.most_joined) {
      const auto table = query.Collect({.profile = true});
      const auto profile = *table.profile();
      for (const auto& op : profile.operators) {
        scans += op.name == "TableScan";
        if (op.name != "HashJoin") continue;
        built.push_back(op.build_rows);
        kinds.push_back(op.detail);
        most_joined = std::max(most_joined, op.rows_out);
      }
      if (plan.rows) {
        const auto rows = ShowRows(table);
        std::string all;
        for (const auto& row : rows) all += "\n    " + row;
        need(rows == *plan.rows, "the answer is" + all + "\n ");
      }
    }
    std::ranges::sort(built);
    std::ranges::sort(kinds);
    need(!plan.built || built == *plan.built, "other sizes");
    need(!plan.kinds || kinds == *plan.kinds, "other kinds");
    need(!plan.scans || scans == *plan.scans, "other scans");
    need(!plan.joins || std::ssize(built) == *plan.joins, "other joins");
    need(!plan.most_built || (!built.empty() && built.back() <= *plan.most_built), "a join keeps too much");
    need(!plan.most_joined || (!built.empty() && most_joined <= *plan.most_joined), "a join gives too much");
    if (why.empty()) continue;
    ++wrong;
    std::cerr << plan.sql << "\n  " << why << "\n  " << text << "\n  " << scans << " scans, at most " << most_joined << " joined rows, joins:";
    for (size_t i = 0; i < built.size(); ++i) std::cerr << ' ' << kinds[i] << ' ' << built[i];
    std::cerr << '\n';
  }
}

inline void Run(Session& session, const std::vector<std::string>& statements) {
  for (const auto& sql : statements) session.Execute(sql);
}
}  // namespace plans
