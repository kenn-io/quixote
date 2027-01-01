// SPDX-License-Identifier: MIT
// A list of the different values of each group takes two groupings: by the keys and the value, and then by the keys. So no group keeps
// rows that the list does not need. What the lists are is in tests/sql/aggregates/lists_of_different_values.test.
#include <algorithm>
#include <filesystem>
#include <optional>
#include <string>
#include <vector>

#include "check.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kRows = 30'000;
// 100 groups with 300 rows each, 7 different `x` and 5 different `s` in each.
const std::string kMade = "SELECT r % 100 AS k, r // 100 % 7 AS x, 'text ' || r // 100 % 5 AS s, r AS y, r::DOUBLE / 7 AS d, (r // 100 % 7)::DOUBLE AS z FROM (SELECT range AS r FROM range(30000)) AS q";

// The rows that each grouping hands on, the largest number first. Explain() has to say the same.
std::vector<uint64_t> Groupings(Session& session, const std::string& values, const std::string& rest = " GROUP BY k") {
  const auto query = session.Sql("SELECT " + values + " FROM t" + rest);
  const auto profile = *query.Collect({.profile = true}).profile();
  std::vector<uint64_t> rows;
  for (const auto& step : profile.operators) if (step.name == "GroupBy") rows.push_back(step.rows_out);
  std::ranges::sort(rows, std::greater());
  if ((query.Explain().find("group in two steps [") != std::string::npos) != (rows.size() == 2)) throw std::runtime_error("the plan is another one: " + values);
  return rows;
}

void EachValueGoesOnOnce() {
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({threads, 1, 256 << 20}), 128 << 20);
    session.RegisterTable("t", session.Sql(kMade).Collect());
    const auto check = [&](const std::string& values, const std::vector<uint64_t>& expected, const std::string& rest = " GROUP BY k") {
      if (Groupings(session, values, rest) != expected) throw std::runtime_error("other groupings with " + std::to_string(threads) + " threads: " + values + rest);
    };
    for (const std::string list : {"list(DISTINCT x)", "k, list(DISTINCT x ORDER BY x DESC)", "k, len(list(DISTINCT x)) + 1", "k, list(DISTINCT x), count(DISTINCT x)",
                                   "k, list(DISTINCT x), list(DISTINCT x ORDER BY x), count(*), sum(y), avg(y), min(s), max(d::DECIMAL(9, 2))",
                                   "k, list(DISTINCT x) FILTER (WHERE x IS NOT NULL)", "k, list(DISTINCT x + 1)"})
      check(list, {700, 100});
    check("k, string_agg(DISTINCT s, '|')", {500, 100});
    // What is made of x, beside a count or a list of x: one row for each x is enough, but the list has to look for equal values.
    for (const std::string list : {"k, count(DISTINCT x), list(DISTINCT x % 2)", "k, list(DISTINCT x), list(DISTINCT x % 2), string_agg(DISTINCT (x % 3)::VARCHAR, ',')", "k, list(DISTINCT z), list(DISTINCT z) FILTER (WHERE z > 1)", "k, count(DISTINCT z), list(DISTINCT z > 2)"})
      check(list, {700, 100});
    check("k, string_agg(DISTINCT s, '|' ORDER BY s), list(DISTINCT s)", {500, 100});
    check("list(DISTINCT x)", {7, 1}, "");
    check("string_agg(DISTINCT s, '|'), count(*), sum(y), avg(y), max(y)", {5, 1}, "");
    check("k, list(DISTINCT x)", {700, 100}, " GROUP BY k HAVING len(list(DISTINCT x)) > 3");
    // These need more than one row for each value, or two steps could give something else.
    for (const std::string list : {"k, list(x)", "k, list(DISTINCT x), list(x)", "k, list(DISTINCT x ORDER BY y)", "k, list(DISTINCT x) FILTER (WHERE y > 10)", "k, list(DISTINCT x), list(DISTINCT s)",
                                   "k, list(DISTINCT x), sum(d)", "k, count(DISTINCT z), list(DISTINCT z::VARCHAR)", "k, list(DISTINCT z) FILTER (WHERE z::VARCHAR <> '-0.0')", "k, list(DISTINCT z ORDER BY z::VARCHAR)",
                                   "k, list(DISTINCT x), count(DISTINCT s)", "k, list(DISTINCT x), median(y)"})
      check(list, {100});
    check("list(DISTINCT x), list(DISTINCT s)", {1}, "");
  }
}

// A group with many rows and few values fits into little memory, and a group goes to disk as any other does.
void ListsTakeLittleMemory() {
  const auto path = MakeTestDirectory("quixote-different-values");
  std::optional<std::vector<std::string>> expected;
  for (const auto& [kib, disk] : {std::pair{65536, false}, {1536, false}, {1536, true}, {256, true}}) {
    const auto runtime = MakeTestRuntime({4, 1, 256 << 20, disk ? path : std::filesystem::path()});
    Session session(runtime, uint64_t{static_cast<uint64_t>(kib)} << 10), maker(runtime, 64 << 20);
    session.RegisterTable("t", maker.Sql(kMade).Collect());
    std::vector<std::string> rows;
    const auto result = session.Sql("SELECT k, list(DISTINCT x ORDER BY x) AS xs, string_agg(DISTINCT x::VARCHAR, ',' ORDER BY x::VARCHAR) AS all_xs, count(*) AS n FROM t GROUP BY k").Collect();
    for (const auto& batch : result.batches()) for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      std::string text;
      for (size_t c = 0; c < batch.schema().fields.size(); ++c) text += Show(Columns(batch)[c], batch.schema().fields[c].type, row) + " ";
      rows.push_back(std::move(text));
    }
    std::ranges::sort(rows);
    CHECK(rows.size() == 100);
    if (!expected) expected = rows;
    CHECK(rows == *expected);
  }
  CHECK(expected->front().find("0,1,2,3,4,5,6") != std::string::npos);
}
}  // namespace

int main() {
  try {
    RUN(EachValueGoesOnOnce());
    RUN(ListsTakeLittleMemory());
  } catch (const std::exception& error) {
    std::fprintf(stderr, "%s\n", error.what());
    return 1;
  }
}
