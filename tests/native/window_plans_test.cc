// SPDX-License-Identifier: MIT
// How many sorts and window steps the window functions of one statement need. tests/sql_templates/window_forms.py checks what they answer.
#include <algorithm>
#include <iostream>
#include <string>
#include <string_view>
#include <vector>

#include "check.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
const std::string kOver = "OVER (PARTITION BY p ORDER BY v, id)";

QueryProfile Run(Session& session, const std::string& columns, const std::string& rest = "") {
  return *session.Sql("SELECT id, " + columns + " FROM t" + rest).Collect({.profile = true}).profile();
}
auto Steps(const QueryProfile& profile, std::string_view name) { return std::ranges::count(profile.operators, name, &OperatorProfile::name); }

struct Case {
  std::string columns;
  long count;
};

void FunctionsShareASort(Session& session) {
  const std::string to_the_end = "OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)";
  for (const auto& [columns, sorts] : std::vector<Case>{
           // The same partitions and order, with any frames and however they are written.
           {"sum(v) " + kOver + " AS a, rank() " + kOver + " AS b, lag(v) " + kOver + " AS c", 1},
           {"sum(v) " + kOver + " AS a, max(v) OVER (PARTITION BY p ORDER BY v, id ROWS 1 PRECEDING) AS b,"
            " first_value(id) OVER (PARTITION BY p ORDER BY v, id GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS c", 1},
           {"sum(v) OVER (PARTITION BY t.p ORDER BY V, id) AS a, rank() OVER w AS b", 1},
           {"sum(v) OVER (PARTITION BY id % 3 ORDER BY abs(v), id) AS a, count(v) OVER (PARTITION BY id % 3 ORDER BY abs(v), id) AS b", 1},
           // Another order, direction, place of the nulls or partition.
           {"sum(v) " + kOver + " AS a, sum(v) OVER (PARTITION BY p ORDER BY v DESC, id) AS b", 2},
           {"sum(v) " + kOver + " AS a, sum(v) OVER (PARTITION BY p ORDER BY v NULLS FIRST, id) AS b", 2},
           {"sum(v) " + kOver + " AS a, sum(v) OVER (ORDER BY v, id) AS b", 2},
           // Exact totals of a partition do not depend on its order. Sums of floating-point numbers do, in their last digits.
           {"sum(v) OVER (PARTITION BY p) AS a, rank() " + kOver + " AS b, count(*) OVER (PARTITION BY p) AS c, count(DISTINCT v) OVER (PARTITION BY p) AS d,"
            " min(v) OVER (PARTITION BY p) AS e", 1},
           {"sum(d) OVER (PARTITION BY p) AS a, rank() " + kOver + " AS b", 2},
           {"percent_rank() " + kOver + " AS a, cume_dist() " + kOver + " AS b, ntile(2) " + kOver + " AS c", 1},
           // A frame of its own keeps a function out of the order of others, wherever it stands.
           {"count(*) OVER (PARTITION BY p) AS a, sum(v) OVER (PARTITION BY p RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE CURRENT ROW) AS b,"
            " rank() " + kOver + " AS c", 2},
           {"percent_rank() " + kOver + " AS a, sum(v) OVER (PARTITION BY p ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS b, max(v) OVER (PARTITION BY p) AS c", 2},
           // Without partitions a function that needs one thread does not take the others along.
           {"sum(v) OVER (ORDER BY id) AS a, rank() OVER (ORDER BY id) AS b, lag(v) OVER (ORDER BY id) AS c", 1},
           {"sum(v) OVER (ORDER BY id) AS a, sum(d) OVER (ORDER BY id) AS b, avg(d) OVER (ORDER BY id) AS c", 2},
           {"sum(v) OVER (ORDER BY id) AS a, first_value([v]) OVER (ORDER BY id) AS b", 2}}) {
    const auto profile = Run(session, columns, " WINDOW w AS (PARTITION BY p ORDER BY v, id)");
    if (Steps(profile, "Sort") != sorts) std::cerr << columns << ": " << Steps(profile, "Sort") << " sorts\n";
    CHECK(Steps(profile, "Sort") == sorts);
  }
  // row_number() has a window of its own beside the sum of d, which needs one thread. The other two would not need one, but their results
  // would have to go through the second sort. With little memory that means to disk.
  const auto profile = Run(session, "row_number() OVER (ORDER BY id) AS a, sum(v) " + to_the_end + " AS b, sum(d) " + to_the_end + " AS c, sum(v) OVER () AS e");
  std::vector<long> columns;
  for (const auto& step : profile.operators)
    if (step.name == "Sort") columns.push_back(std::ranges::count(step.detail, ','));
  CHECK(columns.size() == 2 && columns[1] == columns[0] + 1);
}

void TotalsOfAllRowsNeedNoWindow(Session& session) {
  const std::string to_the_end = "OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)";
  for (const auto& [columns, windows] : std::vector<Case>{
           {"percent_rank() OVER (ORDER BY v) AS a", 1},
           {"percent_rank() OVER (ORDER BY v) AS a, cume_dist() OVER (ORDER BY v) AS b, ntile(5) OVER (ORDER BY v, id) AS c", 2},
           {"v * 100 / sum(v) OVER () AS a, row_number() OVER (ORDER BY id) AS b, max(v) OVER () AS c", 1},
           // It goes along with a function that needs one thread too.
           {"sum(d) OVER (ORDER BY id) AS a, sum(v) OVER () AS b", 1},
           // A sum whose last digits depend on the order stays by itself.
           {"sum(v) OVER (ORDER BY id) AS a, sum(d) OVER () AS b", 2},
           {"sum(v) OVER () AS a, count(*) OVER () AS b", 1},
           // The sum needs one thread. The count does not, but a window of its own would cost a second sort.
           {"count(*) " + to_the_end + " AS a, sum(d) " + to_the_end + " AS b", 1},
           {"count(*) " + to_the_end + " AS a, sum(d) OVER (ORDER BY id) AS b, row_number() OVER (ORDER BY id) AS c", 2},
           // The sort cannot find such a total, so it keeps a window of its own.
           {"sum(v) OVER (ORDER BY id) AS a, count(DISTINCT v) OVER () AS b", 2}, {"sum(v) OVER (ORDER BY id) AS a, sum(DISTINCT v) OVER () AS b", 2},
           {"sum(v) OVER (ORDER BY id) AS a, min(p) OVER () AS b", 2}, {"sum(v) OVER (ORDER BY id) AS a, min(d) OVER () AS b", 2}}) {
    const auto profile = Run(session, columns);
    if (Steps(profile, "Window") != windows) std::cerr << columns << ": " << Steps(profile, "Window") << " windows\n";
    CHECK(Steps(profile, "Window") == windows);
  }
  // The same call in SELECT and QUALIFY is one window.
  CHECK(Steps(Run(session, "row_number() OVER (PARTITION BY p) AS n", " QUALIFY n = 1"), "Window") == 1);
}

// Beside a total that needs one thread, the other function keeps all of them.
void OtherFunctionsKeepTheirThreads(Session& session) {
  for (const std::string total : {"count(DISTINCT v)", "sum(DISTINCT v)", "min(p)", "min(d)"}) {
    const auto profile = Run(session, "sum(v) OVER (ORDER BY id) AS a, " + total + " OVER () AS b");
    CHECK(std::ranges::any_of(profile.spans, [](const TraceSpan& span) { return span.name == "Window.Rows"; }));
  }
}
}  // namespace

int main() {
  try {
    for (const std::size_t threads : {1, 4}) {
      Session session(MakeTestRuntime({threads, 1, 64 << 20}), 16 << 20);
      session.Execute("CREATE TABLE t AS SELECT * FROM (VALUES (0, 'a', 5, 0.5::DOUBLE), (1, 'a', 3, 0.25), (2, 'b', NULL, 0.75), (3, 'a', 3, 1.25), (4, NULL, 8, 1.5),"
                      " (5, 'b', 1, 2.5), (6, 'c', 7, 3.5), (7, 'a', NULL, 4.25), (8, 'b', 2, 0.5), (9, NULL, 2, 5.0), (10, 'a', 9, 0.125), (11, 'b', 1, 1.0)) AS r(id, p, v, d)");
      RUN(FunctionsShareASort(session));
      RUN(TotalsOfAllRowsNeedNoWindow(session));
      if (threads > 1) RUN(OtherFunctionsKeepTheirThreads(session));
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
