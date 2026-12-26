// SPDX-License-Identifier: MIT
// Below IN or DISTINCT, a join is only asked which rows have a partner. It then gives each of them once, wherever that
// leaves the same result and the same errors.
#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

using namespace quixote;

namespace {
using Rows = std::vector<std::vector<Cell>>;
constexpr Cell null = std::nullopt;

struct Found {
  Rows rows;                     // sorted
  std::vector<uint64_t> joined;  // How many rows each join gives, sorted.
  int64_t inner;                 // How many of them are inner joins.
};
Found Run(Session& session, const std::string& sql) {
  const auto table = session.Sql(sql).Collect({.profile = true});
  Found found{Rows(table.num_rows()), {}, 0};
  for (size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto values = Values(table, c);
    for (size_t r = 0; r < values.size(); ++r) found.rows[r].push_back(values[r]);
  }
  std::ranges::sort(found.rows);
  const auto profile = *table.profile();
  for (const auto& op : profile.operators)
    if (op.name == "HashJoin") {
      found.joined.push_back(op.rows_out);
      found.inner += op.detail == "inner";
    }
  std::ranges::sort(found.joined);
  return found;
}

struct Case {
  std::string sql;
  Rows rows;
  std::vector<uint64_t> joined;
};
}  // namespace

int main() {
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  // Ten orders of four parts each, from warehouses 0 to 3. Orders 0 to 4 have all parts from warehouse 0. One part has
  // no order.
  session.Execute("CREATE TABLE parts AS SELECT NULLIF(range // 4, 10) AS o, CASE WHEN range < 20 THEN 0 ELSE range % 4 END AS w,"
              " range AS price, '5' AS text FROM range(0, 41)");
  session.Execute("CREATE TABLE typo AS SELECT o, w, CASE WHEN price = 39 THEN 'x' ELSE text END AS text FROM parts");
  session.Execute("CREATE TABLE orders AS SELECT range AS o, range % 3 AS shop, NULLIF(range % 2, 1) AS flag FROM range(0, 12)");
  const std::string pairs = "SELECT a.o FROM parts a, parts b WHERE a.o = b.o AND a.w <> b.w";
  const std::string both = "FROM orders JOIN parts ON orders.o = parts.o";
  int wrong = 0;
  for (const auto& [sql, rows, joined] : {
           // Each of the twenty parts has three partners. The outer query needs each order once.
           Case{"SELECT count(*) FROM orders WHERE o IN (" + pairs + ")", {{5}}, {5, 20}},
           Case{"SELECT count(*) FROM orders WHERE NOT EXISTS (" + pairs + " AND a.o = orders.o)", {{7}}, {7, 20}},
           Case{"SELECT DISTINCT o FROM (" + pairs + ")", {{5}, {6}, {7}, {8}, {9}}, {20}},
           Case{"SELECT count(DISTINCT o), min(o), max(o) FROM (" + pairs + ")", {{5, 5, 9}}, {20}},
           // Here it matters how often a row appears.
           Case{"SELECT count(*), sum(o) FROM (" + pairs + ")", {{60, 420}}, {60}},
           Case{"SELECT count(DISTINCT o), count(*) FROM (" + pairs + ")", {{5, 60}}, {60}},
           Case{"SELECT DISTINCT n FROM (SELECT count(*) OVER () AS n FROM (" + pairs + "))", {{60}}, {60}},
           Case{"SELECT count(*) FROM (SELECT DISTINCT n FROM (SELECT row_number() OVER (ORDER BY o) AS n FROM (" + pairs + ")))", {{60}}, {60}},
           Case{"SELECT min(o) FROM (SELECT o FROM (" + pairs + ") ORDER BY o LIMIT 5 OFFSET 12)", {{6}}, {60}},
           // One reader needs all rows of a part that two readers share.
           Case{"WITH p AS (" + pairs + ") SELECT (SELECT count(*) FROM p), count(*) FROM orders WHERE o IN (SELECT o FROM p)", {{60, 5}}, {1, 5, 60}},
           Case{"WITH p AS (" + pairs + ") SELECT count(*) FROM orders WHERE o IN (SELECT o FROM p) AND o + 1 IN (SELECT o + 0 FROM p)", {{4}}, {4, 5, 20}},
           // Only columns of one side are read: of the side that the join keeps in memory, or of the other one.
           Case{"SELECT DISTINCT shop " + both, {{0}, {1}, {2}}, {10}},
           Case{"SELECT DISTINCT flag " + both, {{null}, {0}}, {10}},
           Case{"SELECT DISTINCT shop, w " + both, {{0, 0}, {0, 1}, {0, 2}, {0, 3}, {1, 0}, {1, 1}, {1, 2}, {1, 3}, {2, 0}, {2, 1}, {2, 2}, {2, 3}}, {40}},
           Case{"SELECT shop, max(flag) " + both + " GROUP BY shop", {{0, 0}, {1, 0}, {2, 0}}, {10}},
           Case{"SELECT shop, sum(flag), count(*) " + both + " GROUP BY shop", {{0, 0, 16}, {1, 0, 12}, {2, 0, 12}}, {40}},
           // Operations on sets ask the same, unless they say ALL.
           Case{"SELECT shop " + both + " INTERSECT SELECT range FROM range(1, 9)", {{1}, {2}}, {10}},
           Case{"SELECT shop " + both + " EXCEPT SELECT range FROM range(1, 9)", {{0}}, {10}},
           Case{"SELECT shop " + both + " EXCEPT ALL SELECT range // 5 FROM range(0, 45)", {{0}, {0}, {0}, {0}, {0}, {0}, {0}, {0}, {0}, {0}, {0}, {1}, {1}, {1}, {1}, {1}, {1}, {1}, {2}, {2}, {2}, {2}, {2}, {2}, {2}}, {40}},
           Case{"SELECT DISTINCT shop FROM (SELECT shop " + both + " UNION ALL SELECT 7)", {{0}, {1}, {2}, {7}}, {10}},
           Case{"SELECT count(*) FROM (SELECT shop " + both + " UNION ALL SELECT 7)", {{41}}, {40}}}) {
    const auto found = Run(session, sql);
    if (found.rows != rows || found.joined != joined) {
      std::cerr << sql << "\ngives " << found.rows.size() << " rows, joins:";
      for (const auto n : found.joined) std::cerr << ' ' << n;
      std::cerr << '\n';
      ++wrong;
    }
  }
  CHECK(!wrong);
  // The condition can fail for a pair that comes behind the first partner. So this join stays an inner one.
  const auto below_in = [](const std::string& table, const std::string& condition) {
    return "SELECT count(*) FROM orders WHERE o IN (SELECT a.o FROM parts a, " + table + " b WHERE a.o = b.o AND " + condition + ")";
  };
  const std::string cast = "a.w + CAST(b.text AS INTEGER) > 0";
  const auto safe = Run(session, below_in("parts", "a.w + b.w >= 0")), inner = Run(session, below_in("parts", cast));
  CHECK(safe.rows == (Rows{{10}}) && safe.joined == (std::vector<uint64_t>{10, 40}) && !safe.inner);
  CHECK(inner.rows == (Rows{{10}}) && inner.joined == (std::vector<uint64_t>{10, 160}) && inner.inner == 1);
  bool failed = false;
  try {
    Run(session, below_in("typo", cast));
  } catch (const EngineError&) {
    failed = true;
  }
  CHECK(failed);
}
