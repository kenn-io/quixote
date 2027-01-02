// SPDX-License-Identifier: MIT
// A condition on the keys of a grouping runs below it, too, where that gives the same rows and is sure to save time. If a
// value below it can fail, it runs there in any case, because such a value is no error in a row that the condition drops.
// One on the keys by which a window divides its rows always runs below the window, and only there.
#include "array_fixture.h"
#include "check.h"
#include "filter_pushdown.h"
#include "quixote/error.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include <algorithm>
#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <vector>

using namespace quixote;

namespace {
using Rows = std::vector<std::vector<Cell>>;
constexpr Cell null = std::nullopt;
constexpr uint64_t kRows = 200;

// Days 0 to 23 and null, each with eight sales. Every shop sells on every day.
const std::string kSales =
    "CREATE TABLE sales AS SELECT NULLIF(range % 25, 24) AS day, range % 4 AS shop, range AS price,"
    " CASE WHEN range % 3 = 0 THEN 0.0e0 ELSE -0.0e0 END AS zero, CASE WHEN range % 25 = 7 THEN 'x' ELSE '5' END AS text,"
    " 'only one' AS tenant, CASE WHEN range % 50 = 1 THEN CAST('50000000000000000000000000000000000000' AS DECIMAL(38, 0))"
    " ELSE CAST(1 AS DECIMAL(38, 0)) END AS amount FROM range(0, 200)";
const std::string kDaily = "(SELECT day, sum(price) AS total, count(*) AS n FROM sales GROUP BY day)";
constexpr int64_t kTotal5 = 740;  // Of day 5.
const std::string kLast = "(SELECT day, shop, price, row_number() OVER (PARTITION BY day ORDER BY price DESC) AS place FROM sales)";
const std::string kTwoDays = "WITH daily AS " + kDaily + " SELECT a.n, b.n FROM daily a, daily b WHERE a.day = 5";

struct Found {
  Rows rows;                      // sorted
  std::vector<uint64_t> grouped;  // How many rows each grouping or sort has read, sorted.
};
Found Run(Session& session, const std::string& sql) {
  const auto table = session.Sql(sql).Collect({.profile = true});
  Found found{Rows(table.num_rows()), {}};
  for (size_t c = 0; c < table.schema().fields.size(); ++c) {
    const auto values = Values(table, c);
    for (size_t r = 0; r < values.size(); ++r) found.rows[r].push_back(values[r]);
  }
  std::ranges::sort(found.rows);
  const auto profile = *table.profile();
  for (const auto& op : profile.operators)
    if (op.name == "GroupBy" || op.name == "Distinct" || op.name == "Sort") found.grouped.push_back(op.rows_in);
  std::ranges::sort(found.grouped);
  return found;
}

// Eighteen comparisons, more than it is worth to make for each row.
std::string NineReaders() {
  std::string from, where;
  for (int day = 0; day < 9; ++day) {
    const auto name = "d" + std::to_string(day);
    from += (day ? ", daily " : " FROM daily ") + name;
    where += (day ? " AND " : " WHERE ") + name + ".day = " + std::to_string(day) + " AND " + name + ".day < 24";
  }
  return " SELECT d0.n" + from + where;
}

// Of a single reader, and too many as well.
std::string ManyConditions() {
  std::string sql;
  for (int day = 100; day < 300; ++day) sql += " AND a.day < " + std::to_string(day);
  return sql;
}

struct Case {
  std::string sql;
  Rows rows;
  std::vector<uint64_t> grouped = {};  // Not checked if there is none.
};
const std::vector<Case> kCases = {
    // Rows of other groups are not grouped.
    {"SELECT * FROM " + kDaily + " WHERE day = 5", {{5, kTotal5, 8}}, {8}},
    {"WITH daily AS " + kDaily + " SELECT * FROM daily WHERE day = 5 AND total > 0", {{5, kTotal5, 8}}, {8}},
    {"SELECT day, count(*) FROM sales GROUP BY day HAVING day = 5", {{5, 8}}, {8}},
    {"SELECT n FROM " + kDaily + " WHERE day IS NULL", {{8}}, {8}},
    {"SELECT * FROM (SELECT DISTINCT day, shop FROM sales) WHERE day = 5 AND shop = 1", {{5, 1}}, {2}},
    {"SELECT * FROM (SELECT day, max(n) FROM (SELECT day, shop, count(*) AS n FROM sales GROUP BY day, shop) GROUP BY day) WHERE day = 5",
     {{5, 2}}, {4, 8}},
    {"SELECT * FROM (SELECT day, count(DISTINCT shop), count(*) FROM sales GROUP BY day) WHERE day = 5", {{5, 4, 8}}, {8}},
    // This takes two steps, and how many rows the second one says it has read depends on the threads.
    {"SELECT * FROM (SELECT day, count(DISTINCT shop) FROM sales GROUP BY day) WHERE day = 5", {{5, 4}}},
    {"SELECT * FROM (SELECT week, count(*) FROM sales JOIN days USING (day) GROUP BY week) WHERE week = 0", {{0, 56}}, {56}},
    {"SELECT * FROM (SELECT day, count(*) FROM (SELECT day FROM sales UNION ALL SELECT day FROM days) GROUP BY day) WHERE day = 5",
     {{5, 9}}, {9}},
    {"SELECT a.day, b.n FROM days a LEFT JOIN " + kDaily + " b ON a.day = b.day WHERE a.day = 5", {{5, 8}}, {8}},
    {"SELECT day FROM days WHERE day = 5 AND NOT EXISTS (SELECT 1 FROM " + kDaily + " d WHERE d.day = days.day)", {}, {8}},
    // The days that are computed all stay, unless the computation can overflow.
    {"SELECT * FROM (SELECT day, count(*) FROM (SELECT day FROM sales UNION ALL SELECT greatest(day, 0) FROM days) GROUP BY day) WHERE day = 5",
     {{5, 9}}, {8 + 25}},
    {"SELECT * FROM (SELECT day, count(*) FROM (SELECT day FROM sales UNION ALL SELECT day + 1 FROM days) GROUP BY day) WHERE day = 5",
     {{5, 9}}, {9}},

    // Of a grouping with several readers, the rows stay that one of them wants.
    {kTwoDays + " AND b.day = 6", {{8, 8}}, {16}},
    {kTwoDays + " AND b.day = 5", {{8, 8}}, {8}},
    {kTwoDays + " AND cos(a.day) < 2 AND b.day = 6", {{8, 8}}, {16}},
    {kTwoDays + " AND a.total > 0 AND ((b.day = 6 AND b.n > 0) OR b.day = 7)", {{8, 8}, {8, 8}}, {24}},
    {"WITH daily AS " + kDaily + " SELECT a.day, b.n FROM (SELECT day, max(n) FROM daily WHERE day < 2 GROUP BY day) a, daily b WHERE b.day = 5",
     {{0, 8}, {1, 8}}, {2, 24}},
    {"WITH both AS (SELECT 's' AS kind, day, count(*) AS n FROM sales GROUP BY day UNION ALL SELECT 'd', day, count(*) FROM days GROUP BY day)"
     " SELECT a.n, b.n, c.n FROM both a, both b, both c"
     " WHERE a.kind = 's' AND a.day = 5 AND b.kind = 'd' AND b.day = 5 AND c.kind = 's' AND c.day = 6", {{8, 1, 8}}, {2, 16}},
    // One of them needs all rows. That of day 7 is only known by its total, and a count needs each day.
    {kTwoDays + " AND (b.day = 6 OR b.total = 756)", {{8, 8}, {8, 8}}, {kRows}},
    {"WITH daily AS " + kDaily + " SELECT a.n, b.n FROM daily a, (SELECT count(*) AS n FROM daily) b WHERE a.day = 5", {{8, 25}}, {25, kRows}},
    {"WITH daily AS " + kDaily + " SELECT count(*), count(b.n) FROM daily a LEFT JOIN daily b ON a.day = b.day + 1 AND b.day = 5",
     {{25, 1}}, {25, kRows}},
    // The weeks have two readers as well, and need all days.
    {"WITH daily AS " + kDaily + ", weeks AS (SELECT day // 7 AS week, sum(n) AS n FROM daily GROUP BY day // 7)"
     " SELECT a.n, b.n, c.n FROM daily a, weeks b, weeks c WHERE a.day = 5 AND b.week = 0 AND c.week = 1", {{8, 56, 56}}, {25, kRows}},
    // The rounds start at day 3, which the join at the end does not want.
    {"WITH RECURSIVE daily AS " + kDaily + ", steps AS (SELECT day, n FROM daily WHERE day = 3"
     " UNION ALL SELECT d.day, d.n FROM steps s JOIN daily d ON d.day = s.day + 7)"
     " SELECT s.day FROM steps s JOIN daily d ON d.day = s.day WHERE d.day IN (5, 10)", {{10}}, {kRows}},
    {"WITH daily AS " + kDaily + NineReaders(), {{8}}, {kRows}},
    {kTwoDays + " AND b.day = 6" + ManyConditions(), {{8, 8}}, {kRows}},

    // To test each row would take time and drop few of them, or a search in a text would take longer than to group it.
    {"SELECT n FROM (SELECT tenant, count(*) AS n FROM sales GROUP BY tenant) WHERE tenant = 'only one'", {{200}}, {kRows}},
    {"SELECT count(*) FROM " + kDaily + " WHERE day >= 1", {{23}}, {kRows, 23}},
    {"SELECT n FROM " + kDaily + " WHERE day = 5 OR day = 30 OR day = 31", {{8}}, {8}},
    {"SELECT n FROM " + kDaily + " WHERE day = 5 OR day = 30 OR day = 31 OR day = 32 OR day = 33", {{8}}, {kRows}},
    {"SELECT n FROM " + kDaily + " WHERE day IN (5, 30, 31, 32, 33, 34, 35, 36, 37)", {{8}}, {kRows}},
    {"SELECT n FROM " + kDaily + " WHERE sin(day) = 0.0e0", {{8}}, {kRows}},
    {"SELECT n FROM (SELECT text, count(*) AS n FROM sales GROUP BY text) WHERE text IN ('x', 'a', 'b', 'c', 'd')", {{8}}, {8}},
    {"SELECT n FROM (SELECT text, count(*) AS n FROM sales GROUP BY text) WHERE text LIKE '%x%'", {{8}}, {kRows}},
    {"SELECT n FROM (SELECT text, count(*) AS n FROM sales GROUP BY text) WHERE text = 'x'", {{8}}, {8}},

    // A window has nothing to do for days that nobody wants.
    {"SELECT day, price FROM " + kLast + " WHERE day = 5 AND place = 1", {{5, 180}}, {8}},
    {"SELECT day, price FROM " + kLast + " WHERE day = (SELECT max(day) - 19 FROM days) AND place = 1", {{5, 180}}, {8, 25}},
    {"SELECT day, price FROM " + kLast + " WHERE place = 1 AND (day = 5 OR day IS NULL)", {{null, 199}, {5, 180}}, {16}},
    // Also if that drops few rows, or takes longer than one comparison.
    {"SELECT max(place) FROM " + kLast + " WHERE day >= 1", {{8}}, {184, 184}},
    {"SELECT max(place) FROM " + kLast + " WHERE sin(day) = 0.0e0", {{8}}, {8, 8}},
    {"SELECT max(place) FROM (SELECT text, rank() OVER (PARTITION BY text ORDER BY price) AS place FROM sales) WHERE text LIKE '%x%'", {{8}}, {8, 8}},
    {"SELECT * FROM (SELECT day, price FROM sales QUALIFY row_number() OVER (PARTITION BY day ORDER BY price) = 1) WHERE day = 5", {{5, 5}}, {8}},
    // The keys can be computed, and the rows can come from a join, a union or a grouping.
    {"SELECT max(place) FROM (SELECT day // 7 AS week, row_number() OVER (PARTITION BY day // 7 ORDER BY price) AS place FROM sales) WHERE week = 1", {{56}}, {56, 56}},
    {"SELECT max(a + b) FROM (SELECT day // 7 AS week, row_number() OVER (PARTITION BY day // 7 ORDER BY price) AS a,"
     " row_number() OVER (PARTITION BY day // 7 ORDER BY price DESC) AS b FROM sales) WHERE week = 1", {{57}}, {56, 56, 56}},
    {"SELECT max(place) FROM (SELECT CAST(day AS VARCHAR) AS name, rank() OVER (PARTITION BY CAST(day AS VARCHAR) ORDER BY price) AS place FROM sales) WHERE name = '5'",
     {{8}}, {8, 8}},
    {"SELECT max(place) FROM (SELECT week, row_number() OVER (PARTITION BY week ORDER BY price) AS place FROM sales JOIN days USING (day)) WHERE week = 0", {{56}}, {56, 56}},
    {"SELECT day, place FROM (SELECT day, rank() OVER (PARTITION BY day ORDER BY shop) AS place FROM"
     " (SELECT day, shop FROM sales UNION ALL SELECT day, 9 FROM days)) WHERE day = 5 AND place > 8", {{5, 9}}, {9}},
    {"SELECT n, place FROM (SELECT day, n, rank() OVER (PARTITION BY day ORDER BY n) AS place FROM " + kDaily + ") WHERE day = 5", {{8, 1}}, {1, 8}},
    {"SELECT day, place FROM (SELECT day, shop, rank() OVER (PARTITION BY day ORDER BY count(*), shop) AS place FROM sales GROUP BY day, shop) WHERE day = 5 AND place > 2",
     {{5, 3}, {5, 4}}, {4, 8}},
    {"SELECT shop, place FROM (SELECT day, shop, count(*) AS n, row_number() OVER (PARTITION BY count(*), day ORDER BY shop) AS place FROM sales WHERE price <> 5 GROUP BY day, shop) WHERE n = 2 AND day = 5 AND place > 2",
     {{3, 3}}, {3, 7}},
    {"SELECT day, n FROM (SELECT day, n, rank() OVER (PARTITION BY n ORDER BY day) AS place FROM (SELECT day, count(day) AS n FROM sales GROUP BY day)) WHERE n = 8 AND place < 3",
     {{0, 8}, {1, 8}}, {24, kRows}},
    // Both zeros are one partition, and a comparison says the same of both.
    {"SELECT max(place) FROM (SELECT zero, row_number() OVER (PARTITION BY zero ORDER BY price) AS place FROM sales) WHERE zero = 0.0e0", {{200}}, {kRows, kRows}},
    {"SELECT max(place) FROM (SELECT zero, row_number() OVER (PARTITION BY zero ORDER BY price) AS place FROM sales) WHERE zero > 0.0e0", {{null}}, {0, 0}},
    // It goes past several windows if all divide the rows by this key, and past a shared one for all readers together.
    {"SELECT price FROM (SELECT day, price, row_number() OVER (PARTITION BY day ORDER BY price) AS a, row_number() OVER (PARTITION BY shop, day ORDER BY price DESC) AS b"
     " FROM sales) WHERE day = 5 AND a = 1 AND b = 2", {{5}}, {8, 8}},
    {"WITH last AS " + kLast + " SELECT a.price, b.price FROM last a, last b WHERE a.place = 1 AND b.place = 1 AND a.day = 5 AND b.day = 6", {{180, 181}}, {16}},
    {"SELECT a.day, b.price FROM days a JOIN " + kLast + " b ON a.day = b.day WHERE a.day = 5 AND b.place = 1", {{5, 180}}, {8}},

    // Below, these would give other rows.
    {"SELECT day FROM (SELECT * FROM " + kDaily + " ORDER BY day LIMIT 3) WHERE day = 5", {}},
    {"SELECT place FROM (SELECT day, row_number() OVER (ORDER BY day) AS place FROM " + kDaily + ") WHERE day = 5", {{6}}},
    {"SELECT day FROM " + kDaily + " WHERE total = 740", {{5}}, {kRows}},
    {"SELECT price FROM (SELECT day, price, row_number() OVER (PARTITION BY shop ORDER BY price) AS place FROM sales) WHERE day = 5 AND place = 2", {{5}}, {kRows}},
    {"SELECT price FROM (SELECT day, price, row_number() OVER (PARTITION BY day ORDER BY price) AS a, row_number() OVER (PARTITION BY shop ORDER BY price) AS b"
     " FROM sales) WHERE day = 5 AND a = 1 AND b = 2", {{5}}},
    // atan2 tells 0.0 from -0.0. The last one of the 67 rows with 0.0 is the 199th of their partition.
    {"SELECT count(*), max(place), min(n) FROM (SELECT zero, row_number() OVER (PARTITION BY zero ORDER BY price) AS place, count(*) OVER (PARTITION BY zero) AS n FROM sales)"
     " WHERE atan2(zero, -1.0e0) = atan2(0.0e0, -1.0e0)", {{67, 199, 200}}, {67, kRows}},
    // The window leaves out the key that it makes of a list, and then the place of a row is the column with its number.
    {"SELECT max(price) FROM (SELECT price, row_number() OVER (PARTITION BY [day] ORDER BY price) AS place FROM sales) WHERE place = 1", {{24}}, {25, kRows}},
    {"SELECT max(place) FROM (SELECT day + 1 AS next, row_number() OVER (PARTITION BY day // 7 ORDER BY price) AS place FROM sales) WHERE next = 1", {{50}}, {8, kRows}},
    {"SELECT max(place) FROM (SELECT day, row_number() OVER (PARTITION BY day ORDER BY price) AS place FROM sales ORDER BY price LIMIT 20) WHERE day = 5", {{1}}},
    // A row without a partner is one because of rows that the condition drops.
    {"SELECT a.day, b.day FROM (SELECT DISTINCT day FROM sales WHERE day < 24) a FULL JOIN (SELECT day + 23 AS day FROM days WHERE day < 3) b"
     " ON a.day = b.day WHERE a.day IS NULL OR a.day < 2", {{null, 24}, {null, 25}, {0, null}, {1, null}}},
    {"SELECT count(*) FROM sales a LEFT JOIN (SELECT DISTINCT day FROM sales) b ON a.day = b.day WHERE b.day IS NULL OR b.day = 5", {{16}}},
    {"SELECT a.day, b.day FROM days a LEFT JOIN " + kDaily + " b ON a.day = b.day WHERE b.day IS NULL OR b.day = 5", {{5, 5}, {24, null}}},
    // No sale has day 24, but some have no day at all, and then nobody knows.
    {"SELECT day FROM days WHERE day = 24 AND day NOT IN (SELECT day FROM " + kDaily + ")", {}},
    {"SELECT day FROM days WHERE day = 24 AND NOT EXISTS (SELECT 1 FROM " + kDaily + " d WHERE d.day = days.day)", {{24}}},
    // This count is a row without any input, so what holds for the input says nothing about it.
    {"SELECT c.n, d.day FROM (SELECT count(*) AS n FROM sales WHERE false) c JOIN " + kDaily + " d ON c.n = d.day", {{0, 0}}},
    // Day 7 has a text that is no number, and is not wanted. The condition is tested for each row then, also a costly one.
    {"SELECT * FROM (SELECT day, sum(CAST(text AS BIGINT)) FROM sales GROUP BY day) WHERE day = 5", {{5, 40}}, {8}},
    {"SELECT * FROM (SELECT day, count(*) FROM sales WHERE CAST(text AS BIGINT) > 0 GROUP BY day) WHERE day = 5", {{5, 8}}, {8}},
    {"SELECT count(*) FROM (SELECT day, sum(CAST(text AS BIGINT)) AS n FROM sales GROUP BY day) WHERE sin(day) <> sin(7.0e0) AND n > 0",
     {{23}}, {23, 184}},
    {"WITH daily AS (SELECT day, sum(CAST(text AS BIGINT)) AS n FROM sales GROUP BY day)"
     " SELECT a.n, b.n FROM daily a, daily b WHERE sin(a.day) = 0.0e0 AND b.day = 5", {{40, 40}}, {16}},
    {"SELECT max(total) FROM (SELECT day, sum(CAST(text AS BIGINT)) OVER (PARTITION BY day ORDER BY price) AS total FROM sales) WHERE day = 5", {{40}}, {8, 8}},
    // Day 0 would fail the division, and its total keeps it out.
    {"SELECT day FROM " + kDaily + " WHERE total <> 700 AND 100 // day = 50", {{2}}},
};

struct Failure { std::string sql, message; };
const std::vector<Failure> kFailures = {
    // Day 0 fails the division, and so it does above the grouping.
    {"SELECT day FROM " + kDaily + " WHERE 100 // day = 50", "division"},
    // Day 7 has a text that is no number, and is wanted.
    {"SELECT * FROM (SELECT day, sum(CAST(text AS BIGINT)) FROM sales GROUP BY day) WHERE day >= 5", "invalid cast"},
    {"SELECT * FROM (SELECT day, count(*) FROM sales WHERE CAST(text AS BIGINT) > 0 GROUP BY day) WHERE day IN (5, 7)", "invalid cast"},
    {"SELECT max(total) FROM (SELECT day, sum(CAST(text AS BIGINT)) OVER (PARTITION BY day ORDER BY price) AS total FROM sales) WHERE day >= 5", "invalid cast"},
    {"SELECT max(total) FROM (SELECT day, shop, sum(CAST(text AS BIGINT)) OVER (PARTITION BY shop ORDER BY price) AS total FROM sales) WHERE day = 5", "invalid cast"},
    {"SELECT max(place) FROM " + kLast + " WHERE 100 // day = 50", "division"},
    // The sum of day 1 is too large. That is about the group and not about a row, so it does not matter who wants the day.
    {"SELECT day FROM (SELECT day, sum(amount) AS s FROM sales GROUP BY day) WHERE day = 5 AND s > 0", "overflow"},
};
}  // namespace

int main() {
  const auto usual = detail::RowsWorthFiltering().exchange(1);
  int wrong = 0;
  for (const size_t threads : {1, 3}) {
    Session session(MakeTestRuntime({threads, 1, 64 << 20}), 32 << 20);
    session.Execute(kSales);
    session.Execute("CREATE TABLE days AS SELECT range AS day, range // 7 AS week FROM range(0, 25)");
    for (const auto& [sql, rows, grouped] : kCases) {
      const auto found = Run(session, sql);
      if (found.rows == rows && (grouped.empty() || [&] { auto sorted = grouped; std::ranges::sort(sorted); return sorted == found.grouped; }())) continue;
      std::cerr << sql << "\n  " << found.rows.size() << " rows, grouped:";
      for (const auto n : found.grouped) std::cerr << ' ' << n;
      std::cerr << '\n';
      ++wrong;
    }
    // atan2 tells 0.0 from -0.0. The group shows one of them, and either all of its rows count or none.
    const auto zeros = Run(session, "SELECT n FROM (SELECT zero, count(*) AS n FROM sales GROUP BY zero)"
                                    " WHERE atan2(zero, -1.0e0) = atan2(0.0e0, -1.0e0)");
    CHECK(zeros.rows.empty() || zeros.rows == Rows{{kRows}});
    // The same if the condition would go down because the cast can fail.
    const auto signs = Run(session, "SELECT n FROM (SELECT zero, count(*) AS n, sum(CAST(text AS BIGINT)) AS s FROM sales WHERE day <> 7"
                                    " GROUP BY zero) WHERE CAST(zero AS VARCHAR) LIKE '-%' AND s > 0");
    CHECK(signs.rows.empty() || signs.rows == Rows{{184}});
    const auto expect_failure = [&](const std::string& name, const Query& query, const std::string& message) {
      std::string got = "no error";
      try { (void)query.Collect(); }
      catch (const EngineError& error) { got = error.what(); }
      if (got.find(message) != std::string::npos) return;
      std::cerr << name << "\n  " << got << '\n';
      ++wrong;
    };
    for (const auto& [sql, message] : kFailures) expect_failure(sql, session.Sql(sql), message);
    // Around a sale of day 1 there are two of the largest amounts, and around one of day 5 there is one.
    const auto sales = session.Sql("SELECT day, tenant, price, amount FROM sales");
    expect_failure("window join", sales.WindowJoin(sales, {"tenant"}, {"tenant"}, "price", "price", {Col("amount").Sum().Alias("around")}, {-50, 0})
        .GroupBy({Col("day")}, {Col("around").Max().Alias("most")}).Filter(Col("day").Equal(Lit(int64_t{5}))), "overflow");
  }
  // For a few rows a window saves the sort as well. For a grouping it does not pay to look.
  detail::RowsWorthFiltering() = usual;
  Session session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  session.Execute(kSales);
  for (const auto& [sql, grouped] : std::vector<std::pair<std::string, std::vector<uint64_t>>>{
           {"SELECT day, price FROM " + kLast + " WHERE day = 5 AND place = 1", {8}}, {"SELECT * FROM " + kDaily + " WHERE day = 5", {kRows}}})
    CHECK(Run(session, sql).grouped == grouped);
  return wrong != 0;
}
