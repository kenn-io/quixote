// SPDX-License-Identifier: MIT
// For a file, the footers decide whether a condition on the keys of a grouping also runs below it. And they know some totals.
#include "array_fixture.h"
#include "check.h"
#include "filter_pushdown.h"
#include "quixote/parquet.h"
#include "quixote/error.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/cardinality.h"
#include "test_platform.h"
#include <algorithm>
#include <filesystem>
#include <string>
#include <tuple>
#include <vector>

using namespace quixote;

namespace {
constexpr uint64_t kRows = 200;
struct Read { int64_t result; uint64_t grouped, groups_pruned, groups_total; };
Read Run(Session& session, const std::string& sql) {
  const auto table = session.Sql(sql).Collect({.profile = true});
  Read read{*Values(table).at(0), 0, 0, 0};
  const auto profile = *table.profile();
  for (const auto& op : profile.operators) {
    if (op.name == "GroupBy") read.grouped += op.rows_in;
    if (op.name == "ParquetScan") read.groups_pruned += op.row_groups_pruned, read.groups_total += op.row_groups_total;
  }
  return read;
}
}  // namespace

// Three files for three years with 100 days each, in order, and ten row groups in each. People write a view over them and a
// condition on it, and it has to reach the files.
void ConditionsAboveUnions(Session& session, const std::filesystem::path& dir) {
  for (int year = 0; year < 3; ++year) {
    const auto path = (dir / ("year" + std::to_string(year) + ".parquet")).string(), first = std::to_string(100 * year);
    WriteParquet(session.Sql("SELECT range + " + first + " AS day, range % 4 AS shop, (range * 7)::DOUBLE AS price, "
                             "CASE WHEN range = 50 THEN 'none' ELSE '5' END AS amount FROM range(100)"), path, {.row_group_rows = 10, .page_rows = 10});
    session.RegisterQuery("year" + std::to_string(year), ScanParquet(session, path));
  }
  const auto all = [](const std::string& columns, const std::string& with = " UNION ALL ") {
    return "SELECT " + columns + " FROM year0" + with + "SELECT " + columns + " FROM year1" + with + "SELECT " + columns + " FROM year2";
  };
  // How many of the 30 row groups a query reads, and its answer.
  const auto read = [&](const std::string& sql) { const auto run = Run(session, sql); return std::pair(run.groups_total - run.groups_pruned, run.result); };
  using Expected = std::pair<uint64_t, int64_t>;
  CHECK(read("SELECT count(*) FROM (" + all("*") + ") t WHERE day = 123") == Expected(1, 1));
  CHECK(read("SELECT count(*) FROM (" + all("*") + ") t WHERE day >= 95 AND day < 120") == Expected(3, 25));
  CHECK(read("SELECT count(*) FILTER (WHERE price >= 0) FROM (" + all("*") + ") t WHERE day > 40") == Expected(30, 259));  // too few to skip
  CHECK(read("SELECT count(*) FROM (" + all("*") + ") t WHERE day > 40") == Expected(1, 259));  // All other row groups have only such rows, or none.
  CHECK(read("SELECT count(*) FROM (" + all("*", " UNION ALL BY NAME ") + ") t WHERE day = 123") == Expected(1, 1));
  // Through views, with other names and a condition of their own. Nobody reads the casts here.
  session.Execute("CREATE TEMP VIEW all_sales AS " + all("day AS d, shop AS s, price AS p, CAST(price AS BIGINT) AS whole, CAST(amount AS INTEGER) AS n"));
  session.Execute("CREATE TEMP VIEW clean AS SELECT * FROM all_sales WHERE p >= 0");
  CHECK(read("SELECT count(*) FROM clean WHERE d BETWEEN 200 AND 209") == Expected(1, 10));
  // Two readings of it with a condition each: 20 days with 5 rows for each shop, and 10 days.
  CHECK(read("SELECT sum(100 * a.n + b.n) FROM (SELECT s, count(*) AS n FROM all_sales WHERE d < 20 GROUP BY s) a "
             "JOIN (SELECT s, count(*) AS n FROM all_sales WHERE d >= 290 GROUP BY s) b USING (s)") == Expected(3, 2010));
  // The condition on one column is all that reads it. The others keep their places.
  CHECK(read("SELECT CAST(sum(p * 1000 + s) AS BIGINT) FROM all_sales WHERE d = 203") == Expected(1, 21003));
  CHECK(read("SELECT CAST(max(before) AS BIGINT) FROM (SELECT lag(p) OVER (ORDER BY d) AS before FROM all_sales WHERE d >= 290)") == Expected(1, 686));
  // A branch of its own kind does not keep the condition from the others.
  CHECK(read("SELECT count(*) FROM (SELECT day FROM year0 UNION ALL SELECT day % 1000 FROM year1 UNION ALL SELECT day FROM year2) t WHERE day = 5") == Expected(11, 1));
  // For this one, the footer shows that no day overflows, and so its condition becomes one on the day.
  CHECK(read("SELECT count(*) FROM (SELECT day FROM year0 UNION ALL SELECT day + 1 FROM year1 UNION ALL SELECT day FROM year2) t WHERE day = 5") == Expected(1, 1));
  CHECK(read("SELECT count(*) FROM (SELECT day FROM year0 UNION ALL (SELECT day FROM year1 ORDER BY day LIMIT 30) UNION ALL SELECT day FROM year2) t WHERE day = 5").second == 1);
  CHECK(read("SELECT count(*) FROM ((SELECT day FROM year0 ORDER BY day LIMIT 3) UNION ALL SELECT day FROM year1) t WHERE day = 5").second == 0);
  // Each branch says which year it is. The scans of the other years are not there at all, and no condition is left in this one.
  const std::string years = "(SELECT 2010 AS year, * FROM year0 UNION ALL SELECT 2011, * FROM year1 UNION ALL SELECT 2012, * FROM year2) t";
  for (const auto& [condition, scans, rows] : std::vector<std::tuple<std::string, uint64_t, int64_t>>{
           {"year = 2012", 1, 100}, {"year <> 2010 AND shop = 1", 2, 50}, {"year IN (2010, 2012) AND day < 3", 2, 3}, {"year >= 2010", 3, 300},
           {"year = 2011 AND day > 1000", 1, 0}, {"year > 2012", 0, 0}, {"year = 2012 OR day = 5", 3, 101}}) {
    // The count of all rows would not need any scan.
    const auto run = Run(session, "SELECT count(*) FILTER (WHERE price >= 0) FROM " + years + " WHERE " + condition);
    CHECK(run.groups_total == 10 * scans && run.result == rows);
    // The same if a value of the branches can fail. Nobody reads it here.
    const auto with_cast = Run(session, "SELECT count(*) FILTER (WHERE price >= 0) FROM (SELECT 2010 AS year, *, CAST(amount AS INTEGER) AS n FROM year0 UNION ALL "
                                        "SELECT 2011, *, CAST(amount AS INTEGER) FROM year1 UNION ALL SELECT 2012, *, CAST(amount AS INTEGER) FROM year2) t WHERE " + condition);
    CHECK(with_cast.groups_total == run.groups_total && with_cast.groups_pruned == run.groups_pruned && with_cast.result == rows);
  }
  // From one year into the next, five row groups of the last one and one of that before.
  const auto across = Run(session, "SELECT count(*) FROM " + years + " WHERE (year > 2011 AND day >= 250) OR (year = 2011 AND day < 110)");
  CHECK(across.groups_total == 20 && across.groups_pruned == 14 && across.result == 60);
  // The first branch has none of these days, but that spares little beside a join.
  CHECK(read("SELECT count(*) FROM (SELECT day FROM year0 UNION ALL SELECT a.day FROM year1 a JOIN year2 b ON a.day = b.day - 100 "
             "JOIN year1 c ON a.day = c.day) t WHERE day >= 100") == Expected(40, 100));
  // Any row can have this shop.
  CHECK(read("SELECT count(*) FROM (" + all("*") + ") t WHERE shop = 1") == Expected(30, 75));
  // Day 50 has an amount that is no number. Who does not want this day gets an answer, as with one file.
  CHECK(read("SELECT sum(n) FROM all_sales WHERE d = 5") == Expected(1, 5));
  CHECK(read("SELECT sum(n) FROM all_sales WHERE n = 5 AND d BETWEEN 60 AND 69") == Expected(1, 50));
  const auto fails = [&](const std::string& sql) { try { Run(session, sql); } catch (const EngineError&) { return true; } return false; };
  CHECK(fails("SELECT sum(n) FROM all_sales WHERE d >= 50"));
  // A condition that can fail itself is still tested where it stands.
  CHECK(fails("SELECT count(*) FROM all_sales WHERE 100 // (d - 50) > 0"));
  CHECK(read("SELECT count(*) FROM all_sales WHERE 100 // (d - 50) > 0 AND d <> 50 AND d < 60") == Expected(6, 9));
  // A condition of a branch can fail as well. It does so only for a day that the one above the union wants.
  const std::string own = "SELECT count(*) FROM (SELECT day FROM year0 WHERE CAST(amount AS INTEGER) = 5 UNION ALL SELECT day FROM year1) t WHERE ";
  CHECK(read(own + "day = 5").second == 1 && read(own + "day < 50").second == 50 && read(own + "day <> 50").second == 99 + 100);
  CHECK(fails(own + "day = 50") && fails(own + "day >= 50"));
  // So also if its constant says that nobody wants its rows, and in a step before it. But nothing reaches below a LIMIT.
  const std::string bad = "SELECT day FROM year0 WHERE CAST(amount AS INTEGER) = 5", other = " UNION ALL SELECT 2, day FROM year1) t WHERE k = 2";
  // The condition can also be about a value that a step before it computes, and that one can fail.
  const std::string cast = "SELECT day, shop, CAST(amount AS INTEGER) AS n FROM year0";
  const auto beside = [&](const std::string& branch) { return "SELECT count(*) FROM (SELECT 1 AS k, day FROM (" + branch + ") a" + other; };
  for (const auto& branch : std::vector<std::string>{bad, "SELECT DISTINCT day FROM (" + bad + ") b", "SELECT * FROM (" + bad + " UNION ALL SELECT day FROM year2) b",
                             "SELECT shop AS day FROM year0 GROUP BY shop HAVING sum(CAST(amount AS INTEGER)) > 0", "SELECT * FROM (SELECT max(n) AS day FROM (" + cast + ") c GROUP BY shop) b WHERE day > 0"})
    CHECK(read(beside(branch)).second == 100);
  for (const auto& branch : std::vector<std::string>{bad + " LIMIT 1000", "SELECT day FROM (" + cast + " LIMIT 1000) b WHERE n = 5",
                             "SELECT day FROM (SELECT * FROM (" + cast + " UNION ALL " + cast + ") c LIMIT 1000) b WHERE n = 5"})
    CHECK(fails(beside(branch)));
  // Nobody asks for these values, so the branch goes with them.
  for (const auto& branch : std::vector<std::string>{"SELECT day FROM (" + cast + " LIMIT 1000) b WHERE shop = 1", "SELECT max(n) AS day FROM (" + cast + ") b GROUP BY shop"})
    CHECK(read("SELECT count(*) FILTER (WHERE day >= 0) FROM (SELECT 1 AS k, day FROM (" + branch + ") a" + other) == Expected(10, 100));
  CHECK(read("SELECT count(*) FILTER (WHERE day >= 0) FROM (SELECT 1 AS k, day FROM (SELECT * FROM year0 WHERE shop = 1 LIMIT 5) a" + other) == Expected(10, 100));
}

// Counts, least and greatest values above the same three files. Whoever only asks for these does not read a file at all.
void TotalsAboveUnions(Session& session, const std::filesystem::path& dir) {
  const std::string all = " FROM (SELECT * FROM year0 UNION ALL SELECT * FROM year1 UNION ALL SELECT * FROM year2) t";
  // How many of the 30 row groups are in the scans that are left, and the answer.
  const auto read = [&](const std::string& sql) { const auto run = Run(session, sql); return std::pair(run.groups_total, run.result); };
  using Expected = std::pair<uint64_t, int64_t>;
  CHECK(read("SELECT count(*)" + all) == Expected(0, 300));
  CHECK(read("SELECT count(day) + min(day) + max(day) * 1000" + all) == Expected(0, 299300));
  CHECK(read("SELECT length(max(amount))" + all) == Expected(0, 4));
  CHECK(read("SELECT max(day)" + all + " WHERE day >= 0") == Expected(0, 299));
  // Only the files that have to be read are left: one with a condition, one with an expression that can fail, one with a LIMIT.
  CHECK(read("SELECT max(day) FROM (SELECT day FROM year0 UNION ALL SELECT day FROM year1 WHERE shop = 1 UNION ALL SELECT -day FROM year2) t") == Expected(20, 197));
  CHECK(read("SELECT max(n) FROM (SELECT day AS n FROM year0 UNION ALL SELECT day * day FROM year1 UNION ALL SELECT 7 FROM year2) t") == Expected(10, 199 * 199));
  CHECK(read("SELECT count(day) FROM (SELECT day FROM year0 UNION ALL (SELECT day FROM year1 LIMIT 5)) t") == Expected(10, 105));
  // Of this one, the condition of the first file fails on day 50. The one above can leave that day out.
  const auto cannot = [&](const std::string& sql) {
    try { (void)session.Sql(sql).Collect(); } catch (const EngineError& error) { return error.code() == ErrorCode::Invalid; }
    return false;
  };
  const std::string own = "SELECT count(*) FROM (SELECT day FROM year0 WHERE CAST(amount AS INTEGER) = 5 UNION ALL SELECT day FROM year1) t";
  CHECK(cannot(own) && cannot(own + " WHERE day <> 51") && read(own + " WHERE day <> 50").second == 99 + 100);
  CHECK(read("SELECT count(*) FROM (SELECT day FROM year0 WHERE shop = 1 UNION ALL SELECT day FROM year1) t WHERE 100 // (day - 50) < 5") == Expected(20, 120));
  // A bound of a DOUBLE says nothing about NaN, but how many values there are is known.
  CHECK(read("SELECT CAST(max(price) AS BIGINT)" + all) == Expected(30, 693));
  CHECK(read("SELECT count(price)" + all) == Expected(0, 300));
  // Beside something that needs the rows, nothing goes, but the column of the days is not read any more.
  const auto bytes = [&](const std::string& sql) {
    Session fresh(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);  // This one has pages of these files in memory.
    for (const std::string year : {"year0", "year1", "year2"}) fresh.RegisterQuery(year, ScanParquet(fresh, (dir / (year + ".parquet")).string()));
    const auto table = fresh.Sql(sql).Collect({.profile = true});
    const auto profile = *table.profile();
    uint64_t sum = 0;
    for (const auto& op : profile.operators) sum += op.io_bytes;
    return std::pair(sum, *Values(table).at(0));
  };
  for (const std::string from : {all, std::string(" FROM year1")}) {
    const auto only = bytes("SELECT CAST(sum(price) AS BIGINT)" + from), both = bytes("SELECT CAST(sum(price) AS BIGINT) * 1000 + max(day) - min(day) + count(day)" + from);
    CHECK(only.first > 0 && both.first == only.first && both.second == only.second * 1000 + (from == all ? 299 + 300 : 99 + 100));
  }
  // A file that is another one by now is an error, also if nobody would read it.
  const auto path = (dir / "year1.parquet").string();
  const auto fails = [&](const std::string& sql) {
    try { (void)session.Sql(sql).Collect(); } catch (const EngineError& error) { return std::string(error.what()).find(path) != std::string::npos; }
    return false;
  };
  WriteParquet(session.Sql("SELECT range AS day, 1 AS shop, 2.0 AS price, 'x' AS amount FROM range(7)"), path, {.overwrite = true});
  CHECK(fails("SELECT count(*)" + all) && fails("SELECT max(day)" + all) && fails("SELECT max(day), sum(price)" + all));
}

// The footers do not say how many rows such a condition drops: every row group can have some of them. So the query looks at a few rows.
void ConditionsThatFootersCannotJudge(Session& session, const std::filesystem::path& dir) {
  const auto path = (dir / "orders.parquet").string();
  WriteParquet(session.Sql("SELECT range % 8 AS shop, 'shop ' || range % 8 AS name, range AS number, range % 3 AS kind, "
                           "range % 2000 // 400 AS part, CASE WHEN range = 9 THEN 'none' ELSE '5' END AS amount FROM range(16000)"), path, {.row_group_rows = 2000, .page_rows = 400});
  session.RegisterQuery("orders", ScanParquet(session, path));
  const auto run = [&](const std::string& keys, const std::string& condition, const std::string& own = "") {
    return Run(session, "SELECT CAST(sum(n) AS BIGINT) FROM (SELECT " + keys + ", count(*) AS n FROM orders " + own + " GROUP BY " + keys + ") WHERE " + condition);
  };
  const auto grouped = [&](const std::string& keys, const std::string& condition, const std::string& own = "") {
    const auto read = run(keys, condition, own);
    return std::pair(read.result, read.grouped);
  };
  using Expected = std::pair<int64_t, uint64_t>;  // The sum, and how many rows were grouped: those of the file, and the groups for the sum.
  CHECK(grouped("shop", "shop = 1") == Expected(2000, 16000 + 1));
  const auto usual = sql::RowsWorthAFileLook().exchange(10);
  CHECK(grouped("shop", "shop = 1") == Expected(2000, 2000 + 1));
  CHECK(grouped("shop", "shop IN (1, 5) AND shop % 4 = 1") == Expected(4000, 4000 + 2));
  CHECK(grouped("name", "name = 'shop 3'") == Expected(2000, 2000 + 1));
  // Most of the rows pass, so they are tested when they are groups.
  CHECK(grouped("shop", "shop < 6") == Expected(12000, 16000 + 6));
  CHECK(grouped("name", "name IN ('shop 1', 'shop 2', 'shop 3', 'shop 4', 'shop 5')") == Expected(10000, 16000 + 5));
  // Of the rows that the query wants anyway.
  CHECK(grouped("number, shop", "shop = 2", "WHERE kind < 2") == Expected(1333, 1333 + 1333));
  CHECK(grouped("shop, kind", "kind = 1", "WHERE shop < 4") == Expected(2666, 8000 + 4));
  // What the footers say of a condition counts, whatever the rows say of the others, also if none of the few rows passes these.
  for (const auto& [own, rows] : std::vector<std::pair<std::string, uint64_t>>{{"WHERE shop = 1", 250}, {"WHERE kind = 1 AND shop < 2", 167}, {"WHERE amount = 'none'", 1}}) {
    const auto read = run("number, shop", "number < 2000", own);
    CHECK(read.result == static_cast<int64_t>(rows) && read.grouped == 2 * rows && read.groups_pruned == 7);
  }
  for (const std::string condition : {"number < 8000 AND shop = 2", "shop = 2 AND number < 8000"}) {
    const auto both = run("number, shop", condition);
    CHECK(both.result == 1000 && both.grouped == 1000 + 1000 && both.groups_pruned == 4);
  }
  // Each row group is sorted by its parts, and begins with the first one. That is not how many rows have it.
  CHECK(grouped("part", "part >= 1") == Expected(12800, 16000 + 4));
  CHECK(grouped("part", "part = 4") == Expected(3200, 3200 + 1));
  // The look also sees a row that the query does not want, and on which its other condition fails.
  CHECK(grouped("shop, kind", "shop = 2", "WHERE shop <> 1 AND CAST(amount AS INTEGER) = 5").first == 2000);
  sql::RowsWorthAFileLook() = usual;
}

int main() {
  detail::RowsWorthFiltering() = 1;
  const auto dir = MakeTestDirectory("quixote-filter-pushdown");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  // Eight sales a day, in the order of the days. Every row group has sales of all shops.
  const auto write = [&](const std::string& name, const std::string& sql) {
    const auto path = (dir / (name + ".parquet")).string();
    WriteParquet(session.Sql(sql), path, {.row_group_rows = 20, .page_rows = 20});
    session.RegisterQuery(name, ScanParquet(session, path));
  };
  write("sales", "SELECT range // 8 AS day, range % 4 AS shop FROM range(0, 200)");
  write("days", "SELECT range AS day, range // 7 AS week FROM range(0, 25)");

  const auto day = Run(session, "SELECT n FROM (SELECT day, count(*) AS n FROM sales GROUP BY day) WHERE day = 6");
  CHECK(day.result == 8 && day.grouped == 8);
  CHECK(day.groups_total == 10 && day.groups_pruned == 9);
  // Any row group can have this shop, and nobody knows how many rows of it.
  const auto shop = Run(session, "SELECT n FROM (SELECT shop, count(*) AS n FROM sales GROUP BY shop) WHERE shop = 1");
  CHECK(shop.result == 50 && shop.grouped == kRows && shop.groups_pruned == 0);
  // The calendar is small, and with its rows the join drops those of the sales.
  const auto week = Run(session, "SELECT n FROM (SELECT week, count(*) AS n FROM sales JOIN days USING (day) GROUP BY week) WHERE week = 0");
  CHECK(week.result == 56 && week.grouped == 56);
  ConditionsAboveUnions(session, dir);
  ConditionsThatFootersCannotJudge(session, dir);
  TotalsAboveUnions(session, dir);
}
