// SPDX-License-Identifier: MIT
// Columns with few different values, such as a country or a status. A join over one of them alone makes very many pairs of rows, so the
// planner has to know of them. For a file it goes by the size of the dictionaries, which the footer
// tells. See also parquet_footer_test. Of a table in memory it looks at a few rows.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "nested.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "scan.h"
#include "show_row.h"
#include "sql/cardinality.h"
#include "test_platform.h"

using namespace quixote;

namespace {
struct Folder {
  const std::filesystem::path path = MakeTestDirectory("quixote-few-values");
  ~Folder() { std::filesystem::remove_all(path); }
  std::string File(const std::string& name) const { return (path / name).string(); }
};

int64_t Number(const Table& table) {
  const auto& batch = table.batches().front();
  return static_cast<int64_t>(detail::CellAt(batch.schema().fields[0].type, detail::Columns(batch)[0], 0).number);
}

void RunAll(Session& session, const std::vector<std::string>& statements) { for (const auto& sql : statements) session.Execute(sql); }

// The condition on `c` leaves fewer rows. It must not make the planner join two tables over `c` alone, which would give millions of pairs.
// Each table can be a file or in memory. All columns have 7 different values or fewer, in any order or sorted.
const std::map<std::string, std::string> kColumns{
    {"a text", "'zone ' || i * 31 % 7"}, {"a long text", "repeat('a long name of a zone ', 3) || i * 31 % 7"}, {"a text or NULL", "CASE WHEN i % 5 > 0 THEN 'zone ' || i * 31 % 7 END"},
    {"texts without a letter", "CASE WHEN i < 4000 THEN '' ELSE 'zone ' || i * 31 % 7 END"}, {"a flag", "i * 31 % 7 > 2"}, {"a double", "i * 31 % 7 / 3"}, {"a sorted text", "'zone ' || i // 900"}};
// Our own files have no dictionaries for these.
const std::map<std::string, std::string> kOnlyInMemory{{"integers far apart", "i * 31 % 7 * 1000000007"}, {"a decimal", "(i * 31 % 7 * 1000000007)::DECIMAL(30, 2)"}};
std::string Rows(const std::string& value) { return "SELECT i * 7919 % 2000 AS k, i * 13 % 100 AS x, " + value + " AS c FROM range(6000) AS t(i)"; }

void NoLargeJoin(Session& session, const std::string& name, const std::string& from, uint64_t limit = 400'000) {
  const auto query = session.Sql("SELECT count(*) AS n FROM " + from);
  const auto result = query.Collect({.profile = true});
  uint64_t most = 0;
  const auto profile = result.profile();
  for (const auto& op : profile->operators) if (op.name == "HashJoin") most = std::max(most, op.rows_out);
  // The joins over `k` and `x` give less than 200,000 rows each, and the one over `c` several millions.
  if (most > limit) throw std::runtime_error(name + ": a join gives " + std::to_string(most) + " rows: " + query.Explain());
  CHECK(Number(result) > 0);
}

void NoJoinOverFewValues(Session& session, const std::string& name, const std::string& a, const std::string& b) {
  for (const auto& from : {a + " a JOIN " + b + " b ON a.k = b.k JOIN " + b + " e ON a.k = e.k JOIN " + b + " h ON e.x = h.k WHERE b.c = h.c",
                           a + " a JOIN " + b + " b ON a.x = b.k JOIN " + b + " h ON a.k = h.k WHERE b.c = h.c"})
    NoLargeJoin(session, name, from);
}

// The planner looks at a table and sees that `c` has two values there, and that the other keys come again. It can know nothing of the same column
// behind something else, on one side or on both. If it took each value there for unique, the join over `c` would look like the smallest one,
// and it gives 72 million rows.
void NotKnowingIsNotSmall(Session& session) {
  RunAll(session, {"CREATE TABLE b AS SELECT i * 7919 % 4000 AS k, 'zone ' || i % 2 AS c, i * 31 % 100 AS x, i, i % 2 AS big, (i % 2)::INTEGER AS small, (i % 2)::DOUBLE AS real FROM range(12000) AS r(i)", "CREATE TABLE a AS SELECT range AS k FROM range(10)"});
  NoLargeJoin(session, "three outer joins", "a FULL JOIN b ON a.k = b.k RIGHT JOIN b e ON b.x = e.k FULL JOIN b h ON e.x = h.k WHERE b.c = h.c");
  for (const auto& [name, table] : std::map<std::string, std::string>{
           {"as it is", "b"}, {"an outer join", "(SELECT b.* FROM b LEFT JOIN a ON a.k = b.k)"}, {"an inner join", "(SELECT b.* FROM b JOIN b o ON o.i = b.i)"}, {"computed", "(SELECT k, x, lower(c) AS c FROM b)"},
           {"a grouping", "(SELECT k, x, i, c FROM b GROUP BY k, x, i, c)"}, {"an aggregate", "(SELECT k, x, i, max(c) AS c FROM b GROUP BY k, x, i)"}, {"DISTINCT", "(SELECT DISTINCT * FROM b)"},
           {"UNION ALL", "(SELECT * FROM b WHERE i < 6000 UNION ALL SELECT * FROM b WHERE i >= 6000)"}, {"a window", "(SELECT *, row_number() OVER (ORDER BY i) AS n FROM b)"}, {"LIMIT", "(SELECT * FROM b ORDER BY i LIMIT 20000)"}})
    for (const auto& [sides, other] : std::map<std::string, std::string>{{"one side", "b"}, {"both sides", table}})
      NoLargeJoin(session, name + " on " + sides, table + " b JOIN b e ON b.x = e.k JOIN " + other + " h ON e.x = h.k WHERE b.c = h.c");
  // Two types.
  const std::string grouped = "(SELECT k, x, max(big) AS big, max(small) AS small FROM b GROUP BY k, x, i)";
  for (const auto& [condition, other] : std::map<std::string, std::string>{{"b.big = h.real", "b"}, {"b.big = h.small", grouped}})
    NoLargeJoin(session, condition, grouped + " b JOIN " + other + " h ON " + condition + " JOIN b e ON b.x = e.k AND e.x = h.k");
  RunAll(session, {"DROP TABLE a", "DROP TABLE b"});
}

// Nobody knows how many of the 1,200 shops have a prefix on the list. But that is no reason to read all sales before: the join of the two
// small tables leaves two shops.
void SmallUnknownJoinsComeFirst(Session& session) {
  RunAll(session, {"CREATE TABLE sales AS SELECT i % 1200 AS shop FROM range(12000) AS r(i)", "CREATE TABLE shops AS SELECT range AS shop FROM range(1200)", "CREATE TABLE list AS SELECT range * 1000 AS prefix FROM range(10)"});
  NoLargeJoin(session, "two small tables", "sales JOIN (SELECT shop, shop % 50000 AS prefix FROM shops) s ON sales.shop = s.shop"
                                           " JOIN (SELECT prefix % 50000 AS prefix FROM list) l ON s.prefix = l.prefix", 1'000);
  RunAll(session, {"DROP TABLE sales", "DROP TABLE shops", "DROP TABLE list"});
}

// Each row of `b` meets at most one group, although `x` has only 100 values. So that join comes first and leaves 360 rows. The one of `b` with
// itself gives 144,000.
void AGroupingIsUnique(Session& session) {
  session.Execute("CREATE TABLE b AS SELECT i * 31 % 100 AS x, i % 1000 AS y, i % 2 AS odd, i FROM range(12000) AS r(i)");
  NoLargeJoin(session, "a grouping", "b JOIN b h ON b.y = h.y JOIN (SELECT x + 0 AS x, min(i) AS i FROM b GROUP BY x + 0) g ON b.x = g.x WHERE g.i < 3", 100'000);
  // All rows of `b` meet one of the two groups, so this is not the join that leaves few rows.
  NoLargeJoin(session, "two groups", "b JOIN (SELECT odd, max(i) AS i FROM b GROUP BY odd) g ON b.odd = g.odd JOIN (SELECT i FROM b WHERE i < 100) d ON b.i = d.i", 5'000);
  session.Execute("DROP TABLE b");
}

// Of a text in a file, the planner knows that it has many values, so it joins over it first. That gives 6,000 rows, and each other join 360,000.
void ManyValuesInAFile(const Folder& folder, Session& session) {
  const auto file = "'" + folder.File("many") + "'";
  WriteParquet(session.Sql("SELECT i * 31 % 100 AS x, i // 60 AS y, 'name ' || i * 7919 % 6000 AS n FROM range(6000) AS t(i)"), folder.File("many"));
  NoLargeJoin(session, "a file", file + " a JOIN " + file + " b ON a.x = b.x JOIN " + file + " h ON a.n = h.n WHERE b.y = h.y", 100'000);
}

void InFiles(const Folder& folder, Session& session) {
  for (const auto& [name, value] : kColumns) for (const uint32_t group : {131072u, 2000u}) {
    WriteParquet(session.Sql(Rows(value)), folder.File("b"), {.row_group_rows = group, .page_rows = 1000, .overwrite = true});
    NoJoinOverFewValues(session, name + ", groups of " + std::to_string(group) + " rows", "'" + folder.File("a") + "'", "'" + folder.File("b") + "'");
  }
}

void InMemory(const Folder& folder, Session& session) {
  session.Execute("CREATE TABLE a AS SELECT * FROM '" + folder.File("a") + "'");
  auto columns = kColumns;
  columns.insert(kOnlyInMemory.begin(), kOnlyInMemory.end());
  auto& look = sql::RowsWorthALook();
  const auto usual = look.load();
  for (const auto& [name, value] : columns) for (const bool registered : {false, true}) {
    look = registered ? 1 : usual;  // It looks at each table, or only at those with so many pairs.
    if (registered) session.RegisterTable("r", session.Sql(Rows(value)).Collect());
    else session.Execute("CREATE OR REPLACE TABLE b AS " + Rows(value));
    for (const auto& a : {std::string("a"), "'" + folder.File("a") + "'"}) NoJoinOverFewValues(session, name + (registered ? ", registered" : ", a table"), a, registered ? "r" : "b");
  }
  look = usual;
}

// What the planner believes about a column of 60,000 rows in memory. It looks at 64 places that are spread over the table, and not only at
// its first rows.
void TheLookCountsValues(Session& session) {
  struct Case { std::string name, value; std::optional<double> least, most; };
  for (const auto& [name, value, least, most] : std::vector<Case>{
           {"one value", "'same'", 1, 1}, {"seven", "'zone ' || i * 7919 % 7", 7, 7}, {"seven, sorted", "'zone ' || i // 8600", 7, 7}, {"integers far apart", "i * 7919 % 7 * 1000000007", 7, 7},
           {"one value in the first half", "CASE WHEN i < 30000 THEN 0 ELSE i * 7919 % 50 END", 50, 75}, {"200 in any order", "'country ' || i * 7919 % 200", 190, 300},
           {"3,000, sorted", "'city ' || i // 20", 3000, 7500}, {"half of them NULL", "CASE WHEN i % 2 = 0 THEN 'zone ' || i * 7919 % 14 END", 7, 7},
           // These have many values. Then each one counts as unique, as without a look. But integers have no more values than their bounds allow.
           {"a key", "'key ' || i", 60000, 60000}, {"a key in any order", "i * 7919 % 60000", 59000, 60000}, {"two rows for each value, sorted", "i // 2", 29000, 30000},
           {"30,000 in any order", "'name ' || i * 7919 % 30000", 60000, 60000}, {"only NULL", "NULL::VARCHAR", 60000, 60000},
           // Nobody reads so much.
           {"texts of 2,000 bytes", "repeat('x', 2000) || i % 7", {}, {}}}) {
    const auto table = session.FromTable(session.Sql("SELECT " + value + " AS c FROM range(60000) AS t(i)").Collect());
    const std::string column = "c";
    const auto got = sql::EstimateQueryStats(table, std::span(&column, 1), true).col_most.at(0);
    if (got.has_value() != least.has_value() || (got && (*got < *least || *got > *most))) throw std::runtime_error(name + ": " + (got ? std::to_string(*got) : "nothing"));
  }
}

// What only leaves out rows, repeats them or puts them in order adds no values.
void CountsAreHandedOn(Session& session) {
  session.Execute("CREATE TABLE b AS SELECT i, 'zone ' || i * 7919 % 7 AS c FROM range(60000) AS t(i)");
  const std::string column = "c";
  for (const auto& [sql, count] : std::map<std::string, std::optional<double>>{
           {"SELECT i, c FROM b WHERE i > 9", 7}, {"SELECT b.c FROM b JOIN b o ON o.i = b.i", 7}, {"SELECT o.c FROM b LEFT JOIN b o ON o.i = b.i", 7}, {"SELECT c FROM b WHERE i IN (SELECT i FROM b WHERE c > 'zone 1')", 7},
           {"SELECT c, i FROM b GROUP BY i, c", 7}, {"SELECT DISTINCT i, c FROM b", 7}, {"SELECT c FROM b ORDER BY i", 7}, {"SELECT c FROM b LIMIT 9999", 7}, {"SELECT c, rank() OVER (ORDER BY i) AS n FROM b", 7},
           {"SELECT c FROM b UNION ALL SELECT c FROM b", 14},
           // Nobody has counted computed values.
           {"SELECT lower(c) AS c FROM b", {}}, {"SELECT i, max(c) AS c FROM b GROUP BY i", {}}, {"SELECT max(c) AS c FROM b", {}}, {"SELECT unnest([c, lower(c)]) AS c FROM b", {}}, {"SELECT c FROM b UNION ALL SELECT lower(c) FROM b", {}}}) {
    const auto& most = sql::EstimateQueryStats(session.Sql(sql), std::span(&column, 1), true).col_most;
    size_t at = 0;
    for (const auto& field : session.Sql(sql).schema().fields) { if (field.name == column) break; ++at; }
    const auto got = at < most.size() ? most[at] : std::nullopt;
    if (got != count) throw std::runtime_error(sql + ": " + (got ? std::to_string(*got) : "nothing"));
  }
  session.Execute("DROP TABLE b");
}

// The bound of a column can be far too high. So it must not make a join smaller than it is without one: there the larger table has one
// partner for each row.
void BoundsOnlyMakeJoinsLarger() {
  using Number = std::optional<double>;
  const auto side = [](double rows, Number ndv, Number most) {
    sql::QueryStats stats;
    stats.rows = stats.base_rows = rows;
    stats.col_ndv = {ndv};
    stats.col_most = {most};
    return stats;
  };
  const auto rows = [](const sql::QueryStats& left, const sql::QueryStats& right) {
    const auto both = sql::EstimateEquiJoinCardinality(left.rows, left.base_rows, right.rows, right.base_rows, {sql::NdvOfKeys(left, 0, right, 0)}).rows;
    CHECK(both == sql::EstimateEquiJoinCardinality(right.rows, right.base_rows, left.rows, left.base_rows, {sql::NdvOfKeys(right, 0, left, 0)}).rows);
    return both;
  };
  CHECK(rows(side(200'000, {}, {}), side(300, {}, {})) == 200'000);
  CHECK(rows(side(200'000, {}, 15'000), side(300, {}, 60)) == 200'000);
  CHECK(rows(side(200'000, {}, 20), side(300, {}, {})) == 200'000);  // The smaller table can have a key there.
  CHECK(rows(side(200'000, {}, 20), side(300, {}, 60)) == 1'000'000);
  CHECK(rows(side(200'000, 1000, 2000), side(300, 300, {})) == 60'000);  // The range is tighter.
  CHECK(rows(side(200'000, 200'000, 20), side(300, 300, 10)) == 3'000'000);  // Integers far apart.
  // Eight people and the twelve shops, all in one county and state. That these are eight rows does not mean that there are only so many
  // pairs of a county and a state.
  CHECK(sql::EstimateEquiJoinCardinality(8, 8, 12, 12, {{12, 1}, {12, 1}}).rows == 8);
}
}  // namespace

int main() {
  RUN(BoundsOnlyMakeJoinsLarger());
  const Folder folder;
  Session session(MakeTestRuntime({2, 2, 512 << 20}), 256 << 20);
  EnableParquetSql(session);
  WriteParquet(session.Sql("SELECT i * 7919 % 6000 AS k, i * 17 % 100 AS x FROM range(20000) AS t(i)"), folder.File("a"));
  RUN(TheLookCountsValues(session));
  RUN(CountsAreHandedOn(session));
  RUN(NotKnowingIsNotSmall(session));
  RUN(SmallUnknownJoinsComeFirst(session));
  RUN(AGroupingIsUnique(session));
  RUN(ManyValuesInAFile(folder, session));
  RUN(InFiles(folder, session));
  RUN(InMemory(folder, session));
}
