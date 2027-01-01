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

void NoLargeJoin(Session& session, const std::string& name, const std::string& from) {
  const auto query = session.Sql("SELECT count(*) AS n FROM " + from);
  const auto result = query.Collect({.profile = true});
  uint64_t most = 0;
  const auto profile = result.profile();
  for (const auto& op : profile->operators) if (op.name == "HashJoin") most = std::max(most, op.rows_out);
  // The joins over `k` and `x` give less than 200,000 rows each, and the one over `c` several millions.
  if (most > 400'000) throw std::runtime_error(name + ": a join gives " + std::to_string(most) + " rows: " + query.Explain());
  CHECK(Number(result) > 0);
}

void NoJoinOverFewValues(Session& session, const std::string& name, const std::string& a, const std::string& b) {
  for (const auto& from : {a + " a JOIN " + b + " b ON a.k = b.k JOIN " + b + " e ON a.k = e.k JOIN " + b + " h ON e.x = h.k WHERE b.c = h.c",
                           a + " a JOIN " + b + " b ON a.x = b.k JOIN " + b + " h ON a.k = h.k WHERE b.c = h.c"})
    NoLargeJoin(session, name, from);
}

// The planner knows that `h.c` has two values, and that the other keys come again. Of the same column behind an outer join or a grouping it
// knows nothing. If it took each value there for unique, the join over `c` would look like the smallest one, and it gives 72 million rows.
void KnowingOneSideIsNotEnough(Session& session) {
  RunAll(session, {"CREATE TABLE b AS SELECT i * 7919 % 4000 AS k, 'zone ' || i % 2 AS c, i * 31 % 100 AS x, i FROM range(12000) AS r(i)", "CREATE TABLE a AS SELECT range AS k FROM range(10)"});
  const std::string rest = " JOIN b e ON b.x = e.k JOIN b h ON e.x = h.k WHERE b.c = h.c";
  NoLargeJoin(session, "three outer joins", "a FULL JOIN b ON a.k = b.k RIGHT JOIN b e ON b.x = e.k FULL JOIN b h ON e.x = h.k WHERE b.c = h.c");
  for (const auto& [name, b] : std::map<std::string, std::string>{
           {"as it is", "b"}, {"an outer join", "b LEFT JOIN a ON a.k = b.k"}, {"an inner join", "(SELECT b.* FROM b JOIN b o ON o.i = b.i) b"}, {"computed", "(SELECT k, x, lower(c) AS c FROM b) b"},
           {"a grouping", "(SELECT k, x, i, c FROM b GROUP BY k, x, i, c) b"}, {"an aggregate", "(SELECT k, x, i, max(c) AS c FROM b GROUP BY k, x, i) b"}, {"DISTINCT", "(SELECT DISTINCT * FROM b) b"},
           {"UNION ALL", "(SELECT * FROM b WHERE i < 6000 UNION ALL SELECT * FROM b WHERE i >= 6000) b"}, {"a window", "(SELECT *, row_number() OVER (ORDER BY i) AS n FROM b) b"}, {"LIMIT", "(SELECT * FROM b ORDER BY i LIMIT 20000) b"}})
    NoLargeJoin(session, name, b + rest);
  RunAll(session, {"DROP TABLE a", "DROP TABLE b"});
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
           // These have many values. Then each one counts as unique, as without a look.
           {"a key", "'key ' || i", 60000, 60000}, {"a key in any order", "i * 7919 % 60000", 60000, 60000}, {"two rows for each value, sorted", "i // 2", 60000, 60000},
           {"30,000 in any order", "'name ' || i * 7919 % 30000", 60000, 60000}, {"only NULL", "NULL::VARCHAR", 60000, 60000},
           // Nobody reads so much.
           {"texts of 2,000 bytes", "repeat('x', 2000) || i % 7", {}, {}}}) {
    const auto table = session.FromTable(session.Sql("SELECT " + value + " AS c FROM range(60000) AS t(i)").Collect());
    const std::string column = "c";
    const auto got = sql::EstimateQueryStats(table, std::span(&column, 1), true).col_most.at(0);
    if (got.has_value() != least.has_value() || (got && (*got < *least || *got > *most))) throw std::runtime_error(name + ": " + (got ? std::to_string(*got) : "nothing"));
  }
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
}
}  // namespace

int main() {
  RUN(BoundsOnlyMakeJoinsLarger());
  const Folder folder;
  Session session(MakeTestRuntime({2, 2, 512 << 20}), 256 << 20);
  EnableParquetSql(session);
  WriteParquet(session.Sql("SELECT i * 7919 % 6000 AS k, i * 17 % 100 AS x FROM range(20000) AS t(i)"), folder.File("a"));
  RUN(TheLookCountsValues(session));
  RUN(KnowingOneSideIsNotEnough(session));
  RUN(InFiles(folder, session));
  RUN(InMemory(folder, session));
}
