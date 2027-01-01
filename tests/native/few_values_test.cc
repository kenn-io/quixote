// SPDX-License-Identifier: MIT
// Columns with few different values, such as a country or a status. A join over one of them alone makes very many pairs of rows, so the
// planner has to know of them. For a file it goes by the size of the dictionaries, which the footer
// tells. See also parquet_footer_test.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <optional>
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

// The condition on `c` leaves fewer rows. It must not make the planner join two tables over `c` alone, which would give millions of pairs.
void NoJoinOverFewValues() {
  const Folder folder;
  Session session(MakeTestRuntime({2, 2, 512 << 20}), 256 << 20);
  EnableParquetSql(session);
  WriteParquet(session.Sql("SELECT i * 7919 % 6000 AS k FROM range(20000) AS t(i)"), folder.File("a"));
  const std::map<std::string, std::string> columns{
      {"a text", "'zone ' || i * 31 % 7"}, {"a long text", "repeat('a long name of a zone ', 3) || i * 31 % 7"}, {"a text or NULL", "CASE WHEN i % 5 > 0 THEN 'zone ' || i * 31 % 7 END"},
      {"texts without a letter", "CASE WHEN i < 4000 THEN '' ELSE 'zone ' || i * 31 % 7 END"}, {"a flag", "i * 31 % 7 > 2"}, {"a double", "i * 31 % 7 / 3"}};
  const auto join = [&](const std::string& b) {
    return "SELECT count(*) AS n FROM '" + folder.File("a") + "' a JOIN " + b + " b ON a.k = b.k JOIN " + b + " e ON a.k = e.k JOIN " + b + " h ON e.x = h.k";
  };
  for (const auto& [name, value] : columns) for (const uint32_t group : {131072u, 2000u}) {
    const auto rows = session.Sql("SELECT i * 7919 % 2000 AS k, i * 13 % 100 AS x, " + value + " AS c FROM range(6000) AS t(i)");
    WriteParquet(rows, folder.File("b"), {.row_group_rows = group, .page_rows = 1000, .overwrite = true});
    const auto sql = join("'" + folder.File("b") + "'") + " WHERE b.c = h.c";
    const auto result = session.Sql(sql).Collect({.profile = true});
    uint64_t most = 0;
    const auto profile = result.profile();
    for (const auto& op : profile->operators) if (op.name == "HashJoin") most = std::max(most, op.rows_out);
    // The joins over `k` and `x` give less than 200,000 rows each, and the one over `c` several millions.
    if (most > 400'000) throw std::runtime_error(name + ", groups of " + std::to_string(group) + " rows: a join gives " + std::to_string(most) + " rows: " + session.Sql(sql).Explain());
    CHECK(Number(result) > 0);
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
  RUN(NoJoinOverFewValues());
}
