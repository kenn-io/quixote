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
      {"a text", "'zone ' || i * 31 % 7"}, {"a long text", "repeat('a long name of a zone ', 20) || i * 31 % 7"}, {"a text or NULL", "CASE WHEN i % 5 > 0 THEN 'zone ' || i * 31 % 7 END"},
      {"a flag", "i * 31 % 7 > 2"}, {"a double", "i * 31 % 7 / 3"}};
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
}  // namespace

int main() {
  RUN(NoJoinOverFewValues());
}
