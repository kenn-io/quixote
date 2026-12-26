// SPDX-License-Identifier: MIT
// For a file, the footers decide whether a condition on the keys of a grouping also runs below it.
#include "array_fixture.h"
#include "check.h"
#include "filter_pushdown.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <filesystem>
#include <string>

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
}
