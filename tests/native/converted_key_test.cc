// SPDX-License-Identifier: MIT
// ORDER BY a conversion of a column, such as epoch_ms(t * 1000), with a LIMIT. The sort tells its scan the worst of the best rows so far,
// and the scan takes that back to the column to leave out rows.
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "column_range.h"
#include "pipeline.h"
#include "query.h"
#include "shared_subplan.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using detail::WayBack;

namespace {
struct Folder {
  const std::filesystem::path path = MakeTestDirectory("quixote-converted-key");
  ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
};

// What each conversion gives for every value of a column of 16 bits but the first, whose negative it does not have, and the way back from
// each of these results.
void TheLastValueOfEachResult() {
  Session session(MakeTestRuntime({2, 1, 1 << 30}));
  session.Execute("CREATE TABLE t AS SELECT range::SMALLINT AS x FROM range(-32767, 32768)");
  const detail::ColumnBounds bounds = [](size_t) { return std::optional(std::pair<int64_t, int64_t>(-32767, 32767)); };
  struct Case { std::string value; bool turned, one_to_one; };
  const std::string day = "(DATE '1999-12-31' + x::INTEGER)", time = "(TIMESTAMP '2001-02-03 04:05:06' + INTERVAL '1 minute' * x)";
  for (const auto& [value, turned, one_to_one] : std::vector<Case>{
           {"x::BIGINT", false, true}, {"x + 5", false, true}, {"x * 3", false, true}, {"-x", true, true}, {"10 - x", true, true}, {"x * -7 + 1", true, true}, {"-(x * -2)", false, true},
           {"epoch_ms(x * 1000)", false, true}, {"to_timestamp(x)", false, true}, {"to_timestamp(-x)", true, true}, {day, false, true}, {day + "::TIMESTAMP", false, true},
           {"date_trunc('week', " + day + ")", false, false}, {"date_trunc('month', " + day + ")", false, false}, {"date_trunc('quarter', " + day + ") + 3", false, false},
           {"year(" + day + ")", false, false}, {"-year(" + day + ")", true, false}, {time, false, true}, {time + "::DATE", false, false}, {"date_trunc('hour', " + time + ")", false, false},
           {"date_trunc('day', " + time + ")::DATE", false, false}}) {
    const auto query = session.Sql("SELECT " + value + " AS k FROM t");
    const auto back = WayBack::Of(*detail::QueryAccess::Data(query).plan->values.front(), bounds);
    if (!back) throw std::runtime_error("no way back from " + value);
    CHECK(back->column == 0 && back->type == Type::Int16 && back->turned == turned && back->one_to_one == one_to_one);
    // The results as the numbers that they are stored as.
    const auto table = query.Collect();
    std::vector<std::pair<int64_t, int64_t>> rows;
    for (const auto& batch : table.batches()) {
      const auto& k = detail::Columns(batch)[0];
      const auto width = detail::ValueBitWidth(table.schema().fields[0].type) / 8;
      for (uint64_t row = 0; row < batch.num_rows(); ++row) {
        const auto* at = k.values.data() + (k.offset + row) * width;
        const int64_t result = width == 2 ? *reinterpret_cast<const int16_t*>(at) : width == 4 ? *reinterpret_cast<const int32_t*>(at) : *reinterpret_cast<const int64_t*>(at);
        rows.emplace_back(result, -32767 + int64_t(rows.size()));
      }
    }
    CHECK(rows.size() == 65535);
    std::ranges::sort(rows);
    for (size_t begin = 0, end; begin < rows.size(); begin = end) {
      for (end = begin; end < rows.size() && rows[end].first == rows[begin].first;) ++end;
      // The rows with the same result are sorted by the column. Its last value with the results going up, or down.
      const auto least = rows[begin].second, most = rows[end - 1].second;
      const auto up = back->last(rows[begin].first, false), down = back->last(rows[begin].first, true);
      // Without a bound, all rows have to be as good.
      CHECK(up ? *up == (turned ? least : most) : end == rows.size());
      CHECK(down ? *down == (turned ? most : least) : begin == 0);
      CHECK(!one_to_one || end - begin == 1);
    }
  }
  // These can go up and down, give a NULL or a part of it, or fail for a value that the column can have.
  for (const auto& value : std::vector<std::string>{"x", "x % 7", "abs(x)", "x * x", "x / 2", "x::DOUBLE", "coalesce(x, 0)", "x * 0", "nullif(x, 3)", "x::TINYINT", "TRY_CAST(x AS TINYINT)", "month(" + day + ")", "7"})
    CHECK(!WayBack::Of(*detail::QueryAccess::Data(session.Sql("SELECT " + value + " AS k FROM t")).plan->values.front(), bounds));
  // That a product fits can depend on the values that are there.
  session.Execute("CREATE TABLE wide AS SELECT range AS x FROM range(10)");
  const auto product = session.Sql("SELECT x * 1000 AS k FROM wide");
  const auto& key = *detail::QueryAccess::Data(product).plan->values.front();
  CHECK(!WayBack::Of(key, [](size_t) { return std::nullopt; }) && WayBack::Of(key, [](size_t) { return std::optional(std::pair<int64_t, int64_t>(0, 9)); }));
  // The year of the first DATE begins before it, which is an error. The sort has to see such a row, so nothing may be left out.
  session.Execute("CREATE TABLE days AS SELECT DATE '2000-01-01' AS x, TIMESTAMP_S '2000-01-01' AS s");
  for (const auto& [value, first, fails] : std::vector<std::tuple<std::string, int64_t, bool>>{
           {"date_trunc('year', x)", INT32_MIN, true}, {"date_trunc('year', x)", INT32_MIN + 366, false}, {"year(date_trunc('week', x))", INT32_MIN, true}, {"year(x)", INT32_MIN, false},
           {"s::DATE", INT64_MIN, true}, {"s::DATE", 0, false}})
    CHECK(!WayBack::Of(*detail::QueryAccess::Data(session.Sql("SELECT " + value + " AS k FROM days")).plan->values.front(), [&](size_t) { return std::optional(std::pair<int64_t, int64_t>(first, 20000)); }) == fails);
}

std::vector<std::string> Shown(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

// The rows are those of a table in memory, where no scan leaves any out, and with one thread most row groups of the file are not read.
// The input order decides between rows with the same key.
void TheScanLeavesOutRows() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 1 << 30}));
  const auto path = (folder.path / "t.parquet").string();
  const std::string seconds = "1600000000 + range * 7919 % 10000 * 240";
  session.Execute("CREATE TABLE memory AS SELECT " + seconds + " AS s, (range * 7919 % 10000 - 5000)::SMALLINT AS h, CASE WHEN range % 97 > 0 THEN " + seconds + " END AS n, range AS id, 'text ' || range AS text FROM range(10000)");
  // Each row group has a part of the values, in an order that helps nobody.
  WriteParquet(session.Sql("SELECT * FROM memory ORDER BY (s - 1600000000) // 240 // 250 * 7 % 40, id"), path, {.row_group_rows = 250, .page_rows = 50});
  session.RegisterQuery("file", ScanParquet(session, path));
  session.Execute("CREATE TABLE same AS SELECT * FROM file");
  struct Case { std::string key; bool used; };
  for (const auto& [key, used] : std::vector<Case>{
           {"epoch_ms(s * 1000)", true}, {"to_timestamp(s)", true}, {"s * -3", true}, {"h::BIGINT", true}, {"-h", true}, {"date_trunc('hour', epoch_ms(s * 1000))", true}, {"epoch_ms(s * 1000)::DATE", true},
           {"epoch_ms(n * 1000)", true}, {"date_trunc('day', to_timestamp(n)::TIMESTAMP)", false}, {"s::DOUBLE", false}, {"s % 1000", false}})
    for (const std::string order : {"", " DESC", " NULLS FIRST", " DESC NULLS LAST"})
      for (const std::string more : order.empty() ? std::vector<std::string>{"", ", id DESC"} : std::vector<std::string>{""})
        for (const std::string limit : {"10", "700 OFFSET 30"}) {
          const auto sql = [&](const std::string& from) { return "SELECT " + key + " AS k, id, text FROM " + from + " WHERE id >= 7 ORDER BY k" + order + more + " LIMIT " + limit; };
          const auto expected = Shown(session.Sql(sql("same")).Collect());
          for (const size_t contexts : {1, 4}) {
            const auto result = session.Sql(sql("file")).Collect({.max_contexts = contexts, .profile = true});
            if (Shown(result) != expected) throw std::runtime_error("other rows: " + sql("file"));
            const auto profile = *result.profile();
            const auto scan = std::ranges::find(profile.operators, "ParquetScan", &OperatorProfile::name);
            if (contexts == 1 && limit == "10" && !(key.find('n') != std::string::npos && order == " NULLS FIRST") && (scan->row_groups_pruned >= 20) != used)
              throw std::runtime_error(std::to_string(scan->row_groups_pruned) + " row groups left out: " + sql("file"));
          }
        }
}
}  // namespace

int main() {
  RUN(TheLastValueOfEachResult());
  RUN(TheScanLeavesOutRows());
}
