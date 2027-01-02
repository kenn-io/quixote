// SPDX-License-Identifier: MIT
// A sort gets the texts of a Parquet file as numbers of dictionary entries if it keeps all rows. The rows have to come as if it had the
// texts, and it may not need more memory than with them.
#include <algorithm>
#include <filesystem>
#include <string>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "parquet/column.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"
#include "text_ranks.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-sorted-texts");
};

std::vector<std::string> Rows(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches()) for (uint64_t i = 0; i < batch.num_rows(); ++i) rows.push_back(ShowRow(batch, i));
  return rows;
}

// Texts of 300 bytes, so a number takes a hundredth of that. The sort divides its batches if it just misses its memory, and writes only the
// last rows to disk. If it wrote the texts out for that, it would need far more than it has.
void DividesTheNumbers(const Directory& directory) {
  const auto path = (directory.path / "long.parquet").string();
  const std::string sql = "SELECT s, i FROM t ORDER BY s, i";
  std::vector<std::string> want;
  {
    Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
    WriteParquet(session.Sql("SELECT 'word ' || i * 31 % 60 || repeat(' and more', 33) AS s, i * 7919 % 9000 AS i FROM range(9000) AS q(i)"), path, {.row_group_rows = 1000, .page_rows = 500});
    session.RegisterQuery("t", ScanParquet(session, path));
    want = Rows(session.Sql(sql).Collect());
  }
  sort_step_rows = {.order = 700, .output = 300, .sample = 512, .free = 1 << 10, .piece = 2 << 10, .divided = 0};
  bool worked = false;
  size_t split = 0;  // queries that divided their rows, and worked
  for (uint64_t limit = 600 << 10; limit < 2 << 20; limit += 120 << 10) {
    auto [runtime, order] = ChosenOrder::Make({4, 1, 256 << 20, directory.path / "disk"});
    order->Seed(unsigned(limit >> 10));
    Session session(runtime, 128 << 20);
    session.RegisterQuery("t", ScanParquet(session, path));
    auto stream = session.Sql(sql).Stream({.memory_limit = limit});
    std::vector<std::string> rows;
    const auto splits = SortsSplit().load();
    try {
      for (;;) {
        order->RunAll();
        CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
        const auto batch = stream.Next();
        if (!batch) break;
        for (uint64_t i = 0; i < batch->num_rows(); ++i) rows.push_back(ShowRow(*batch, i));
      }
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit || worked) throw;
      order->RunAll();
      continue;
    }
    worked = true;
    split += SortsSplit() > splits;
    CHECK(rows == want);
    order->RunAll();
  }
  sort_step_rows = {};
  CHECK(worked && split);
}

// Each row group has a dictionary of its own, and it stays until the sort has given out its rows. So the numbers are only for a sort that
// keeps all rows, and only if the dictionary takes less memory with them than the texts.
void NumbersWhereTheyTakeLess(const Directory& directory) {
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 128 << 20);
  const auto path = (directory.path / "short.parquet").string();
  // Ten different texts, and some that are all different.
  WriteParquet(session.Sql("SELECT 'text ' || i % 10 AS few, 'number ' || i AS own, i * 7919 % 4000 AS i FROM range(4000) AS q(i)"), path, {.row_group_rows = 1000, .page_rows = 500});
  session.RegisterQuery("t", ScanParquet(session, path));
  session.RegisterTable("plain", session.Sql("SELECT few || '' AS few, i FROM t").Collect());
  const auto long_path = (directory.path / "half_long.parquet").string();
  WriteParquet(session.Sql("SELECT CASE WHEN i % 2 = 0 THEN 'a' || i % 3 ELSE repeat('word ', 2000) END AS few, i FROM range(4000) AS q(i)"), long_path, {.row_group_rows = 1000, .page_rows = 500});
  session.RegisterQuery("long", ScanParquet(session, long_path));
  session.RegisterTable("plain_long", session.Sql("SELECT few || '' AS few, i FROM long").Collect());
  const auto dictionaries = [&](const std::string& sql) {
    const auto before = parquet_scan::DictionariesThatStay().load();
    session.Sql(sql).Collect();
    return parquet_scan::DictionariesThatStay() - before;
  };
  CHECK(dictionaries("SELECT few, i FROM t ORDER BY few, i") == 4);
  CHECK(dictionaries("SELECT few, i FROM t ORDER BY i") == 4);
  CHECK(dictionaries("SELECT row_number() OVER (PARTITION BY few ORDER BY i) AS n FROM t") == 4);
  CHECK(dictionaries("SELECT own, i FROM t ORDER BY own, i") == 0);
  // A few rows could keep all dictionaries.
  CHECK(dictionaries("SELECT few, i FROM t ORDER BY few, i LIMIT 20") == 0);
  CHECK(dictionaries("SELECT few, i FROM t ORDER BY few, i LIMIT 3000") == 0);
  // A condition on the text itself has read the rows before anybody asks how long their texts are.
  for (const std::string where : {"few <> 'text 3'", "few LIKE '%5' OR few LIKE '%6'", "few > 'text 4'", "few <> 'text 3' AND i % 3 = 1"}) {
    const auto rows = [&](const std::string& table) { return Rows(session.Sql("SELECT few, i FROM " + table + " WHERE " + where + " ORDER BY i").Collect()); };
    const auto before = parquet_scan::DictionariesThatStay().load();
    CHECK(rows("t") == rows("plain") && parquet_scan::DictionariesThatStay() == before + 4);
  }
  // What counts is how long the texts are that stay, and not those that the condition drops.
  CHECK(dictionaries("SELECT few, i FROM long WHERE few > 'b' ORDER BY i") == 4);
  CHECK(dictionaries("SELECT few, i FROM long WHERE few < 'b' ORDER BY i") == 0);
  // The same if the condition is on another column.
  CHECK(dictionaries("SELECT few, i FROM long WHERE i % 2 = 1 ORDER BY i") == 4);
  CHECK(dictionaries("SELECT few, i FROM long WHERE i % 2 = 0 ORDER BY i") == 0);
  for (const std::string where : {"i % 2 = 0", "i % 2 = 1", "i % 3 = 0", "i % 500 < 2"})
    CHECK(Rows(session.Sql("SELECT few, i FROM long WHERE " + where + " ORDER BY i").Collect()) == Rows(session.Sql("SELECT few, i FROM plain_long WHERE " + where + " ORDER BY i").Collect()));
  // All rows of a batch that stay count, also if thousands of short texts come before the long ones. The first rows make the batch large.
  const auto late_path = (directory.path / "long_at_the_end.parquet").string();
  WriteParquet(session.Sql("SELECT CASE WHEN i BETWEEN 9000 AND 17999 THEN 'a' || i % 3 ELSE i % 200 || repeat('word ', 60) END AS few, i FROM range(20000) AS q(i)"), late_path, {.row_group_rows = 20000, .page_rows = 20000});
  session.RegisterQuery("late", ScanParquet(session, late_path));
  CHECK(dictionaries("SELECT few, i FROM late WHERE i + 0 >= 9000 ORDER BY i") == 1);
  // Without a condition, too, the first rows can have other texts than the rest.
  const auto first_path = (directory.path / "short_at_first.parquet").string();
  WriteParquet(session.Sql("SELECT CASE WHEN i < 9000 THEN 'a' || i % 3 ELSE i % 200 || repeat('word ', 60) END AS few, i FROM range(20000) AS q(i)"), first_path, {.row_group_rows = 20000, .page_rows = 20000});
  session.RegisterQuery("first", ScanParquet(session, first_path));
  CHECK(dictionaries("SELECT few, i FROM first ORDER BY i") == 1);
  // Once a batch has the dictionary, it costs nothing more. So empty texts that come later are numbers, too. The sort could not rank any
  // text if some batches had none.
  const auto gap_path = (directory.path / "empty_in_the_middle.parquet").string();
  WriteParquet(session.Sql("SELECT CASE WHEN i BETWEEN 10000 AND 19999 THEN '' ELSE i % 200 || repeat('word ', 60) END AS few, i FROM range(30000) AS q(i)"), gap_path, {.row_group_rows = 30000, .page_rows = 10000});
  session.RegisterQuery("gap", ScanParquet(session, gap_path));
  const auto ranked = SortsWithRanks().load();
  CHECK(dictionaries("SELECT few, i FROM gap ORDER BY few, i") == 1 && SortsWithRanks() == ranked + 1);
  // Most rows of a CASE can be NULL, and the scan does not know how many. So its texts are no numbers.
  CHECK(dictionaries("SELECT CASE WHEN i % 500 = 1 THEN few END AS few, i FROM long ORDER BY i") == 0);
  // Nothing keeps these.
  CHECK(dictionaries("SELECT few, count(*) AS n FROM t GROUP BY few") == 0);
  // The sort keeps the groups, and not the rows of the file.
  const auto before = parquet_scan::DictionariesThatStay().load();
  CHECK(ScanParquet(session, path).GroupBy({Col("few")}, {CountRows().Alias("n")}).Sort({{"few"}}).Collect().num_rows() == 10);
  CHECK(parquet_scan::DictionariesThatStay() == before);
}
}  // namespace

int main() {
  const Directory directory;
  std::filesystem::create_directory(directory.path / "disk");
  RUN(DividesTheNumbers(directory));
  RUN(NumbersWhereTheyTakeLess(directory));
}
