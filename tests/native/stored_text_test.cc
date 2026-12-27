// SPDX-License-Identifier: MIT
// A table made from Parquet files keeps, beside its texts, which entry of the dictionary each row has. A grouping may then
// read these numbers. Nothing else changes: here such a table and one without them go through the same statements, and each
// query has to give the same answer over both.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "sql/catalog.h"
#include "test_platform.h"
#include "utf8.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
#define REQUIRE(condition) \
  do { if (!(condition)) throw std::runtime_error("line " + std::to_string(__LINE__) + ": " #condition); } while (false)

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-stored-text");
};

enum Place { kFew = 1, kEmpty, kMany, kAlone, kBytes, kNothing, kValue };
const std::string kRows = R"(
  SELECT i, CASE WHEN i % 17 <> 3 THEN 'key ' || i * 31 % 19 END AS few, CASE i % 3 WHEN 0 THEN '' WHEN 1 THEN 'x' END AS empty,
    'name ' || i * 7919 % 400 AS many, 'row ' || i AS alone, CAST('b' || i % 5 AS BLOB) AS bytes, CAST(NULL AS VARCHAR) AS nothing, i * 271 % 1009 AS v
  FROM range(40000) t(i))";

const std::vector<std::string> kQueries{
    "SELECT few, count(*) AS n, sum(v) AS a FROM {} GROUP BY few",
    "SELECT many, count(*) AS n, min(few) AS a, max(empty) AS b FROM {} GROUP BY many",
    "SELECT empty, few, sum(v) AS a FROM {} GROUP BY empty, few",
    "SELECT bytes, empty, v % 3 AS k, count(*) AS n FROM {} GROUP BY ALL",
    "SELECT alone, count(*) AS n FROM {} GROUP BY alone",
    "SELECT nothing, count(*) AS n FROM {} GROUP BY nothing",
    "SELECT DISTINCT few, many FROM {}",
    "SELECT few, count(DISTINCT many) AS a, count(DISTINCT few) AS b FROM {} GROUP BY few",
    "SELECT few, count(*) AS n FROM {} WHERE v % 50 = 7 GROUP BY few",
    "SELECT few, count(*) AS n FROM {} WHERE few > 'key 3' GROUP BY few",
    "SELECT many, count(*) AS n FROM {} WHERE few = 'key 4' AND empty = '' GROUP BY many",
    "SELECT upper(few) AS k, few, count(*) AS n FROM {} GROUP BY ALL",
    "SELECT few, max(upper(empty) || v) AS a, min('x' || alone) AS b FROM {} GROUP BY few",
    "SELECT few, last(i ORDER BY v) AS a, string_agg(empty, ',' ORDER BY i) AS b FROM {} WHERE i % 40 = 1 GROUP BY few",
    "SELECT few, sum(v) AS a FROM {} GROUP BY few ORDER BY a DESC, few LIMIT 3",
    "SELECT a.few, count(*) AS n FROM {} a JOIN {} b ON a.i = b.v GROUP BY a.few",
    "SELECT few, many, empty, alone, bytes, nothing FROM {}",
};

std::string With(std::string sql, const std::string& table) {
  for (size_t at; (at = sql.find("{}")) != sql.npos;) sql.replace(at, 2, table);
  return sql;
}

// The numbers of a column in a stored table: how many batches have them, once all are checked against the texts.
size_t Numbered(const Table& table, size_t column) {
  size_t found = 0;
  for (const auto& batch : table.batches()) {
    const auto& texts = Columns(batch)[column];
    if (!texts.entries) continue;
    ++found;
    const auto& entries = *texts.entries;
    REQUIRE(entries.width == (entries.dictionary->length <= 256 ? 1 : 2));
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      const auto text = StringAt(texts, row);
      if (!text) continue;
      const auto number = entries.Number(texts.offset + row);
      REQUIRE(number < entries.dictionary->length && StringAt(entries.dictionary->columns.front(), number) == text);
    }
  }
  return found;
}

struct Tables {
  Tables(const std::string& file, RuntimeOptions options, uint64_t limit) : runtime(MakeTestRuntime(options)), session(runtime, limit) {
    session.RegisterQuery("file", ScanParquet(session, file));
    Run("CREATE TABLE numbered AS SELECT * FROM file");
    session.RegisterTable("rows", Session(runtime, limit).Sql(kRows).Collect());
    Run("CREATE TABLE plain AS SELECT * FROM rows");
    session.Unregister("rows");
    for (size_t c = kFew; c < kValue; ++c) REQUIRE(!Numbered(Stored("plain"), c));
  }
  void Run(const std::string& sql) { (void)session.Execute(sql); }
  Table Stored(const std::string& name) { return std::get<TableCatalogEntry>(CatalogAccess::Get(session)->database->Lookup("main", name)->payload).table; }
  int64_t Count(const std::string& sql) { return Values(session.Sql(sql).Collect()).front().value(); }
  void Compare(const std::string& after) {
    for (const auto& query : kQueries) {
      const auto a = "(" + With(query, "numbered") + ")", b = "(" + With(query, "plain") + ")";
      if (Count("SELECT (SELECT count(*) FROM (" + a + " EXCEPT ALL " + b + ")) + (SELECT count(*) FROM (" + b + " EXCEPT ALL " + a + ")) AS n"))
        throw std::runtime_error("another answer after " + after + "\n" + query);
      REQUIRE(Count("SELECT count(*) AS n FROM " + b));
    }
  }
  const std::shared_ptr<Runtime> runtime;
  Session session;
};

void SameAnswersAfterEachStatement(const std::string& file, RuntimeOptions options, uint64_t limit) {
  Tables tables(file, options, limit);
  const auto numbered = [&](size_t column) { return Numbered(tables.Stored("numbered"), column); };
  const auto first = tables.Stored("numbered");
  const auto batches = first.batches().size();
  REQUIRE(numbered(kFew) == batches && numbered(kEmpty) == batches && numbered(kMany) == batches && numbered(kBytes) == batches);
  REQUIRE(!numbered(kAlone) && !numbered(kNothing));
  tables.Compare("CREATE TABLE");
  const auto both = [&](const std::string& sql) {
    for (const auto* name : {"numbered", "plain"}) tables.Run(With(sql, name));
    tables.Compare(sql);
  };
  // The first change also joins small batches, but not over the end of a dictionary. None of them may lose the numbers.
  both("DELETE FROM {} WHERE i = 7");
  const auto joined = tables.Stored("numbered");
  REQUIRE(joined.batches().size() < batches && numbered(kFew) == joined.batches().size() && numbered(kMany) == joined.batches().size());
  both("DELETE FROM {} WHERE i BETWEEN 1234 AND 20021");
  REQUIRE(numbered(kFew) && numbered(kMany));
  // Leaves the texts as they are.
  both("UPDATE {} SET v = v + 1 WHERE i > 30000");
  REQUIRE(numbered(kFew) && numbered(kMany));
  // Makes new texts in some batches, and only in one column.
  const auto before = numbered(kFew);
  both("UPDATE {} SET few = 'other' WHERE i > 39000");
  REQUIRE(numbered(kFew) && numbered(kFew) < before);
  both("DELETE FROM {} WHERE i % 3 = 1");
  const auto stored = numbered(kFew);
  both("INSERT INTO {} SELECT * FROM file WHERE i < 15000");
  REQUIRE(numbered(kFew) > stored);
  both("INSERT INTO {} VALUES (-1, 'new', '', NULL, 'alone', NULL, 'something', 5)");
  both("MERGE INTO {} USING (SELECT i, 'merged ' || i % 2 AS t FROM range(50, 60) t(i)) AS u ON {}.i = u.i WHEN MATCHED THEN UPDATE SET many = u.t");
  // Of the rows that are left, there are more than texts in the one column, and fewer than in the other.
  both("DELETE FROM {} WHERE i BETWEEN 100 AND 30000 OR i > 30300");
  REQUIRE(numbered(kFew) && !numbered(kMany));
  // A copy of a table from memory has no numbers, and neither has a result.
  tables.Run("CREATE TABLE copy AS SELECT * FROM numbered");
  REQUIRE(!Numbered(tables.Stored("copy"), kFew));
  REQUIRE(!Numbered(tables.session.Sql("SELECT * FROM numbered").Collect(), kFew));
}

// A grouping gets the numbers of a batch with a common dictionary, if it needs the column as a key alone and the entries
// are few enough.
void NumbersForAGrouping(const std::string& file) {
  Tables tables(file, {1, 1, uint64_t{1} << 30}, 256 << 20);
  const auto table = tables.Stored("numbered");
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 24);
  BudgetResource scratch(budget);
  std::vector<Needed> needed(table.schema().fields.size(), Needed::AsGroupKey);
  needed[kEmpty] = Needed::Yes;
  needed[kBytes] = Needed::No;
  const auto& batch = *std::ranges::max_element(table.batches(), {}, [](const Batch& b) { return b.num_rows(); });
  const auto rows = batch.num_rows();
  const auto bound = [&](size_t threads) { return ImportBatch(budget, &scratch, batch, false, needed, threads); };
  const auto one = bound(1), many = bound(1000);
  for (const auto& to : {one, many}) {
    const auto columns = Columns(to);
    REQUIRE(Dictionary(columns[kFew]) && columns[kFew].children == Columns(batch)[kFew].entries->dictionary);
    REQUIRE(!Dictionary(columns[kEmpty]) && !Dictionary(columns[kAlone]) && !columns[kBytes].offsets.size());
    for (const auto& column : columns) REQUIRE(!column.entries);
    for (uint64_t row = 0; row < rows; ++row) REQUIRE(StringAt(columns[kEmpty], row) == StringAt(Columns(batch)[kEmpty], row));
  }
  // Each of so many threads would see only one batch of the 10,000 rows with a dictionary.
  REQUIRE(Dictionary(Columns(one)[kMany]) && !Dictionary(Columns(many)[kMany]));
}

// The numbers take memory that a query can do without, and they go with their table.
void Memory(const std::string& file) {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const auto made = [&](uint64_t limit) {
    Session session(runtime, limit);
    session.RegisterQuery("file", ScanParquet(session, file));
    (void)session.Execute("CREATE TABLE t AS SELECT * FROM file");
    const auto table = std::get<TableCatalogEntry>(CatalogAccess::Get(session)->database->Lookup("main", "t")->payload).table;
    REQUIRE(table.num_rows() == 40000 && !runtime->stats().working_live_bytes);
    return std::pair(Numbered(table, kFew), table.batches().size());
  };
  const auto [all, batches] = made(256 << 20);
  REQUIRE(all == batches);
  const auto [some, same] = made(4 << 20);
  REQUIRE(same == batches && some && some < batches);
  REQUIRE(!runtime->stats().held_bytes && !runtime->stats().imported_logical_bytes);
}
}  // namespace

int main() {
  try {
    const Directory folder;
    const auto file = (folder.path / "rows.parquet").string();
    {
      Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}));
      WriteParquet(session.Sql(kRows), file, {.row_group_rows = 10000, .page_rows = 500});
    }
    NumbersForAGrouping(file);
    Memory(file);
    for (const size_t threads : {1, 8}) SameAnswersAfterEachStatement(file, {threads, 2, uint64_t{1} << 30}, 256 << 20);
    SameAnswersAfterEachStatement(file, {4, 2, uint64_t{1} << 30, folder.path}, 64 << 20);
    // Steps that take only a part of a batch.
    ReadAheadSettings().step_rows = 100;
    for (const size_t threads : {1, 8}) SameAnswersAfterEachStatement(file, {threads, 2, uint64_t{1} << 30}, 256 << 20);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
