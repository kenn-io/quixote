// SPDX-License-Identifier: MIT
// A table made from Parquet files keeps, beside its texts, which entry of the dictionary each row has. A grouping may then
// read these numbers. Nothing else changes: here such a table and one without them go through the same statements, and each
// query has to give the same answer over both.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "parquet_answers.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "sql/catalog.h"
#include "sql/rewrite.h"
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
    'n' || i * 7919 % 300 AS many, 'row ' || i AS alone, CAST('b' || i % 5 AS BLOB) AS bytes, CAST(NULL AS VARCHAR) AS nothing, i * 271 % 1009 AS v
  FROM range(12000) t(i))";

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
    // The same text has another number in each row group, and texts of two columns share numbers. Only the texts may count.
    "SELECT a.few, count(*) AS n FROM {} a JOIN {} b ON a.few = b.few WHERE a.i % 17 = 1 AND b.i % 13 = 2 GROUP BY a.few",
    "SELECT a.many, b.many = a.many AS same, b.few > a.few AS more, count(*) AS n FROM {} a JOIN {} b ON a.i = b.v GROUP BY ALL",
    "SELECT t, count(*) AS n FROM (SELECT few AS t FROM {} UNION ALL SELECT many FROM {} UNION ALL SELECT empty FROM {}) GROUP BY t",
    "SELECT few, count(*) AS n FROM {} WHERE few IN (SELECT few FROM {} WHERE i % 4000 < 7) GROUP BY few",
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
    if (!TextEntriesOf(texts)) continue;
    ++found;
    const auto& entries = *TextEntriesOf(texts);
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
  void Compare(const std::string& after) {
    for (const auto& query : kQueries) {
      const auto want = session.Sql(With(query, "plain")).Collect();
      session.RegisterTable("got", session.Sql(With(query, "numbered")).Collect());
      session.RegisterTable("want", want);
      const auto others = session.Sql("SELECT (SELECT count(*) FROM (SELECT * FROM got EXCEPT ALL SELECT * FROM want)) + "
                                      "(SELECT count(*) FROM (SELECT * FROM want EXCEPT ALL SELECT * FROM got)) AS n").Collect();
      if (Values(others).front() != 0) throw std::runtime_error("another answer after " + after + "\n" + query);
      REQUIRE(want.num_rows());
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
  both("DELETE FROM {} WHERE i BETWEEN 1234 AND 6021");
  REQUIRE(numbered(kFew) && numbered(kMany));
  // Makes new texts in some batches, and only in one column.
  const auto before = numbered(kFew);
  both("UPDATE {} SET few = 'other', v = v + 1 WHERE i > 11700");
  REQUIRE(numbered(kFew) && numbered(kFew) < before && numbered(kMany) >= before);
  // Batches from the file have their numbers, if they are too large to be joined.
  both("INSERT INTO {} SELECT * FROM file WHERE i < 4000; INSERT INTO {} VALUES (-1, 'new', '', NULL, 'alone', NULL, 'something', 5)");
  REQUIRE(numbered(kFew) > before);
  both("MERGE INTO {} USING (SELECT i, 'merged ' || i % 2 AS t FROM range(50, 60) t(i)) AS u ON {}.i = u.i WHEN MATCHED THEN UPDATE SET many = u.t");
  // Of the rows that are left, there are more than texts in the one column, and fewer than in the other.
  both("DELETE FROM {} WHERE i BETWEEN 100 AND 9000 OR i > 9200");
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
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), uint64_t{1} << 40);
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
    REQUIRE(Dictionary(columns[kFew]) && columns[kFew].children == TextEntriesOf(Columns(batch)[kFew])->dictionary);
    REQUIRE(!Dictionary(columns[kEmpty]) && !Dictionary(columns[kAlone]) && !columns[kBytes].offsets.size());
    for (const auto& column : columns) REQUIRE(!TextEntriesOf(column));
    for (uint64_t row = 0; row < rows; ++row) REQUIRE(StringAt(columns[kEmpty], row) == StringAt(Columns(batch)[kEmpty], row));
  }
  // A query with little memory gets the texts, which take none of it.
  const auto little = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 64 * rows - 1);
  BudgetResource small(little);
  REQUIRE(!Dictionary(Columns(ImportBatch(little, &small, batch, false, needed, 1))[kFew]));
  // Each of so many threads would see only one batch of the 4,000 rows with a dictionary.
  REQUIRE(Dictionary(Columns(one)[kMany]) && !Dictionary(Columns(many)[kMany]));
}

// A dictionary goes when the rows that are left are too few for its size, also if their batch has not changed: or a table
// would keep the texts that a DELETE was to remove.
void DeletedTextsGo(const std::string& file) {
  const auto runtime = MakeTestRuntime({4, 2, uint64_t{1} << 30});
  Session session(runtime, 256 << 20);
  (void)WriteParquet(session.Sql("SELECT i, CASE WHEN i % 40 < 5 THEN repeat('long ', 100) || i % 40 ELSE 'short' END AS t FROM range(8000) t(i)"), file,
                     {.row_group_rows = 4000, .page_rows = 500});
  session.RegisterQuery("file", ScanParquet(session, file));
  const auto stored = [&] { return std::get<TableCatalogEntry>(CatalogAccess::Get(session)->database->Lookup("main", "t")->payload).table; };
  const auto left = [&](const std::string& where, const std::string& other) {
    (void)session.Execute("CREATE OR REPLACE TABLE t AS SELECT * FROM file");
    std::vector<std::weak_ptr<const NestedColumns>> dictionaries;
    {
      const auto table = stored();
      REQUIRE(Numbered(table, 1) == table.batches().size() && table.batches().front().num_rows() <= 1000);
      for (const auto& batch : table.batches()) dictionaries.push_back(TextEntriesOf(Columns(batch)[1])->dictionary);
    }
    (void)session.Execute("DELETE FROM t WHERE " + where);
    if (!other.empty()) (void)session.Execute(other);
    const auto same = session.Sql("SELECT (SELECT count(*) FROM (SELECT t, count(*) AS n FROM t GROUP BY t EXCEPT ALL "
                                  "SELECT t, count(*) FROM (SELECT * FROM file WHERE NOT (" + where + ")) GROUP BY t)) AS n").Collect();
    REQUIRE(!other.empty() || Values(same).front() == 0);
    const auto alive = std::ranges::count_if(dictionaries, [](const auto& d) { return !d.expired(); });
    REQUIRE(!alive == !Numbered(stored(), 1));
    return alive > 0;
  };
  (void)session.Execute("CREATE TABLE t AS SELECT * FROM file");
  const auto fresh = stored();
  REQUIRE(left("i % 4000 >= 3500", ""));
  REQUIRE(!left("t <> 'short' OR i % 4000 >= 1000", ""));
  // One batch is left, as it was. It is too large for its pieces to be joined with the empty ones behind it.
  const auto usual = std::exchange(sql::rewrite_piece_rows, 500);
  REQUIRE(!left("i >= " + std::to_string(fresh.batches().front().num_rows()), ""));
  sql::rewrite_piece_rows = usual;
  // Other texts take the place of most.
  REQUIRE(!left("i % 4000 = 1", "UPDATE t SET t = 'other ' || i WHERE i % 4000 >= 1000"));
}

// The numbers take room in the query, and the texts of a table do not. So a grouping that has just enough memory without
// numbers must not need more with them.
void TightLimits(const std::string& file, const std::string& spill) {
  for (const bool on_disk : {false, true}) {
    RuntimeOptions options{1, 1, uint64_t{1} << 30};
    if (on_disk) options.spill_directory = spill;
    const auto runtime = MakeTestRuntime(options);
    Session session(runtime, 256 << 20);
    if (!on_disk) (void)WriteParquet(session.Sql("SELECT i, 'key ' || i * 31 % 19 AS few, 'n' || i * 7919 % 300 AS many, i * 271 % 1009 AS v FROM range(20000) t(i)"), file);
    session.RegisterQuery("file", ScanParquet(session, file));
    (void)session.Execute("CREATE TABLE numbered AS SELECT * FROM file; CREATE TABLE plain AS SELECT * FROM numbered");
    // This makes large batches of the small ones that the scan has left.
    for (const auto* name : {"numbered", "plain"}) (void)session.Execute(With("DELETE FROM {} WHERE i = 7", name));
    const auto numbered = std::get<TableCatalogEntry>(CatalogAccess::Get(session)->database->Lookup("main", "numbered")->payload).table;
    REQUIRE(Numbered(numbered, 1) == numbered.batches().size() && numbered.batches().front().num_rows() > 15000);
    const std::string query = on_disk ? "SELECT few, count(*) AS n FROM {} GROUP BY few" : "SELECT few, many, sum(v) AS a FROM {} GROUP BY few, many";
    const auto works = [&](const std::string& table, uint64_t limit) {
      try { return session.Sql(With(query, table)).Collect({.memory_limit = limit}).num_rows() > 0; }
      catch (const EngineError& error) { if (error.code() != ErrorCode::ResourceLimit) throw; }
      return false;
    };
    uint64_t limit = 32 << 10;
    while (!works("plain", 2 * limit)) limit *= 2;
    while (!works("plain", limit)) limit += limit / 16;
    if (!works("numbered", limit)) throw std::runtime_error("with " + std::to_string(limit) + " bytes a grouping works only without numbers\n" + query);
  }
}

// Threads read a row group in parts, and each decodes the dictionary. The table keeps one of them for each row group.
void PartsOfARowGroup(const std::string& file) {
  const auto runtime = MakeTestRuntime({8, 2, uint64_t{1} << 30});
  Session session(runtime, 256 << 20);
  const test::ScannedInParts scan(session, {test::Load(file)}, 1000);
  session.RegisterQuery("file", scan.query());
  const auto profile = *session.Sql("SELECT few FROM file").Collect({.profile = true}).profile();
  REQUIRE(scan.Shared(profile));
  (void)session.Execute("CREATE TABLE t AS SELECT * FROM file");
  const auto table = std::get<TableCatalogEntry>(CatalogAccess::Get(session)->database->Lookup("main", "t")->payload).table;
  for (const auto column : {kFew, kMany}) {
    REQUIRE(Numbered(table, column) == table.batches().size());
    std::set<const NestedColumns*> dictionaries;
    for (const auto& batch : table.batches()) dictionaries.insert(TextEntriesOf(Columns(batch)[column])->dictionary.get());
    REQUIRE(dictionaries.size() == 3);
  }
}

// The numbers take memory that a query can do without, and they go with their table.
void Memory(const std::string& file) {
  const auto runtime = MakeTestRuntime({1, 1, uint64_t{1} << 30});
  const auto made = [&](uint64_t limit) {
    Session session(runtime, limit);
    session.RegisterQuery("file", ScanParquet(session, file));
    (void)session.Execute("CREATE TABLE t AS SELECT * FROM file");
    const auto table = std::get<TableCatalogEntry>(CatalogAccess::Get(session)->database->Lookup("main", "t")->payload).table;
    REQUIRE(table.num_rows() == 12000 && !runtime->stats().working_live_bytes);
    return std::pair(Numbered(table, kFew), table.batches().size());
  };
  const auto [all, batches] = made(256 << 20);
  REQUIRE(all == batches);
  // The first ones have them.
  const auto [some, parts] = made(5 << 18);
  REQUIRE(some && some < parts);
  REQUIRE(!runtime->stats().held_bytes && !runtime->stats().imported_logical_bytes);
}
}  // namespace

int main() {
  try {
    const Directory folder;
    const auto file = (folder.path / "rows.parquet").string();
    {
      Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}));
      WriteParquet(session.Sql(kRows), file, {.row_group_rows = 4000, .page_rows = 500});
    }
    RowsPerContext() = 1000;  // Or one thread would run each query over so few rows.
    NumbersForAGrouping(file);
    Memory(file);
    PartsOfARowGroup(file);
    DeletedTextsGo((folder.path / "long.parquet").string());
    TightLimits((folder.path / "tight.parquet").string(), folder.path.string());
    joined_batch_bytes = 10000;
    SameAnswersAfterEachStatement(file, {8, 2, uint64_t{1} << 30}, 256 << 20);
    SameAnswersAfterEachStatement(file, {4, 2, uint64_t{1} << 30, folder.path}, 64 << 20);
    // Steps that take only a part of a batch.
    ReadAheadSettings().step_rows = 100;
    SameAnswersAfterEachStatement(file, {1, 2, uint64_t{1} << 30}, 256 << 20);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
