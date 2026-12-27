// SPDX-License-Identifier: MIT
// Scans of ParquetFile: paths, files in memory and files that the application reads, alone and together, give the
// same rows.
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet_files.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
// A directory that is removed at the end.
struct Directory {
  ~Directory() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-files");
};

// Three files of 7,000 rows with small row groups and pages.
class Files : public Directory {
 public:
  Files() {
    Session session(MakeTestRuntime({2, 2, 256 << 20}), 64 << 20);
    for (int f = 0; f < 3; ++f) {
      const auto first = std::to_string(f * 7000), last = std::to_string((f + 1) * 7000);
      paths.push_back((dir / ("part" + std::to_string(f) + ".parquet")).string());
      WriteParquet(session.Sql(
          "WITH r AS (SELECT range AS id FROM range(" + first + ", " + last + ")),"
          " lists AS (SELECT id, list(v ORDER BY v) AS l FROM (SELECT id, id AS v FROM r UNION ALL SELECT id, id + 1 FROM r) GROUP BY id)"
          " SELECT r.id, CASE WHEN r.id % 11 = 0 THEN NULL ELSE r.id * 7919 % 1000 END AS k,"
          " 'tag' || CAST(r.id % 13 AS VARCHAR) AS s, 'text' || CAST(r.id * 31 AS VARCHAR) AS w,"
          " CAST(r.id % 997 AS DECIMAL(12, 2)) AS p, CAST(r.id AS DOUBLE) / 3 AS d, l"
          " FROM r JOIN lists ON r.id = lists.id ORDER BY r.id"),
          paths.back(), {.row_group_rows = 3000, .page_rows = 500});
      bytes.push_back(Load(paths.back()));
    }
  }
  std::vector<std::string> paths;
  std::vector<std::shared_ptr<const Bytes>> bytes;
};

const char* const kQueries[] = {
    "SELECT count(*) AS n FROM t",
    "SELECT count(k), sum(k), min(id), max(id), CAST(sum(p) AS DOUBLE), max(w) FROM t",
    "SELECT id, k, s, w, CAST(p AS DOUBLE), d, len(l) FROM t ORDER BY id",
    "SELECT id, l[2] FROM t WHERE k < 20 AND s <> 'tag3' ORDER BY id",
    "SELECT id, w FROM t WHERE s = 'tag5' AND w LIKE '%1%' ORDER BY id",
    "SELECT CAST(sum(p * p) AS DOUBLE) FROM t WHERE id BETWEEN 2500 AND 15000 AND k < 900",
    "SELECT id, k, s, w, d FROM t ORDER BY k NULLS LAST, id LIMIT 7",
    "SELECT s, count(*), sum(id) FROM t GROUP BY s ORDER BY s",
    "SELECT count(*), sum(a.id) FROM t a JOIN t b ON a.id = b.id WHERE b.k < 100",
};

void EveryKindOfFileGivesTheSameRows() {
  const Files files;
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({threads, 2, 512 << 20}), 128 << 20);
    for (const size_t count : {1, 3}) {
      std::vector<ParquetFile> local, memory, remote, mixed;
      for (size_t f = 0; f < count; ++f) {
        local.push_back({.path = files.paths[f]});
        memory.push_back(InMemory(files.bytes[f]));
        remote.push_back({.file = std::make_shared<Remote>(files.bytes[f])});
        mixed.push_back(f == 0 ? local.back() : f == 1 ? memory.back() : remote.back());
      }
      session.RegisterQuery("t", ScanParquet(session, std::vector(files.paths.begin(), files.paths.begin() + count)));
      std::vector<std::vector<std::string>> expected;
      for (const auto* sql : kQueries) expected.push_back(Rows(session.Sql(sql).Collect()));
      CHECK(expected.front().front() == std::to_string(count * 7000));
      for (const auto& given : {local, memory, remote, mixed}) {
        session.RegisterQuery("t", ScanParquet(session, given));
        for (size_t q = 0; q < std::size(kQueries); ++q) CHECK(Rows(session.Sql(kQueries[q]).Collect()) == expected[q]);
      }
    }
  }
}

void ColumnsAreSelectedByName() {
  const Files files;
  Session session(MakeTestRuntime());
  const auto scan = ScanParquet(session, {InMemory(files.bytes[1]), {.path = files.paths[0]}}, std::vector<std::string>{"s", "id"});
  CHECK(scan.schema().fields.size() == 2 && scan.schema().fields[1].name == "id");
  CHECK(Rows(scan.Limit(1).Collect()) == std::vector<std::string>{"tag6|7000"});  // The files come in the order of the list.
  const auto none = ScanParquet(session, {InMemory(files.bytes[1])}, std::vector<std::string>{});
  CHECK(none.Collect().num_rows() == 7000);
}

// Nothing else keeps the bytes, and one plan can run several times at once.
void AQueryKeepsTheBytes() {
  const Files files;
  auto bytes = std::make_shared<const Bytes>(*files.bytes[0]);
  const std::weak_ptr<const Bytes> observer = bytes;
  {
    const auto runtime = MakeTestRuntime({4, 1, 256 << 20});
    Session session(runtime, 32 << 20);
    const auto size = bytes->size();
    std::optional<Query> scan = ScanParquet(session, {InMemory(bytes)}, std::vector<std::string>{"id"});
    bytes.reset();
    std::vector<std::thread> readers;
    std::vector<uint64_t> rows(4);
    for (auto& n : rows) readers.emplace_back([&] { n = scan->Collect().num_rows(); });
    for (auto& reader : readers) reader.join();
    CHECK(rows == std::vector<uint64_t>(4, 7000));
    CHECK(!observer.expired());
    CHECK(runtime->stats().imported_logical_bytes == size);
    const auto first = scan->Limit(3).Collect();
    scan.reset();
    CHECK(observer.expired());
    CHECK(runtime->stats().imported_logical_bytes == 0);
    CHECK(Rows(first) == std::vector<std::string>({"0", "1", "2"}));  // A result has its own copy.
  }
}

void MistakesAreErrors() {
  const Files files;
  Session session(MakeTestRuntime());
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, std::vector<ParquetFile>{}); });
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, std::vector<ParquetFile>(1)); });
  auto both = InMemory(files.bytes[0]);
  both.path = files.paths[0];
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, std::vector{both}); });
  // The system would read the path up to the zero byte only.
  Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {{.path = files.paths[0] + '\0' + "x"}}); });
  const auto cut = std::make_shared<const Bytes>(files.bytes[0]->begin(), files.bytes[0]->end() - 100);
  const auto empty = std::make_shared<const Bytes>();
  Fails(ErrorCode::Invalid, [&] { (void)MemoryFile(*cut, nullptr); });
  // An error that names its column and file, here for text that is not UTF-8, uses the given name.
  const auto plain = files.dir / "plain.parquet";
  WriteParquet(session.Sql("SELECT 'windmill' AS s FROM range(100)"), plain.string(),
               {.compression = ParquetCompression::Uncompressed});
  auto damaged = std::make_shared<Bytes>(*Load(plain));
  const std::string_view text(reinterpret_cast<const char*>(damaged->data()), damaged->size());
  const auto at = text.find("windmill");
  CHECK(at != std::string_view::npos);
  (*damaged)[at + 3] = std::byte{0xff};
  for (const bool alone : {false, true}) {
    const auto scan = [&](const std::shared_ptr<const Bytes>& bytes) {
      std::vector<ParquetFile> given{InMemory(bytes, "upload 7")};
      if (!alone) given.insert(given.begin(), {.path = files.paths[1]});
      return ScanParquet(session, given, std::vector<std::string>{"s"});
    };
    for (const auto& bad : {cut, empty}) Fails(ErrorCode::Invalid, [&] { (void)scan(bad); });
    session.RegisterQuery("damaged", scan(damaged));
    const auto message = Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT s FROM damaged").Collect(); });
    CHECK(message.find("upload 7") != std::string::npos);
  }
}

// Only the older functions look for patterns.
void APathIsTakenAsItIs() {
  const Files files;
  Session session(MakeTestRuntime());
  const auto odd = files.dir / "part[1].parquet";
  std::filesystem::copy_file(files.paths[2], odd);
  const auto first = [&](const Query& scan) { return Rows(scan.Limit(1).Collect()).front(); };
  const std::vector<std::string> id{"id"};
  CHECK(first(ScanParquet(session, {{.path = odd.string()}}, id)) == "14000");
  // The error names the file, alone and as one of several.
  for (const auto& path : {(files.dir / "*.parquet").string(), files.dir.string()}) {
    CHECK(Fails(ErrorCode::IO, [&] { (void)ScanParquet(session, {{.path = path}}); }).ends_with(": '" + path + "'"));
    CHECK(Fails(ErrorCode::IO, [&] { (void)ScanParquet(session, {{.path = files.paths[0]}, {.path = path}}); })
              .ends_with(": '" + path + "'"));
  }
  const auto output = (files.dir / "missing" / "x.parquet").string();
  CHECK(Fails(ErrorCode::IO, [&] { WriteParquet(session.Sql("SELECT 1 AS a"), output); }).ends_with(": '" + output + "'"));
}
// CREATE TABLE AS in a catalog of the host reads the files that it had when the host heard of the columns, also if a pattern
// finds others by the time the rows are read.
void ANewTableReadsTheFilesOfItsColumns() {
  const Directory files;
  Session session(MakeTestRuntime());
  EnableParquetSql(session);
  const auto file = [&](const char* name) { return (files.dir / name).string(); };
  WriteParquet(session.Sql("SELECT 1 AS a, 2 AS b"), file("new_1.parquet"));
  class Lake : public Catalog {
   public:
    std::function<void()> on_create;
    std::vector<std::string> columns, rows;

   private:
    struct Writer : TableWriter {
      explicit Writer(Lake& lake) : lake(lake) {}
      void Insert(const Batch& batch) override { lake.rows = Rows(Table::FromBatches(batch.schema(), {batch})); }
      void Finish() override {}
      void Abandon() noexcept override {}
      Lake& lake;
    };
    struct Transaction : CatalogTransaction {
      explicit Transaction(Lake& lake) : lake(lake) {}
      std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return {}; }
      bool CreateTable(const BindContext&, const TableName&, const CreateTableRequest& request) override {
        schema = request.schema;
        for (const auto& field : schema.fields) lake.columns.push_back(field.name);
        lake.on_create();
        return true;
      }
      std::optional<WriteTarget> ResolveWriteTarget(const BindContext&, const TableName&, WriteKind) override {
        return WriteTarget{.schema = schema, .open = [this](const WriteRequest&) { return std::make_shared<Writer>(lake); }};
      }
      void Commit(const CancelToken&) override {}
      Lake& lake;
      Schema schema;
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(*this); }
  };
  const auto lake = std::make_shared<Lake>();
  lake->on_create = [&] {
    WriteParquet(session.Sql("SELECT 44 AS b, 55 AS a"), file("new_2.parquet"));
    std::filesystem::rename(file("new_1.parquet"), file("old.parquet"));
  };
  session.RegisterCatalog("lake", lake);
  try {
    session.Execute("CREATE TABLE lake.s.t AS SELECT * FROM read_parquet('" + file("new_*.parquet") + "')");
    CHECK(lake->rows == std::vector<std::string>{"1|2"});
  } catch (const EngineError&) {
    CHECK(lake->rows.empty());  // The file is gone.
  }
  CHECK(lake->columns == (std::vector<std::string>{"a", "b"}));
}

// A statement can be planned several times, as an INSERT that has to count the columns of its query first. It looks at the
// files that a pattern finds only once. swap() changes them in between.
void AStatementReadsTheSameFiles() {
  const Directory files;
  const auto file = [&](const char* name) { return (files.dir / name).string(); };
  const std::string insert = "INSERT INTO t SELECT p.* FROM read_parquet('" + file("new_*.parquet") + "') AS p, swap()";
  const auto after = [&](const std::string& other, bool rename) {
    Session session(MakeTestRuntime());
    EnableParquetSql(session);
    std::filesystem::remove(file("new_2.parquet"));
    WriteParquet(session.Sql("SELECT 1 AS a, 2 AS b"), file("new_1.parquet"), {.overwrite = true});
    session.RegisterTableFunction("swap", {.parameters = {}, .bind = [&](const BindContext& context, const TableFunctionCall&) {
      WriteParquet(session.Sql(other), file("new_2.parquet"));
      if (rename) std::filesystem::rename(file("new_1.parquet"), file("old.parquet"));
      return context.session().Sql("SELECT 0 AS z");
    }});
    session.Execute("CREATE TABLE t (a BIGINT, b BIGINT)");
    try {
      session.Execute(insert);
    } catch (const EngineError& error) {
      CHECK(rename && error.code() == ErrorCode::IO);  // The file is gone.
    }
    return Rows(session.Sql("SELECT * FROM t").Collect());
  };
  const std::vector<std::string> first{"1|2"};
  CHECK(after("SELECT 3 AS a, 4 AS b", false) == first);
  for (const std::string other : {"SELECT 44 AS b, 55 AS a", "SELECT 66 AS c, 55 AS a, 44 AS b"}) {
    const auto rows = after(other, true);
    CHECK(rows.empty() || rows == first);
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"same rows", EveryKindOfFileGivesTheSameRows},
      {"columns", ColumnsAreSelectedByName},
      {"lifetime", AQueryKeepsTheBytes},
      {"mistakes", MistakesAreErrors},
      {"literal paths", APathIsTakenAsItIs},
      {"a new table", ANewTableReadsTheFilesOfItsColumns},
      {"the same files", AStatementReadsTheSameFiles},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
