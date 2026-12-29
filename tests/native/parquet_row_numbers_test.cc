// SPDX-License-Identifier: MIT
// ParquetScanOptions::file_number_column and row_number_column: where each row is, however a query reads it.
#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet_compare.h"
#include "parquet_files.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
constexpr int64_t kRows = 20000;

// Three files: `id` is the place in the file, `k` and `s` are out of order. They differ in their row groups and pages. The
// last one has more rows, in one row group, which several threads divide. Its columns `file` and `row` are others than
// those of the scan. A filter fetches each page by itself, and each fetch makes threads take turns. So the pages are few.
class Files {
 public:
  Files() {
    Session session(MakeTestRuntime({2, 2, 256 << 20}), 64 << 20);
    const std::string rows = "SELECT range AS id, range * 7919 % 10007 AS k, 'text' || CAST(range * 31 % 997 AS VARCHAR) AS s";
    for (const ParquetWriteOptions& options : {ParquetWriteOptions{.row_group_rows = 3000, .page_rows = 500},
                                               ParquetWriteOptions{.row_group_rows = 17001, .page_rows = 1000},
                                               ParquetWriteOptions{.row_group_rows = 1 << 20, .page_rows = 3100}}) {
      paths.push_back((dir / ("part" + std::to_string(paths.size()) + ".parquet")).string());
      const bool last = paths.size() == 3;
      WriteParquet(session.Sql(rows + (last ? ", 0 AS file, 0 AS row" : "") + " FROM range(" + std::to_string(last ? 7 * kRows : kRows) + ")"),
                   paths.back(), options);
    }
  }
  ~Files() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-row-numbers");
  std::vector<std::string> paths;
};
const Files& TheFiles() {
  static const Files files;
  return files;
}

ParquetScanOptions Columns() {
  return {.columns = {{.name = "id", .type = Type::Int64}, {.name = "k", .type = Type::Int64}, {.name = "s", .type = Type::Utf8}},
          .file_number_column = "file", .row_number_column = "row"};
}
std::vector<ParquetFile> Listed(const std::vector<std::string>& paths) {
  std::vector<ParquetFile> files;
  for (const auto& path : paths) files.push_back({.path = path});
  return files;
}

// Each query gives the same with the number of the row as with the column that holds it.
const char* const kQueries[] = {
    "SELECT count(*), count(@), sum(@), min(@), max(@) FROM t",
    "SELECT file, @ FROM t ORDER BY file, @",
    "SELECT file, @, k, s FROM t WHERE k < 50 ORDER BY file, id",
    "SELECT file, @, s FROM t WHERE s = 'text31' AND k % 3 = 0 ORDER BY file, id",
    "SELECT file, @ FROM t WHERE s LIKE '%99%' OR k = 5 ORDER BY file, id",
    "SELECT file, k FROM t WHERE @ = 12345 ORDER BY file",
    "SELECT file, @, k FROM t WHERE @ BETWEEN 2990 AND 3010 AND k > 100 ORDER BY file, id",
    "SELECT sum(k), count(*) FROM t WHERE @ >= 19990 OR @ < 3",
    "SELECT file, @, s FROM t ORDER BY k, file, id LIMIT 20",
    "SELECT k, file, @ FROM t ORDER BY @ DESC, file LIMIT 7",
    "SELECT @ % 100 AS g, count(*), min(@), sum(k) FROM t GROUP BY g ORDER BY g",
    "SELECT a.file, a.@, b.@ FROM t a JOIN t b ON a.@ = b.id AND a.file = b.file WHERE b.k < 20 ORDER BY 1, 2",
    "SELECT count(*) FROM t WHERE @ IN (SELECT k FROM t WHERE id < 50)",
    "SELECT file, max(@) FILTER (WHERE k < 9000) FROM t GROUP BY file ORDER BY file",
    "SELECT file, @ FROM (SELECT * FROM t LIMIT 3) ORDER BY file, @",
    "SELECT file, @, k FROM t WHERE @ IN (0, 32767, 32768, 32769, 65535, 65536, 98304, 131071, 131072, 139999) ORDER BY file, @",
    "SELECT file, @, s FROM t WHERE file = 2 AND id % 32768 < 2 ORDER BY @",
};
std::string With(std::string sql, const std::string& column) {
  for (auto at = sql.find('@'); at != std::string::npos; at = sql.find('@', at)) sql.replace(at, 1, column);
  return sql;
}

void NumbersAreThoseOfTheRows() {
  const auto& files = TheFiles();
  std::map<std::string, std::vector<std::string>> expected[2];  // As one thread gives them with the column.
  for (const size_t threads : {1, 4}) {
    Session session(MakeTestRuntime({threads, 2, 512 << 20}), 128 << 20);
    for (const bool hides : {false, true}) {
      auto scanned = Listed(files.paths);
      // The numbers count hidden rows too.
      if (hides) {
        for (auto& file : scanned) file.hidden = {{0, 3}, {2500, 3004}, {12344, 12345}, {15000, 18000}};
        scanned[2].hidden.push_back({32000, 33000});
      }
      session.RegisterQuery("t", ScanParquet(session, scanned, Columns()));
      session.RegisterQuery("parts", InParts(session, scanned, Columns()));
      for (const std::string sql : kQueries) {
        auto& ids = expected[hides][sql];
        if (threads == 1) ids = Rows(session.Sql(With(sql, "id")).Collect());
        const auto numbers = Rows(session.Sql(With(sql, "row")).Collect());
        auto divided = With(sql, "row");
        for (const std::string before : {"FROM ", "JOIN "})
          for (auto at = divided.find(before + "t"); at != std::string::npos; at = divided.find(before + "t", at + 1)) divided.replace(at + 5, 1, "parts");
        if (numbers.empty() || numbers != ids || Rows(session.Sql(divided).Collect()) != ids)
          throw std::runtime_error(sql + (hides ? ", hidden rows, " : ", ") + std::to_string(threads) + " threads");
      }
      const auto count = [&](const char* sql) { return Rows(session.Sql(sql).Collect()); };
      CHECK(count("SELECT file, count(*) FROM t GROUP BY file ORDER BY file") ==
            (hides ? std::vector<std::string>{"0|16492", "1|16492", "2|135492"} : std::vector<std::string>{"0|20000", "1|20000", "2|140000"}));
      CHECK(count("SELECT DISTINCT file FROM t WHERE file = 1") == std::vector<std::string>{"1"});
      for (const char* name : {"file", "row"})
        CHECK(session.Sql(std::string("SELECT ") + name + " FROM t").schema().fields[0] == (Field{name, Type::Int64, false, {}}));
    }
  }
}

// A file without rows keeps its place in the list.
void FilesWithoutRows() {
  const auto& files = TheFiles();
  Session session(MakeTestRuntime());
  const auto empty = (files.dir / "empty.parquet").string(), two = (files.dir / "two.parquet").string();
  WriteParquet(session.Sql("SELECT 1 AS id WHERE false"), empty);
  WriteParquet(session.Sql("SELECT range + 5 AS id FROM range(2)"), two);
  const auto scan = [&](const std::vector<std::string>& paths) {
    return Rows(ScanParquet(session, Listed(paths), {.columns = {{.name = "id", .type = Type::Int64}}, .file_number_column = "file", .row_number_column = "row"}).Collect());
  };
  CHECK(scan({empty, two, empty, two}) == (std::vector<std::string>{"5|1|0", "6|1|1", "5|3|0", "6|3|1"}) && scan({empty}).empty());
}

// Several threads read one row group, and each begins inside of it.
void PartsOfARowGroup() {
  const auto& files = TheFiles();
  Session session(MakeTestRuntime({4, 2, 512 << 20}), 128 << 20);
  session.RegisterQuery("t", ScanParquet(session, Listed({files.paths[2]}), Columns()));
  const auto result = session.Sql("SELECT count(*), sum(k) FROM t WHERE row = id").Collect({.max_contexts = 4, .profile = true});
  CHECK(Rows(result).front().starts_with("140000|"));
  const auto profile = result.profile();
  CHECK(profile && std::ranges::count(profile->spans, "ParquetScan.RowRange", &TraceSpan::name) >= 3);
}

// A condition on the numbers reads only the row groups that have them.
void OtherRowGroupsAreSkipped() {
  const auto& files = TheFiles();
  uint64_t reads = 0;
  const auto file = std::make_shared<Remote>(Load(files.paths[0]), [&](const CancelToken&) { ++reads; });
  Session session(MakeTestRuntime({1, 1, 256 << 20}), 64 << 20);
  session.RegisterQuery("t", ScanParquet(session, {{.file = file}}, Columns()));
  const auto count = [&](const std::string& sql) {
    reads = 0;
    CHECK(session.Sql(sql).Collect().num_rows() == 1);
    return reads;
  };
  const auto one = count("SELECT sum(k) FROM t WHERE row = 9001"), all = count("SELECT sum(k) FROM t");
  CHECK(one > 0 && one * 4 < all);
  // The numbers alone need nothing from the file.
  CHECK(count("SELECT sum(row) + sum(file) FROM t WHERE row % 7 = 0") == 0);
}

void ColumnsWithFieldIds() {
  const auto& files = TheFiles();
  Session session(MakeTestRuntime());
  const auto path = (files.dir / "ids.parquet").string();
  WriteParquet(session.Sql("SELECT range AS id, range + 1 AS row FROM range(10)"), path, {.field_ids = {{1}, {2}}});
  // A column of the file by the same name does not matter.
  const auto scan = [&](ParquetColumn column) {
    return Rows(ScanParquet(session, {{.path = path}}, {.columns = {std::move(column)}, .row_number_column = "row"}).Limit(2).Collect());
  };
  CHECK(scan({.name = "a", .type = Type::Int64, .field_ids = {2}}) == (std::vector<std::string>{"1|0", "2|1"}));
  CHECK(scan({.name = "id", .type = Type::Int64}) == (std::vector<std::string>{"0|0", "1|1"}));
}

void Mistakes() {
  const auto& files = TheFiles();
  Session session(MakeTestRuntime());
  const auto fails = [&](ParquetScanOptions options, const std::string& text, std::map<std::string, Value> values = {}) {
    const auto error = Fails(ErrorCode::Invalid, [&] { (void)ScanParquet(session, {{.path = files.paths[0], .values = values}}, options); });
    if (error.find(text) == std::string::npos) throw std::runtime_error(error);
  };
  const std::vector<ParquetColumn> id{{.name = "id", .type = Type::Int64}};
  fails({.columns = id, .row_number_column = "id"}, "'id' is there twice");
  fails({.columns = id, .file_number_column = "n", .row_number_column = "n"}, "'n' is there twice");
  fails({.row_number_column = "n"}, "need the list of columns");
  fails({.columns = id, .file_number_column = "n"}, "a value for 'n', which is no column", {{"n", Value::Int64(1)}});
  fails({.columns = id, .row_number_column = "n"}, "a value for 'n', which is no column", {{"n", Value::Int64(1)}});
  // No files, no rows, but the columns.
  CHECK(ScanParquet(session, {}, {.columns = id, .file_number_column = "f", .row_number_column = "r"}).schema().fields.size() == 3);
}

// UPDATE in a catalog of the host names each row by its file and its place there. Identical rows at the same place of two
// files, a row group before them that no condition reaches, and several threads.
void AnUpdateNamesEachRowOnce() {
  const auto& files = TheFiles();
  class Lake : public Catalog {
   public:
    std::vector<ParquetFile> files;
    std::multiset<std::string> changed;

   private:
    struct Writer : TableWriter {
      explicit Writer(Lake& lake) : lake(lake) {}
      void Update(const Batch& batch) override {
        for (auto& row : Rows(Table::FromBatches(batch.schema(), {batch}))) lake.changed.insert(std::move(row));
      }
      void Finish() override {}
      void Abandon() noexcept override {}
      Lake& lake;
    };
    struct Transaction : CatalogTransaction {
      explicit Transaction(Lake& lake) : lake(lake) {}
      std::optional<Query> ResolveTable(const BindContext&, const TableName&) override { return {}; }
      std::optional<WriteTarget> ResolveWriteTarget(const BindContext& context, const TableName&, WriteKind) override {
        return WriteTarget{.schema = {{{"id", Type::Int64}, {"k", Type::Int64}, {"s", Type::Utf8}}, {}},
                           .open = [this](const WriteRequest&) { return std::make_shared<Writer>(lake); },
                           .rows = ScanParquet(context.session(), lake.files, Columns())};
      }
      void Commit(const CancelToken&) override {}
      Lake& lake;
    };
    std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override { return std::make_shared<Transaction>(*this); }
  };
  Session session(MakeTestRuntime({4, 2, 256 << 20}), 64 << 20);
  const auto lake = std::make_shared<Lake>();
  lake->files = Listed({files.paths[0], files.paths[0]});
  session.RegisterCatalog("lake", lake);
  CHECK(session.Execute("UPDATE lake.s.t SET k = id + 1 WHERE id = 9001").rows_affected == 2);
  CHECK(lake->changed == (std::multiset<std::string>{"0|9001|9002", "1|9001|9002"}));
  lake->changed.clear();
  CHECK(session.Execute("UPDATE lake.s.t SET k = 0 WHERE id >= 3000").rows_affected == 2 * (kRows - 3000));
  CHECK(std::set(lake->changed.begin(), lake->changed.end()).size() == 2 * (kRows - 3000));
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"numbers", NumbersAreThoseOfTheRows},
      {"files without rows", FilesWithoutRows},
      {"parts of a row group", PartsOfARowGroup},
      {"other row groups", OtherRowGroupsAreSkipped},
      {"field IDs", ColumnsWithFieldIds},
      {"mistakes", Mistakes},
      {"an update", AnUpdateNamesEachRowOnce},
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
