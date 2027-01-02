// SPDX-License-Identifier: MIT
// ParquetScanOptions::hive_partitioning: a column for each folder such as year=2024. What SQL and Python make of it is in
// tests/python/test_parquet_folder_columns.py.
#include <cstring>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <utility>
#include "parquet/file.h"
#include "parquet_files.h"
#include "path_text.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using Lines = std::vector<std::string>;

struct Files : Directory {
  Session session{MakeTestRuntime({.cpu_threads = 2})};
  Files() { EnableParquetSql(session); }
  std::string Put(const std::string& name, const std::string& sql) const {
    auto path = dir / name;
    std::filesystem::create_directories(path.parent_path());
    WriteParquet(session.Sql(sql), detail::PathText(path.make_preferred()));
    return detail::PathText(path);
  }
};
Lines Names(const Query& query) {
  Lines names;
  for (const auto& field : query.schema().fields) names.push_back(field.name);
  return names;
}
// A file that only the application can read. Its name can be an address.
struct Named : RandomAccessFile {
  Named(const std::string& path, std::string name) : text(std::move(name)) {
    std::ifstream file(path, std::ios::binary);
    bytes.assign(std::istreambuf_iterator<char>(file), {});
  }
  uint64_t size() const override { return bytes.size(); }
  std::string name() const override { return text; }
  size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
    std::memcpy(to.data(), bytes.data() + offset, to.size());
    return to.size();
  }
  std::string bytes, text;
};

void PathsAndNamesOfFiles() {
  Files files;
  const auto a = files.Put("year=2024/a.parquet", "SELECT 1 AS x"), b = files.Put("year=2025/b.parquet", "SELECT 2 AS x");
  const auto paths = ScanParquet(files.session, {{.path = a}, {.path = b}}, {.hive_partitioning = true});
  CHECK(Names(paths) == (Lines{"x", "year"}));
  CHECK(paths.schema().fields[1].type == Type::Int64 && !paths.schema().fields[1].nullable);
  CHECK(Rows(paths.Sort({{"x"}}).Collect()) == (Lines{"1|2024", "2|2025"}));
  const auto named = ScanParquet(files.session, {{.file = std::make_shared<Named>(a, "s3://place/day=2024-05-31/a.parquet")},
                                                  {.file = std::make_shared<Named>(b, "s3://place/day=2024-06-01/b.parquet")}}, {.hive_partitioning = true});
  CHECK(Names(named) == (Lines{"x", "day"}) && named.schema().fields[1].type == Type::Date32);
  CHECK(Names(ScanParquet(files.session, {{.path = a}}, ParquetScanOptions{})) == Lines{"x"});
}

void AListOfColumnsHasItsOwnValues() {
  Files files;
  const auto a = files.Put("year=2024/a.parquet", "SELECT 1 AS x");
  const auto message = Fails(ErrorCode::Invalid, [&] {
    (void)ScanParquet(files.session, {{.path = a}}, {.columns = {{.name = "x", .type = Type::Int64}}, .hive_partitioning = true});
  });
  CHECK(message.find("ParquetFile::values gives a file its values") != message.npos);
}

void AConditionSkipsTheOtherFiles() {
  Files files;
  for (int year = 2020; year < 2024; ++year) files.Put("year=" + std::to_string(year) + "/a.parquet", "SELECT range AS x FROM range(10)");
  const auto all = "read_parquet('" + detail::PathText((files.dir / "**" / "*.parquet").make_preferred()) + "', hive_partitioning => true)";
  const auto result = files.session.Sql("SELECT sum(x) AS s, min(year) AS y FROM " + all + " WHERE year = 2022").Collect({.profile = true});
  CHECK(Rows(result) == Lines{"45|2022"});
  const auto profile = result.profile();
  uint64_t total = 0, pruned = 0;
  for (const auto& op : profile->operators) total += op.row_groups_total, pruned += op.row_groups_pruned;
  CHECK(total == 4 && pruned == 3);
}

// A session keeps what it has read of files that are not new, for its next statements. That must not mix up the options.
void KeptFooters() {
  const auto before = std::exchange(detail::parquet_scan::footer_clock_ahead, std::chrono::hours(1));
  Files files;
  for (const std::string year : {"1", "2"}) files.Put("year=" + year + "/a.parquet", "SELECT " + year + " AS x");
  const auto pattern = "read_parquet('" + detail::PathText((files.dir / "**" / "*.parquet").make_preferred()) + "'";
  for (int again = 0; again < 3; ++again) {
    CHECK(Rows(files.session.Sql("SELECT * FROM " + pattern + ", hive_partitioning => true) ORDER BY x").Collect()) == (Lines{"1|1", "2|2"}));
    CHECK(Rows(files.session.Sql("SELECT * FROM " + pattern + ") ORDER BY x").Collect()) == (Lines{"1", "2"}));
  }
  detail::parquet_scan::footer_clock_ahead = before;
}
}  // namespace

int main() {
  RUN(KeptFooters());
  RUN(PathsAndNamesOfFiles());
  RUN(AListOfColumnsHasItsOwnValues());
  RUN(AConditionSkipsTheOtherFiles());
}
