// SPDX-License-Identifier: MIT
// When a join reads its build side in the order of the file. That depends on the size of the row
// groups and, if the build side holds a join itself, on the keys.
#include "array_fixture.h"
#include "check.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

using namespace quixote;

namespace {
constexpr int64_t kRows = 1024, kPage = 16;

// `id` is sorted, and `other` holds the same numbers scattered. The filter of a build side keeps one row
// of each page.
void Write(const Session& session, const std::string& path, uint32_t group_rows) {
  Schema schema;
  std::vector<std::vector<Cell>> columns(5);
  for (const char* name : {"id", "other", "zero", "kept", "part"}) schema.fields.push_back({name, Type::Int64, false, {}});
  for (int64_t i = 0; i < kRows; ++i) {
    int c = 0;
    for (const int64_t value : {i, i * 7 % kRows, int64_t{0}, int64_t{i % kPage == 5}, i % 4}) columns[c++].push_back(value);
  }
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)})), path,
               {.row_group_rows = group_rows, .page_rows = kPage});
}

enum class Build { Scan, Join, RightSemiJoin };

// Joins all rows of the file to those that the filter keeps.
Query Joined(const Session& session, const std::string& path, Build shape, std::vector<std::string> keys = {"id"},
             JoinType type = JoinType::Inner) {
  const Schema numbers{{{"p", Type::Int64, false, {}}}, {}};
  const auto parts = session.FromTable(Table::FromBatches(numbers, {FixtureBatch(numbers, {{0, 1, 2, 3}})}));
  auto build = ScanParquet(session, path).Filter(Col("kept").Equal(Lit(int64_t{1})))
      .Select({Col("id"), Col("other"), Col("zero"), Col("zero").Cast(Type::Float64).Alias("real"), Col("part")});
  if (shape == Build::Join) build = build.Join(parts, {"part"}, {"p"});
  if (shape == Build::RightSemiJoin) build = parts.Join(build, {"p"}, {"part"}, JoinType::RightSemi);
  auto probe = ScanParquet(session, path).Select({Col("id").Alias("a"), Col("zero").Alias("b")});
  std::vector<std::string> left{"a", "b"};
  left.resize(keys.size());
  if (keys.back() == "real") probe = probe.Select({Col("a"), Col("b").Cast(Type::Float64).Alias("b")});
  return probe.Join(build, left, std::move(keys), type);
}

bool InOrder(const Query& join) { return detail::KeepsBuildOrder(*detail::QueryAccess::Data(join).input->join); }

void KeepsTheOrderWhereItPays(const Session& session, const std::string& small, const std::string& large) {
  for (const auto shape : {Build::Scan, Build::Join, Build::RightSemiJoin}) {
    CHECK(InOrder(Joined(session, small, shape)));
    CHECK(InOrder(Joined(session, small, shape, {"id", "zero"})));
    // One context would read a large row group for long, and those with later ones would wait.
    CHECK(!InOrder(Joined(session, large, shape)));
    // The contexts also wait for each other at a join on the build side. That pays only for a sorted
    // first key, and only if all keys are integers, because no others have an index without a hash table.
    const bool scan = shape == Build::Scan;
    CHECK(InOrder(Joined(session, small, shape, {"other"})) == scan);
    CHECK(InOrder(Joined(session, small, shape, {"other", "zero"})) == scan);
    CHECK(InOrder(Joined(session, small, shape, {"id", "real"})) == scan);
  }
}

// However the build side is read, the result has the rows that it should. They come in the order of the
// file. Those of a right semi join are rows of the build side.
void ReturnsTheRowsInOrder(const Session& session, const std::string& path) {
  std::vector<Cell> expected;
  int64_t sum = 0;
  for (int64_t i = 5; i < kRows; i += kPage) {
    expected.push_back(i);
    sum += i;
  }
  for (const auto shape : {Build::Scan, Build::Join, Build::RightSemiJoin}) {
    CHECK(Values(Joined(session, path, shape).Select({Col("a")}).Collect({.max_contexts = 4})) == expected);
    const auto semi = Joined(session, path, shape, {"id"}, JoinType::RightSemi);
    CHECK(Values(semi.Select({Col("id")}).Collect({.max_contexts = 4})) == expected);
    // Nobody sees the order below an aggregate, so here the rule decides how the build side is read.
    const auto sums = semi.Select({CountRows(), Col("id").Sum()}).Collect({.max_contexts = 4});
    CHECK(Values(sums) == (std::vector<Cell>{kRows / kPage}) && Values(sums, 1) == (std::vector<Cell>{sum}));
  }
}

// What a join promises where somebody sees the order: probe rows first, each with its build rows in the order of the file, and
// then build rows without a match. That holds for any number of threads. Every key is there twice, next to each other in `beside`
// and 9 row groups apart in `apart`. The build side holds a join itself. Each read of a page takes two changes of thread, and on a
// crowded machine each of these waits, so there are only as many pages as the order needs: more row groups than threads.
void TheVisibleOrderHoldsWithAnyThreads(const std::filesystem::path& dir) {
  constexpr int64_t kFacts = 900, kKeys = 360;  // The last 90 of the 450 keys have no probe row.
  const auto facts = (dir / "facts.parquet").string(), probes = (dir / "probes.parquet").string(), sizes = (dir / "parts.parquet").string();
  const auto key_of = [](bool beside, int64_t row) { return beside ? row / 2 : row * 7 % (kFacts / 2); };
  for (const size_t threads : {1, 4, 8}) {
    Session session(MakeTestRuntime({threads, 2, 512 << 20}), 256 << 20);
    WriteParquet(session.Sql("SELECT range AS row, range // 2 AS beside, range * 7 % 450 AS apart, range % 50 AS part, range % 10 AS kept FROM range(900)"), facts,
                 {.row_group_rows = 50, .page_rows = 50, .overwrite = true});
    WriteParquet(session.Sql("SELECT range AS p, range % 4 AS size FROM range(50)"), sizes, {.overwrite = true});
    WriteParquet(session.Sql("SELECT range AS u, range % 360 AS key FROM range(900)"), probes, {.row_group_rows = 100, .page_rows = 100, .overwrite = true});
    for (const bool beside : {true, false}) {
      for (const auto type : {JoinType::Inner, JoinType::Full, JoinType::RightSemi, JoinType::RightAnti}) {
        const bool right = type == JoinType::RightSemi || type == JoinType::RightAnti;
        std::vector<std::vector<Cell>> rows;  // u, row, size
        std::vector<int64_t> built;
        for (int64_t row = 0; row < kFacts; ++row) if (row % 10 < 2) built.push_back(row);
        for (int64_t u = 0; u < kFacts && !right; ++u) {
          const auto before = rows.size();
          for (const auto row : built) if (key_of(beside, row) == u % kKeys) rows.push_back({u, row, row % 50 % 4});
          if (rows.size() == before && type == JoinType::Full) rows.push_back({u, {}, {}});
        }
        for (const auto row : built)
          if (type != JoinType::Inner && (key_of(beside, row) < kKeys) == (type == JoinType::RightSemi)) rows.push_back({{}, row, row % 50 % 4});
        const auto check = [&](const Query& query, const std::vector<std::vector<Cell>>& expected) {
          const auto table = query.Collect();
          for (size_t column = right; column < 3; ++column) {
            std::vector<Cell> values;
            for (const auto& row : expected) values.push_back(row[column]);
            CHECK(Values(table, column - right) == values);
          }
        };
        const auto build = ScanParquet(session, facts).Filter(Col("kept").Less(Lit(int64_t{2}))).Join(ScanParquet(session, sizes), {"part"}, {"p"});
        auto query = ScanParquet(session, probes).Join(build, {"key"}, {beside ? "beside" : "apart"}, type);
        query = right ? query.Select({Col("row"), Col("size")}) : query.Select({Col("u"), Col("row"), Col("size")});
        check(query, rows);
        check(query.Limit(30), {rows.begin(), rows.begin() + 30});
        std::ranges::stable_sort(rows, {}, [](const auto& row) { return row[2].value_or(INT64_MAX); });
        check(query.Sort({{"size"}}), rows);
      }
    }
  }
}
}

int main() {
  const auto dir = MakeTestDirectory("quixote-build-order");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  auto runtime = MakeTestRuntime({4, 1, 512 << 20});
  Session session(runtime, 512 << 20);
  const auto small = (dir / "small.parquet").string(), large = (dir / "large.parquet").string();
  Write(session, small, 32);
  Write(session, large, 128);
  const uint64_t limit = detail::OrderedBuildGroupRows().exchange(64);
  KeepsTheOrderWhereItPays(session, small, large);
  for (const auto& path : {small, large}) ReturnsTheRowsInOrder(session, path);
  detail::OrderedBuildGroupRows() = limit;
  TheVisibleOrderHoldsWithAnyThreads(dir);
  // PyArrow puts 1,048,576 rows in a row group unless told otherwise, and DuckDB 122,880.
  CHECK(limit < 1 << 20 && limit > 130'000);
}
