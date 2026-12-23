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
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"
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
  // PyArrow puts 1,048,576 rows in a row group unless told otherwise, and DuckDB 122,880.
  CHECK(limit < 1 << 20 && limit > 130'000);
}
