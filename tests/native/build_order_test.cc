// SPDX-License-Identifier: MIT
// Whether a join reads its build side in the order of the file, which depends on the size of its row groups.
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

using namespace quixote;

namespace {
constexpr int64_t kRows = 1024, kPage = 16;

// A sorted number in each row. The filter of a build side keeps one row of each page.
void Write(const Session& session, const std::string& path, uint32_t group_rows) {
  const Schema schema{{{"id", Type::Int64, false, {}}, {"kept", Type::Int64, false, {}}, {"part", Type::Int64, false, {}}}, {}};
  std::vector<std::vector<Cell>> columns(3);
  for (int64_t i = 0; i < kRows; ++i) {
    columns[0].push_back(i);
    columns[1].push_back(i % kPage == 5);
    columns[2].push_back(i % 4);
  }
  WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)})), path,
               {.row_group_rows = group_rows, .page_rows = kPage});
}

// Joins all rows of the file to those that the filter keeps. The build side can hold a join itself.
Query Joined(const Session& session, const std::string& path, bool nested, JoinType type = JoinType::Inner) {
  auto build = ScanParquet(session, path).Filter(Col("kept").Equal(Lit(int64_t{1}))).Select({Col("id"), Col("part")});
  if (nested) {
    const Schema parts{{{"p", Type::Int64, false, {}}}, {}};
    build = build.Join(session.FromTable(Table::FromBatches(parts, {FixtureBatch(parts, {{0, 1, 2, 3}})})), {"part"}, {"p"});
  }
  return ScanParquet(session, path).Select({Col("id").Alias("key")}).Join(build, {"key"}, {"id"}, type);
}

// The batches in which the build side's scan hands on its rows. In order there is one for each page.
uint64_t BuildBatches(const Session& session, const std::string& path, bool nested) {
  auto result = Joined(session, path, nested).Select({CountRows(), Col("key").Sum()}).Collect({.max_contexts = 4, .profile = true});
  constexpr int64_t kept = kRows / kPage;
  CHECK(Values(result) == (std::vector<Cell>{kept}));
  CHECK(Values(result, 1) == (std::vector<Cell>{5 * kept + kPage * (kept * (kept - 1) / 2)}));
  const auto profile = result.profile();
  const auto& operators = profile->operators;
  const auto filter = std::ranges::find(operators, "Filter", &OperatorProfile::name);
  CHECK(filter != operators.end() && filter->parent_id);
  const auto scan = std::ranges::find(operators, *filter->parent_id, &OperatorProfile::id);
  CHECK(scan != operators.end() && scan->rows_out == uint64_t(kept));
  return scan->batches_out;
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
  for (const bool nested : {false, true}) {
    CHECK(BuildBatches(session, small, nested) == kRows / kPage);
    CHECK(BuildBatches(session, large, nested) < kRows / kPage / 2);
    // The rows of a result keep the order of the file. Those of a right semi join come from the build side.
    std::vector<Cell> expected;
    for (int64_t i = 5; i < kRows; i += kPage) expected.push_back(i);
    for (const auto& path : {small, large})
      for (const auto type : {JoinType::Inner, JoinType::RightSemi})
        CHECK(Values(Joined(session, path, nested, type).Collect({.max_contexts = 4})) == expected);
  }
  detail::OrderedBuildGroupRows() = limit;
  // PyArrow puts 1,048,576 rows in a row group unless told otherwise.
  CHECK(limit < 1 << 20);
}
