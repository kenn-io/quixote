// SPDX-License-Identifier: MIT
// How many contexts read a Parquet file.
#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "query.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <filesystem>
#include <memory>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kGroups = 4, kGroupRows = 20'000;
constexpr uint64_t kLimit = 4 << 20;

// A context without a part to read has no state of a reader either.
void NoReadersWithoutAPart(const std::string& path) {
  auto runtime = MakeTestRuntime({1, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  const auto plan = parquet_scan::MakeScan(parquet_scan::OpenFile(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kGroupRows);
  RuntimeAccess::Start(session, [&](QueryState& query, size_t) {
    const auto taken = [&](size_t contexts) {
      const auto before = query.budget()->state()->Available();
      const auto scan = plan->Open(query.budget(), {.outputs = {0}}, contexts, {});
      return before - query.budget()->state()->Available();
    };
    CHECK(taken(64) == taken(kGroups) && taken(kGroups) > taken(1));
    const auto scan = plan->Open(query.budget(), {.outputs = {0}}, 64, {});
    ScanWork work;
    CHECK(scan->Next(query, kGroups, 100, work).status == ScanStatus::Finished);
    CHECK(scan->NextOrdinal(63) == ScanState::no_more_rows && scan->NextOrdinal(0) == 0);
    return InvokeResult::Finished;
  }, kLimit, {}, 1)->Wait();
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-readers-fit");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  const auto path = (dir / "data.parquet").string();
  {
    std::vector<Cell> values;
    for (int64_t i = 0; i < kGroups * kGroupRows; ++i) values.push_back(i * 7919 % 100'003);
    auto runtime = MakeTestRuntime({1, 1, 64 << 20});
    Session session(runtime, 64 << 20);
    const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
    WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), path,
                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = kGroupRows});
  }
  NoReadersWithoutAPart(path);
}
