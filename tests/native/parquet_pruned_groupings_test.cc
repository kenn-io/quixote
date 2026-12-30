// SPDX-License-Identifier: MIT
// Statistics can rule out most of a file before the first row is read. A grouping must not conclude that few of the other rows
// pass, or its threads keep tables of their own although nearly all rows are still to come.
#include "check.h"
#include "chosen_order.h"
#include "host_defaults.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <filesystem>
#include <string>

using namespace quixote;

namespace {
constexpr uint32_t kSmall = 256, kAll = 1 << 20;

// The last 4,096 of 69,632 rows pass, and each is a group.
bool MakesPartitions(const std::filesystem::path& dir, uint32_t row_group_rows) {
  const auto path = (dir / (std::to_string(row_group_rows) + ".parquet")).string();
  Session writer(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20);
  WriteParquet(writer.Sql("SELECT range * 1237 % 69632 * 1000003 AS k, range >= 65536 AS last FROM range(69632)"), path,
               {.row_group_rows = row_group_rows, .page_rows = kSmall});
  auto [runtime, order] = ChosenOrder::Make({2, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  session.RegisterQuery("t", ScanParquet(session, path));
  auto stream = session.Sql("SELECT k, count(*) AS n FROM t WHERE last GROUP BY k").Stream({.max_contexts = 2, .profile = true});
  CHECK(order->TakeAll(stream) == 4096);
  const auto profile = *stream.profile();
  return std::ranges::any_of(profile.spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; });
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-pruned-groupings");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  detail::PartitionedGroupingActivationGroups() = 100;
  // The statistics of row groups, and those of the pages of a single one.
  CHECK(MakesPartitions(dir, kSmall));
  CHECK(MakesPartitions(dir, kAll));
}
