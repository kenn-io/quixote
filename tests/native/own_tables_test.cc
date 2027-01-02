// SPDX-License-Identifier: MIT
// When a grouping with many groups goes over to partitions, and when its contexts keep their own tables. Two runs of a query have to
// decide alike.
#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "scan.h"
#include "test_platform.h"
#include "utf8.h"
#include <algorithm>
#include <array>
#include <filesystem>
#include <optional>
#include <string>

using namespace quixote;
using namespace quixote::detail;

namespace {
bool MadePartitions(const std::optional<QueryProfile>& profile) {
  return std::ranges::any_of(profile->spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; });
}

// 4,096 rows in slices of 64, one after the other. Three of four slices have the same two keys, mostly a 1, and each row of the
// fourth starts a group.
struct TwoFrequentKeys : ScanPlan {
  static constexpr uint64_t kSlices = 64, kSliceRows = 64, kRows = kSlices * kSliceRows;
  struct Options {
    size_t (*reader)(uint64_t slice);          // Which of two contexts gets a slice.
    uint64_t first_new = 0;                    // No slice before this one starts groups.
    uint64_t skipped = 0;                      // So many rows before the first slice are ruled out at once, by context 1.
    std::optional<uint64_t> claimed = kRows;   // What the scan says before it begins.
  };
  const Options options;
  Schema fields{{{"k", Type::Int64, false, {}}}, {}};
  explicit TwoFrequentKeys(Options options) : options(options) {}
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return options.claimed; }
  struct State : ScanState {
    const TwoFrequentKeys& plan;
    uint64_t slice = 0, to_skip = plan.options.skipped;
    std::array<std::optional<Batch>, 2> outputs;
    explicit State(const TwoFrequentKeys& plan) : plan(plan) {}
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t context, uint64_t, ScanWork&) override {
      if (slice == kSlices) return {ScanStatus::Finished, {}, 0, 0};
      if ((to_skip ? 1 : plan.options.reader(slice)) != context) return {ScanStatus::Yield, {}, 0, 0};
      if (to_skip) return {ScanStatus::Skipped, {}, std::exchange(to_skip, 0), 0};
      const bool starts_groups = slice % 4 == 3 && slice >= plan.options.first_new;
      std::vector<Cell> keys;
      for (uint64_t row = 0; row < kSliceRows; ++row)
        keys.push_back(starts_groups ? int64_t(slice * kSliceRows + row) * 1'000'003 : int64_t(row % 4 != 0));
      outputs[context] = FixtureBatch(plan.fields, {keys});
      return {ScanStatus::Ready, Columns(*outputs[context]), kSliceRows, plan.options.skipped + slice++ * kSliceRows};
    }
    ScanOutput Hydrate(size_t context, uint32_t, std::span<const uint32_t>) override { return {Columns(*outputs[context]), false}; }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

// The rows and their order decide whether there are partitions, and not which context reads them. One that has read much of the
// frequent keys has several rows for each group, and another may have read only new ones.
void AnyContextDecidesAlike() {
  const auto partitions = [](TwoFrequentKeys::Options options, const std::string& where = "") {
    PartitionedGroupingActivationGroups() = 64;
    auto [runtime, order] = ChosenOrder::Make({2, 1, 512 << 20});
    Session session(runtime, 384 << 20);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<TwoFrequentKeys>(options))));
    // With a second aggregate, the keys go into a hash table and not into an array.
    auto stream = session.Sql("SELECT k, count(*) AS n, max(k) AS m FROM t" + where + " GROUP BY k").Stream({.max_contexts = 2, .profile = true});
    order->TakeAll(stream);
    PartitionedGroupingActivationGroups() = 0;
    return MadePartitions(stream.profile());
  };
  constexpr auto kRows = TwoFrequentKeys::kRows;
  const std::array<size_t (*)(uint64_t), 4> readers{
      [](uint64_t) -> size_t { return 0; }, [](uint64_t slice) -> size_t { return slice % 4 == 3; },
      [](uint64_t slice) -> size_t { return slice % 8 < 4; }, [](uint64_t slice) -> size_t { return slice < 48; }};
  for (const auto reader : readers) {
    CHECK(partitions({reader}) && partitions({reader}, " WHERE k <> 1"));
    // The new keys come near the end. That does not depend on how many rows before them a filter has left.
    CHECK(!partitions({reader, 56}) && !partitions({reader, 56}, " WHERE k <> 1"));
    // Rows that the scan has skipped do not bring the end nearer, and the last ones of the others are still the last.
    CHECK(partitions({reader, 0, 9 * kRows, 10 * kRows}) && !partitions({reader, 56, 9 * kRows, 10 * kRows}));
    // Nobody knows how near the end is.
    CHECK(partitions({reader, 0, 1'000'000, {}}));
  }
}

// 1,000 rows with the same text, and then a batch of 200 long ones.
struct LongTextsAtTheEnd : ScanPlan {
  static constexpr uint64_t kShort = 1000, kLong = 200, kBytes = 25'000;
  Schema fields{{{"t", Type::Utf8, false, {}}}, {}};
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return kShort + kLong; }
  struct State : ScanState {
    uint64_t row = 0;
    std::optional<Column> output;
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState& query, size_t context, uint64_t, ScanWork&) override {
      if (context || row == kShort + kLong) return {ScanStatus::Finished, {}, 0, 0};
      const auto first = std::exchange(row, row ? kShort + kLong : kShort), rows = row - first;
      std::string text(first ? kBytes : 1, 'x');
      output = MakeStrings(query.budget(), rows, 4, [&](size_t i) {
        if (first) text.replace(0, 3, std::to_string(100 + i));
        return StringValue(text);
      });
      return {ScanStatus::Ready, {&*output, 1}, rows, first};
    }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { return {{&*output, 1}, false}; }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(); }
};

// With a directory for the disk, a context takes only as many long texts at once as it has room for. The others are not in its
// groups yet, so after the first of them the end is not as near as it looks.
void RowsThatAreLeftOfABatchDoNotCount() {
  const auto path = MakeTestDirectory("quixote-early-partition");
  {
    auto runtime = MakeTestRuntime({2, 1, 512 << 20, path});
    PartitionedGroupingActivationGroups() = 64;
    Session session(runtime, 130 << 20);  // Just enough for more than 64 MiB for each context. One takes 4 MiB of texts at once.
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<LongTextsAtTheEnd>())));
    const auto result = session.Sql("SELECT t, count(*) AS n FROM t GROUP BY t").Collect({.max_contexts = 2, .profile = true});
    PartitionedGroupingActivationGroups() = 0;
    CHECK(result.num_rows() == 1 + LongTextsAtTheEnd::kLong && MadePartitions(result.profile()));
  }
  CHECK(std::filesystem::remove(path));
}

}  // namespace

int main() try {
  RUN(AnyContextDecidesAlike());
  RUN(RowsThatAreLeftOfABatchDoNotCount());
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
