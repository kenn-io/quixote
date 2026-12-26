// SPDX-License-Identifier: MIT
// When a grouping makes its partitions before a context holds as many groups as its limit.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "runtime_factory.h"
#include "scan.h"
#include <algorithm>
#include <array>
#include <iostream>

using namespace quixote;
using namespace quixote::detail;
namespace {
constexpr size_t kLimit = RadixGroupState::kActivateGroups;
constexpr uint64_t kMany = 1'000'000'000;

// Whether contexts that read `rows` rows in all find more groups than the limit. `key` gives the key of a row. The
// contexts take slices of the input in turn. One of so many rows passes a filter.
template<class Key>
bool FindsMany(uint64_t rows, Key key, uint64_t input_rows = kMany, size_t contexts = 4, uint64_t sparse = 1) {
  constexpr uint64_t slice = 32'768;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  std::pmr::monotonic_buffer_resource memory;
  GroupCensus census(&memory);
  std::vector<GroupContext> groups(contexts);
  for (auto& context : groups) context.Init(&memory, plan);
  for (uint64_t first = 0; first < rows; first += slice) {
    auto& context = groups[first / slice % contexts];
    const uint64_t end = std::min(rows, first + slice);
    for (uint64_t row = first; row < end; ++row) {
      const int64_t k = key(row);
      const uint8_t valid = 1;
      context.state->FindOrInsert({&k, 1}, {&valid, 1}, HashGroupKey(0, k, true));
    }
    context.read_rows += (end - first) * sparse;
    census.Add(context, end - first);
  }
  return census.ManyGroups(kLimit, input_rows, contexts);
}

int64_t Scattered(uint64_t row, uint64_t groups) {
  auto x = row * 0x9e3779b97f4a7c15;
  x = (x ^ x >> 30) * 0xbf58476d1ce4e5b9;
  x = (x ^ x >> 27) * 0x94d049bb133111eb;
  return int64_t((x ^ x >> 31) % groups);
}

void AllContextsTogetherCountTheGroups() {
  const auto scattered = [](uint64_t groups) { return [=](uint64_t row) { return Scattered(row, groups); }; };
  const auto in_turn = [](uint64_t groups) { return [=](uint64_t row) { return int64_t(row % groups); }; };
  constexpr uint64_t enough = 4 * kLimit;
  // The limit is 131,072. Of 150,000 groups, so many rows meet 145,000.
  CHECK(FindsMany(enough, scattered(150'000)) && FindsMany(enough, scattered(100'000'000)));
  CHECK(!FindsMany(enough, scattered(125'000)) && !FindsMany(enough, scattered(1'000)));
  // Each context finds no key twice in its slice of 32,768 rows, but the others find the same ones.
  CHECK(!FindsMany(enough, in_turn(40'000)) && !FindsMany(enough, in_turn(125'000)));
  CHECK(FindsMany(enough, in_turn(200'000)));
  // That holds at any time, also before the keys come again.
  for (uint64_t rows = 32'768; rows < enough; rows += 32'768) CHECK(!FindsMany(rows, in_turn(125'000)));
  // Groups that repeat do not look like more after more rows.
  CHECK(!FindsMany(4 * enough, scattered(100'000)));
}

void SmallInputsDoNotRepayPartitions() {
  const auto unique = [](uint64_t row) { return int64_t(row); };
  constexpr uint64_t rows = 2 * kLimit, enough = 4 * GroupCensus::kFewestContextRows;
  CHECK(FindsMany(rows, unique, enough) && !FindsMany(rows, unique, enough - 1));
  // An eighth passes the filter, and so it will of the rest.
  CHECK(FindsMany(rows, unique, 8 * enough, 4, 8) && !FindsMany(rows, unique, 8 * enough - 8, 4, 8));
}

bool MadePartitions(const Table& result) {
  const auto profile = result.profile();
  return std::ranges::any_of(profile->spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; });
}

// Groups 400,000 rows on two contexts, checks every group, and returns whether the grouping
// made partitions. A source does not say how many rows it has.
bool Partitions(int64_t groups, bool in_turn = false, bool source = false) {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  constexpr int64_t rows = 400'000, batch_rows = 8192, step = 1'000'003;
  std::vector<Batch> batches;
  std::vector<int64_t> expected(groups);
  for (int64_t first = 0; first < rows; first += batch_rows) {
    std::vector<Cell> k;
    for (int64_t row = first; row < std::min(rows, first + batch_rows); ++row) {
      const auto key = in_turn ? row % groups : Scattered(row, groups);
      k.push_back(key * step);
      ++expected[key];
    }
    batches.push_back(FixtureBatch(schema, {k}));
  }
  auto runtime = MakeTestRuntime({2, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto query = source ? session.FromSource(std::make_shared<BatchesSource>(table)) : session.FromTable(table);
  const auto result = query.GroupBy({Col("k")}, {CountRows().Alias("n")}).Collect({.max_contexts = 2, .profile = true});
  const auto keys = Values(result, 0), counts = Values(result, 1);
  CHECK(keys.size() == size_t(std::ranges::count_if(expected, [](int64_t n) { return n > 0; })));
  for (size_t i = 0; i < keys.size(); ++i) {
    auto& n = expected[*keys[i] / step];
    CHECK(n > 0 && *counts[i] == n);
    n = 0;  // A group comes once.
  }
  return MadePartitions(result);
}

void QueriesPartitionWhenItPays() {
  CHECK(Partitions(400'000));
  // The limit of two contexts is 131,072 groups.
  CHECK(!Partitions(40'000) && !Partitions(125'000, true));
}

// Like a file with a filter: each context gets slices of which an eighth passes, without the rows between, and after each
// it skips as many rows. A context finds 125,000 groups that the other does not, which is below the limit of 131,072.
struct PackedScan : ScanPlan {
  static constexpr uint32_t kPassing = 1024, kSparse = 8, kSlices = 320, kGroups = 125'000;
  uint64_t claimed_rows;
  Schema fields{{{"k", Type::Int64, false, {}}}, {}};
  explicit PackedScan(uint64_t claimed_rows) : claimed_rows(claimed_rows) {}
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return claimed_rows; }
  struct State : ScanState {
    struct Reader {
      std::optional<Batch> output;
      uint64_t step = 0;
    };
    const PackedScan& plan;
    std::vector<uint32_t> passing;
    std::array<Reader, 2> readers;
    explicit State(const PackedScan& plan) : plan(plan) {
      for (uint32_t i = 0; i < kPassing; ++i) passing.push_back(i * kSparse);
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t context, uint64_t max_rows, ScanWork&) override {
      constexpr uint64_t rows = kPassing * kSparse;
      auto& step = readers.at(context).step;
      if (step == kSlices) return {ScanStatus::Finished, {}, 0, 0};
      if (rows > max_rows) return {ScanStatus::Yield, {}, 0, 0};
      const auto ordinal = (step * 2 + context) * rows;
      if (step++ % 2) return {ScanStatus::Skipped, {}, rows, ordinal};
      return {ScanStatus::Ready, {}, rows, ordinal, passing};
    }
    ScanOutput Hydrate(size_t context, uint32_t, std::span<const uint32_t> selection) override {
      auto& reader = readers.at(context);
      std::vector<Cell> keys;
      for (const auto row : selection) {
        const auto place = reader.step / 2 * kPassing + row / kSparse;
        keys.push_back(int64_t(context * kGroups + place % kGroups) * 1'000'003);
      }
      reader.output = FixtureBatch(plan.fields, {keys});
      return {Columns(*reader.output), true};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

void RowsThatAScanDropsDoNotCount() {
  auto runtime = MakeTestRuntime({2, 1, 512 << 20});
  const auto partitions = [&](uint64_t claimed_rows) {
    Session session(runtime, 384 << 20);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<PackedScan>(claimed_rows))));
    const auto result = session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k").Collect({.max_contexts = 2, .profile = true});
    CHECK(result.num_rows() == 2 * PackedScan::kGroups);
    return MadePartitions(result);
  };
  // A sixteenth of the rows passes, which is half of what repays partitions, or twice as much.
  constexpr uint64_t enough = 2 * 16 * GroupCensus::kFewestContextRows;
  CHECK(!partitions(enough / 2) && partitions(enough * 2));
}
}  // namespace

int main() try {
  AllContextsTogetherCountTheGroups();
  SmallInputsDoNotRepayPartitions();
  QueriesPartitionWhenItPays();
  RowsThatAScanDropsDoNotCount();
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
