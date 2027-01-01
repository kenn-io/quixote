// SPDX-License-Identifier: MIT
// When a grouping makes its partitions before a context holds as many groups as its limit.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "chosen_order.h"
#include "host_defaults.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "runtime_factory.h"
#include "scan.h"
#include "test_platform.h"
#include "utf8.h"
#include <algorithm>
#include <array>
#include <bit>
#include <filesystem>
#include <iostream>

using namespace quixote;
using namespace quixote::detail;
namespace {
constexpr size_t kLimit = RadixGroupState::kActivateGroups;
constexpr uint64_t kMany = 1'000'000'000;

// Whether contexts that read `rows` rows in all find more groups than the limit. `key` gives the key of a row. The
// contexts take slices of the input in turn. One of so many rows passes a filter. The count may end before the rows do.
template<class Key>
bool FindsMany(uint64_t rows, Key key, uint64_t input_rows = kMany, size_t contexts = 4, uint64_t sparse = 1,
               size_t usual = kLimit, size_t limit = kLimit) {
  const uint64_t slice = std::min<uint64_t>(32'768, limit);
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  std::pmr::monotonic_buffer_resource memory;
  GroupCensus census(&memory, usual, limit);
  std::vector<GroupContext> groups(contexts);
  for (auto& context : groups) context.Init(&memory, plan);
  for (uint64_t first = 0; first < rows && !census.Done(); first += slice) {
    auto& context = groups[first / slice % contexts];
    const uint64_t end = std::min(rows, first + slice);
    for (uint64_t row = first; row < end; ++row) {
      const int64_t k = key(row);
      const uint8_t valid = 1;
      context.state->FindOrInsert({&k, 1}, {&valid, 1}, HashGroupKey(0, k, true));
    }
    context.read_rows += (end - first) * sparse;
    context.kept_rows += end - first;
    census.Add(context);
  }
  return census.ManyGroups(input_rows, contexts);
}

int64_t Scattered(uint64_t row, uint64_t groups) {
  auto x = row * 0x9e3779b97f4a7c15;
  x = (x ^ x >> 30) * 0xbf58476d1ce4e5b9;
  x = (x ^ x >> 27) * 0x94d049bb133111eb;
  return int64_t((x ^ x >> 31) % groups);
}

// Of 100 keys, 200 rows meet 86.5 and very many rows all. Of 2,000 keys, 1,000 rows meet 787 and 4,000 rows 1,729.
void FewRowsShowHowManyGroupsCome() {
  const auto about = [](double got, double want) { return got > want * .99 && got < want * 1.01; };
  CHECK(about(ExpectedGroups(86.5, 200, 1e6), 100));
  CHECK(about(ExpectedGroups(787, 1000, 4000), 1729));
  CHECK(ExpectedGroups(1000, 1000, 5000) == 5000);  // No key came twice.
  CHECK(about(ExpectedGroups(1, 1000, 5000), 1));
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
  // The count goes on for so long that it also finds them if each key comes in ten rows, one after the other. With a limit of
  // 1,024 groups that takes more than 13,000 rows. But if a filter drops others, the contexts keep such groups in their tables.
  const auto ten_each = [](uint64_t row) { return int64_t(row / 10) * 1237; };
  CHECK(FindsMany(1'000'000, ten_each, kMany, 4, 1, 1024, 1024) && !FindsMany(1'000'000, ten_each, kMany, 4, 8, 1024, 1024));
}

void GroupsThatRepeatStayInTheirTable() {
  const auto many = [](uint64_t groups, uint64_t input_rows, uint64_t sparse = 1) {
    return FindsMany(4 * kLimit, [=](uint64_t row) { return int64_t(row % groups); }, input_rows, 4, sparse, 32'768);
  };
  // Of 1.6 million rows, each of four contexts gets 400,000. It meets 90,000 groups four times, but not 110,000.
  CHECK(!many(90'000, 1'600'000) && many(110'000, 1'600'000));
  // The same if a filter leaves so many.
  CHECK(!many(90'000, 12'800'000, 8) && many(110'000, 12'800'000, 8));
  // The usual number may stay in any case, and more than the limit never.
  CHECK(!many(30'000, 400'000) && many(40'000, 400'000));
  CHECK(many(150'000, kMany));
}

// Keys that come in turn and ascend are first kept as ranges, which nobody counts. These rows are not lost to a filter.
void RowsBeforeTheCountAreKept() {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {CountRows()});
  std::pmr::monotonic_buffer_resource memory;
  GroupCensus census(&memory, 32'768, kLimit);
  GroupContext context;
  context.Init(&memory, plan);
  for (int64_t k = 0; k < 100'000; ++k) {
    const uint8_t valid = 1;
    context.state->FindOrInsert({&k, 1}, {&valid, 1}, HashGroupKey(0, k, true));
  }
  // Three of four batches were not added when they came.
  context.read_rows = context.kept_rows = 400'000;
  census.Add(context);
  CHECK(!census.ManyGroups(450'000, 1) && census.ManyGroups(350'000, 1));
}

void TablesMayFillTheCache() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"t", Type::Utf8, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto limit = [&](std::vector<Expr> keys, std::vector<Expr> values, size_t cache, size_t contexts = 8,
                         uint64_t memory = uint64_t{64} << 30) {
    return RadixGroupState::TableLimit(BindGroupBy(BindInput(schema), std::move(keys), std::move(values)), contexts, cache, memory);
  };
  constexpr size_t cache = 16 << 20;
  const auto one = limit({Col("k")}, {CountRows()}, cache);
  // A group of a number and a count takes 40 to 60 bytes.
  CHECK(one > cache / 60 && one < cache / 40);
  CHECK(limit({Col("k")}, {CountRows()}, cache / 2) == one / 2);
  // Larger groups fill it sooner.
  CHECK(limit({Col("k")}, {CountRows(), Col("v").Sum(), Col("v").Max()}, cache) < one);
  CHECK(limit({Col("t")}, {CountRows()}, cache) < one && limit({Col("k"), Col("v")}, {CountRows()}, cache) < one);
  // The tables of all contexts take 128 MiB at most, so 16 MiB for each of eight, or an eighth of the memory.
  CHECK(limit({Col("k")}, {CountRows()}, 2 * cache) == one && limit({Col("k")}, {CountRows()}, 2 * cache, 4) == 2 * one);
  CHECK(limit({Col("k")}, {CountRows()}, cache, 8, 512 << 20) == one / 2);
  // Never less than without a cache: that depends on the contexts.
  CHECK(limit({Col("k")}, {CountRows()}, 1) == 131'072 && limit({Col("k")}, {CountRows()}, 1, 32) == 32'768);
}

void ThreadsShareTheLastCaches() {
  using Caches = std::vector<size_t>;
  constexpr size_t mib = 1 << 20;
  const Caches eight(8, 32 * mib);
  // No thread has more than one cache. If there are more threads than caches, they share.
  CHECK(LastCacheBytes(1, eight) == 32 * mib && LastCacheBytes(8, eight) == 32 * mib);
  CHECK(LastCacheBytes(16, eight) == 16 * mib && LastCacheBytes(64, eight) == 4 * mib);
  CHECK(LastCacheBytes(8, Caches{32 * mib}) == 4 * mib);
  // Two kinds of cores.
  CHECK(LastCacheBytes(4, Caches{16 * mib, 4 * mib}) == 5 * mib && LastCacheBytes(1, Caches{16 * mib, 4 * mib}) == 16 * mib);
  // The system does not say.
  CHECK(LastCacheBytes(8, Caches{}) == 4 * mib);
  CHECK(LastCacheBytes(1) >= 256 << 10 && LastCacheBytes(1 << 20) <= LastCacheBytes(1));

  using Cpus = std::vector<size_t>;
  CHECK((ParseCpuList("0-3,8,10-11") == Cpus{0, 1, 2, 3, 8, 10, 11}) && ParseCpuList("5") == Cpus{5});
  for (const char* wrong : {"", "a", "3-", "3-1", "1,,2", "1 2", "0-99999999"}) CHECK(ParseCpuList(wrong).empty());
}

void SmallInputsDoNotRepayPartitions() {
  const auto unique = [](uint64_t row) { return int64_t(row); };
  constexpr uint64_t rows = 2 * kLimit, enough = 4 * GroupCensus::kFewestContextRows;
  CHECK(FindsMany(rows, unique, enough) && !FindsMany(rows, unique, enough - 1));
  // An eighth passes the filter, and so it will of the rest.
  CHECK(FindsMany(rows, unique, 8 * enough, 4, 8) && !FindsMany(rows, unique, 8 * enough - 8, 4, 8));
}

bool MadePartitions(const std::optional<QueryProfile>& profile) {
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
  return MadePartitions(result.profile());
}

void QueriesPartitionWhenItPays() {
  CHECK(Partitions(400'000));
  // The limit of two contexts is 131,072 groups, or more.
  CHECK(!Partitions(40'000) && !Partitions(125'000, true));
}

// 4,096 rows in slices of 64, which the contexts take in turn. Each key comes in `repeats` rows, one after the other, and the
// keys are in no order.
struct RepeatedKeys : ScanPlan {
  static constexpr int64_t kRows = 4096, kSliceRows = 64;
  const int64_t groups;
  const uint64_t claimed_rows;
  Schema fields{{{"k", Type::Int64, false, {}}}, {}};
  RepeatedKeys(int64_t repeats, uint64_t claimed_rows) : groups(kRows / repeats), claimed_rows(claimed_rows) {}
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return claimed_rows; }
  struct State : ScanState {
    const RepeatedKeys& plan;
    int64_t first = 0;
    std::array<std::optional<Batch>, 2> outputs;
    explicit State(const RepeatedKeys& plan) : plan(plan) {}
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t context, uint64_t, ScanWork&) override {
      if (first == kRows) return {ScanStatus::Finished, {}, 0, 0};
      std::vector<Cell> keys;
      for (auto row = first; row < first + kSliceRows; ++row) keys.push_back(row * plan.groups / kRows * 1237 % plan.groups * 1'000'003);
      outputs[context] = FixtureBatch(plan.fields, {keys});
      return {ScanStatus::Ready, Columns(*outputs[context]), kSliceRows, uint64_t(std::exchange(first, first + kSliceRows))};
    }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { throw std::logic_error("no filter"); }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

// Whether two contexts that may hold `limit` groups make partitions.
bool PartitionsFrom(size_t limit, int64_t repeats, uint64_t claimed_rows = RepeatedKeys::kRows) {
  PartitionedGroupingActivationGroups() = limit;
  auto [runtime, order] = ChosenOrder::Make({2, 1, 512 << 20});
  Session session(runtime, 384 << 20);
  session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<RepeatedKeys>(repeats, claimed_rows))));
  auto stream = session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k").Stream({.max_contexts = 2, .profile = true});
  CHECK(order->TakeAll(stream) == uint64_t(RepeatedKeys::kRows / repeats));
  PartitionedGroupingActivationGroups() = 0;
  return MadePartitions(stream.profile());
}

// The groups that the contexts have would have to move to the partitions. Near the end of the input that does not pay.
void ContextsKeepTheirTablesNearTheEnd() {
  CHECK(PartitionsFrom(64, 1) && PartitionsFrom(64, 4));
  // The context that comes first reads all rows, and each starts a group. So it has 3,200 groups after 78 percent of them.
  CHECK(PartitionsFrom(3200, 1) && !PartitionsFrom(3700, 1));
  // More rows come than the scan has said, so the end can be far away.
  CHECK(PartitionsFrom(3700, 1, 1024));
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
    auto stream = session.Sql("SELECT k, count(*) AS n FROM t" + where + " GROUP BY k").Stream({.max_contexts = 2, .profile = true});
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
  static constexpr uint64_t kShort = 1000, kLong = 200, kBytes = 100'000;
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
    Session session(runtime, 384 << 20);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<LongTextsAtTheEnd>())));
    const auto result = session.Sql("SELECT t, count(*) AS n FROM t GROUP BY t").Collect({.max_contexts = 2, .profile = true});
    PartitionedGroupingActivationGroups() = 0;
    CHECK(result.num_rows() == 1 + LongTextsAtTheEnd::kLong && MadePartitions(result.profile()));
  }
  CHECK(std::filesystem::remove(path));
}

// A key that needs the same part several times. Partitions compute it once for the rows of a tile, and once more for the
// first rows of its runs. Each group has to get all rows of its key. More rows come than the scan has said, so that keys in
// runs of four make partitions too.
void PartitionsKeepRepeatedPartsForTheirRows() {
  for (const int64_t repeats : {1, 4}) {
    // The groups, and then those that have rows of another key or not all of their own.
    for (const std::string& wrong : {std::string(), " WHERE low <> high OR n <> " + std::to_string(repeats) + " OR key <> 'x' || low"}) {
      PartitionedGroupingActivationGroups() = 64;
      auto [runtime, order] = ChosenOrder::Make({2, 1, 512 << 20});
      Session session(runtime, 384 << 20);
      session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<RepeatedKeys>(repeats, 64))));
      auto stream = session.Sql("SELECT * FROM (SELECT CASE WHEN lower('X' || k) <> '' THEN lower('X' || k) ELSE trim(lower('X' || k)) END AS key, "
                                "count(*) AS n, min(k) AS low, max(k) AS high FROM t GROUP BY 1) AS g" + wrong).Stream({.max_contexts = 2, .profile = true});
      CHECK(order->TakeAll(stream) == (wrong.empty() ? uint64_t(RepeatedKeys::kRows / repeats) : 0));
      PartitionedGroupingActivationGroups() = 0;
      CHECK(MadePartitions(stream.profile()));
    }
  }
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
    return MadePartitions(result.profile());
  };
  // A sixteenth of the rows passes, which is half of what repays partitions, or twice as much.
  constexpr uint64_t enough = 2 * 16 * GroupCensus::kFewestContextRows;
  CHECK(!partitions(enough / 2) && partitions(enough * 2));
}

// The last `readers` contexts have all rows, two with each key, one after the other. The others have nothing to read.
struct LastReaders : ScanPlan {
  static constexpr uint64_t kSliceRows = 128;
  const uint64_t contexts, readers, slices;
  LastReaders(uint64_t contexts, uint64_t readers, uint64_t slices) : contexts(contexts), readers(readers), slices(slices) {}
  Schema fields{{{"k", Type::Int64, false, {}}}, {}};
  const Schema& schema() const override { return fields; }
  // If the plan knew that, all rows would wait. So they would if each had a key of its own.
  std::optional<uint64_t> EstimatedRows() const override { return {}; }
  struct State : ScanState {
    const LastReaders& plan;
    uint64_t slice = 0, done = 0;
    std::vector<std::optional<Batch>> outputs;
    explicit State(const LastReaders& plan) : plan(plan), outputs(plan.contexts) {}
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t context, uint64_t, ScanWork&) override {
      const auto idle = plan.contexts - plan.readers;
      if (context < idle) return ++done, ScanResult{ScanStatus::Finished, {}, 0, 0};
      if (done < idle) return {ScanStatus::Yield, {}, 0, 0};  // The others come first.
      if (slice == plan.slices) return {ScanStatus::Finished, {}, 0, 0};
      const auto first = slice++ * kSliceRows;
      std::vector<Cell> keys;
      for (uint64_t row = first; row < first + kSliceRows; ++row) keys.push_back(int64_t(row / 2) * 1'000'003);
      auto& output = outputs[context];
      output = FixtureBatch(plan.fields, {keys});
      return {ScanStatus::Ready, Columns(*output), kSliceRows, first};
    }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { throw std::logic_error("no filter"); }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

// How many rows are left for the step after the input, as shares of those that reach the partitions, and how many contexts had
// some of them. The order of their steps comes from the seed.
std::pair<double, int> LeftForTheEnd(uint64_t contexts, uint64_t readers, uint64_t slices, uint64_t seed) {
  auto& hooks = PartitionHooks();
  PartitionedGroupingActivationGroups() = 64;
  hooks.chunk_rows = 4;
  hooks.queue_bytes = 1 << 10;  // About 40 rows.
  hooks.rows_at_end = hooks.contexts_at_end = 0;
  {
    auto [runtime, order] = ChosenOrder::Make({contexts, 1, 512 << 20});
    Session session(runtime, 384 << 20);
    order->Seed(seed);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<LastReaders>(contexts, readers, slices))));
    auto stream = session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k").Stream();
    CHECK(order->TakeAll(stream) == slices * LastReaders::kSliceRows / 2);
  }
  hooks.chunk_rows = hooks.queue_bytes = 0;
  PartitionedGroupingActivationGroups() = 0;
  return {double(hooks.rows_at_end) / double(slices * LastReaders::kSliceRows / 2), std::popcount(hooks.contexts_at_end.load())};
}

// The last reader does not group what it queues once the others are done. All contexts do that after the input. A partition
// that still has groups of the reader from before is grouped at once, and that takes less than half of the rows.
void AllContextsGroupTheRowsOfTheLastReader() {
  for (uint64_t seed = 0; seed < 5; ++seed) {
    const auto [rows, contexts] = LeftForTheEnd(4, 1, 32, seed);
    CHECK(rows > 0.5 && contexts > 1);
  }
}

// A quarter of the contexts may read while rows begin to wait, but not more than 16. Each of them can still have many rows.
void RowsOfManyReadersDoNotWait() {
  CHECK(LeftForTheEnd(64, 16, 64, 0).first > 0.5);
  CHECK(LeftForTheEnd(68, 17, 68, 0).first < 0.125);
}

// A context joins neighbors with the same key before their row reaches a partition. So with two rows for each group, one
// after the other, each row that arrives there starts a group, and all of them wait until the input ends. The batches are
// small: a context makes the partitions after two or three of them, whatever the others do.
void RowsWaitIfFewOfThemShareAGroup() {
  constexpr int64_t kRows = 40'000, kBatchRows = 500;
  auto& hooks = PartitionHooks();
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kRows;) {
    std::vector<Cell> keys;
    for (const auto end = row + kBatchRows; row < end; ++row) keys.push_back(row / 2 * 7919 % 1'000'003 * 1'000'003);
    batches.push_back(FixtureBatch(schema, {std::move(keys)}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  PartitionedGroupingActivationGroups() = 256;
  hooks.chunk_rows = 16;
  hooks.queue_bytes = 1 << 10;
  // That goes for a query that keeps five groups and for one that keeps all. If any five will do, no others are made, so
  // there is nothing to wait for.
  enum class Keeps { Best, All, Any };
  for (const auto keeps : {Keeps::Best, Keeps::All, Keeps::Any}) {
    for (uint64_t seed = 0; seed < 5; ++seed) {
      hooks.rows_at_end = 0;
      auto [runtime, order] = ChosenOrder::Make({2, 1, 512 << 20});
      Session session(runtime, 384 << 20);
      order->Seed(seed);
      const auto groups = session.FromTable(table).GroupBy({Col("k")}, {CountRows().Alias("n")});
      auto stream = (keeps == Keeps::All ? groups : (keeps == Keeps::Any ? groups : groups.Sort({{"n", true}})).Limit(5)).Stream({.max_contexts = 2});
      CHECK(order->TakeAll(stream) == (keeps == Keeps::All ? kRows / 2 : 5));
      CHECK(keeps == Keeps::Any ? hooks.rows_at_end == 0 : hooks.rows_at_end > kRows / 2 / 4 * 3);
    }
  }
  hooks.chunk_rows = hooks.queue_bytes = 0;
  PartitionedGroupingActivationGroups() = 0;
}

// Two groupings at once in one runtime. Each has its own part of the memory from the beginning, so they decide independently of
// each other whether their rows wait. With enough for each, all rows wait. With less, both go to disk. The groups are right.
void TwoGroupingsShareTheMemory() {
  constexpr int64_t kRows = 40'000, kBatchRows = 500;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t row = 0; row < kRows;) {
    std::vector<Cell> keys;
    for (const auto end = row + kBatchRows; row < end; ++row) keys.push_back(row * 7919 % 1'000'003 * 1'000'003);
    batches.push_back(FixtureBatch(schema, {std::move(keys)}));
  }
  const auto table = Table::FromBatches(schema, std::move(batches));
  auto& hooks = PartitionHooks();
  PartitionedGroupingActivationGroups() = 256;
  hooks.chunk_rows = 16;
  hooks.queue_bytes = 1 << 10;
  const auto directory = MakeTestDirectory("quixote-two-groupings");
  for (const bool enough : {true, false}) {
    const uint64_t limit = enough ? 4 << 20 : 2 << 20;
    for (uint64_t seed = 0; seed < 5; ++seed) {
      hooks.rows_at_end = 0;
      auto [runtime, order] = ChosenOrder::Make({2, 1, 2 * limit, directory, 64 << 20});
      order->Seed(seed);
      Session session(runtime, limit);
      std::vector<ResultStream> streams;
      for (int i = 0; i < 2; ++i)
        streams.push_back(session.FromTable(table).GroupBy({Col("k")}, {CountRows().Alias("n")}).Stream({.max_contexts = 2}));
      for (auto& stream : streams) CHECK(order->TakeAll(stream) == kRows);
      CHECK((hooks.rows_at_end > 2 * kRows / 4 * 3) == enough && (runtime->stats().total_spilled_bytes == 0) == enough);
    }
  }
  CHECK(std::filesystem::remove(directory));
  hooks.chunk_rows = hooks.queue_bytes = 0;
  PartitionedGroupingActivationGroups() = 0;
}
}  // namespace

int main() try {
  FewRowsShowHowManyGroupsCome();
  AllContextsTogetherCountTheGroups();
  GroupsThatRepeatStayInTheirTable();
  RowsBeforeTheCountAreKept();
  TablesMayFillTheCache();
  ThreadsShareTheLastCaches();
  SmallInputsDoNotRepayPartitions();
  QueriesPartitionWhenItPays();
  ContextsKeepTheirTablesNearTheEnd();
  AnyContextDecidesAlike();
  RowsThatAreLeftOfABatchDoNotCount();
  PartitionsKeepRepeatedPartsForTheirRows();
  RowsThatAScanDropsDoNotCount();
  AllContextsGroupTheRowsOfTheLastReader();
  RowsOfManyReadersDoNotWait();
  RowsWaitIfFewOfThemShareAGroup();
  TwoGroupingsShareTheMemory();
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
