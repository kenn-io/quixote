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
#include <algorithm>
#include <array>
#include <bit>
#include <iostream>
#include <numeric>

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
  // 1,024 groups that takes more than 13,000 rows.
  CHECK(FindsMany(1'000'000, [](uint64_t row) { return int64_t(row / 10) * 1237; }, kMany, 4, 1, 1024, 1024));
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

// 4,096 rows in slices of 64, each key in `repeats` rows, one after the other, and the keys in no order. The first context reads
// all of them. Between the slices lie others that a filter drops, and the second context only reads such rows.
struct RepeatedKeys : ScanPlan {
  static constexpr int64_t kRows = 4096, kSliceRows = 64;
  struct Options {
    int64_t repeats = 1;
    int64_t (*dropped)(int64_t slice) = [](int64_t) { return int64_t{0}; };  // How many slices the filter drops before this one.
    bool unread = false;         // Whether statistics tell the scan so, and it does not read them.
    uint64_t other_context = 0;  // How many rows the second context drops before the first one begins.
    uint64_t hidden = 0;         // How many more rows of each slice the scan hides, as if they were deleted.
    uint64_t claimed_rows = 0;   // If not all of those.
  };
  const Options options;
  uint64_t rows;
  Schema fields{{{"k", Type::Int64, false, {}}}, {}};
  explicit RepeatedKeys(Options options) : options(options), rows(options.claimed_rows) {
    if (rows) return;
    rows = options.other_context;
    for (int64_t slice = 0; slice < kRows / kSliceRows; ++slice) rows += (options.dropped(slice) + 1) * kSliceRows;
  }
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return rows; }
  struct State : ScanState {
    const RepeatedKeys& plan;
    int64_t first = 0;     // The next row to hand out.
    bool dropped = false;  // What the filter drops before it has been counted.
    uint64_t others;       // What the second context still has to read.
    bool ended = false;    // The second context.
    std::optional<Batch> output;
    std::vector<uint32_t> selection;
    explicit State(const RepeatedKeys& plan) : plan(plan), others(plan.options.other_context) {}
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t context, uint64_t, ScanWork& work) override {
      if (context && others) return {ScanStatus::Skipped, {}, uint32_t(std::exchange(others, 0)), 0};
      if (context) return ended = true, ScanResult{ScanStatus::Finished, {}, 0, 0};
      if (!ended) return {ScanStatus::Yield, {}, 0, 0};
      if (first == kRows) return {ScanStatus::Finished, {}, 0, 0};
      if (const auto slices = plan.options.dropped(first / kSliceRows); slices && !std::exchange(dropped, true))
        return {.status = ScanStatus::Skipped, .columns = {}, .rows = uint64_t(slices * kSliceRows), .ordinal = uint64_t(first),
                .unread = plan.options.unread};
      dropped = false;
      const auto groups = kRows / plan.options.repeats;
      std::vector<Cell> keys;
      for (auto row = first; row < first + kSliceRows; ++row) keys.push_back(row / plan.options.repeats * 1237 % groups * 1'000'003);
      output = FixtureBatch(plan.fields, {keys});
      ScanResult result{ScanStatus::Ready, Columns(*output), kSliceRows, uint64_t(std::exchange(first, first + kSliceRows))};
      if (plan.options.hidden) {
        selection.resize(kSliceRows);
        std::iota(selection.begin(), selection.end(), 0u);
        result.rows += plan.options.hidden;
        result.selection = selection;
        if (work.count_hidden) result.hidden = plan.options.hidden;
      }
      return result;
    }
    // Only for a slice with hidden rows.
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { return {Columns(*output), true}; }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

// Whether two contexts that may hold `limit` groups make partitions. That must not depend on whether there is a profile. With
// partitions the answer comes in several batches.
bool PartitionsFrom(size_t limit, RepeatedKeys::Options options = {}) {
  PartitionedGroupingActivationGroups() = limit;
  const auto partitions = [&](bool profile) {
    auto [runtime, order] = ChosenOrder::Make({2, 1, 512 << 20});
    Session session(runtime, 384 << 20);
    session.RegisterQuery("t", QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<RepeatedKeys>(options))));
    auto stream = session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k").Stream({.max_contexts = 2, .profile = profile});
    uint64_t rows = 0;
    int batches = 0;
    for (;; ++batches) {
      order->RunAll();
      const auto batch = stream.Next();
      if (!batch) break;
      rows += batch->num_rows();
    }
    CHECK(rows == uint64_t(RepeatedKeys::kRows / options.repeats));
    if (profile) CHECK(MadePartitions(stream.profile()) == (batches > 1));
    return batches > 1;
  };
  const bool result = partitions(true);
  CHECK(partitions(false) == result);
  PartitionedGroupingActivationGroups() = 0;
  return result;
}

// The groups that a context has would have to move to the partitions. That does not pay if its table already makes one group
// of several rows, or if most of the input is read.
void ContextsKeepTablesThatPay() {
  CHECK(PartitionsFrom(64) && !PartitionsFrom(64, {.repeats = 4}));
  // The context that comes first reads all rows, so it has 2,048 groups after half of them.
  CHECK(PartitionsFrom(1536) && !PartitionsFrom(2560));
  // More rows come than the scan has said, so the end can be far away.
  CHECK(PartitionsFrom(2560, {.claimed_rows = 1024}));
}

// The same half counts if a filter leaves an eighth of the rows.
void FilteredRowsDoNotCountAsRowsToCome() {
  const RepeatedKeys::Options eighth{.dropped = [](int64_t) { return int64_t{7}; }};
  CHECK(PartitionsFrom(1536, eighth) && !PartitionsFrom(2560, eighth));
  // One slice of 32 passes at first, and few seem to come. But then all of the last 56 do, which are most of the rows.
  CHECK(PartitionsFrom(400, {.dropped = [](int64_t slice) { return int64_t{slice < 8 ? 31 : 0}; }}));
}

// Before the first row the scan leaves out 63 times as many by their statistics. That does not mean that few of the others pass.
void UnreadRowsDoNotTellWhatPasses() {
  const RepeatedKeys::Options most{.dropped = [](int64_t slice) { return int64_t{slice ? 0 : 63 * 64}; }, .unread = true};
  CHECK(PartitionsFrom(1536, most) && !PartitionsFrom(2560, most));
}

// The scan does not count deleted rows among those that it has, so they are not a part of the input that is read.
void DeletedRowsAreNotRead() {
  CHECK(PartitionsFrom(1536, {.hidden = 64}) && !PartitionsFrom(2560, {.hidden = 64}));
}

// What a context has read counts even if the filter drops all of it.
void RowsOfAContextThatOnlySkipsAreRead() {
  CHECK(PartitionsFrom(1536, {.other_context = 8192}) && !PartitionsFrom(2560, {.other_context = 8192}));
}

void TheLatestRowsTellWhatWillCome() {
  constexpr uint64_t input = 1600;
  InputProgress few_first, few_last;
  CHECK(few_first.ToCome(input) == 0);
  for (int i = 0; i < 8; ++i) {
    few_first.Add(100, 10, input);
    few_last.Add(100, 100, input);
  }
  CHECK(few_first.ToCome(input) == 80 && few_last.ToCome(input) == 800);
  // The share of the last sixteenth of the input counts, not that of all rows.
  few_first.Add(100, 100, input);
  few_last.Add(100, 10, input);
  CHECK(few_first.ToCome(input) == 700 && few_last.ToCome(input) == 70);
  CHECK(few_first.read() == 900 && few_first.passed() == 180);
  // Nobody knows what comes after the number of rows that the source has said.
  few_first.Add(800, 800, input);
  CHECK(few_first.ToCome(input) == 0);
}

// After the census the question comes again only if the filter lets more rows through than before.
void MoreRowsThanBeforeAskAgain() {
  constexpr uint64_t input = 1600;
  InputProgress filtered, all;
  filtered.Add(100, 10, input);
  CHECK(!filtered.MoreThanNoted(input));  // The census has not found many groups yet.
  filtered.NoteManyGroups(input);
  for (int i = 0; i < 4; ++i) filtered.Add(100, 10, input);
  CHECK(!filtered.MoreThanNoted(input));
  filtered.Add(100, 100, input);
  CHECK(filtered.MoreThanNoted(input));
  all.Add(100, 100, input);
  all.NoteManyGroups(input);
  for (int i = 0; i < 15; ++i) {
    all.Add(100, 100, input);
    CHECK(!all.MoreThanNoted(input));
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

// The last `readers` contexts have all rows, each with a key of its own. The others have nothing to read.
struct LastReaders : ScanPlan {
  static constexpr uint64_t kSliceRows = 128;
  const uint64_t contexts, readers, slices;
  LastReaders(uint64_t contexts, uint64_t readers, uint64_t slices) : contexts(contexts), readers(readers), slices(slices) {}
  Schema fields{{{"k", Type::Int64, false, {}}}, {}};
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return slices * kSliceRows; }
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
      for (uint64_t row = first; row < first + kSliceRows; ++row) keys.push_back(int64_t(row) * 1'000'003);
      auto& output = outputs[context];
      output = FixtureBatch(plan.fields, {keys});
      return {ScanStatus::Ready, Columns(*output), kSliceRows, first};
    }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { throw std::logic_error("no filter"); }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

// How many rows are left for the step after the input, and how many contexts had some of them. The order of their steps comes
// from the seed.
std::pair<uint64_t, int> LeftForTheEnd(uint64_t contexts, uint64_t readers, uint64_t slices, uint64_t seed) {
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
    CHECK(order->TakeAll(stream) == slices * LastReaders::kSliceRows);
  }
  hooks.chunk_rows = hooks.queue_bytes = 0;
  PartitionedGroupingActivationGroups() = 0;
  return {hooks.rows_at_end, std::popcount(hooks.contexts_at_end.load())};
}

// The last reader does not group what it queues once the others are done. All contexts do that after the input. A partition
// that still has groups of the reader from before is grouped at once, and that takes less than half of the rows.
void AllContextsGroupTheRowsOfTheLastReader() {
  for (uint64_t seed = 0; seed < 5; ++seed) {
    const auto [rows, contexts] = LeftForTheEnd(4, 1, 16, seed);
    CHECK(rows > 16 * LastReaders::kSliceRows / 2 && contexts > 1);
  }
}

// A quarter of the contexts may read while rows begin to wait, but not more than 16. Each of them can still have many rows.
void RowsOfManyReadersDoNotWait() {
  CHECK(LeftForTheEnd(64, 16, 32, 0).first > 32 * LastReaders::kSliceRows / 2);
  CHECK(LeftForTheEnd(68, 17, 34, 0).first < 34 * LastReaders::kSliceRows / 8);
}
}  // namespace

int main() try {
  AllContextsTogetherCountTheGroups();
  GroupsThatRepeatStayInTheirTable();
  RowsBeforeTheCountAreKept();
  TablesMayFillTheCache();
  ThreadsShareTheLastCaches();
  SmallInputsDoNotRepayPartitions();
  QueriesPartitionWhenItPays();
  ContextsKeepTablesThatPay();
  FilteredRowsDoNotCountAsRowsToCome();
  UnreadRowsDoNotTellWhatPasses();
  DeletedRowsAreNotRead();
  RowsOfAContextThatOnlySkipsAreRead();
  TheLatestRowsTellWhatWillCome();
  MoreRowsThanBeforeAskAgain();
  RowsThatAScanDropsDoNotCount();
  AllContextsGroupTheRowsOfTheLastReader();
  RowsOfManyReadersDoNotWait();
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
