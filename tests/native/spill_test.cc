// SPDX-License-Identifier: MIT
#include "spill.h"
#include "array_fixture.h"
#include "grouping.h"
#include "pipeline.h"
#include "quixote/query.h"
#include "radix_group.h"
#include "runtime.h"
#include "utf8.h"
#include "check.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstdlib>
#include <iostream>
#include <string_view>
#include <vector>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
void CheckNarrowOperands(const std::shared_ptr<MemoryLedger>& ledger) {
  const Schema schema{{{"k", Type::Int64}, {"s", Type::Int16}, {"u", Type::UInt16}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")},
      {Col("s").Sum(), Col("u").Sum(), Col("s").Avg(), Col("u").Avg()});
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  const int64_t keys[] = {5, 5, 1};
  const int16_t signed_values[] = {INT16_MIN, -2, INT16_MAX};
  const uint16_t unsigned_values[] = {UINT16_MAX, 1, 0};
  const Column columns[] = {{Buffer::Copy(budget, std::as_bytes(std::span(keys)))},
                            {Buffer::Copy(budget, std::as_bytes(std::span(signed_values)))},
                            {Buffer::Copy(budget, std::as_bytes(std::span(unsigned_values)))}};
  NumericPartitions rows(&resource, budget, plan, 1);
  rows.Append(columns, 0, 3, {});
  rows.Finish();
  GroupState groups(&resource, plan, &resource);
  groups.ReserveReplay(3, 4096);
  for (const auto& frame : rows.partitions.front().frames) groups.MergePartials(frame);
  // Both averages keep their signed or zero-extended total in the group itself.
  CHECK(std::bit_cast<int64_t>(groups.accumulators()[2].sum) == -32770);
  CHECK(groups.accumulators()[3].sum == 65536);
  auto result = Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, groups, 0, groups.size())});
  CHECK(Values(result, 0) == (std::vector<Cell>{5, 1}));
  CHECK(Values(result, 1) == (std::vector<Cell>{-32770, 32767}));
  CHECK(Values(result, 2) == (std::vector<Cell>{65536, 0}));
  CHECK(Values(result, 3)[0] == std::bit_cast<int64_t>(-16385.0));
  CHECK(Values(result, 4)[0] == std::bit_cast<int64_t>(32768.0));
}

void CheckLargeAveragePartials(const std::shared_ptr<MemoryLedger>& ledger) {
  const Schema schema{{{"k", Type::Int64}, {"s", Type::Int32}, {"u", Type::UInt32}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k")}, {Col("s").Avg(), Col("u").Avg()});
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  const int64_t keys[] = {1, 2};
  const int32_t signed_values[] = {INT32_MIN, INT32_MAX};
  const uint32_t unsigned_values[] = {UINT32_MAX, UINT32_MAX};
  const Column columns[] = {{Buffer::Copy(budget, std::as_bytes(std::span(keys)))},
                            {Buffer::Copy(budget, std::as_bytes(std::span(signed_values)))},
                            {Buffer::Copy(budget, std::as_bytes(std::span(unsigned_values)))}};
  NumericPartitions rows(&resource, budget, plan, 1);
  rows.Append(columns, 0, 2, {});
  rows.Finish();
  GroupState groups(&resource, plan, &resource);
  for (const auto& frame : rows.partitions.front().frames) groups.MergePartials(frame);
  // Double two partials through the signed and unsigned 64-bit limits.
  const auto& schema_out = GroupState::SpillSchema(plan);
  const std::array<uint32_t, 2> ids{0, 1};
  for (int i = 0; i < 34; ++i) groups.MergePartials(groups.EncodeSelectedPartials(budget, schema_out, ids));
  SpillFile file(ledger);
  SpillWriter::Write(file, groups.EncodeSelectedPartials(budget, schema_out, ids), budget);
  groups.Reset();
  SpillReader reader;
  SwissTable table(&resource);
  swiss_util::TempVectorStack stack(&resource, 8 * SwissTable::kMiniBatchLength);
  while (auto frame = reader.Next(file, schema_out, budget))
    groups.MergePartialsWithSwiss(*frame, table, stack);
  CHECK(groups.size() == 2 && groups.accumulators()[0].count == (uint64_t{1} << 34));
  const auto result = Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, groups, 0, 2)});
  CHECK(Values(result, 1) == (std::vector<Cell>{std::bit_cast<int64_t>(-2147483648.0),
                                                std::bit_cast<int64_t>(2147483647.0)}));
  CHECK(Values(result, 2) == std::vector<Cell>(2, std::bit_cast<int64_t>(4294967295.0)));
}

void CheckNumericPartitions(const std::shared_ptr<MemoryLedger>& ledger) {
  const Schema schema{{{"k", Type::Int64}, {"b", Type::Int64}, {"v", Type::Int64}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("k"), Col("b")},
      {CountRows(), Col("v").Count().Alias("n"), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("m")});
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  BudgetResource resource(budget);
  CHECK(NumericPartitions::Supports(plan));
  const auto& schema_out = GroupState::SpillSchema(plan);
  NumericPartitions rows(&resource, budget, plan, 4);
  // Combine the groups built before partitioning with selected raw rows. A
  // repeated key can move between group and single-row encodings.
  KernelScratch scratch(&resource);
  GroupState initial(&resource, plan, &resource);
  auto first = FixtureBatch(schema, {{{}, 0, INT64_MIN}, {0, {}, 0}, {-7, {}, 1}});
  AccumulateGroups(scratch, plan, Columns(first), 0, 3, {}, initial);
  size_t position = 0;
  rows.Append(initial.EncodePartials(budget, schema_out, position, 3, 1024));
  rows.Finish();
  auto input = FixtureBatch(schema, {{4, {}, 0, 0, INT64_MIN, 0}, {5, 0, 0, 0, 0, {}},
                                     {9, 3, -10, 2, INT64_MAX, {}}}, 3, true);
  const std::array<uint32_t, 4> selected{0, 2, 3, 4};
  rows.Append(Columns(input), 1, 5, selected);
  rows.Append(Columns(input), 0, 0, {});
  rows.Append(Columns(input), 5, 1, {});
  rows.Finish();
  std::vector<std::vector<Cell>> actual;
  for (auto& part : rows.partitions) {
    if (part.frames.empty()) continue;
    SpillFile file(ledger);
    for (const auto& batch : part.frames) SpillWriter::Write(file, batch, budget);
    SpillReader reader;
    // Repartition the run as the serial replay does under memory pressure.
    std::array<GroupState, 2> children{GroupState(&resource, plan, &resource), GroupState(&resource, plan, &resource)};
    while (auto frame = reader.Next(file, schema_out, budget)) {
      GroupState::Buckets buckets(children.size(), &resource);
      GroupState::PartitionPartials(*frame, 1, buckets);
      for (size_t i = 0; i < children.size(); ++i) {
        if (buckets[i].empty()) continue;
        auto column = GatherColumn(budget, schema_out.fields[0], Columns(*frame)[0], buckets[i]);
        children[i].MergePartials(MakeSinkBatch(budget, schema_out, buckets[i].size(), {&column, 1}));
      }
    }
    for (auto& merged : children) {
      if (!merged.size()) continue;
      auto result = Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, merged, 0, merged.size())});
      const size_t base = actual.size();
      actual.resize(base + result.num_rows());
      for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
        auto values = Values(result, c);
        for (size_t r = 0; r < values.size(); ++r) actual[base + r].push_back(values[r]);
      }
    }
  }
  std::sort(actual.begin(), actual.end());
  const std::vector<std::vector<Cell>> expected{
      {{}, 0, 2, 2, -4, std::bit_cast<int64_t>(-2.0)},
      {INT64_MIN, 0, 2, 2, INT64_MIN, std::bit_cast<int64_t>(0x1p62)},
      {0, {}, 3, 0, {}, {}},
      {0, 0, 1, 1, 2, std::bit_cast<int64_t>(2.0)}};
  CHECK(actual == expected);
}

#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
std::vector<std::vector<Cell>> SortedRows(const Table& table) {
  std::vector<std::vector<Cell>> rows(table.num_rows());
  for (size_t c = 0; c < table.schema().fields.size(); ++c) {
    auto values = Values(table, c);
    for (size_t r = 0; r < rows.size(); ++r) rows[r].push_back(values[r]);
  }
  std::sort(rows.begin(), rows.end());
  return rows;
}

struct NumericPartitionTestGuard {
  size_t prev_groups;
  uint64_t prev_headroom;
  size_t prev_max_rows;
  uint64_t prev_flush_bytes;
  uint64_t prev_replay_cap;
  NumericPartitionTestGuard(size_t groups, uint64_t headroom, size_t max_rows = 0,
                            uint64_t flush_bytes = 0, uint64_t replay_cap = 0)
      : prev_groups(PartitionedGroupingActivationGroups().exchange(groups)),
        prev_headroom(NumericPartitionHooks().headroom_per_context.exchange(headroom)),
        prev_max_rows(NumericPartitionHooks().max_rows.exchange(max_rows)),
        prev_flush_bytes(NumericPartitionHooks().flush_bytes.exchange(flush_bytes)),
        prev_replay_cap(NumericPartitionHooks().replay_budget_cap.exchange(replay_cap)) {
    NumericPartitionHooks().numeric_activations.store(0);
    NumericPartitionHooks().input_flushes.store(0);
    NumericPartitionHooks().buffered_disk_fallbacks.store(0);
  }
  ~NumericPartitionTestGuard() {
    PartitionedGroupingActivationGroups().store(prev_groups);
    NumericPartitionHooks().headroom_per_context.store(prev_headroom);
    NumericPartitionHooks().max_rows.store(prev_max_rows);
    NumericPartitionHooks().flush_bytes.store(prev_flush_bytes);
    NumericPartitionHooks().replay_budget_cap.store(prev_replay_cap);
  }
};

void CheckBufferedReplay(const std::filesystem::path& directory) {
  struct Source : BatchSource {
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (++calls > 4) return {};
      return batch;
    }
    void RequestCancel() noexcept override {}
    size_t calls = 0;
    Batch batch = FixtureBatch(Schema{{{"a", Type::Int64}, {"b", Type::Int64}, {"v", Type::Int64}}},
                               {{{}, 0, 0}, {0, {}, 0}, {3, -1, {}}}, 1, true);
  };
  // Each context can take one batch before partitioning starts. Every
  // later batch must meet those same keys when the partitions replay.
  auto runtime = Runtime::Make({2, 1, 512 << 20, directory, 1});
  Session session(runtime, 512 << 20);
  auto query = session.FromSource(std::make_shared<Source>()).GroupBy(
      {Col("a"), Col("b")}, {CountRows(), Col("v").Sum().Alias("s")});
  const auto result = [&] {
    NumericPartitionTestGuard guard(1, 0);
    return query.Collect({.max_contexts = 2, .profile = true});
  }();
  CHECK(result.profile() && std::ranges::any_of(result.profile()->spans, [](const auto& span) {
    return span.name == "GroupBy.Partition";
  }));
  CHECK(SortedRows(result) == (std::vector<std::vector<Cell>>{
      {{}, 0, 4, 12}, {0, {}, 4, -4}, {0, 0, 4, {}}}));
  CHECK(runtime->stats().total_spilled_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void CheckPartitionTopK(const std::filesystem::path& directory) {
  struct Source : BatchSource {
    const Schema& schema() const override { return first.schema(); }
    std::optional<Batch> Next() override {
      if (++calls == 1) return first;
      if (calls == 2) return last;
      return {};
    }
    void RequestCancel() noexcept override {}
    size_t calls = 0;
    // More keys than partitions, with the winner split across batches.
    // The first sum needs a full partial even in a single-row frame.
    Batch first = FixtureBatch(Schema{{{"k", Type::Int64}, {"v", Type::Int64}}},
        {{5, 2, 1, 6, 4, 0, 3, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
         {INT64_MAX, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17}});
    Batch last = FixtureBatch(first.schema(), {{2, 2, 7}, {{}, 6, 10}});
  };
  enum class Path { Radix, Buffered, Disk };
  for (const auto path : {Path::Radix, Path::Buffered, Path::Disk}) {
    NumericPartitionTestGuard guard(1, path == Path::Radix ? 0 : 1, 1, 0, path == Path::Disk ? 1 : 0);
    auto runtime = Runtime::Make({2, 1, 32 << 20, directory, 16 << 20});
    Session session(runtime, 16 << 20);
    auto result = session.FromSource(std::make_shared<Source>())
        .GroupBy({Col("k")}, {CountRows().Alias("n"), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("m")})
        .Sort({{"n", true}}).Limit(1).Collect({.max_contexts = 2, .profile = true});
    CHECK(SortedRows(result) == (std::vector<std::vector<Cell>>{{2, 3, 8, std::bit_cast<int64_t>(4.0)}}));
    CHECK(result.profile() && std::ranges::any_of(result.profile()->operators, [&](const auto& op) {
      return op.name == "TopK" && op.rows_in <= (path == Path::Buffered ? 2u : 16u);
    }));
    if (path == Path::Radix) {
      CHECK(std::ranges::any_of(result.profile()->spans, [](const auto& span) {
        return span.name == "GroupBy.RadixDrain";
      }));
    } else {
      CHECK(NumericPartitionHooks().numeric_activations.load() == 1);
    }
    const auto stats = runtime->stats();
    CHECK((stats.total_spilled_bytes != 0) == (path == Path::Disk));
    CHECK(stats.spilled_bytes == 0 && stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
    CHECK(std::filesystem::is_empty(directory));

    // The offset skips the one group of three. The last page slot is
    // decided by the second sort key among the fifteen singletons.
    auto page = session.FromSource(std::make_shared<Source>())
        .GroupBy({Col("k")}, {CountRows().Alias("n"), Col("v").Sum().Alias("s")})
        .Sort({{"n", true}, {"k", true}}).Limit(2, 1).Collect({.max_contexts = 2});
    CHECK(Values(page, 0) == (std::vector<Cell>{7, 16}));
    CHECK(Values(page, 1) == (std::vector<Cell>{2, 1}));
    CHECK(Values(page, 2) == (std::vector<Cell>{18, 17}));
    const auto after = runtime->stats();
    CHECK((after.total_spilled_bytes > stats.total_spilled_bytes) == (path == Path::Disk));
    CHECK(after.working_live_bytes == 0 && after.active_reserved_bytes == 0);
    CHECK(std::filesystem::is_empty(directory));
  }
}

struct BatchesSource : BatchSource {
  explicit BatchesSource(std::vector<Batch> input) : batches(std::move(input)) {}
  const Schema& schema() const override { return batches.front().schema(); }
  std::optional<Batch> Next() override {
    std::lock_guard lock(mu);
    if (next == batches.size()) return {};
    return batches[next++];
  }
  void RequestCancel() noexcept override {}
  std::mutex mu;
  std::vector<Batch> batches;
  size_t next = 0;
};

// Rows that each start a group wait for the end of the input if the query keeps few groups, also with a spill directory, as
// long as there is memory for all of them. If it runs short after all, they go to disk with the groups.
void CheckRowsThatWait(const std::filesystem::path& directory) {
  const Schema schema{{{"a", Type::Int64}, {"b", Type::Int32}, {"v", Type::Int16}}};
  constexpr size_t kRows = 500;  // Of a batch.
  enum class Path {
    Wait,
    FlushInTheMiddle,
    FlushAtTheEnd,
    TooMany,           // The host says that they do not fit. So they never wait,
    Unknown,           // and neither do they if it says nothing.
    MoreThanExpected,  // The source has more rows than its host said, and more than fit.
  };
  const auto check = [&](bool repeats, size_t rows, std::initializer_list<Path> paths) {
    // Every row starts a group, or those of the second half repeat groups of the first.
    std::vector<Batch> batches;
    for (size_t batch = 0; batch < rows / kRows; ++batch) {
      std::vector<Cell> a(kRows), b(kRows), v(kRows);
      for (size_t i = 0; i < kRows; ++i) {
        const size_t row = batch * kRows + i, key = repeats && row >= rows / 2 ? row * 7 % (rows / 2) : row;
        a[i] = key % 1000 == 999 ? Cell{} : Cell{int64_t(key) * 1'000'003};
        b[i] = key % 777 == 5 ? Cell{} : Cell{int64_t(key)};
        v[i] = row % 13 == 0 ? Cell{} : Cell{int64_t(row % 2001) - 1000};
      }
      batches.push_back(FixtureBatch(schema, {std::move(a), std::move(b), std::move(v)}));
    }
    const auto collect = [&](Session& session, uint32_t contexts, std::optional<uint64_t> estimate) {
      return session.FromSource(schema, [&](const ScanRequest&) { return std::make_shared<BatchesSource>(batches); },
                                {.estimated_rows = estimate})
          .GroupBy({Col("a"), Col("b")}, {CountRows().Alias("n"), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("m")})
          .Sort({{"a", true}}).Limit(50)
          .Select({Col("a"), Col("b").Cast(Type::Int64).Alias("b"), Col("n"), Col("s"), Col("m")})
          .Collect({.max_contexts = contexts, .profile = true});
    };
    const auto expected = [&] {
      auto runtime = Runtime::Make({1, 1, 64 << 20});
      Session session(runtime, 64 << 20);
      return SortedRows(collect(session, 1, rows));
    }();
    CHECK(expected.size() == 50);
    for (const uint32_t threads : {1, 8}) {
      for (const auto path : paths) {
        auto runtime = Runtime::Make({threads, 1, 128 << 20, directory, 64 << 20});
        Session session(runtime, path == Path::MoreThanExpected ? 3 << 20 : 64 << 20);
        const auto result = [&] {
          NumericPartitionTestGuard guard(300, 1, 64, path == Path::FlushInTheMiddle ? 256 << 10 : 0,
                                          path == Path::FlushAtTheEnd ? 1 : 0);
          std::optional<uint64_t> estimate = rows;
          if (path == Path::TooMany) estimate = 100'000'000;
          if (path == Path::MoreThanExpected) estimate = 1000;
          if (path == Path::Unknown) estimate.reset();
          return collect(session, std::max(2u, threads), estimate);
        }();
        CHECK(SortedRows(result) == expected);
        const bool waits = path != Path::TooMany && path != Path::Unknown;
        CHECK((NumericPartitionHooks().numeric_activations.load() != 0) == !waits);
        // When memory runs short, eight threads can spill before there are partitions.
        if (threads == 1 || (path != Path::FlushInTheMiddle && path != Path::MoreThanExpected)) {
          CHECK(std::ranges::any_of(result.profile()->spans, [](const auto& span) { return span.name == "GroupBy.RadixBuild"; }) ==
                waits);
        }
        const auto stats = runtime->stats();
        if (waits) CHECK((stats.total_spilled_bytes != 0) == (path != Path::Wait));
        CHECK(stats.spilled_bytes == 0 && stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
        CHECK(std::filesystem::is_empty(directory));
      }
    }
  };
  for (const bool repeats : {false, true}) {
    check(repeats, 20'000, {Path::Wait, Path::FlushInTheMiddle, Path::FlushAtTheEnd, Path::TooMany, Path::Unknown});
    check(repeats, 100'000, {Path::MoreThanExpected});
  }
}

// All partitions are grouped before the first one is handed on. So rows can wait with a spill directory only if a
// partition gives its memory back when the limit has dropped its groups. Here all rows fit, but something stays of each
// group. If the rows waited, the first two cases would run out of memory, and the third would only just fit.
void CheckGroupsThatStay(const std::filesystem::path& directory) {
  const Schema schema{{{"k", Type::Int64}, {"v", Type::Int64}, {"w", Type::Int16}}};
  constexpr size_t kBatches = 120, kRows = 500;
  std::vector<Batch> batches;
  for (size_t batch = 0; batch < kBatches; ++batch) {
    std::vector<Cell> k(kRows), v(kRows), w(kRows);
    for (size_t i = 0; i < kRows; ++i) {
      const auto row = int64_t(batch * kRows + i);
      k[i] = row * 1'000'003;
      v[i] = row * 7919 % 60'000;  // No value comes twice.
      w[i] = row % 100;
    }
    batches.push_back(FixtureBatch(schema, {std::move(k), std::move(v), std::move(w)}));
  }
  const auto v = Col("v"), w = Col("w");
  const auto wide = Type::Decimal128(38, 0);
  enum class Kept { Ties, KeyBytes, Moments };
  for (const auto& [kept, limit_kib] : {std::pair<Kept, uint64_t>{Kept::Ties, 5000}, {Kept::KeyBytes, 8300}, {Kept::Moments, 16000}}) {
    const auto collect = [&, kept = kept](Session& session, uint32_t contexts) {
      const auto input = session.FromSource(
          schema, [&](const ScanRequest&) { return std::make_shared<BatchesSource>(batches); },
          {.estimated_rows = kBatches * kRows});
      const auto top = [](const Query& groups) { return groups.Sort({{"s", true}}).Limit(10).Select({Col("s")}); };
      switch (kept) {
        case Kept::Ties:
          return input.GroupBy({Col("k")}, {CountRows().Alias("n"), Col("v").Sum().Alias("a"), w.Avg().Alias("b"),
                                            w.Min().Alias("c"), w.Max().Alias("d")})
              .Sort({{"n", true}, {"k", true}}).Limit(10)
              .Select({Col("k"), Col("n"), Col("a"), Col("b"), Col("c").Cast(Type::Int64).Alias("c"), Col("d").Cast(Type::Int64).Alias("d")})
              .Collect({.max_contexts = contexts});
        case Kept::KeyBytes:
          return top(input.GroupBy({Col("k").Cast(wide).Alias("k"), Col("v").Cast(wide).Alias("l")}, {Col("v").Sum().Alias("s"), w.Sum().Alias("a")}))
              .Collect({.max_contexts = contexts});
        case Kept::Moments:
          return top(input.GroupBy({Col("k")}, {Col("v").Sum().Alias("s"), v.VarSamp().Alias("a"), v.VarPop().Alias("b"),
                                                v.StddevSamp().Alias("c"), v.StddevPop().Alias("d"), w.VarSamp().Alias("e"),
                                                w.VarPop().Alias("f"), w.StddevSamp().Alias("g"), w.StddevPop().Alias("h")}))
              .Collect({.max_contexts = contexts});
      }
      throw std::logic_error("no such case");
    };
    const auto expected = [&] {
      auto runtime = Runtime::Make({1, 1, 64 << 20});
      Session session(runtime, 64 << 20);
      return SortedRows(collect(session, 1));
    }();
    CHECK(expected.size() == 10);
    for (const uint32_t threads : {1, 8}) {
      auto runtime = Runtime::Make({threads, 1, 64 << 20, directory, 64 << 20});
      Session session(runtime, limit_kib << 10);
      const auto result = [&] {
        NumericPartitionTestGuard guard(300, 1, 64);
        return collect(session, std::max(2u, threads));
      }();
      CHECK(SortedRows(result) == expected);
      const auto stats = runtime->stats();
      CHECK(stats.total_spilled_bytes > 1 << 20);  // The groups, not only a few rows of the sort.
      CHECK(stats.spilled_bytes == 0 && stats.working_live_bytes == 0 && std::filesystem::is_empty(directory));
    }
  }
}

void CheckNumericPartitionDiskTransitions(const std::filesystem::path& directory) {
  const Schema schema{{{"a", Type::Int64}, {"b", Type::Int64}, {"v", Type::Int64}}};
  struct VectorSource : BatchSource {
    explicit VectorSource(std::vector<Batch> input) : batches(std::move(input)) {}
    const Schema& schema() const override { return batches.front().schema(); }
    std::optional<Batch> Next() override {
      std::lock_guard lock(mu);
      if (next >= batches.size()) return {};
      return batches[next++];
    }
    void RequestCancel() noexcept override {}
    std::mutex mu;
    std::vector<Batch> batches;
    size_t next = 0;
  };
  auto make_batch = [&](size_t rows, auto fn) {
    std::vector<Cell> a(rows), b(rows), v(rows);
    for (size_t i = 0; i < rows; ++i) fn(i, a[i], b[i], v[i]);
    return FixtureBatch(schema, {std::move(a), std::move(b), std::move(v)});
  };
  auto run_baseline = [&](const std::vector<Batch>& batches, bool with_avg) {
    auto rt = Runtime::Make({1, 1, 32 << 20});
    Session session(rt, 32 << 20);
    auto source = session.FromSource(std::make_shared<VectorSource>(batches));
    if (with_avg) {
      return source.GroupBy({Col("a"), Col("b")},
                            {CountRows(), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("m")})
          .Collect({.max_contexts = 1});
    }
    return source.GroupBy({Col("a"), Col("b")}, {CountRows(), Col("v").Sum().Alias("s")})
        .Collect({.max_contexts = 1});
  };

  // Case 1: Activate direct integer partitioning with small buffers and flush
  // threshold, force repeated input flushes to disk, and follow unique keys
  // with repeats across flush boundaries.
  {
    std::vector<Batch> batches;
    constexpr size_t kBatchRows = 128;
    constexpr size_t kUniqueBatches = 4;
    for (size_t b = 0; b < 16; ++b) {
      batches.push_back(make_batch(kBatchRows, [&](size_t i, Cell& a, Cell& bcol, Cell& v) {
        const int64_t seq = static_cast<int64_t>(b * kBatchRows + i);
        const int64_t key = static_cast<int64_t>((b % kUniqueBatches) * kBatchRows + i);
        a = (key % 64 == 0) ? Cell{} : Cell{key};
        bcol = (key % 96 == 1) ? Cell{} : Cell{key % 7};
        v = (seq % 13 == 0) ? Cell{} : Cell{(seq % 29) - 14};
      }));
    }
    const auto expected = SortedRows(run_baseline(batches, false));
    auto rt = Runtime::Make({2, 2, 16 << 20, directory, 32 << 20});
    Session session(rt, 8 << 20);
    const auto actual = [&] {
      NumericPartitionTestGuard guard(1, 1, 16, 16 << 10, 0);
      return session.FromSource(std::make_shared<VectorSource>(batches))
          .GroupBy({Col("a"), Col("b")}, {CountRows(), Col("v").Sum().Alias("s")})
          .Collect({.max_contexts = 2});
    }();
    CHECK(NumericPartitionHooks().numeric_activations.load() == 1);
    CHECK(NumericPartitionHooks().input_flushes.load() >= 2);
    CHECK(rt->stats().total_spilled_bytes > 0);
    CHECK(SortedRows(actual) == expected);
    CHECK(rt->stats().spilled_bytes == 0 && rt->stats().working_live_bytes == 0 &&
          rt->stats().active_reserved_bytes == 0);
    CHECK(std::filesystem::is_empty(directory));
  }

  // Case 2: Keep input inside memory with direct integer partitioning, then
  // cap replay budget so buffered partitions fall back to disk at EOF.
  {
    std::vector<Batch> batches;
    for (size_t b = 0; b < 2; ++b) {
      batches.push_back(make_batch(32, [&](size_t i, Cell& a, Cell& bcol, Cell& v) {
        const int64_t key = static_cast<int64_t>(b * 32 + i);
        a = (key % 16 == 0) ? Cell{} : Cell{key};
        bcol = key & 3;
        v = key - 50;
      }));
    }
    for (size_t b = 0; b < 8; ++b) {
      batches.push_back(make_batch(64, [&](size_t i, Cell& a, Cell& bcol, Cell& v) {
        const int64_t key = static_cast<int64_t>(i < 32 ? i : 0);
        a = (key % 16 == 0) ? Cell{} : Cell{key};
        bcol = key & 3;
        v = ((b + i) % 11 == 0) ? Cell{} : Cell{static_cast<int64_t>((i % 17) - 8)};
      }));
    }
    const auto expected = SortedRows(run_baseline(batches, true));
    auto rt = Runtime::Make({2, 2, 16 << 20, directory, 32 << 20});
    Session session(rt, 8 << 20);
    const auto actual = [&] {
      NumericPartitionTestGuard guard(1, 1, 16, 0, 512);
      return session.FromSource(std::make_shared<VectorSource>(batches))
          .GroupBy({Col("a"), Col("b")},
                   {CountRows(), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("m")})
          .Collect({.max_contexts = 2});
    }();
    CHECK(NumericPartitionHooks().numeric_activations.load() == 1);
    CHECK(NumericPartitionHooks().input_flushes.load() == 0);
    CHECK(NumericPartitionHooks().buffered_disk_fallbacks.load() >= 1);
    CHECK(rt->stats().total_spilled_bytes > 0);
    CHECK(SortedRows(actual) == expected);
    CHECK(rt->stats().spilled_bytes == 0 && rt->stats().working_live_bytes == 0 &&
          rt->stats().active_reserved_bytes == 0);
    CHECK(std::filesystem::is_empty(directory));
  }
}

void CheckPrepareMergeHeadroomSpill(const std::filesystem::path& directory) {
  struct RadixThresholdGuard {
    size_t previous;
    explicit RadixThresholdGuard(size_t value)
        : previous(PartitionedGroupingActivationGroups().exchange(value, std::memory_order_relaxed)) {}
    ~RadixThresholdGuard() { PartitionedGroupingActivationGroups().store(previous, std::memory_order_relaxed); }
  };

  struct Case {
    size_t contexts, total_rows, batch_rows, num_keys, num_aggs;
    uint64_t limit;
    bool expect_parallel_merge;
  };
  // Both cases keep input below GroupMemoryPressure (8 contexts, 4 fixed-width
  // aggregates, parallel_flush active at 4 MiB/context -> 3/7 * limit = 13.71 MiB)
  // while exceeding MergeExceedsHeadroom at PrepareMerge across both 2x and 1.5x
  // vector growth:
  // - Serial merge (to_merge < 32,768): 32,776 rows in 372-row batches gives 7
  //   contexts 4,092 rows (<= 4,096) and 1 context 4,132 rows, then crosses
  //   32,768 -> 65,536 destination slots (~26.1 MiB peak vs <= 24.0 MiB ceiling).
  // - Parallel merge (to_merge >= 32,768): 96,000 rows in 800-row batches gives
  //   each context 12,000 rows (~24.5 MiB peak vs <= 23.0 MiB ceiling).
  const std::array cases{
      Case{8, 32776, 372, 26, 4, 32ULL << 20, false},
      Case{8, 96000, 800, 2, 4, 32ULL << 20, true},
  };

  for (const auto& tc : cases) {
    std::vector<Field> fields;
    std::vector<Expr> key_exprs;
    std::vector<Expr> agg_exprs;
    fields.reserve(tc.num_keys + tc.num_aggs);
    key_exprs.reserve(tc.num_keys);
    agg_exprs.reserve(tc.num_aggs);
    for (size_t k = 0; k < tc.num_keys; ++k) {
      const auto name = "k" + std::to_string(k);
      fields.push_back({name, Type::Int64, false, {}});
      key_exprs.push_back(Col(name));
    }
    for (size_t a = 0; a < tc.num_aggs; ++a) {
      const auto name = "v" + std::to_string(a);
      fields.push_back({name, Type::Int64, false, {}});
      agg_exprs.push_back(Col(name).Sum().Alias("s" + std::to_string(a)));
    }
    const Schema schema{std::move(fields)};
    const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(schema), key_exprs, agg_exprs));

    // Build small morsel-sized batches with hashed non-monotonic keys so
    // ordered merge shortcuts do not bypass MergeExceedsHeadroom and in-flight
    // ImportBatch charges stay tiny. Using Input(Table) makes input acquisition
    // completely synchronous (no I/O thread completion race during round-robin).
    auto build_ledger = std::make_shared<MemoryLedger>();
    auto build_budget = std::make_shared<QueryBudget>(build_ledger, 128ULL << 20);
    std::vector<Batch> batches;
    for (size_t row_cursor = 0; row_cursor < tc.total_rows;) {
      const size_t n = std::min(tc.batch_rows, tc.total_rows - row_cursor);
      std::vector<Column> cols;
      cols.reserve(tc.num_keys + tc.num_aggs);
      for (size_t k = 0; k < tc.num_keys; ++k) {
        auto buf = MutableBuffer::Allocate(build_budget, n * sizeof(int64_t));
        auto* out = reinterpret_cast<int64_t*>(buf.data());
        for (size_t i = 0; i < n; ++i) {
          const uint64_t id = static_cast<uint64_t>(row_cursor + i);
          out[i] = static_cast<int64_t>(((id * 2654435761ULL) ^ (k * 1000003ULL)) & 0xFFFFFFFFULL);
        }
        cols.push_back({std::move(buf).Freeze(), {}});
      }
      for (size_t a = 0; a < tc.num_aggs; ++a) {
        auto buf = MutableBuffer::Allocate(build_budget, n * sizeof(int64_t));
        auto* out = reinterpret_cast<int64_t*>(buf.data());
        for (size_t i = 0; i < n; ++i) {
          out[i] = static_cast<int64_t>(((row_cursor + i + a) % 19) + 1);
        }
        cols.push_back({std::move(buf).Freeze(), {}});
      }
      batches.push_back(MakeBatch(build_budget, schema, n, cols));
      row_cursor += n;
    }

    const size_t batch_count = batches.size();
    auto runtime = Runtime::Make({1, 2, tc.limit + (4ULL << 20), directory});
    Session session(runtime, tc.limit);

    auto input = std::make_shared<Input>(Table::FromBatches(schema, std::move(batches)));
    auto output = std::make_shared<OutputState>();
    output->ordered_output = false;
    output->max_buffered = 4;

    const size_t serial_before = PrepareMergeHooks().serial_headroom_spills.load(std::memory_order_relaxed);
    const size_t parallel_before = PrepareMergeHooks().parallel_headroom_spills.load(std::memory_order_relaxed);
    RadixThresholdGuard disable_radix(SIZE_MAX / 2);
    auto invoke = MakePipeline(input, plan, output, false, tc.contexts, tc.limit).invoke;

    // Runtime::Make({1, ...}) runs one CPU invocation at a time, so these plain
    // variables are accessed sequentially on the single CPU worker thread.
    bool round_robin = true;
    size_t morsels_fed = 0;
    size_t expected_ctx = 0;
    uint64_t spilled_after_input = UINT64_MAX;
    size_t rows_out = 0;
    uint64_t k0_xor = 0;
    std::vector<int64_t> total_sums(tc.num_aggs, 0);
    const auto query = RuntimeAccess::Start(
        session,
        [invoke = std::move(invoke), output, runtime, contexts = tc.contexts, batch_count,
         num_keys = tc.num_keys, num_aggs = tc.num_aggs, &round_robin, &morsels_fed, &expected_ctx,
         &spilled_after_input, &rows_out, &k0_xor, &total_sums](QueryState& state, size_t index) {
          if (round_robin && index != expected_ctx) return InvokeResult::Waiting;
          const auto res = invoke(state, index);
          if (round_robin) {
            ++morsels_fed;
            if (res != InvokeResult::Ready || morsels_fed == batch_count) {
              if (morsels_fed == batch_count) {
                spilled_after_input = runtime->stats().total_spilled_bytes;
              }
              round_robin = false;
              state.Wake();
            } else {
              expected_ctx = (expected_ctx + 1) % contexts;
              state.Wake();
            }
          }
          while (true) {
            std::optional<Batch> taken;
            bool wake = false;
            bool done = false;
            {
              std::lock_guard lock(output->mutex);
              taken = output->TakeBatch(&wake);
              done = !taken && output->finished;
            }
            if (wake) state.Wake();
            if (!taken) {
              if (done) {
                state.Wake();
                return InvokeResult::Finished;
              }
              break;
            }
            rows_out += taken->num_rows();
            const auto cols = Columns(*taken);
            const auto& k0 = cols[0];
            for (uint64_t r = 0; r < taken->num_rows(); ++r) {
              int64_t key = 0;
              std::memcpy(&key, k0.values.data() + (k0.offset + r) * sizeof(key), sizeof(key));
              k0_xor ^= static_cast<uint64_t>(key);
            }
            for (size_t a = 0; a < num_aggs; ++a) {
              const auto& col = cols[num_keys + a];
              for (uint64_t r = 0; r < taken->num_rows(); ++r) {
                int64_t v = 0;
                std::memcpy(&v, col.values.data() + (col.offset + r) * sizeof(v), sizeof(v));
                total_sums[a] += v;
              }
            }
          }
          return res;
        },
        {}, {}, tc.contexts);
    query->Wait();

    uint64_t expected_k0_xor = 0;
    std::vector<int64_t> expected_sums(tc.num_aggs, 0);
    for (size_t i = 0; i < tc.total_rows; ++i) {
      expected_k0_xor ^= (static_cast<uint64_t>(i) * 2654435761ULL) & 0xFFFFFFFFULL;
      for (size_t a = 0; a < tc.num_aggs; ++a) {
        expected_sums[a] += static_cast<int64_t>(((i + a) % 19) + 1);
      }
    }
    CHECK(rows_out == tc.total_rows);
    CHECK(k0_xor == expected_k0_xor);
    CHECK(total_sums == expected_sums);
    // Input must finish without spilling; PrepareMerge's MergeExceedsHeadroom
    // check must then trigger the serial or parallel headroom spill within budget.
    CHECK(morsels_fed == batch_count);
    CHECK(spilled_after_input == 0);
    const size_t serial_delta =
        PrepareMergeHooks().serial_headroom_spills.load(std::memory_order_relaxed) - serial_before;
    const size_t parallel_delta =
        PrepareMergeHooks().parallel_headroom_spills.load(std::memory_order_relaxed) - parallel_before;
    CHECK(serial_delta == (tc.expect_parallel_merge ? 0u : 1u));
    CHECK(parallel_delta == (tc.expect_parallel_merge ? 1u : 0u));
    const auto stats = runtime->stats();
    CHECK(stats.total_spilled_bytes > 0);
    CHECK(stats.peak_working_bytes <= tc.limit);
    CHECK(stats.spilled_bytes == 0 && stats.working_live_bytes == 0 &&
          stats.active_reserved_bytes == 0 && stats.held_bytes == 0);
    CHECK(std::filesystem::is_empty(directory));
  }
}
#endif

#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
// One context may fill most of its limit with groups by strings if they go to a
// top-K. These tables pass the quarter of the limit at which any other grouping
// by strings goes to disk. Every query must finish within its limit.
//
// The engine works with shares of the limit, so the sizes below are 64ths of it
// and a small limit tests the same rules with less data. Two bounds do not shrink
// with it: a key over 16 KiB is always long, and an operation in an expression
// reserves room for 32,768 rows, about 4 MiB. So with a much smaller limit most
// cases would spill for lack of room and no longer test their own rule. The cases
// that stay in memory leave too little room for a text column counted twice.
//
// Together they write far more than all other checks, and some machines have slow disks. So each half of the cases is a
// test of its own, `half` 0 or 1.
void CheckLargeTable(const std::filesystem::path& directory, size_t half) {
  constexpr size_t mib = 1 << 20;
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 30);
  const auto name = [](size_t i, size_t bytes) {
    auto key = std::to_string(1'000'000 + i);
    key.resize(bytes, 'x');
    return key;
  };
  // A longer key, after other keys of `after` 64ths of the limit. Its length is `size` 64ths and `bytes`.
  struct Extra { size_t after, size; int64_t bytes = 0; };
  struct Case {
    size_t size;
    std::vector<Extra> extra;
    std::vector<Expr> keys;
    bool spills;
    std::vector<SortKey> order{{"n", true}};
    std::vector<Expr> more{};
    std::optional<Expr> filter{};
    bool stage_before = false;
    size_t rows = 5;
    size_t batch = 8;
    uint8_t offset_width = 4;
    size_t length = 15'000;
    size_t limit = 16 * mib;
  };
  const std::vector<Expr> k{Col("k")}, computed{Col("k"), Col("v").Multiply(Lit(int64_t{0})).Alias("z")};
  std::vector<Expr> copies, numbers;
  for (int i = 0; i < 5; ++i) copies.push_back(Col("k").Alias("k" + std::to_string(i)));
  for (int i = 0; i < 4; ++i) {
    const auto n = std::to_string(i);
    for (const auto& e : {Col("v").Sum().Alias("s" + n), Col("v").Min().Alias("i" + n), Col("v").Max().Alias("a" + n)}) numbers.push_back(e);
  }
  size_t index = 0;
  for (const auto& test : {
           Case{.size = 30, .keys = k, .spills = false, .batch = 10},
           // The room for expressions fits beside small batches of text, but not beside large ones.
           Case{.size = 24, .keys = computed, .spills = false, .batch = 1},
           Case{.size = 24, .keys = computed, .spills = true, .batch = 20},
           Case{.size = 24, .keys = k, .spills = false, .more = {Col("v").Sum().Alias("s"), Col("k").Length().Max().Alias("l")}},
           Case{.size = 20, .keys = k, .spills = false, .filter = Col("k").Length().NotEqual(Lit(int64_t{0})), .batch = 4, .limit = 24 * mib},
           // Below a quarter of the limit no table goes to disk, also if it may not grow large.
           Case{11, {}, {Col("k").Lower()}, false},
           // A quarter of the limit stays free for the rest of the query.
           Case{.size = 40, .keys = k, .spills = true, .batch = 1},
           // Short keys take less room than the arrays beside them, which need more when they double.
           Case{.size = 5, .keys = k, .spills = true, .more = numbers, .batch = 1, .length = 30},
           // The keys of one group are long together, even if each alone is not.
           Case{.size = 23, .keys = {copies[0], copies[1]}, .spills = true, .batch = 1, .length = 12'000},
           Case{90, {}, k, true},
           // A flush takes copies of its longest key. They must fit beside the table.
           Case{22, {{0, 28}}, k, true},
           Case{33, {{31, 16}}, k, true},
           Case{33, {{31, 4, -1}}, copies, true},
           // This key is shorter than 1/1024 of the limit, but longer than 16 KiB.
           Case{.size = 24, .extra = {{1, 0, 20'000}}, .keys = k, .spills = true, .limit = 24 * mib},
           // These may need more room than a large table leaves.
           Case{24, {}, k, true, {{"n", true}, {"k", false}}},
           Case{24, {}, {Col("k").Lower()}, true},
           Case{.size = 24, .keys = k, .spills = true, .more = {Col("k").Concat(Col("k")).Length().Max().Alias("l")}},
           Case{.size = 24, .keys = k, .spills = true, .more = {Col("k").Max().Alias("l")}},
           Case{.size = 24, .keys = k, .spills = true, .filter = Col("k").Lower().Length().NotEqual(Lit(int64_t{0}))},
           Case{.size = 24, .keys = k, .spills = true, .stage_before = true},
           Case{.size = 24, .keys = k, .spills = true, .rows = 200},
           // A second string column can take as much again, and wide offsets more.
           Case{.size = 22, .keys = k, .spills = true, .more = {Col("w").Length().Max().Alias("l")}, .batch = 10},
           Case{.size = 24, .keys = k, .spills = true, .offset_width = 8},
           // One constant can be copied into every group that comes out.
           Case{.size = 24, .keys = {Col("k"), LitBinary("c").Alias("c")}, .spills = true, .length = 7'000},
           Case{.size = 24, .keys = k, .spills = true, .batch = 64}}) {
    if (index++ % 2 != half) continue;
    const size_t limit = test.limit, part = limit / 64;
    const auto previous = LargestTextBatch().exchange(test.batch * part);
    const Schema schema{{{"k", test.offset_width == 8 ? Type::LargeUtf8() : Type::Utf8, false, {}},
                         {"v", Type::Int64, false, {}}, {"w", Type::Utf8, false, {}}}, {}};
    // Every key comes once, and then the first five come again, up to five times.
    const size_t length = test.length, others = test.size * part / length;
    std::vector<std::string> keys;
    for (size_t i = 0; i < others; ++i) {
      for (const auto& extra : test.extra)
        if (extra.after * part / length == i) keys.push_back(name(others + i, extra.size * part + extra.bytes));
      keys.push_back(name(i, length));
    }
    for (size_t i = 0; i < 5; ++i) for (size_t n = i; n < 5; ++n) keys.push_back(name(i, length));
    std::vector<Batch> batches;
    const size_t step = std::max<size_t>(16, part / length / 2);
    for (size_t first = 0; first < keys.size(); first += step) {
      const auto rows = std::min(step, keys.size() - first);
      const auto text = MakeStrings(budget, rows, test.offset_width, [&](size_t i) -> StringValue { return keys[first + i]; });
      const auto word = MakeStrings(budget, rows, 4, [&](size_t) -> StringValue { return "word"; });
      std::vector<Cell> values;
      for (size_t i = 0; i < rows; ++i) values.push_back(int64_t(first + i));
      const auto numbers = FixtureBatch(Schema{{schema.fields[1]}, {}}, {values});
      batches.push_back(MakeBatch(budget, schema, rows, std::array{text, Columns(numbers)[0], word}));
    }
    auto runtime = Runtime::Make({1, 1, 2 * limit, directory, 1 << 30});
    {
      Session session(runtime, limit);
      auto input = session.FromTable(Table::FromBatches(schema, std::move(batches)));
      if (test.stage_before) input = input.Limit(1 << 20);
      if (test.filter) input = input.Filter(*test.filter);
      std::vector<Expr> values{CountRows().Alias("n")};
      values.insert(values.end(), test.more.begin(), test.more.end());
      const auto result = input.GroupBy(test.keys, values).Sort(test.order).Limit(test.rows)
          .Collect({.max_contexts = 1, .profile = true});
      // The sort of many groups can spill too, and would hide a table that did not.
      const auto profile = result.profile();
      const auto group = std::ranges::find(profile->operators, "GroupBy", &OperatorProfile::name);
      CHECK(group != profile->operators.end() && (group->spill_bytes_written > 0) == test.spills);
      auto counts = Values(result, test.keys.size());
      CHECK(counts.size() == test.rows);
      counts.resize(5);
      CHECK(counts == (std::vector<Cell>{6, 5, 4, 3, 2}));
      size_t row = 0;
      for (const auto& batch : result.batches())
        for (size_t r = 0; r < batch.num_rows() && row < 5; ++r) CHECK(StringAt(Columns(batch)[0], r) == name(row++, length));
    }
    LargestTextBatch().store(previous);
    const auto stats = runtime->stats();
    CHECK(stats.peak_working_bytes <= limit && stats.working_live_bytes == 0 && stats.spilled_bytes == 0);
  }
  CHECK(std::filesystem::is_empty(directory));
}
#endif

void CheckGroupReplay(const std::shared_ptr<MemoryLedger>& ledger) {
  const Schema schema{{{"a", Type::Int64}, {"b", Type::Int64}, {"v", Type::Int64}}};
  const auto plan = BindGroupBy(BindInput(schema), {Col("a"), Col("b")},
      {CountRows(), Col("v").Sum().Alias("s"), Col("v").Avg().Alias("a_mean")});
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  KernelScratch scratch(&resource);
  const auto& frame = GroupState::SpillSchema(plan);
  SpillFile output(ledger);
  // Null is distinct from zero in either lane. The repeated pair crosses
  // frames, first with a short total and then with a full accumulator.
  for (const auto& input : {
           FixtureBatch(schema, {{{}, 0, INT64_MIN, 0}, {0, {}, 7, 0}, {1, {}, 1, -3}}, 2, true),
           FixtureBatch(schema, {{INT64_MIN, {}, 0}, {7, 0, {}}, {INT64_MAX, -2, {}}})}) {
    GroupState groups(&resource, plan, &resource);
    AccumulateGroups(scratch, plan, Columns(input), 0, input.num_rows(), {}, groups);
    size_t pos = 0;
    while (pos < groups.size()) {
      auto batch = groups.EncodePartials(budget, frame, pos, 4, 80);
      CHECK(batch.num_rows() > 0);
      SpillWriter::Write(output, batch, budget);
    }
  }
  SpillFile file(std::move(output));
  CHECK(file.rows() == 7);
  // The integer sum wraps, but the average divides the wide total.
  // Values reads a floating-point column as its bits.
  const std::vector<std::vector<Cell>> expected{
      {{}, 0, 2, -1, std::bit_cast<int64_t>(-0.5)},
      {INT64_MIN, 7, 2, INT64_MIN, std::bit_cast<int64_t>(0x1p62)},
      {0, {}, 2, {}, {}},
      {0, 0, 1, -3, std::bit_cast<int64_t>(-3.0)}};
  // A tight allowance leaves the table to grow as keys arrive.
  for (auto allowance : {64, 4096}) {
    GroupState merged(&resource, plan, &resource);
    merged.ReserveReplay(file.rows(), allowance);
    SpillReader reader;
    while (auto batch = reader.Next(file, frame, budget)) merged.MergePartials(*batch);
    merged.DropLookup();
    auto result = Table::FromBatches(plan.schema, {ReduceGroups(budget, &resource, plan, merged, 0, merged.size())});
    std::vector<std::vector<Cell>> rows(result.num_rows());
    for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
      auto values = Values(result, c);
      for (size_t r = 0; r < rows.size(); ++r) rows[r].push_back(values[r]);
    }
    std::sort(rows.begin(), rows.end());
    CHECK(rows == expected);
  }
}

void CheckFixedWidths(const std::shared_ptr<MemoryLedger>& ledger,
                      const std::shared_ptr<QueryBudget>& budget) {
  const auto decimal = Type::Decimal128(16, 2);
  Schema schema{{{"i32", Type::Int32}, {"i64", Type::Int64}, {"double", Type::Float64},
                 {"date", Type::Date32}, {"naive", Type::TimestampUs()}, {"utc", Type::TimestampUtc()},
                 {"decimal", decimal}, {"short_decimal", decimal}, {"long_decimal", decimal}}};
  const std::array<uint64_t, 8> words{0, 0x7ff8000000001234ULL, 0x8000000000000000ULL,
                                      17, 19, UINT64_MAX, 31, 37};
  auto values = Buffer::Copy(budget, std::as_bytes(std::span(words)));
  const std::array bits{std::byte{0x06}};
  auto validity = Buffer::Copy(budget, bits);
  std::array<Column, 9> columns;
  columns.fill({values, validity, 1});
  columns[7].value_width = 4;
  columns[8].value_width = 8;
  SpillFile file(ledger);
  SpillWriter::Write(file, MakeSinkBatch(budget, schema, 3, columns), budget);
  auto output = SpillReader{}.Next(file, schema, budget);
  CHECK(output && output->schema() == schema && output->num_rows() == 3);
  for (size_t c = 0; c < columns.size(); ++c) {
    const auto& column = Columns(*output)[c];
    CHECK(column.offset == 0 && column.value_width == columns[c].value_width);
    const auto width = column.value_width ? column.value_width : ValueBitWidth(schema.fields[c].type)/8;
    CHECK(column.values.size() == 3 * width);
    CHECK(std::memcmp(column.values.data(), values.data() + width, 3 * width) == 0);
    CHECK((uint8_t(column.validity.data()[0]) & 7) == 3);
  }
}
// Assigning over a file closes it, and its bytes no longer count as spilled.
void CheckMoveAssignment(const std::shared_ptr<MemoryLedger>& ledger, const std::shared_ptr<QueryBudget>& budget) {
  Schema schema{{{"value", Type::Int64}}};
  const auto write = [&](SpillFile& file, std::vector<int64_t> values) {
    std::array columns{Column{Buffer::Copy(budget, std::as_bytes(std::span(values)))}};
    SpillWriter::Write(file, MakeBatch(budget, schema, values.size(), columns), budget);
  };
  {
    SpillFile file(ledger);
    write(file, {1, 2, 3, 4, 5});
    {
      SpillFile other(ledger);
      write(other, {7, 8});
      const auto bytes = other.size();
      file = std::move(other);
      CHECK(ledger->stats().spilled_bytes == bytes);
      CHECK(file.size() == bytes && file.rows() == 2);
    }
    // The end of `other` must not close the file that it gave away.
    auto output = SpillReader{}.Next(file, schema, budget);
    const std::array<int64_t, 2> expected{7, 8};
    CHECK(output && output->num_rows() == 2);
    CHECK(std::memcmp(Columns(*output)[0].values.data(), expected.data(), sizeof(expected)) == 0);
  }
  CHECK(ledger->stats().spilled_bytes == 0);
}
// One call returns the consecutive frames that cover the target, in order.
void CheckFrameBatches(const std::shared_ptr<MemoryLedger>& ledger) {
  const Schema schema{{{"x", Type::Int64, false}}};
  auto frame = [&](const std::shared_ptr<QueryBudget>& budget, int64_t first, size_t rows) {
    std::vector<int64_t> values(rows);
    for (size_t i = 0; i < rows; ++i) values[i] = first + int64_t(i);
    std::array columns{Column{Buffer::Copy(budget, std::as_bytes(std::span(values)))}};
    return MakeSinkBatch(budget, schema, rows, columns);
  };
  auto first_value = [](const Batch& batch) {
    int64_t value;
    std::memcpy(&value, Columns(batch)[0].values.data(), sizeof(value));
    return value;
  };
  {
    auto budget = std::make_shared<QueryBudget>(ledger, 64 * 1024);
    SpillFile file(ledger);
    constexpr size_t count = 50, rows = 16;
    for (size_t i = 0; i < count; ++i) SpillWriter::Write(file, frame(budget, int64_t(i * rows), rows), budget);
    const auto frame_bytes = file.size() / count;
    for (const uint64_t target : {uint64_t{1}, 4 * frame_bytes, 2 * file.size()}) {
      SpillReader reader;
      std::pmr::vector<Batch> frames;
      size_t calls = 0, seen = 0;
      for (;;) {
        frames.clear();
        reader.Next(file, schema, budget, target, frames);
        if (frames.empty()) break;
        ++calls;
        // Every call but the last covers the target.
        CHECK(frames.size() * frame_bytes >= target || seen + frames.size() == count);
        for (const auto& batch : frames) {
          CHECK(batch.num_rows() == rows && first_value(batch) == int64_t(seen * rows));
          ++seen;
        }
      }
      CHECK(seen == count);
      CHECK(calls == (target == 1 ? count : target == 4 * frame_bytes ? (count + 3) / 4 : 1));
    }
    // A failed frame discards the entire run, including its replay bound.
    ledger->max_spill_bytes = file.size() + frame_bytes - 1;
    try {
      SpillWriter::Write(file, frame(budget, 0, rows), budget);
      CHECK(false);
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
    CHECK(!file.rows() && !file.size() && !ledger->stats().spilled_bytes);
    ledger->max_spill_bytes = 0;
  }
  {
    // Two frames fit the budget and the third does not. The third is left for
    // the next call; a first frame that does not fit still fails.
    constexpr size_t rows = 3000;
    auto writer = std::make_shared<QueryBudget>(ledger, 1024 * 1024);
    SpillFile file(ledger);
    for (size_t i = 0; i < 3; ++i) SpillWriter::Write(file, frame(writer, int64_t(i * rows), rows), writer);
    auto budget = std::make_shared<QueryBudget>(ledger, 64 * 1024);
    SpillReader reader;
    std::pmr::vector<Batch> frames;
    reader.Next(file, schema, budget, file.size(), frames);
    CHECK(frames.size() == 2 && first_value(frames[1]) == int64_t(rows));
    try {
      std::pmr::vector<Batch> more;
      reader.Next(file, schema, budget, file.size(), more);
      CHECK(false);
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
    frames.clear();
    reader.Next(file, schema, budget, file.size(), frames);
    CHECK(frames.size() == 1 && frames[0].num_rows() == rows && first_value(frames[0]) == int64_t(2 * rows));
    frames.clear();
    reader.Next(file, schema, budget, file.size(), frames);
    CHECK(frames.empty());
  }
}
}  // namespace

// Without arguments, all checks but those of large tables: `large-table 0` and `large-table 1`.
int main(int argc, char** argv) {
  try {
    auto ledger = std::make_shared<MemoryLedger>();
    auto path = std::filesystem::canonical(std::filesystem::temp_directory_path()) / "quixote-spill-test-XXXXXX";
    auto name = path.string();
    CHECK(mkdtemp(name.data()));
    ledger->spill = std::make_shared<SpillDirectory>(name);
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
    if (argc == 3 && argv[1] == std::string_view("large-table")) {
      CheckLargeTable(name, argv[2] == std::string_view("1"));
      CHECK(std::filesystem::remove(name));
      return 0;
    }
#endif
    CHECK(argc == 1);
    auto budget = std::make_shared<QueryBudget>(ledger, 64 * 1024);
    CheckFixedWidths(ledger, budget);
    CheckMoveAssignment(ledger, budget);
    CheckNarrowOperands(ledger);
    CheckLargeAveragePartials(ledger);
    CheckNumericPartitions(ledger);
#if !defined(QUIXOTE_EXPERIMENTAL_ACERO_GROUPING)
    CheckBufferedReplay(name);
    CheckPartitionTopK(name);
    CheckNumericPartitionDiskTransitions(name);
    CheckRowsThatWait(name);
    CheckGroupsThatStay(name);
    CheckPrepareMergeHeadroomSpill(name);
#endif
    CheckGroupReplay(ledger);
    CHECK(ledger->stats().spilled_bytes == 0 && ledger->stats().working_live_bytes == 0);
    CheckFrameBatches(ledger);
    Schema schema{{{"flag", Type::Boolean}, {"payload", Type::Binary()}}};
    const std::array bits{std::byte{0xa6}, std::byte{0x01}};
    auto flags = Buffer::Copy(budget, bits);
    std::array columns{Column{flags, flags, 2}, MakeStrings(budget, 9, 4, [](size_t i) -> StringValue {
      if (i % 3 == 1) return {};
      return i % 3 ? std::string_view("\0\xff", 2) : std::string_view{};
    })};
    columns[1].offset = 2;
    auto input = MakeBatch(budget, schema, 7, columns);
    auto empty = MakeBatch(budget, schema, 0, columns);
    {
      SpillFile file(ledger);
      SpillWriter::Write(file, empty, budget);
      SpillWriter::Write(file, input, budget);
      CHECK(std::filesystem::is_empty(name));
      SpillReader reader;
      CHECK(reader.Next(file, schema, budget)->num_rows() == 0);
      auto result = reader.Next(file, schema, budget);
      CHECK(result && result->num_rows() == 7);
      auto output = Columns(*result);
      CHECK(output[0].offset == 0 && output[1].offset == 0);
      CHECK((uint8_t(output[0].values.data()[0]) & 127) == (0x1a6 >> 2));
      CHECK(output[0].validity.data()[0] == output[0].values.data()[0]);
      for (size_t i = 0; i < 7; ++i)
        CHECK(StringAt(output[1], i) == StringAt(columns[1], i));
      CHECK(!reader.Next(file, schema, budget));
      // Corrupt the magic, the last payload byte, and the stored checksum.
      for (const auto index : {uint64_t{0}, file.size() - 9, file.size() - 1}) {
        SpillFile corrupt(ledger);
        auto data = MutableBuffer::Allocate(budget, file.size());
        file.Read(0, {data.data(), data.size()});
        data.data()[index] ^= std::byte{1};
        corrupt.Append({data.data(), data.size()});
        SpillReader check;
        try {
          while (check.Next(corrupt, schema, budget)) {}
          CHECK(false);
        } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
      }
      const auto size = file.size();
      ledger->max_spill_bytes = size + 1;
      try {
        file.Append(bits);
        CHECK(false);
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
      file.Append(std::span(bits).first(1));
      try {
        reader.Next(file, schema, budget);
        CHECK(false);
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
      CHECK(ledger->stats().spilled_bytes == size+1);
    }
    CHECK(ledger->stats().spilled_bytes == 0);
    CHECK(ledger->stats().peak_spilled_bytes > 0);
    CHECK(ledger->stats().peak_spilled_bytes < ledger->stats().total_spilled_bytes);
    CHECK(std::filesystem::remove(name));
    // The runtime still owns the open directory, but it can no longer create a file.
    try {
      SpillFile missing(ledger);
      CHECK(false);
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
