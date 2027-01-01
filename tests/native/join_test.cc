// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <deque>
#include <future>
#include <latch>
#include <limits>
#include <numeric>
#include <semaphore>
#include <thread>
#include "run_test.h"
#include "test_platform.h"
#include <utility>
#include "array_fixture.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime_factory.h"
#include "runtime_filter.h"
#include "shared_subplan.h"
#include "sink.h"
#include "quixote/query.h"
#include "string_ops.h"
#include "utf8.h"

using namespace quixote;

namespace {
using namespace quixote::detail;
using namespace std::chrono_literals;

void RepeatedStringOffsets() {
  // Exercise the signed 32-bit boundary with offset metadata alone.
  constexpr auto max = std::numeric_limits<int32_t>::max();
  constexpr auto half = max / 2;
  const std::array<int32_t, 3> offsets{0, half, half + 1};
  const std::array<uint32_t, 4> rows{1, 0, 0, 1};
  std::array<int32_t, 5> ends{};
  const auto* source = std::as_bytes(std::span(offsets)).data();
  GatherStringOffsets(source, std::span(rows).first(3), ends.data());
  CHECK(ends[0] == 0 && ends[1] == 1 && ends[2] == half + 1 && ends[3] == max);
  try {
    GatherStringOffsets(source, rows, ends.data());
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::ResourceLimit);
    return;
  }
  CHECK(false);
}

class BlockingBuild final : public BatchSource {
 public:
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    entered.set_value();
    release.wait();
    throw EngineError(ErrorCode::IO, "build read stopped");
  }
  void RequestCancel() noexcept override { if (!stopped.exchange(true)) release.count_down(); }
  std::promise<void> entered;
  std::latch release{1};
  std::atomic<bool> stopped{false};
 private:
  const Schema schema_{{{"k", Type::Int64, false, {}}}, {}};
};

void ConsecutiveBuildWithinBudget() {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  // Consecutive keys need 1.8 MiB with libstdc++ and 2.2 MiB with MSVC's 1.5x vector
  // growth; a general hash build needs over 6 MiB.
  Session session(runtime, 5 << 19);
  std::vector<Cell> keys;
  for (int i = 0; i < 100000; ++i) keys.emplace_back(i - 50000);
  auto build = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys})}));
  auto probe = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {{49999, -50000, 0, 50000}})}));
  auto result = probe.Join(build, {"k"}, {"k"}, JoinType::Left).Collect();
  CHECK(Values(result, 1) == (std::vector<Cell>{49999, -50000, 0, {}}));
}

void OverlappingFilterWords() {
  // Both inserts cross word boundaries and revisit bits set by the other.
  const std::array<int64_t, 9> keys{-73, -72, -72, -10, -9, 54, 55, -10, 56};
  RuntimeFilter filter(-73, 56, keys.size(), 64, std::pmr::new_delete_resource());
  const auto first = filter.InsertRangeAtomic(std::span(keys).first(6));
  const auto second = filter.InsertRangeAtomic(std::span(keys).subspan(4));
  CHECK(first == 5 && second == 2);
  CHECK(filter.InsertRangeAtomic(keys) == 0);
  CHECK(filter.InsertRangeAtomic({}) == 0);
  const std::array<int64_t, 4> outside{INT64_MIN, -74, 57, INT64_MAX};
  CHECK(filter.InsertRangeAtomic(outside) == 0);
  filter.AddDistinct(first + second);
  CHECK(!filter.covers(-73, 56));
  auto check = [&]<class T>() {
    std::array<T, 65> values{};
    for (size_t i = 1; i < values.size(); ++i)
      values[i] = std::array<T, 8>{-74, -73, -71, -10, -9, 53, 56, 57}[(i - 1) % 8];
    const auto* data = std::as_bytes(std::span(values).subspan(1)).data();
    for (unsigned n = 1; n <= 64; ++n) {
      const auto expected = UINT64_C(0x5a5a5a5a5a5a5a5a) & (UINT64_MAX >> (64 - n));
      CHECK(RuntimeMaskScalar(filter, data, sizeof(T), n) == expected);
      CHECK(filter.Mask(data, sizeof(T), n) == expected);
    }
  };
  check.operator()<int32_t>();
  check.operator()<int64_t>();
}

void CollidingIntegerKeys() {
  // Multiplication by the integer hash multiplier maps these three keys to
  // 0, 1 and 2. They have the same high 32 bits used by the SwissTable.
  constexpr int64_t k = 614540362697595703;
  const Schema schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto right = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{k, 0}, {10, 20}}), FixtureBatch(schema, {{0, k}, {30, 40}})}));
  auto left = session.FromTable(Table::FromBatches(schema, {
      FixtureBatch(schema, {{0, 2 * k, k}, {1, 2, 3}})}));
  auto result = left.Join(right, {"k"}, {"k"}, JoinType::Left).Collect({.profile = true});
  CHECK(Values(result, 3) == (std::vector<Cell>{20, 30, {}, 10, 40}));
  const auto profile = result.profile();
  CHECK(profile);
  const auto op = std::ranges::find(profile->operators, "HashJoin", &OperatorProfile::name);
  CHECK(op != profile->operators.end() && op->build_rows == 4 && op->probe_rows == 3);
  for (auto phase : {"HashJoin.Build", "HashJoin.Probe"})
    CHECK(std::ranges::any_of(profile->spans, [&](const TraceSpan& span) {
      return span.operator_id == op->id && span.name == phase && span.rows > 0;
    }));
  CHECK(op->spill_bytes_written == 0 && op->spill_ns == 0);
}

void GatherAcrossBuildBatchBoundaries() {
  const Schema schema{{{"key", Type::Int64, true, {}}, {"value", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  const std::vector<Cell> filler(16384, 99);
  std::vector<Batch> batches(64, FixtureBatch(schema, {filler, filler}));
  batches.push_back(FixtureBatch(schema, {{}, {}}));
  batches.push_back(FixtureBatch(schema, {{INT64_MIN, 7}, {11, {}}}, 3, true));
  batches.push_back(FixtureBatch(schema, {{7, INT64_MAX}, {22, 33}}, 5, true));
  auto right = session.FromTable(Table::FromBatches(schema, std::move(batches)));
  std::vector<Cell> keys, ids, expected_keys, expected_ids, expected_values;
  for (int i = 0; i < 9; ++i) {
    keys.insert(keys.end(), {INT64_MAX, 7, {}, INT64_MIN});
    ids.insert(ids.end(), {1, 2, 3, 4});
    expected_ids.insert(expected_ids.end(), {1, 2, 2, 3, 4});
    expected_keys.insert(expected_keys.end(), {INT64_MAX, 7, 7, {}, INT64_MIN});
    expected_values.insert(expected_values.end(), {33, {}, 22, {}, 11});
  }
  auto left = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys, ids})}));
  auto result = left.Join(right, {"key"}, {"key"}, JoinType::Left).Collect();
  CHECK(Values(result, 1) == expected_ids);
  CHECK(Values(result, 2) == expected_keys);
  CHECK(Values(result, 3) == expected_values);
}

void CancelDuringBuild() {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto source = std::make_shared<BlockingBuild>();
  auto left = session.FromTable(Table::FromBatches(source->schema(),
      {FixtureBatch(source->schema(), {{2}})}));
  auto stream = left.Join(session.FromSource(source), {"k"}, {"k"}).Stream();
  CHECK(source->entered.get_future().wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  session.Cancel();
  bool cancelled = false;
  try { (void)stream.Next(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && source->stopped);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Both build reads must be in flight while the probe stays unopened.
void ConcurrentNestedBuilds() {
  auto runtime = MakeTestRuntime({4, 2, 16 << 20});
  Session session(runtime, 8 << 20);
  auto probe = std::make_shared<BlockingBuild>();
  auto inner = std::make_shared<BlockingBuild>();
  auto outer = std::make_shared<BlockingBuild>();
  auto stream = session.FromSource(probe)
      .Join(session.FromSource(inner), {"k"}, {"k"}, JoinType::LeftSemi)
      .Join(session.FromSource(outer), {"k"}, {"k"}, JoinType::LeftSemi).Stream();
  const auto outer_read = outer->entered.get_future().wait_for(3s);
  const auto inner_read = inner->entered.get_future().wait_for(3s);
  const auto probe_read = probe->entered.get_future().wait_for(0s);
  session.Cancel();
  bool cancelled = false;
  try { (void)stream.Next(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(outer_read == std::future_status::ready && inner_read == std::future_status::ready);
  CHECK(probe_read == std::future_status::timeout && !probe->stopped);
  CHECK(cancelled && inner->stopped && outer->stopped);
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// A one-shot source makes a second execution observable even if both
// branches would otherwise return the same values.
void SharedInput(size_t threads) {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  struct Source final : BatchSource {
    explicit Source(Batch data) : batch(std::move(data)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (++reads <= 64) return batch;
      if (fail) throw EngineError(ErrorCode::IO, "shared input failed");
      return {};
    }
    void RequestCancel() noexcept override {}
    Batch batch;
    size_t reads = 0;
    bool fail = false;
  };
  auto runtime = MakeTestRuntime({threads, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const auto batch = FixtureBatch(schema, {std::vector<Cell>(512, 2)});
  auto make_query = [&](const auto& source) {
    auto shared = session.FromSource(source).Filter(Col("k").Greater(Lit(int64_t{0})));
    auto sum = shared.Select({Col("k").Sum().Alias("s")});
    return shared.Join(sum, {}, {}, JoinType::Cross);
  };
  auto source = std::make_shared<Source>(batch);
  {
    auto result = make_query(source).Collect();
    CHECK(result.num_rows() == 32768 && source->reads == 65);
    for (auto value : Values(result, 1)) CHECK(value == 65536);
  }
  for (bool fail : {false, true}) {
    auto failing = std::make_shared<Source>(batch);
    failing->fail = fail;
    bool caught = false;
    try { make_query(failing).Collect({.memory_limit = fail ? 32U << 20 : 64U << 10}); }
    catch (const EngineError& e) {
      caught = fail ? e.code() == ErrorCode::IO && std::string(e.what()) == "shared input failed"
                    : e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(caught && failing->reads >= 2 && runtime->stats().working_live_bytes == 0 &&
          runtime->stats().active_reserved_bytes == 0);
  }
  auto blocked = std::make_shared<BlockingBuild>();
  auto shared = session.FromSource(blocked).Filter(Col("k").Greater(Lit(int64_t{0})));
  auto stream = shared.Join(shared, {"k"}, {"k"}).Stream();
  CHECK(blocked->entered.get_future().wait_for(2s) == std::future_status::ready);
  session.Cancel();
  bool cancelled = false;
  try { (void)stream.Next(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && blocked->stopped && runtime->stats().active_reserved_bytes == 0 &&
        runtime->stats().working_live_bytes == 0);
}

// A relation that one query reads twice is evaluated once whenever a second read could
// give different rows. The profile lists an operator once for each time it runs.
void RepeatedSubplanEvaluatedOnce(size_t threads) {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"f", Type::Float64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({threads, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  std::vector<Cell> keys, values;
  for (int64_t i = 0; i < 700; ++i) {
    keys.push_back(i % 7);
    values.push_back(i);
  }
  const Schema ints{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto batch = FixtureBatch(ints, {keys, values});
  auto table = session.FromTable(Table::FromBatches(ints, {batch}));
  // Whether the query returns `expected` rows and ran the named operator once on `rows_in` rows.
  auto once = [](const Query& query, std::string_view name, uint64_t rows_in, uint64_t expected) {
    auto stream = query.Stream({.profile = true});
    uint64_t rows = 0;
    while (auto next = stream.Next()) rows += next->num_rows();
    size_t count = 0;
    const auto profile = stream.profile();
    for (const auto& op : profile->operators) count += op.name == name && op.rows_in == rows_in;
    return rows == expected && count == 1;
  };
  const auto grouped = table.GroupBy({Col("k")}, {CountRows().Alias("n")});

  // LIMIT keeps whichever groups arrive first, so two reads can keep different groups.
  const auto chosen = grouped.Limit(3);
  CHECK(once(chosen.Join(chosen, {"k"}, {"k"}), "Limit", 3, 3));
  // A filter on the groups sends all seven to the limit.
  const auto counted = grouped.Filter(Col("n").Greater(Lit(int64_t{0})));
  const auto limited = counted.Limit(3);
  CHECK(once(limited.Join(limited, {"k"}, {"k"}), "Limit", 7, 3));
  // Readers that add their own work still share the limited rows.
  const auto low = limited.Filter(Col("n").Greater(Lit(int64_t{0})));
  const auto high = limited.Select({Col("k").Alias("k2")});
  CHECK(once(low.Join(high, {"k"}, {"k2"}), "Limit", 7, 3));
  // A set operation reads both branches too.
  CHECK(once(limited.Intersect(limited), "Limit", 7, 3));
  CHECK(once(limited.UnionAll(limited), "Limit", 7, 6));

  // A second LIMIT over the first is its own choice of rows, so each runs once.
  const auto wide = counted.Limit(5);
  const auto narrow = wide.Limit(3);
  CHECK(once(narrow.Join(narrow, {"k"}, {"k"}), "Limit", 7, 3));
  CHECK(once(narrow.Join(narrow, {"k"}, {"k"}), "Limit", 5, 3));

  // A LIMIT above the join turns optional sharing off. These relations still run once:
  // row_number() numbers tied rows in arrival order,
  const auto numbered = table.Window({}, {{"k"}}, {RowNumber().Alias("rn")});
  CHECK(once(numbered.Join(numbered, {"rn"}, {"rn"}).Limit(1000), "Window", 700, 700));
  // any_value keeps an arbitrary row of each group,
  const auto any = table.GroupBy({Col("k")}, {Col("v").AnyValue().Alias("a")});
  CHECK(once(any.Join(any, {"a"}, {"a"}).Limit(1000), "GroupBy", 700, 7));
  // and a floating-point sum depends on the order of its additions.
  const auto summed = table.GroupBy({Col("k")}, {Col("v").Cast(Type::Float64).Sum().Alias("s")});
  CHECK(once(summed.Join(summed, {"s"}, {"s"}).Limit(1000), "GroupBy", 700, 7));

  // A stream source can be read once, with or without work above it.
  struct Once final : BatchSource {
    explicit Once(Batch data) : batch(std::move(data)), fields(batch->schema()) {}
    const Schema& schema() const override { return fields; }
    std::optional<Batch> Next() override { ++reads; return std::exchange(batch, std::nullopt); }
    void RequestCancel() noexcept override {}
    std::optional<Batch> batch;
    Schema fields;
    size_t reads = 0;
  };
  auto bare = std::make_shared<Once>(batch);
  auto stream = session.FromSource(bare);
  CHECK(stream.Join(stream, {"v"}, {"v"}).Collect().num_rows() == 700);
  CHECK(bare->reads == 2);
  auto capped = session.FromSource(std::make_shared<Once>(batch)).Limit(5);
  CHECK(capped.Join(capped, {"v"}, {"v"}).Limit(1000).Collect().num_rows() == 5);
  auto both = session.FromSource(std::make_shared<Once>(batch)).Limit(5);
  CHECK(both.UnionAll(both).Distinct().Collect().num_rows() == 5);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// If the scan has already dropped all rows without a partner, the join only passes on what is left. The scan's contexts also
// take the lock of the channel between them, only to see if there is room, and wake nobody after that. If a context of the
// join leaves a batch there because of that, all of them can sleep, and the batch stays there for ever.
void ABatchIsPassedOnWhileTheScanLooksForRoom() {
  struct SettlingScan final : ScanPlan {
    const Schema fields{{{"k", Type::Int64, false, {}}}, {}};
    const Schema& schema() const override { return fields; }
    std::optional<uint64_t> EstimatedRows() const override { return 1 << 20; }
    bool NeedsRuntimeFilter(size_t, const RuntimeFilter&) const override { return true; }
    std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                    std::span<const ScanKeyFilter>) const override {
      throw std::logic_error("this test is the scan");
    }
  };
  const auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  const auto scan = std::make_shared<SettlingScan>();
  const auto rows = [&](std::vector<Cell> keys) { return FixtureBatch(scan->fields, {std::move(keys)}); };
  const auto probe = QueryAccess::Make(session, std::make_shared<Input>(scan));
  const auto keys = session.FromTable(Table::FromBatches(scan->fields, {rows({1, 2, 3})}));
  const auto plan = QueryAccess::Data(probe.Join(keys, {"k"}, {"k"}, JoinType::LeftSemi)).input->join;
  const auto filters = std::make_shared<JoinFilters>();
  filters->scan = scan;
  filters->keys.push_back({0, 0, {}});
  const auto channel = [] {
    auto made = std::make_shared<OutputState>();
    made->internal_sink = true;
    return made;
  };
  const auto left = channel(), right = channel(), output = channel();
  const auto put = [](OutputState& to, Batch batch) {
    std::lock_guard lock(to.mutex);
    to.PushBatch(std::move(batch));
    to.Notify();
  };
  put(*right, rows({1, 2, 3}));
  right->finished = true;
  const auto built = std::make_shared<std::atomic<bool>>(false);
  auto result = InvokeResult::Cancelled;
  const auto query = RuntimeAccess::Start(session, [&, join = MakeJoinPipeline(plan, left, right, output, built, 1, filters)](
                                                       QueryState& state, size_t) {
    if (!*built) return join(state, 0);
    put(*left, rows({3, 1}));
    std::binary_semaphore locked{0};
    std::atomic<bool> asks = false, answered = false;
    std::thread looks([&] {
      std::lock_guard lock(left->mutex);
      locked.release();
      asks.wait(false);
      // The join cannot answer before this thread gives the lock back. One that does not wait for it has time to do so.
      for (int i = 0; i < 2000 && !answered; ++i) std::this_thread::yield();
    });
    locked.acquire();
    asks = true;
    asks.notify_one();
    result = join(state, 0);
    answered = true;
    looks.join();
    return InvokeResult::Finished;
  }, 8 << 20, [output] { output->Fail(); }, 1);
  query->Wait();
  CHECK(filters->keys.front().filter);
  CHECK(result == InvokeResult::Ready);
  CHECK(output->batch && (Values(Table::FromBatches(scan->fields, {*output->batch})) == std::vector<Cell>{3, 1}));
}

void SparseBuildRejectsBloomCollision() {
  // Model a file containing a long run of 561. A one-word Bloom filter
  // for 0 and 524287 admits that key, forcing the scan to read the run.
  struct ConstantScan final : ScanPlan {
    const Schema fields{{{"k", Type::Int64, false, {}}}, {}};
    const Schema& schema() const override { return fields; }
    std::optional<uint64_t> EstimatedRows() const override { return 1 << 20; }
    bool NeedsRuntimeFilter(size_t, const RuntimeFilter&) const override { return true; }
    struct Pruned : ScanState {
      ScanResult Next(QueryState&, size_t, uint64_t, ScanWork&) override {
        return {ScanStatus::Finished, {}, 0};
      }
      std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
      ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override {
        throw std::logic_error("hydrated a pruned group");
      }
    };
    std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&,
                                   size_t, std::span<const ScanKeyFilter> filters) const override {
      CHECK(filters.size() == 1);
      const auto& filter = *filters.front().filter;
      CHECK(filter.Contains(0) && filter.Contains(524287));
      CHECK(!filter.Contains(561));
      return std::make_unique<Pruned>();
    }
  };
  auto runtime = MakeTestRuntime({2, 1, 16 << 20});
  Session session(runtime, 8 << 20);
  auto scan = std::make_shared<ConstantScan>();
  auto probe = QueryAccess::Make(session, std::make_shared<Input>(scan));
  auto build = session.FromTable(Table::FromBatches(scan->schema(),
      {FixtureBatch(scan->schema(), {{0, 524287}})}));
  for (auto type : {JoinType::Inner, JoinType::LeftSemi})
    CHECK(probe.Join(build, {"k"}, {"k"}, type).Collect().num_rows() == 0);
}

// As in Q21, two probe branches refer to the same raw scan. Each empty
// build must suppress its own file reads, even with a filter on one probe.
void SharedLeafKeepsProbeFilters() {
  struct UnopenedScan final : ScanPlan {
    const Schema fields{{{"k", Type::Int64, false, {}}}, {}};
    const Schema& schema() const override { return fields; }
    std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&,
                                    size_t, std::span<const ScanKeyFilter>) const override {
      throw std::logic_error("opened a probe with an empty build");
    }
  };
  auto runtime = MakeTestRuntime({8, 2, 16 << 20});
  Session session(runtime, 8 << 20);
  auto scan = std::make_shared<UnopenedScan>();
  auto lines = QueryAccess::Make(session, std::make_shared<Input>(scan));
  auto empty = session.FromTable(Table::FromBatches(scan->schema(), {}));
  auto candidates = lines.Filter(Col("k").Less(Lit(int64_t{7})))
      .Join(empty, {"k"}, {"k"}, JoinType::LeftSemi);
  CHECK(lines.Join(candidates, {"k"}, {"k"}).Collect().num_rows() == 0);

  auto keys = session.FromTable(Table::FromBatches(scan->schema(),
      {FixtureBatch(scan->schema(), {{1, 2}})}));
  // The first build is nonempty. Only the second join can skip opening the file.
  auto nested = lines.Join(keys, {"k"}, {"k"}, JoinType::LeftSemi)
      .Select({Col("k").Alias("probe")});
  CHECK(nested.Join(empty, {"probe"}, {"k"}).Collect().num_rows() == 0);
}

// Context zero builds from one row. Context one has already submitted the
// next read and pauses in Next until the join starts probing the left stream.
struct SlowTailScan final : ScanPlan {
  Batch batch;
  mutable std::binary_semaphore reading{0}, left_consumed{0};
  mutable std::mutex tail_invocation;
  std::once_flag resume_tail;
  explicit SlowTailScan(Batch value) : batch(std::move(value)) {}
  const Schema& schema() const override { return batch.schema(); }
  struct State : ScanState {
    const SlowTailScan& plan;
    bool emitted = false;
    explicit State(const SlowTailScan& plan) : plan(plan) {}
    ScanResult Next(QueryState& query, std::size_t index, uint64_t, ScanWork& work) override {
      if (index == 1) {
        query.StartIO(index, [this] {
          plan.reading.release();
          std::lock_guard wait(plan.tail_invocation);
        });
        CHECK(plan.left_consumed.try_acquire_for(3s));
        return {ScanStatus::Waiting, {}, 0};
      }
      if (emitted) return {ScanStatus::Finished, {}, 0};
      CHECK(plan.reading.try_acquire_for(3s));
      emitted = true;
      work.read_bytes = 0;
      return {ScanStatus::Ready, Columns(plan.batch), 1, 0};
    }
    std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override {
      return {};
    }
    ScanOutput Hydrate(std::size_t, uint32_t, std::span<const uint32_t>) override {
      throw std::logic_error("unexpected filter on build input");
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>,
      const ScanProjection&, std::size_t, std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this);
  }
};

void LimitedBuildWithOutstandingIO() {
  struct LeftSource final : BatchSource {
    explicit LeftSource(Batch value) : batch(std::move(value)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (++calls == 1) return batch;
      return {};
    }
    void RequestCancel() noexcept override {}
    Batch batch;
    std::atomic<int> calls{0};
  };
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto left = std::make_shared<LeftSource>(FixtureBatch(schema, {{1, 2, 1}}));
  auto right = std::make_shared<SlowTailScan>(FixtureBatch(schema, {{1}}));
  auto input = std::make_shared<BoundPlan>(BindInput(schema));
  auto join = BindJoin({std::make_shared<Input>(left), input},
      {std::make_shared<Input>(right), std::make_shared<BoundPlan>(BindLimit(*input, 1))},
      {"k"}, {"k"}, JoinType::Inner, {}, "_right");
  auto output = std::make_shared<OutputState>();
  auto runtime = MakeTestRuntime({2, 2, 8 << 20});
  Session session(runtime, 4 << 20);
  auto state = [&] {
    auto pipeline = MakePipeline(std::make_shared<Input>(join->schema, join),
        std::make_shared<BoundPlan>(BindInput(join->schema)), output, true, 2, 4 << 20);
    return RuntimeAccess::Start(session, [left, right, body = std::move(pipeline.invoke)](
        QueryState& query, std::size_t index) {
      // Keep the tail I/O outstanding through its submitting CPU invocation,
      // even if that invocation throws. Let only it try the next left read.
      if (index == 1) {
        std::lock_guard lock(right->tail_invocation);
        return body(query, index);
      }
      const auto result = body(query, index);
      if (result == InvokeResult::Ready && left->calls) {
        std::call_once(right->resume_tail, [&] {
          right->left_consumed.release();
          std::lock_guard wait(right->tail_invocation);
        });
      }
      return result;
    }, {}, [output] { output->Fail(); }, 2);
  }();
  {
    std::unique_lock lock(output->mutex);
    CHECK(output->changed.wait_for(lock, 5s, [&] { return output->table || output->failed; }));
    if (output->table) state->TransferOutput(*output->table);
  }
  state->FinishOutput();
  state->Wait();
  CHECK(Values(*output->table) == (std::vector<Cell>{1, 1}));
  CHECK(left->calls == 2 && runtime->stats().working_live_bytes == 0);
}

void UnorderedJoinReleasesForeignBatchWithoutHoldingNextRange() {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 8 << 20});
  Session session(runtime, 4 << 20);
  auto input = std::make_shared<BoundPlan>(BindInput(schema));
  auto join_plan = BindJoin({std::make_shared<Input>(schema, std::shared_ptr<OutputState>{}), input},
      {std::make_shared<Input>(schema, std::shared_ptr<OutputState>{}), input},
      {"k"}, {"k"}, JoinType::Inner, {}, "_right");
  auto left = std::make_shared<OutputState>();
  auto right = std::make_shared<OutputState>();
  auto output = std::make_shared<OutputState>();
  left->max_buffered = 4;
  output->ordered_output = false;
  output->max_buffered = 4;
  auto built = std::make_shared<std::atomic<bool>>(false);

  std::latch in_release{1};
  std::latch last_row_seen{1};
  std::once_flag unblocked;
  auto allow_release = [&] { std::call_once(unblocked, [&] { last_row_seen.count_down(); }); };
  std::atomic<int> released{0};
  int64_t val0 = 1, val1 = 1;

  bool stalled = false;
  uint64_t total_rows = 0;
  auto query = RuntimeAccess::Start(session, [&, join = MakeJoinPipeline(join_plan, left, right, output, built, 2, nullptr)](
      QueryState& state, size_t) -> InvokeResult {
    auto ledger = state.budget()->state()->ledger;
    auto foreign_batch = [&](int64_t* value, bool wait_for_last) {
      std::shared_ptr<void> owner(value, [&, wait_for_last](void*) noexcept {
        if (wait_for_last) {
          in_release.count_down();
          last_row_seen.wait();
        }
        ++released;
      });
      Column col(Buffer::Import(ledger, std::move(owner), std::as_bytes(std::span(value, 1))));
      return MakeBatch(state.budget(), schema, 1, {&col, 1});
    };
    {
      std::lock_guard rlock(right->mutex);
      right->PushBatch(FixtureBatch(schema, {{1, 1}}));
      right->finished = true;
    }
    {
      std::lock_guard llock(left->mutex);
      left->PushBatch(foreign_batch(&val0, true));
      left->PushBatch(foreign_batch(&val1, false));
      left->finished = true;
    }
    while (!*built) CHECK(join(state, 0) == InvokeResult::Ready);
    // Context 0 probes batch 0 and publishes its 2 output rows directly.
    CHECK(join(state, 0) == InvokeResult::Ready);
    // Context 0's next call retires batch 0 and drops the last reference to it.
    // Its foreign release callback waits until the second batch's output arrives.
    std::thread ctx0([&] { CHECK(join(state, 0) == InvokeResult::Ready); });
    in_release.wait();
    auto drain = [&] {
      std::lock_guard olock(output->mutex);
      while (auto b = output->TakeBatch()) total_rows += b->num_rows();
    };
    while (!output->finished) {
      drain();
      const auto r = join(state, 1);
      drain();
      if (r == InvokeResult::Finished || output->finished) break;
      if (r == InvokeResult::Waiting) {
        stalled = true;
        allow_release();
        break;
      }
    }
    allow_release();
    ctx0.join();
    // Finish if stalled so the query tears down cleanly.
    while (!output->finished) {
      drain();
      if (join(state, 0) == InvokeResult::Finished) break;
    }
    drain();
    return InvokeResult::Finished;
  }, {}, {}, 1);
  query->Wait();
  CHECK(!stalled);
  CHECK(total_rows == 4);
  CHECK(released == 2);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void DuplicateChainBeforeLeftEOF(std::size_t workers, std::size_t contexts,
                                 std::size_t left_rows, std::size_t duplicates) {
  struct LeftSource final : BatchSource {
    explicit LeftSource(Batch value) : batch(std::move(value)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (!std::exchange(sent, true)) return batch;
      reading_eof.set_value();
      release.wait();
      return {};
    }
    void AllowEOF() noexcept { std::call_once(once, [&] { release.count_down(); }); }
    void RequestCancel() noexcept override { AllowEOF(); }
    Batch batch;
    bool sent = false;
    std::promise<void> reading_eof;
    std::latch release{1};
    std::once_flag once;
  };
  static thread_local Executor* created_cpu;
  auto runtime = RuntimeAccess::Make({workers, 1, 32 << 20}, [](std::size_t threads) {
    auto pool = MakeTestExecutor(threads);
    created_cpu = pool.get();
    return pool;
  });
  auto* cpu = std::exchange(created_cpu, nullptr);
  Session session(runtime, 16 << 20);
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const Schema left_schema{{{"k", Type::Int64, false, {}}, {"id", Type::Int64, false, {}}}, {}};
  std::vector<Cell> ids(left_rows);
  for (std::size_t i = 0; i < left_rows; ++i) ids[i] = i;
  auto left = std::make_shared<LeftSource>(FixtureBatch(left_schema, {std::vector<Cell>(left_rows, 1), ids}));
  auto right = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {std::vector<Cell>(duplicates, 1)})}));
  auto stream = session.FromSource(left).Join(right, {"k"}, {"k"}).Stream({.max_contexts = contexts});
  CHECK(stream.WaitFor(3s));
  // Leave the first public slot full until the producer runs out of CPU work.
  cpu->Drain();
  uint64_t rows = 0;
  while (rows < left_rows * duplicates) {
    CHECK(stream.WaitFor(3s));
    auto batch = stream.Next();
    CHECK(batch && batch->num_rows() > 0);
    for (auto id : Values(Table::FromBatches(batch->schema(), {*batch}), 1)) {
      CHECK(id == static_cast<int64_t>(rows / duplicates));
      ++rows;
    }
  }
  CHECK(rows == left_rows * duplicates);
  CHECK(left->reading_eof.get_future().wait_for(3s) == std::future_status::ready);
  left->AllowEOF();
  CHECK(stream.WaitFor(3s) && !stream.Next());
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void SpillSmallBatchesWithinQuota(bool narrow) {
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-small-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({8, 2, 32 << 20, std::filesystem::canonical(directory), 700 << 10});
  Session session(runtime, 4 << 20);
  std::vector<Cell> keys(128);
  for (size_t i = 0; i < keys.size(); ++i) keys[i] = i;
  auto batch = FixtureBatch(schema, {keys});
  auto build = session.FromTable(Table::FromBatches(schema, std::vector<Batch>(512, batch)));
  auto probe = session.FromTable(Table::FromBatches(schema, {batch}));
  if (narrow) {
    auto keys = std::vector<Expr>{Col("k").Cast(Type::Int8).Alias("k"), Col("k").Cast(Type::UInt16).Alias("v")};
    build = build.Select(keys);
    probe = probe.Select(keys);
  }
  auto stream = probe.Join(build, {"k"}, {"k"}).Stream();
  size_t rows = 0;
  while (auto next = stream.Next()) rows += next->num_rows();
  CHECK(rows == 65536);
  CHECK(runtime->stats().total_spilled_bytes && !runtime->stats().spilled_bytes);
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}

// A context that writes to disk cannot do anything else. While several write one
// flush of a spilled join, another has to go on partitioning.
void SpillWritersLeaveAContextFree(std::size_t contexts) {
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-writers-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  constexpr std::size_t io_threads = 8;
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({contexts, io_threads, 256 << 20, std::filesystem::canonical(directory)});
  // Hold every I/O thread, so that the writers of the first flush stay busy.
  Session holder(runtime, 1 << 20), session(runtime, 64 << 20);
  std::latch held(io_threads), resume(1);
  std::array<bool, io_threads> asked{};
  auto hold = RuntimeAccess::Start(holder, [&](QueryState& query, std::size_t index) {
    if (std::exchange(asked[index], true)) return InvokeResult::Finished;
    query.StartIO(index, [&] { held.count_down(); resume.wait(); });
    return InvokeResult::Waiting;
  }, {}, {}, io_threads);
  held.wait();

  auto plan = std::make_shared<BoundPlan>(BindInput(schema));
  auto left = std::make_shared<OutputState>(), right = std::make_shared<OutputState>(),
       output = std::make_shared<OutputState>();
  left->finished = true;
  auto join = BindJoin({std::make_shared<Input>(schema, left), plan}, {std::make_shared<Input>(schema, right), plan},
                       {"k"}, {"k"}, JoinType::Inner, {}, "_right");
  std::vector<Cell> keys(8192);
  for (std::size_t i = 0; i < keys.size(); ++i) keys[i] = i;
  const auto batch = FixtureBatch(schema, {keys});
  std::size_t unread = 200;
  std::atomic<bool> resumed{false}, none_free{false};
  auto body = MakeJoinPipeline(join, left, right, output, std::make_shared<std::atomic<bool>>(false), contexts, {});
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    if (output->finished) return InvokeResult::Finished;
    {
      std::lock_guard lock(right->mutex);
      if (!right->batch && unread) right->PushBatch(batch), --unread;
      else if (!right->batch) right->finished = true;
    }
    const auto writers = [&] {
      std::size_t n = 0;
      for (std::size_t i = 0; i < contexts; ++i) n += state.HasOutstandingIO(i);
      return n;
    };
    const bool writing = writers() != 0;
    const auto result = body(state, index);
    // While the writes are held, either no context is left or this one took in rows.
    const bool full = writers() == contexts;
    if (full && !resumed) none_free = true;
    if ((full || (writing && result == InvokeResult::Ready && !state.HasOutstandingIO(index))) &&
        !resumed.exchange(true)) resume.count_down();
    // Ask again instead of parking: nothing wakes a context while the writes are held.
    return result == InvokeResult::Waiting ? InvokeResult::Ready : result;
  }, {}, {}, contexts);
  query->Wait();
  hold->Wait();
  CHECK(resumed && !none_free);
  CHECK(runtime->stats().total_spilled_bytes && !runtime->stats().spilled_bytes);
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}

void SpillSkewedFullJoin() {
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  const Schema schema{{{"k", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 32 << 20, std::filesystem::canonical(directory)});
  Session session(runtime, 4 << 20);
  auto batch = FixtureBatch(schema, {std::vector<Cell>(8192, 1)});
  auto build = session.FromTable(Table::FromBatches(schema, std::vector<Batch>(16, batch)));
  for (const auto& keys : {std::vector<Cell>{1, {}, 2}, std::vector<Cell>{}}) {
    auto probe = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {keys})}));
    auto stream = probe.Join(build, {"k"}, {"k"}, JoinType::Full).Stream({.profile = true});
    size_t rows = 0;
    while (auto next = stream.Next()) rows += next->num_rows();
    CHECK(rows == 131072 + (keys.empty() ? 0 : 2));
    const auto profile = stream.profile();
    CHECK(profile);
    const auto op = std::ranges::find(profile->operators, "HashJoin", &OperatorProfile::name);
    CHECK(op != profile->operators.end() && op->build_rows == 131072 && op->probe_rows == keys.size());
    CHECK(op->spill_bytes_written == profile->total_spilled_bytes && op->spill_bytes_read && op->spill_ns);
    CHECK(op->build_ns && op->probe_ns && op->wall_ns >= op->build_ns + op->probe_ns);
    const auto probe_span = std::ranges::find(profile->spans, "HashJoin.Probe", &TraceSpan::name);
    CHECK(probe_span != profile->spans.end());
    CHECK(std::ranges::any_of(profile->spans, [&](const TraceSpan& span) {
      return span.operator_id == op->id && span.name == "HashJoin.Build" && span.rows &&
             span.start_ns >= probe_span->end_ns;
    }));
    const auto stats = runtime->stats();
    CHECK(stats.total_spilled_bytes && !stats.spilled_bytes && stats.peak_working_bytes <= (4 << 20));
  }
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}

// Several contexts emit the build rows that a spilled join keeps. The rows and
// their order must be those of a single context.
void SpillEmitsBuildRowsInOrder(JoinType type) {
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-emit-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  // Every third build row has a match, unless its key is NULL.
  constexpr int64_t rows = 180000, batch = 18000;
  std::vector<Batch> batches;
  std::vector<Cell> kept;
  for (int64_t start = 0; start < rows; start += batch) {
    std::vector<Cell> keys, values;
    for (auto i = start; i < start + batch; ++i) {
      keys.push_back(i % 17 ? Cell{i} : Cell{});
      values.push_back(i);
      if ((i % 17 && i % 3 == 0) == (type == JoinType::RightSemi)) kept.push_back(i);
    }
    batches.push_back(FixtureBatch(schema, {keys, values}));
  }
  std::vector<Cell> keys;
  for (int64_t i = 0; i < rows + 30; i += 3) keys.push_back(i);
  const auto probe_batch = FixtureBatch(schema, {keys, keys});
  std::vector<Cell> single;
  for (std::size_t contexts : {1, 8}) {
    auto runtime = MakeTestRuntime({contexts, 2, 128 << 20, std::filesystem::canonical(directory)});
    Session session(runtime, 16 << 20);
    auto build = session.FromTable(Table::FromBatches(schema, batches));
    auto probe = session.FromTable(Table::FromBatches(schema, {probe_batch}));
    const auto result = probe.Join(build, {"k"}, {"k"}, type).Collect();
    const auto ids = Values(result, type == JoinType::Full ? 3 : 1);
    std::vector<Cell> emitted;
    if (type == JoinType::Full) {
      const auto matches = Values(result, 0);
      for (std::size_t i = 0; i < ids.size(); ++i)
        if (!matches[i] && ids[i]) emitted.push_back(ids[i]);
    } else {
      emitted = ids;
    }
    std::ranges::sort(emitted);
    CHECK(emitted == kept);
    if (contexts == 1) single = ids;
    CHECK(ids == single);
    const auto stats = runtime->stats();
    CHECK(stats.total_spilled_bytes && !stats.spilled_bytes && stats.peak_working_bytes <= (16 << 20));
  }
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}

// A batch of matches takes about 600 KiB here, and each of sixteen contexts could
// hold several. With a small limit fewer of them take part, and the rows and
// their order stay those of a single context.
void LimitedJoinTakesFewerContexts(JoinType type, bool filtered) {
  Schema schema;
  for (auto name : {"k", "a", "b", "c", "d", "e", "f", "g"}) schema.fields.push_back({name, Type::Int64, true, {}});
  const auto table = [&](int64_t rows, int64_t step) {
    std::vector<Batch> batches;
    for (int64_t start = 0; start < rows; start += 16000) {
      std::vector<Cell> keys, ids;
      for (auto i = start; i < std::min(rows, start + 16000); ++i) {
        keys.push_back(i * step % 4100);
        ids.push_back(i);
      }
      batches.push_back(FixtureBatch(schema, {keys, ids, ids, ids, ids, ids, ids, ids}));
    }
    return Table::FromBatches(schema, batches);
  };
  const auto build_rows = table(4000, 1), probe_rows = table(32000, 7);
  std::vector<std::vector<Cell>> single;
  for (std::size_t contexts : {1, 16}) {
    auto runtime = MakeTestRuntime({contexts, 1, 64 << 20});
    Session session(runtime, 3 << 20);
    auto probe = session.FromTable(probe_rows), build = session.FromTable(build_rows);
    auto query = filtered ? probe.Join(build, {"k"}, {"k"}, type, Col("a").Less(Col("a_right").Multiply(Lit(int64_t{30}))))
                          : probe.Join(build, {"k"}, {"k"}, type);
    std::vector<std::vector<Cell>> columns(2);
    {
      auto stream = query.Stream();
      while (auto part = stream.Next()) {
        const auto rows = Table::FromBatches(part->schema(), {*part});
        const std::size_t last = part->schema().fields.size() - 1;
        for (std::size_t c = 0; c < 2; ++c)
          for (auto value : Values(rows, c ? last : 1)) columns[c].push_back(value);
      }
    }
    CHECK(!columns[0].empty() && runtime->stats().working_live_bytes == 0);
    if (contexts == 1) single = columns;
    CHECK(columns == single);
  }
}

// If all rows of a batch stay, a semi join hands it on. A copy of these texts would be larger than its usual batches, and
// it makes that a part at a time if some rows do not stay.
void SemiJoinHandsOnABatchWhoseRowsAllStay() {
  constexpr int64_t kRows = 500;
  const auto ledger = std::make_shared<MemoryLedger>();
  const auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  const auto keys_of = [&](int64_t rows, int64_t different) {
    std::vector<std::string> keys;
    for (int64_t i = 0; i < rows; ++i) keys.push_back(std::to_string(i % different));
    return MakeStrings(budget, rows, 4, [&](size_t i) { return StringValue(keys[i]); });
  };
  std::vector<Cell> ids(kRows);
  std::iota(ids.begin(), ids.end(), 0);
  const Schema numbers{{{"id", Type::Int64, false, {}}}, {}}, key{{{"k", Type::Utf8, false, {}}}, {}},
      schema{{{"id", Type::Int64, false, {}}, {"k", Type::Utf8, false, {}}, {"t", Type::Utf8, false, {}}}, {}};
  const std::string text(1000, 'x');
  const std::vector<Column> columns{Columns(FixtureBatch(numbers, {ids}))[0], keys_of(kRows, 50),
                                    MakeStrings(budget, kRows, 4, [&](size_t) { return StringValue(text); })};
  const auto held = MakeBatch(budget, schema, kRows, columns);
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  // With `charged`, the rows are in memory of the query, since a sort has made them.
  const auto run = [&](uint64_t kib, int64_t keys, bool charged) {
    Session session(runtime, kib << 10);
    const std::vector<Column> build{keys_of(keys, keys)};
    const auto table = session.FromTable(Table::FromBatches(schema, {held}));
    const auto probe = charged ? table.Sort({{"id"}}) : table;
    auto stream = probe.Join(session.FromTable(Table::FromBatches(key, {MakeBatch(budget, key, keys, build)})), {"k"}, {"k"}, JoinType::LeftSemi).Stream();
    std::size_t parts = 0;
    std::vector<Cell> found;
    while (auto part = stream.Next()) {
      ++parts;
      if (!charged && keys == 50) CHECK(Columns(*part)[2].values.data() == columns[2].values.data());
      for (auto value : Values(Table::FromBatches(part->schema(), {*part}))) found.push_back(value);
    }
    auto expected = ids;
    std::erase_if(expected, [&](Cell id) { return *id % 50 >= keys; });
    CHECK(found == expected);
    return parts;
  };
  // These belong to somebody else, so they take no memory of the query, whatever its limit is.
  CHECK(run(4 << 10, 50, false) == 1 && run(400, 50, false) == 1);
  CHECK(run(1 << 10, 49, false) > 1);
  // The query pays for these. Each thread has to have room for such a batch, since the next step keeps it for a while.
  CHECK(run(4 << 10, 50, true) == 1 && run(1200, 50, true) > 1);
}

// Unique-key INNER (when all rows match), unique-key LEFT, and single-row keyless joins hand left columns on
// without copying when the batch fits the budget (or is foreign), and slice charged batches under tight limits.
void UniqueAndSingleRowJoinsHandOnLeftColumns() {
  constexpr int64_t kRows = 500;
  const auto ledger = std::make_shared<MemoryLedger>();
  const auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  const auto keys_of = [&](int64_t rows, int64_t different) {
    std::vector<std::string> keys;
    for (int64_t i = 0; i < rows; ++i) keys.push_back(std::to_string(i % different));
    return MakeStrings(budget, rows, 4, [&](size_t i) { return StringValue(keys[i]); });
  };
  std::vector<Cell> ids(kRows);
  std::iota(ids.begin(), ids.end(), 0);
  const Schema numbers{{{"id", Type::Int64, false, {}}}, {}},
      schema{{{"id", Type::Int64, false, {}}, {"k", Type::Utf8, false, {}}, {"t", Type::Utf8, false, {}}}, {}},
      dim_schema{{{"k", Type::Utf8, false, {}}, {"w", Type::Int64, false, {}}}, {}},
      one_schema{{{"w", Type::Int64, false, {}}}, {}};
  const std::string text(1000, 'x');
  const std::vector<Column> columns{Columns(FixtureBatch(numbers, {ids}))[0], keys_of(kRows, 50),
                                    MakeStrings(budget, kRows, 4, [&](size_t) { return StringValue(text); })};
  const auto held = MakeBatch(budget, schema, kRows, columns);
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});

  const auto run_keyed = [&](uint64_t kib, int64_t keys, JoinType type, bool charged, bool expect_zero_copy) {
    Session session(runtime, kib << 10);
    std::vector<Cell> ws(keys);
    for (int64_t i = 0; i < keys; ++i) ws[i] = i * 10;
    const std::vector<Column> build{keys_of(keys, keys), Columns(FixtureBatch(numbers, {ws}))[0]};
    const auto table = session.FromTable(Table::FromBatches(schema, {held}));
    const auto probe = charged ? table.Sort({{"id"}}) : table;
    auto stream = probe.Join(session.FromTable(Table::FromBatches(dim_schema, {MakeBatch(budget, dim_schema, keys, build)})),
                             {"k"}, {"k"}, type).Stream();
    std::size_t parts = 0;
    int64_t rows = 0;
    while (auto part = stream.Next()) {
      ++parts;
      rows += static_cast<int64_t>(part->num_rows());
      if (expect_zero_copy && !charged) CHECK(Columns(*part)[2].values.data() == columns[2].values.data());
    }
    const int64_t expected_rows = type == JoinType::Left ? kRows : kRows * keys / 50;
    CHECK(rows == expected_rows);
    return parts;
  };

  // Foreign table: INNER (all match) and LEFT (50% match) hand left text column through zero-copy even at 400 KiB.
  CHECK(run_keyed(4 << 10, 50, JoinType::Inner, false, true) == 1);
  CHECK(run_keyed(400, 50, JoinType::Inner, false, true) == 1);
  CHECK(run_keyed(4 << 10, 25, JoinType::Left, false, true) == 1);
  CHECK(run_keyed(400, 25, JoinType::Left, false, true) == 1);
  // Partial-match INNER falls back cleanly without handing on the whole batch.
  CHECK(run_keyed(1 << 10, 49, JoinType::Inner, false, false) >= 1);
  // Charged batch: handed on with generous room, sliced into smaller pieces under tight limit.
  CHECK(run_keyed(16 << 10, 50, JoinType::Inner, true, false) == 1);
  CHECK(run_keyed(1200, 50, JoinType::Inner, true, false) > 1);
  CHECK(run_keyed(16 << 10, 25, JoinType::Left, true, false) == 1);
  CHECK(run_keyed(1200, 25, JoinType::Left, true, false) > 1);

  // Single-row keyless cross join (scalar subquery shape): zero-copy on foreign table, bounded on charged table.
  const auto run_single = [&](uint64_t kib, bool charged) {
    Session session(runtime, kib << 10);
    const std::vector<Column> one_cols{Columns(FixtureBatch(numbers, {{Cell{42}}}))[0]};
    const auto table = session.FromTable(Table::FromBatches(schema, {held}));
    const auto probe = charged ? table.Sort({{"id"}}) : table;
    auto stream = probe.Join(session.FromTable(Table::FromBatches(one_schema, {MakeBatch(budget, one_schema, 1, one_cols)})),
                             {}, {}, JoinType::Cross).Stream();
    std::size_t parts = 0;
    int64_t rows = 0;
    while (auto part = stream.Next()) {
      ++parts;
      rows += static_cast<int64_t>(part->num_rows());
      if (!charged) CHECK(Columns(*part)[2].values.data() == columns[2].values.data());
    }
    CHECK(rows == kRows);
    return parts;
  };
  CHECK(run_single(4 << 10, false) == 1 && run_single(400, false) == 1);
  CHECK(run_single(16 << 10, true) == 1 && run_single(1200, true) > 1);
}

// Keeps the last batches, like threads of a next step that hold one each while they wait for a core.
class KeepingSink final : public QuerySink {
 public:
  KeepingSink(std::size_t batches, uint64_t& rows) : most_(batches), rows_(rows) {}
  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t) override {
    std::optional<Batch> batch, oldest;
    bool wake = false;
    {
      std::lock_guard lock(output.mutex);
      batch = output.TakeBatch(&wake);
      if (!batch && !output.finished) return InvokeResult::Waiting;
    }
    if (!batch) {
      done_ = true;
      query.Wake();
      return InvokeResult::Finished;
    }
    rows_ += batch->num_rows();
    kept_.push_back(std::move(*batch));
    if (kept_.size() > most_) {
      oldest = std::move(kept_.front());
      kept_.pop_front();
    }
    oldest.reset();
    query.Wake();
    return InvokeResult::Ready;
  }
  InvokeResult Write(QueryState&, std::size_t) override { return done_ ? InvokeResult::Finished : InvokeResult::Waiting; }
  void RequestCancel() noexcept override {}

 private:
  const std::size_t most_;
  uint64_t& rows_;
  std::deque<Batch> kept_;
  std::atomic<bool> done_{false};
};

// The join is in memory here, and its result takes several times the limit.
void LeavesRoomForBatchesOfTheNextStep() {
  Schema schema;
  for (auto name : {"k", "a", "b", "c", "d", "e", "f", "g"}) schema.fields.push_back({name, Type::Int64, true, {}});
  const auto keys = [&](int64_t first, int64_t count) {
    std::vector<Cell> values(count);
    std::iota(values.begin(), values.end(), first);
    return FixtureBatch(schema, std::vector(8, values));
  };
  const auto build = keys(0, 5000);
  const auto matches = Table::FromBatches(schema, {build, build, build, build});
  const auto none = Table::FromBatches(schema, {keys(5000, 10)});  // a right join adds nulls to all build rows
  auto runtime = MakeTestRuntime({16, 1, 64 << 20});
  for (const auto type : {JoinType::Inner, JoinType::Right})
    for (const uint64_t kib : {700, 1000, 1500}) {
      Session session(runtime, kib << 10);
      const auto probe = session.FromTable(type == JoinType::Inner ? matches : none);
      uint64_t rows = 0;
      QueryAccess::StartSink(probe.Join(session.FromTable(Table::FromBatches(schema, {build})), {"k"}, {"k"}, type),
          [&](const Schema&, std::shared_ptr<QueryBudget>, std::size_t) { return std::make_shared<KeepingSink>(15, rows); }, 1).Finish();
      CHECK(rows == (type == JoinType::Inner ? 20000 : 5000));
    }
}

// The same for a join on disk with many threads. One of them makes the batches, and each row finds eight.
void LeavesRoomBehindAJoinOnDisk() {
  const auto directory = MakeTestDirectory("quixote-join-room");
  enum class Where { Memory, Disk, TooLittle };
  // All rows or the error for too little memory, but never fewer rows, and nothing stays behind.
  const auto run = [&](int columns, std::size_t kept, uint64_t kib) {
    Schema schema;
    for (int c = 0; c < columns; ++c) schema.fields.push_back({c ? "c" + std::to_string(c) : "k", Type::Int64, true, {}});
    const auto rows_of = [&](int64_t step, int64_t count) {
      std::vector<Cell> keys(count), values(count);
      std::iota(values.begin(), values.end(), 0);
      for (int64_t i = 0; i < count; ++i) keys[i] = i * step % 2500;
      std::vector<std::vector<Cell>> cells(columns, values);
      cells[0] = std::move(keys);
      return Table::FromBatches(schema, {FixtureBatch(schema, cells)});
    };
    auto runtime = MakeTestRuntime({128, 1, 64 << 20, directory});
    bool enough = true;
    {
      Session session(runtime, kib << 10);
      uint64_t rows = 0;
      try {
        QueryAccess::StartSink(session.FromTable(rows_of(7, 10000)).Join(session.FromTable(rows_of(1, 20000)), {"k"}, {"k"}),
            [&](const Schema&, std::shared_ptr<QueryBudget>, std::size_t) { return std::make_shared<KeepingSink>(kept, rows); }, 1).Finish();
        CHECK(rows == 80000);
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        enough = false;
      }
    }
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
    return !enough ? Where::TooLittle : stats.total_spilled_bytes ? Where::Disk : Where::Memory;
  };
  CHECK(run(8, 127, 2400) == Where::Disk);
  // The smallest limits with which it stays in memory leave the least room: 24 KiB for each thread. They differ by a few KiB
  // between systems. If many threads are interrupted at the same time, one of these limits can be too small.
  uint64_t kib = 3008;
  while (kib < 4096 && run(8, 127, kib) != Where::Memory) kib += 16;
  CHECK(kib > 3008 && kib < 4096);
  CHECK(run(8, 127, 8192) == Where::Memory);
  // Without any row, a batch of 24 columns takes 3 KiB. The next step keeps so many that this is more than an eighth
  // of the limit.
  CHECK(run(12, 180, 2400) == Where::Disk);
  std::filesystem::remove(directory);
}

void DuplicateChainAcrossBatches() {
  const Schema schema{{{"k", Type::Int64, true, {}}, {"id", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 1, 32 << 20});
  Session session(runtime, 8 << 20);
  std::vector<Cell> keys(12000, 1);
  std::vector<Cell> ids(keys.size());
  for (std::size_t i = 0; i < ids.size(); ++i) ids[i] = i;
  const auto batch = FixtureBatch(schema, {keys, ids});
  auto right = session.FromTable(Table::FromBatches(schema, {batch, batch, batch}));
  auto left = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, {}}, {1, 2}})}));
  auto query = left.Join(right, {"k"}, {"k"}, JoinType::Left);
  {
    auto stream = query.Stream();
    uint32_t pairs = 0;
    while (auto part = stream.Next()) {
      CHECK(part->num_rows() <= 32768);
      auto values = Values(Table::FromBatches(part->schema(), {*part}), 3);
      for (auto value : values) {
        if (pairs == 36000) CHECK(!value);
        else CHECK(value == pairs % 12000);
        ++pairs;
      }
    }
    CHECK(pairs == 36001);
  }
  bool limited = false;
  try { query.Collect({.memory_limit = 256 << 10}); }
  catch (const EngineError& e) { limited = e.code() == ErrorCode::ResourceLimit; }
  CHECK(limited && runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  auto empty = right.Limit(0);
  CHECK(left.Join(empty, {"k"}, {"k"}, JoinType::LeftAnti).Collect().num_rows() == 2);
  CHECK(left.Join(empty, {}, {}, JoinType::Cross).Collect().num_rows() == 0);
}
void BufferedSmallBatchesJoin() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  // >= 64 MiB per context enables multi-slot internal channel buffering.
  auto runtime = MakeTestRuntime({8, 1, 1024ULL << 20});
  Session session(runtime, 512ULL << 20);
  std::vector<Batch> build_batches, probe_batches;
  constexpr size_t batch_count = 160;
  constexpr size_t rows_per_batch = 64;
  build_batches.reserve(batch_count);
  probe_batches.reserve(batch_count);
  for (size_t b = 0; b < batch_count; ++b) {
    std::vector<Cell> keys(rows_per_batch), vals(rows_per_batch);
    for (size_t r = 0; r < rows_per_batch; ++r) {
      const auto id = static_cast<int64_t>(b * rows_per_batch + r);
      keys[r] = id;
      vals[r] = id % 7;
    }
    build_batches.push_back(FixtureBatch(schema, {keys, vals}));
    probe_batches.push_back(FixtureBatch(schema, {keys, vals}));
  }
  auto build = session.FromTable(Table::FromBatches(schema, std::move(build_batches)))
      .Filter(Col("v").Greater(Lit(int64_t{0})));
  auto probe = session.FromTable(Table::FromBatches(schema, std::move(probe_batches)))
      .Filter(Col("v").Less(Lit(int64_t{5})));
  auto joined = probe.Join(build, {"k"}, {"k"});
  auto grouped = joined.GroupBy({Col("v")}, {Col("v_right").Sum().Alias("s"), CountRows().Alias("c")})
      .Sort({{"v"}}).Collect();
  const auto counts = Values(grouped, 2);
  uint64_t total_rows = 0;
  for (const auto& cell : counts) {
    CHECK(cell.has_value());
    total_rows += static_cast<uint64_t>(*cell);
  }
  // Values in {1, 2, 3, 4} match (4 of every 7 consecutive integers).
  uint64_t expected = 0;
  for (size_t id = 0; id < batch_count * rows_per_batch; ++id)
    if (id % 7 >= 1 && id % 7 <= 4) ++expected;
  CHECK(total_rows == expected);

  // Early limit exercises draining queued batches on internal channels.
  auto limited = joined.Limit(25).Collect();
  CHECK(limited.num_rows() == 25);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void NestedSpilledJoinFeedsCrossJoinBuild() {
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-nested-spill-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({4, 2, 64 << 20, std::filesystem::canonical(directory), 2 << 20});
  Session session(runtime, 4 << 20);
  std::vector<Cell> keys(128);
  for (size_t i = 0; i < keys.size(); ++i) keys[i] = i;
  auto batch = FixtureBatch(schema, {keys});
  auto inner_build = session.FromTable(Table::FromBatches(schema, std::vector<Batch>(512, batch)));
  auto inner_probe = session.FromTable(Table::FromBatches(schema, {batch}));
  auto spilled = inner_probe.Join(inner_build, {"k"}, {"k"}).Select({Col("k")});
  auto outer_probe = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2}})}));
  auto stream = outer_probe.Join(spilled, {}, {}, JoinType::Cross).Stream();
  size_t rows = 0;
  while (auto next = stream.Next()) rows += next->num_rows();
  CHECK(rows == 2 * 65536);
  CHECK(runtime->stats().total_spilled_bytes && !runtime->stats().spilled_bytes);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}
void RightSemiAndRightAntiTests() {
  const Schema left_schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}, {"extra", Type::Int64, false, {}}}, {}};
  const Schema right_schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};

  for (std::size_t workers : {1, 8}) {
    auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
    Session session(runtime, 16 << 20);
    auto left = session.FromTable(Table::FromBatches(left_schema, {
        FixtureBatch(left_schema, {{1, 2, {}, 1}, {10, 20, 30, 40}, {100, 200, 300, 400}}, 3, true),
        FixtureBatch(left_schema, {{1, 4}, {5, 6}, {50, 60}}),
    }));
    auto right = session.FromTable(Table::FromBatches(right_schema, {
        FixtureBatch(right_schema, {{1, {}, 3, 1}, {10, 12, 13, 11}}),
        FixtureBatch(right_schema, {{2, 5, 1}, {20, 50, 15}}, 2, true),
    }));

    // Exact output schema equals right schema (no left columns, no suffix, non-nullability preserved).
    auto rsemi = left.Join(right, {"k"}, {"k"}, JoinType::RightSemi);
    auto ranti = left.Join(right, {"k"}, {"k"}, JoinType::RightAnti);
    CHECK(rsemi.schema() == right_schema);
    CHECK(ranti.schema() == right_schema);
    CHECK(rsemi.Explain().starts_with("right semi join"));
    CHECK(ranti.Explain().starts_with("right anti join"));

    // RightSemi preserves build order and emits each matching right row once; NULL keys never match.
    auto semi_res = rsemi.Collect({.profile = true});
    CHECK(Values(semi_res, 0) == (std::vector<Cell>{1, 1, 2, 1}));
    CHECK(Values(semi_res, 1) == (std::vector<Cell>{10, 11, 20, 15}));
    const auto semi_profile = semi_res.profile();
    CHECK(semi_profile);
    const auto semi_op = std::ranges::find(semi_profile->operators, "HashJoin", &OperatorProfile::name);
    CHECK(semi_op != semi_profile->operators.end() && semi_op->detail == "right_semi");

    // RightAnti preserves build order and keeps unmatched right rows including NULL keys.
    auto anti_res = ranti.Collect({.profile = true});
    CHECK(Values(anti_res, 0) == (std::vector<Cell>{{}, 3, 5}));
    CHECK(Values(anti_res, 1) == (std::vector<Cell>{12, 13, 50}));
    const auto anti_profile = anti_res.profile();
    CHECK(anti_profile);
    const auto anti_op = std::ranges::find(anti_profile->operators, "HashJoin", &OperatorProfile::name);
    CHECK(anti_op != anti_profile->operators.end() && anti_op->detail == "right_anti");

    // PruneJoinInput on RightSemi/RightAnti (output column index 1 < left_schema width 3).
    CHECK(Values(rsemi.Select({Col("v")}).Collect(), 0) == (std::vector<Cell>{10, 11, 20, 15}));
    CHECK(Values(ranti.Select({Col("v")}).Collect(), 0) == (std::vector<Cell>{12, 13, 50}));

    // Residual filter sees combined (left + suffixed right) and outputs unsuffixed right schema.
    // Right rows with k=1 have v_right in {10, 11, 15}; left rows with k=1 have v in {10, 40, 5}.
    // v > v_right holds for all three (40 > 10, 11, 15).
    // v == v_right holds only for (k=1, v=10) and (k=2, v=20).
    auto res_semi = left.Join(right, {"k"}, {"k"}, JoinType::RightSemi, Col("v").Equal(Col("v_right")));
    auto res_anti = left.Join(right, {"k"}, {"k"}, JoinType::RightAnti, Col("v").Equal(Col("v_right")));
    CHECK(res_semi.schema() == right_schema);
    CHECK(res_anti.schema() == right_schema);
    CHECK(Values(res_semi.Collect(), 1) == (std::vector<Cell>{10, 20}));
    CHECK(Values(res_anti.Collect(), 1) == (std::vector<Cell>{12, 13, 11, 50, 15}));

    // Empty probe / empty build / Limit(0).
    CHECK(left.Limit(0).Join(right, {"k"}, {"k"}, JoinType::RightSemi).Collect().num_rows() == 0);
    CHECK(Values(left.Limit(0).Join(right, {"k"}, {"k"}, JoinType::RightAnti).Collect(), 1) ==
          (std::vector<Cell>{10, 12, 13, 11, 20, 50, 15}));
    CHECK(left.Join(right.Limit(0), {"k"}, {"k"}, JoinType::RightSemi).Collect().num_rows() == 0);
    CHECK(left.Join(right.Limit(0), {"k"}, {"k"}, JoinType::RightAnti).Collect().num_rows() == 0);

    // Consecutive integer build keys without a validity bitmap so JoinState::sequence_
    // stays active across batches and omits key arrays, with projected output (PruneJoinInput).
    auto seq_ledger = std::make_shared<MemoryLedger>();
    auto seq_budget = std::make_shared<QueryBudget>(seq_ledger, 1024 * 1024);
    auto make_seq_batch = [&](int64_t begin, int64_t end) {
      std::vector<Cell> k, v;
      k.reserve(static_cast<size_t>(end - begin));
      v.reserve(static_cast<size_t>(end - begin));
      for (int64_t i = begin; i < end; ++i) {
        k.push_back(i - 1000);
        v.push_back(i * 3);
      }
      auto raw = FixtureBatch(right_schema, {k, v});
      std::vector<Column> cols(Columns(raw).begin(), Columns(raw).end());
      for (auto& col : cols) col.validity = {};
      auto batch = MakeBatch(seq_budget, right_schema, raw.num_rows(), cols);
      CHECK(Columns(batch)[0].validity.size() == 0);
      return batch;
    };
    auto seq_right = session.FromTable(Table::FromBatches(right_schema, {
        make_seq_batch(0, 3000),
        make_seq_batch(3000, 6000),
    }));
    auto seq_left = session.FromTable(Table::FromBatches(left_schema, {
        FixtureBatch(left_schema, {{-1000, 0, 2000, 4999, 5000, -1001, 0},
                                   {1, 2, 3, 4, 5, 6, 7}, {0, 0, 0, 0, 0, 0, 0}}),
    }));
    CHECK(Values(seq_left.Join(seq_right, {"k"}, {"k"}, JoinType::RightSemi).Select({Col("v")}).Collect(), 0) ==
          (std::vector<Cell>{0, 3000, 9000, 17997}));
    std::vector<Cell> expected_seq_anti;
    expected_seq_anti.reserve(5996);
    for (int64_t i = 0; i < 6000; ++i)
      if (i != 0 && i != 1000 && i != 3000 && i != 5999) expected_seq_anti.push_back(i * 3);
    CHECK(Values(seq_left.Join(seq_right, {"k"}, {"k"}, JoinType::RightAnti).Select({Col("v")}).Collect(), 0) ==
          expected_seq_anti);

    // Long duplicate build chain (> kPairs * 4 = 16384) probed across multiple batches,
    // both unfiltered and with a residual filter that exercises skip-matched quantum yields.
    constexpr size_t chain_len = 20000;
    std::vector<Cell> dup_k(chain_len, 7), dup_v(chain_len);
    for (size_t i = 0; i < chain_len; ++i) dup_v[i] = static_cast<int64_t>(i);
    dup_k[0] = 99;
    dup_k[chain_len - 1] = {};
    auto dup_right = session.FromTable(Table::FromBatches(right_schema, {FixtureBatch(right_schema, {dup_k, dup_v})}));
    auto dup_left = session.FromTable(Table::FromBatches(left_schema, {
        FixtureBatch(left_schema, {{7, 7, 7, 7}, {19995, 19995, 19995, 19995}, {0, 0, 0, 0}}),
        FixtureBatch(left_schema, {{7, 7}, {19999, 19999}, {0, 0}}),
    }));
    CHECK(dup_left.Join(dup_right, {"k"}, {"k"}, JoinType::RightSemi).Collect().num_rows() == chain_len - 2);
    CHECK(Values(dup_left.Join(dup_right, {"k"}, {"k"}, JoinType::RightAnti).Collect(), 1) ==
          (std::vector<Cell>{0, static_cast<int64_t>(chain_len - 1)}));
    CHECK(dup_left.Join(dup_right, {"k"}, {"k"}, JoinType::RightSemi, Col("v_right").Less(Col("v")))
              .Collect().num_rows() == chain_len - 2);
    CHECK(Values(dup_left.Join(dup_right, {"k"}, {"k"}, JoinType::RightAnti, Col("v_right").Less(Col("v"))).Collect(), 1) ==
          (std::vector<Cell>{0, static_cast<int64_t>(chain_len - 1)}));

    // Throwing residual filter must stay deterministic even after an earlier batch
    // already marked the build row matched. Separate one-row batches force batch 0
    // to mark the row before batch 1 runs when workers == 1.
    auto throw_left = session.FromTable(Table::FromBatches(left_schema, {
        FixtureBatch(left_schema, {{1}, {1}, {1}}),
        FixtureBatch(left_schema, {{1}, {0}, {1}}),
    }));
    auto throw_right = session.FromTable(Table::FromBatches(right_schema, {
        FixtureBatch(right_schema, {{1}, {10}}),
    }));
    for (auto type : {JoinType::RightSemi, JoinType::RightAnti}) {
      bool threw = false;
      try {
        (void)throw_left.Join(throw_right, {"k"}, {"k"}, type,
                              Col("v_right").Modulo(Col("v")).Equal(Lit(int64_t{0}))).Collect();
      } catch (const EngineError&) {
        threw = true;
      }
      CHECK(threw);
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Spilled GraceJoin RightSemi and RightAnti with skewed multi-chunk partition, NULL keys, and residual.
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-right-semi-anti-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  {
    auto runtime = MakeTestRuntime({4, 2, 64 << 20, std::filesystem::canonical(directory), 64 << 20});
    Session session(runtime, 4 << 20);
    constexpr size_t n = 40000;
    std::vector<Cell> rk(n), rv(n);
    for (size_t i = 0; i < n; ++i) {
      rk[i] = (i % 17 == 0) ? Cell{} : Cell{static_cast<int64_t>(i % 50)};
      rv[i] = static_cast<int64_t>(i);
    }
    auto right = session.FromTable(Table::FromBatches(right_schema, {FixtureBatch(right_schema, {rk, rv})}));
    std::vector<Cell> lk, lv, le;
    for (int64_t k = 0; k < 25; ++k) {
      lk.push_back(k);
      lv.push_back(k * 100);
      le.push_back(0);
    }
    lk.push_back({});
    lv.push_back(0);
    le.push_back(0);
    auto left = session.FromTable(Table::FromBatches(left_schema, {FixtureBatch(left_schema, {lk, lv, le})}));

    auto rsemi_spilled = left.Join(right, {"k"}, {"k"}, JoinType::RightSemi).Select({Col("v")}).Sort({{"v"}}).Collect();
    auto ranti_spilled = left.Join(right, {"k"}, {"k"}, JoinType::RightAnti).Select({Col("v")}).Sort({{"v"}}).Collect();
    std::vector<Cell> exp_semi, exp_anti;
    for (size_t i = 0; i < n; ++i) {
      const bool hit = rk[i].has_value() && *rk[i] < 25;
      (hit ? exp_semi : exp_anti).push_back(static_cast<int64_t>(i));
    }
    CHECK(Values(rsemi_spilled, 0) == exp_semi);
    CHECK(Values(ranti_spilled, 0) == exp_anti);
    CHECK(runtime->stats().total_spilled_bytes > 0 && runtime->stats().spilled_bytes == 0);

    // Spilled residual filter: keep only rows where v_right < lv (k * 100).
    auto rsemi_res = left.Join(right, {"k"}, {"k"}, JoinType::RightSemi, Col("v_right").Less(Col("v")))
                         .Select({Col("v")}).Sort({{"v"}}).Collect();
    auto ranti_res = left.Join(right, {"k"}, {"k"}, JoinType::RightAnti, Col("v_right").Less(Col("v")))
                         .Select({Col("v")}).Sort({{"v"}}).Collect();
    std::vector<Cell> exp_rsemi, exp_ranti;
    for (size_t i = 0; i < n; ++i) {
      const bool hit = rk[i].has_value() && *rk[i] < 25 && static_cast<int64_t>(i) < *rk[i] * 100;
      (hit ? exp_rsemi : exp_ranti).push_back(static_cast<int64_t>(i));
    }
    CHECK(Values(rsemi_res, 0) == exp_rsemi);
    CHECK(Values(ranti_res, 0) == exp_ranti);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().spilled_bytes == 0);
  }
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}

void ColumnPruningTests() {
  const Schema schema_a{{{"k1", Type::Int64, false, {}}, {"k2", Type::Int64, false, {}},
                         {"a", Type::Int64, false, {}}, {"dead_a", Type::Int64, false, {}}}, {}};
  const Schema schema_b{{{"k1", Type::Int64, false, {}}, {"b", Type::Int64, false, {}},
                         {"dead_b", Type::Int64, false, {}}}, {}};
  const Schema schema_c{{{"k2", Type::Int64, false, {}}, {"c", Type::Int64, false, {}},
                         {"dead_c", Type::Int64, false, {}}}, {}};

  for (std::size_t workers : {1, 8}) {
    auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
    Session session(runtime, 16 << 20);
    auto qa = session.FromTable(Table::FromBatches(schema_a, {
        FixtureBatch(schema_a, {{1, 2, 3, 2}, {10, 20, 30, 10}, {100, 200, 300, 400}, {9, 9, 9, 9}}),
    }));
    auto qb = session.FromTable(Table::FromBatches(schema_b, {
        FixtureBatch(schema_b, {{1, 2}, {5, 6}, {8, 8}}),
    }));
    auto qc = session.FromTable(Table::FromBatches(schema_c, {
        FixtureBatch(schema_c, {{10, 20}, {70, 80}, {7, 7}}),
    }));

    // 3-way join projecting only a + c (drops k1, k2, b, dead_a, dead_b, dead_c).
    auto joined = qa.Join(qb, {"k1"}, {"k1"}, JoinType::Inner)
                    .Join(qc, {"k2"}, {"k2"}, JoinType::Inner)
                    .Select({Col("a").Add(Col("c")).Alias("s")})
                    .Sort({{"s"}})
                    .Collect();
    CHECK(Values(joined, 0) == (std::vector<Cell>{170, 280, 470}));

    // Zero-column join output feeding CountRows across every join type with residual filter.
    for (auto type : {JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full,
                      JoinType::LeftSemi, JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti}) {
      auto cnt = qa.Join(qb, {"k1"}, {"k1"}, type, Col("a").Less(Lit(int64_t{350})))
                   .Select({CountRows().Alias("n")})
                   .Collect();
      const int64_t expected = type == JoinType::Inner ? 2
                             : type == JoinType::Left ? 4
                             : type == JoinType::Right ? 2
                             : type == JoinType::Full ? 4
                             : type == JoinType::LeftSemi ? 2
                             : type == JoinType::LeftAnti ? 2
                             : type == JoinType::RightSemi ? 2
                             : 0;
      CHECK(Values(cnt, 0) == (std::vector<Cell>{expected}));
    }

    // The same without keys. Of eight pairs, the three with a < 350 and b = 5 match.
    for (auto type : {JoinType::Inner, JoinType::Left, JoinType::Right, JoinType::Full,
                      JoinType::LeftSemi, JoinType::LeftAnti, JoinType::RightSemi, JoinType::RightAnti}) {
      auto cnt = qa.Join(qb, {}, {}, type, Col("a").Less(Lit(int64_t{350})).And(Col("b").Equal(Lit(int64_t{5}))))
                   .Select({CountRows().Alias("n")})
                   .Collect();
      const int64_t expected = type == JoinType::Inner ? 3
                             : type == JoinType::Left ? 4
                             : type == JoinType::Right ? 4
                             : type == JoinType::Full ? 5
                             : type == JoinType::LeftSemi ? 3
                             : 1;
      CHECK(Values(cnt, 0) == (std::vector<Cell>{expected}));
    }

    // A column that fails in one branch of a UnionAll fails only if somebody reads it.
    auto u_bad = qa.Select({Col("k1"), Col("a").Modulo(Lit(int64_t{0})).Alias("m")});
    auto u_ok = qb.Select({Col("k1"), Col("b").Alias("m")});
    CHECK(Values(u_ok.UnionAll(u_bad).Select({Col("k1")}).Sort({{"k1"}}).Collect(), 0) == (std::vector<Cell>{1, 1, 2, 2, 2, 3}));
    bool threw = false;
    try {
      (void)u_ok.UnionAll(u_bad).Select({Col("m")}).Collect();
    } catch (const EngineError&) {
      threw = true;
    }
    CHECK(threw);

    // SingleRow with 0 needed columns still enforces <= 1 row.
    threw = false;
    try {
      (void)QueryAccess::SingleRow(qa).Select({CountRows().Alias("n")}).Collect();
    } catch (const EngineError&) {
      threw = true;
    }
    CHECK(threw);
    CHECK(Values(QueryAccess::SingleRow(qa.Filter(Lit(false))).Select({CountRows().Alias("n")}).Collect(), 0) ==
          (std::vector<Cell>{1}));

    // COUNT(DISTINCT) with an extra unused non-throwing aggregate column dropped.
    auto cd = qa.GroupBy({Col("k1")}, {Col("k2").CountDistinct().Alias("cd"), Col("dead_a").Count().Alias("dc")})
                .Select({Col("k1"), Col("cd")})
                .Sort({{"k1"}})
                .Collect();
    CHECK(Values(cd, 0) == (std::vector<Cell>{1, 2, 3}));
    CHECK(Values(cd, 1) == (std::vector<Cell>{1, 2, 1}));

    // Sort -> Limit -> Select with unselected sort key preserves TopK order.
    auto topk = qa.Sort({{"a", true}}).Limit(2).Select({Col("k1")}).Collect();
    CHECK(Values(topk, 0) == (std::vector<Cell>{2, 3}));

    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }

  // Spilled GraceJoin with 0 output columns (CountRows) and with filtered partial output.
  auto directory = (std::filesystem::temp_directory_path() / "quixote-join-prune-spill-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  {
    auto runtime = MakeTestRuntime({2, 2, 64 << 20, std::filesystem::canonical(directory), 64 << 20});
    Session session(runtime, 4 << 20);
    // 60k rows * 56 index bytes/row > 2 MiB (limit / 2), forcing GraceJoin spill even
    // after column pruning drops `b` and `dead_b` from the build side.
    constexpr size_t n = 60000;
    std::vector<Cell> rk(n), rv(n), rdead(n);
    for (size_t i = 0; i < n; ++i) {
      rk[i] = static_cast<int64_t>(i % 40);
      rv[i] = static_cast<int64_t>(i);
      rdead[i] = static_cast<int64_t>(i * 7);
    }
    auto right = session.FromTable(Table::FromBatches(schema_b, {FixtureBatch(schema_b, {rk, rv, rdead})}));
    std::vector<Cell> lk(20), lk2(20), la(20), ldead(20);
    for (size_t i = 0; i < 20; ++i) {
      lk[i] = static_cast<int64_t>(i);
      lk2[i] = 0;
      la[i] = 1000;
      ldead[i] = 999;
    }
    auto left = session.FromTable(Table::FromBatches(schema_a, {FixtureBatch(schema_a, {lk, lk2, la, ldead})}));

    // 0-column output from spilled Inner join -> CountRows.
    auto cnt = left.Join(right, {"k1"}, {"k1"}, JoinType::Inner).Select({CountRows().Alias("n")}).Collect();
    int64_t exp_cnt = 0;
    for (size_t i = 0; i < n; ++i) exp_cnt += (i % 40 < 20);
    CHECK(Values(cnt, 0) == (std::vector<Cell>{exp_cnt}));
    CHECK(runtime->stats().total_spilled_bytes > 0 && runtime->stats().spilled_bytes == 0);

    // Filtered spilled LeftSemi projecting only non-key column `a`.
    auto lsemi = left.Join(right, {"k1"}, {"k1"}, JoinType::LeftSemi, Col("b").Less(Col("a")))
                     .Select({Col("a")}).Collect();
    CHECK(lsemi.num_rows() == 20);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().spilled_bytes == 0);
  }
  CHECK(std::filesystem::is_empty(directory));
  std::filesystem::remove(directory);
}
}  // namespace

int main() {
  RUN(OverlappingFilterWords());
  RUN(CollidingIntegerKeys());
  RUN(GatherAcrossBuildBatchBoundaries());
  RUN(ConsecutiveBuildWithinBudget());
  RUN(RepeatedStringOffsets());
  RUN(CancelDuringBuild());
  RUN(ConcurrentNestedBuilds());
  RUN(ABatchIsPassedOnWhileTheScanLooksForRoom());
  RUN(SparseBuildRejectsBloomCollision());
  RUN(SharedLeafKeepsProbeFilters());
  RUN(SharedInput(1));
  RUN(SharedInput(8));
  RUN(RepeatedSubplanEvaluatedOnce(1));
  RUN(RepeatedSubplanEvaluatedOnce(8));
  RUN(LimitedBuildWithOutstandingIO());
  RUN(UnorderedJoinReleasesForeignBatchWithoutHoldingNextRange());
  RUN(DuplicateChainBeforeLeftEOF(1, 1, 2, 12000));
  // Two contexts take turns on the worker. The later range must wait while
  // the earlier range emits several batches of matches.
  RUN(DuplicateChainBeforeLeftEOF(1, 2, 65536, 8));
  RUN(DuplicateChainBeforeLeftEOF(2, 2, 65536, 8));
  RUN(DuplicateChainAcrossBatches());
  RUN(BufferedSmallBatchesJoin());
  RUN(NestedSpilledJoinFeedsCrossJoinBuild());
  RUN(SpillSmallBatchesWithinQuota(false));
  RUN(SpillSmallBatchesWithinQuota(true));
  RUN(SpillWritersLeaveAContextFree(2));
  RUN(SpillWritersLeaveAContextFree(4));
  RUN(SpillSkewedFullJoin());
  RUN(SpillEmitsBuildRowsInOrder(JoinType::Full));
  RUN(SpillEmitsBuildRowsInOrder(JoinType::RightSemi));
  for (auto type : {JoinType::Inner, JoinType::Left, JoinType::Full, JoinType::LeftSemi, JoinType::RightSemi})
    for (bool filtered : {false, true}) RUN(LimitedJoinTakesFewerContexts(type, filtered));
  RUN(SemiJoinHandsOnABatchWhoseRowsAllStay());
  RUN(UniqueAndSingleRowJoinsHandOnLeftColumns());
  RUN(LeavesRoomForBatchesOfTheNextStep());
  RUN(LeavesRoomBehindAJoinOnDisk());
  RUN(RightSemiAndRightAntiTests());
  RUN(ColumnPruningTests());
  const Schema schema{{{"k", Type::Int64, true, {}}, {"v", Type::Int64, false, {}}}, {}};
  for (std::size_t workers : {1, 8}) {
    auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
    Session session(runtime, 16 << 20);
    auto left = session.FromTable(Table::FromBatches(schema,
        {FixtureBatch(schema, {{1, 2, {}, 1}, {10, 20, 30, 40}}, 3, true)}));
    auto right = session.FromTable(Table::FromBatches(schema,
        {FixtureBatch(schema, {{1, {}, 1}, {10, 12, 11}})}));
    auto join = [&](JoinType type) { return left.Join(right, {"k"}, {"k"}, type); };
    auto inner = join(JoinType::Inner).Sort({{"v"}, {"v_right"}}).Collect();
    CHECK(Values(inner, 3) == (std::vector<Cell>{10, 11, 10, 11}));
    CHECK(Values(inner, 1) == (std::vector<Cell>{10, 10, 40, 40}));
    auto outer = join(JoinType::Left).Sort({{"v"}, {"v_right"}}).Collect();
    CHECK(outer.schema().fields[3].nullable);
    CHECK(Values(outer, 3) == (std::vector<Cell>{10, 11, {}, {}, 10, 11}));
    for (auto type : {JoinType::Right, JoinType::Full}) {
      auto result = left.Join(right, {"k"}, {"k"}, type, Col("v").Less(Col("v_right"))).Collect();
      CHECK(join(type).Explain().starts_with(type == JoinType::Right ? "right join" : "full join"));
      CHECK(result.schema().fields[1].nullable);
      CHECK(result.schema().fields[3].nullable == (type == JoinType::Full));
      CHECK(Values(result, 1) == (type == JoinType::Full ? std::vector<Cell>{10, 20, 30, 40, {}, {}}
                                                          : std::vector<Cell>{10, {}, {}}));
      CHECK(Values(result, 3) == (type == JoinType::Full ? std::vector<Cell>{11, {}, {}, {}, 10, 12}
                                                          : std::vector<Cell>{11, 10, 12}));
      CHECK(left.Join(right.Limit(0), {"k"}, {"k"}, type).Collect().num_rows() ==
            (type == JoinType::Full ? 4 : 0));
      CHECK(left.Limit(0).Join(right.Limit(0), {"k"}, {"k"}, type).Collect().num_rows() == 0);
    }
    CHECK(join(JoinType::LeftSemi).schema() == schema);
    CHECK(Values(join(JoinType::LeftAnti).Sort({{"v"}}).Collect(), 1) ==
          (std::vector<Cell>{20, 30}));
    CHECK(left.Join(right, {}, {}, JoinType::Cross).Collect().num_rows() == 12);
    CHECK(left.Join(right, {"k"}, {"k"}, JoinType::LeftSemi,
                    Col("v").Less(Col("v_right"))).Collect().num_rows() == 1);
  }
}
