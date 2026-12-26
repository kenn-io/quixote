// SPDX-License-Identifier: MIT
#include <atomic>
#include <algorithm>
#include <array>
#include <latch>
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "give_way.h"
#include "runtime_factory.h"
#include "scan.h"
#include "test_platform.h"
#include "topk_cutoff.h"
#include <thread>

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

Batch Compact(const std::shared_ptr<QueryBudget>& budget, const Batch& input,
              std::span<const uint32_t> selection) {
  auto column = GatherColumn(budget, input.schema().fields[0], Columns(input)[0], selection);
  return MakeBatch(budget, input.schema(), selection.size(), {&column, 1});
}

struct DelayedScan : ScanPlan {
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  mutable std::latch reading{1}, release{1}, later{1}, later_finished{1};
  mutable std::atomic<int> finished_reads{0};
  const Schema& schema() const override { return fields; }
  struct State : ScanState {
    const DelayedScan& plan;
    std::shared_ptr<QueryBudget> budget;
    std::array<int, 2> steps{};
    std::array<std::optional<Batch>, 2> filters, output;
    State(const DelayedScan& plan, std::shared_ptr<QueryBudget> budget)
        : plan(plan), budget(std::move(budget)) {}
    std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(std::size_t context, uint32_t,
                       std::span<const uint32_t> selection) override {
      output[context] = Compact(budget, *filters[context], selection);
      return {Columns(*output[context]), true};
    }
    ScanResult Next(QueryState& query, std::size_t context, uint64_t max_rows, ScanWork&) override {
      switch (steps[context]++) {
        case 0:
          query.StartIO(context, [this, context] {
            if (context == 0) { plan.reading.count_down(); plan.release.wait(); }
            ++plan.finished_reads;
          });
          return {ScanStatus::Waiting, {}, 0};
        case 1:
        case 2: {
          const auto part = 2 * context + steps[context] - 2;
          const uint64_t offsets[] = {0, 3, 4, 6};
          const uint64_t counts[] = {3, 1, 2, 1};
          const uint64_t ordinal = offsets[part], rows = counts[part];
          CHECK(rows <= max_rows);
          auto data = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
          for (uint64_t r = 0; r < rows; ++r) {
            const int64_t value = 10 + ordinal + r;
            std::memcpy(data.data() + r * sizeof(value), &value, sizeof(value));
          }
          Column column{std::move(data).Freeze(), {}, 0};
          filters[context] = MakeBatch(budget, plan.fields, rows, {&column, 1});
          if (context == 1 && part == 2) plan.later.count_down();
          return {ScanStatus::Ready, Columns(*filters[context]), rows, ordinal};
        }
        default:
          if (context == 1) plan.later_finished.count_down();
          return {ScanStatus::Finished, {}, 0};
      }
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter>) const override {
    CHECK(contexts == 2 && projection.outputs == std::vector<std::size_t>{0});
    return std::make_unique<State>(*this, std::move(budget));
  }
};

// Small, uneven pages exercise the real pipeline and scheduler independently of
// a file's encoding. The latch lets another query queue while one slice runs.
struct SmallPageScan : ScanPlan {
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  mutable std::latch entered{1}, release{1};
  mutable std::atomic<uint64_t> rows{0};
  const Schema& schema() const override { return fields; }
  struct State : ScanState {
    const SmallPageScan& plan;
    std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override { return {}; }
    std::shared_ptr<QueryBudget> budget;
    std::optional<Batch> filters, output;
    State(const SmallPageScan& plan, std::shared_ptr<QueryBudget> budget)
        : plan(plan), budget(std::move(budget)) {}
    ScanOutput Hydrate(std::size_t, uint32_t,
                       std::span<const uint32_t> selection) override {
      output = Compact(budget, *filters, selection);
      return {Columns(*output), true};
    }
    ScanResult Next(QueryState&, std::size_t, uint64_t max_rows, ScanWork&) override {
      const uint64_t begin = plan.rows;
      if (begin == 98321) return {ScanStatus::Finished, {}, 0};
      if (!begin) { plan.entered.count_down(); plan.release.wait(); }
      const uint64_t count = std::min<uint64_t>({max_rows, 1000, 98321 - begin});
      auto data = MutableBuffer::Allocate(budget, count * sizeof(int64_t));
      for (uint64_t r = 0; r < count; ++r) {
        const int64_t value = begin + r;
        std::memcpy(data.data() + r * sizeof(value), &value, sizeof(value));
      }
      Column column{std::move(data).Freeze(), {}, 0};
      plan.rows += count;
      filters = MakeBatch(budget, plan.fields, count, {&column, 1});
      return {ScanStatus::Ready, Columns(*filters), count, begin};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter>) const override {
    CHECK(contexts == 1 && projection.outputs == std::vector<std::size_t>{0});
    return std::make_unique<State>(*this, std::move(budget));
  }
};

// Every page loses one row to the filter `x > -1`. Context zero reads them all.
struct FilteredPageScan : ScanPlan {
  static constexpr uint64_t kPages = 20, kKept = 1000;
  explicit FilteredPageScan(bool tight) : tight(tight) {}
  const bool tight;
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  const Schema& schema() const override { return fields; }
  struct State : ScanState {
    const FilteredPageScan& plan;
    std::shared_ptr<QueryBudget> budget;
    uint64_t page = 0;
    MutableBuffer held;
    std::optional<Batch> filters, output;
    State(const FilteredPageScan& plan, std::shared_ptr<QueryBudget> budget)
        : plan(plan), budget(std::move(budget)) {}
    std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(std::size_t, uint32_t, std::span<const uint32_t> selection) override {
      output = Compact(budget, *filters, selection);
      return {Columns(*output), true};
    }
    ScanResult Next(QueryState&, std::size_t context, uint64_t, ScanWork&) override {
      if (context || page == kPages) return {ScanStatus::Finished, {}, 0};
      held = {};
      auto data = MutableBuffer::Allocate(budget, (kKept + 1) * sizeof(int64_t));
      for (uint64_t r = 0; r <= kKept; ++r) {
        const int64_t value = r < kKept ? page * kKept + r : -1;
        std::memcpy(data.data() + r * sizeof(value), &value, sizeof(value));
      }
      Column column{std::move(data).Freeze(), {}, 0};
      filters = MakeBatch(budget, plan.fields, kKept + 1, {&column, 1});
      // Leave room to filter this page, but not to copy several of them into one.
      constexpr uint64_t room = 32 << 10;
      if (plan.tight) held = MutableBuffer::Allocate(budget, budget->state()->Available() - room);
      return {ScanStatus::Ready, Columns(*filters), kKept + 1, page++ * (kKept + 1)};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection&, std::size_t, std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this, std::move(budget));
  }
};

// A scan combines small batches. Without memory for the copy it has to hand on
// the batches it kept, one by one, and here the consumer has room for only two.
void GatheredBatchesArriveOnce(bool tight) {
  constexpr uint64_t limit = 128 << 20;
  auto runtime = MakeTestRuntime({2, 1, 2 * limit});
  Session session(runtime, limit);
  auto source = std::make_shared<FilteredPageScan>(tight);
  auto plan = std::make_shared<BoundPlan>(BindFilter(BindInput(source->schema()), Col("x").Greater(Lit(int64_t{-1}))));
  auto output = std::make_shared<OutputState>();
  output->internal_sink = output->accepts_gathered = true;
  output->ordered_output = false;
  output->max_buffered = 2;
  auto body = MakePipeline(std::make_shared<Input>(source), plan, output, false, 2, limit).invoke;
  std::vector<uint64_t> sizes;
  std::vector<Cell> values;
  std::size_t blocked = 0;
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, std::size_t index) {
    if (output->finished) return InvokeResult::Finished;
    const auto result = body(state, index);
    std::lock_guard lock(output->mutex);
    CHECK(!output->finished || !output->batch);
    if (output->finished) state.Wake();
    if (result != InvokeResult::OutputBlocked) return result;
    // Take one batch each time a producer cannot go on. Either context can be
    // the last one to finish and wait for the queue.
    ++blocked;
    const auto batch = output->TakeBatch();
    CHECK(batch);
    sizes.push_back(batch->num_rows());
    for (const auto& value : Values(Table::FromBatches(source->schema(), {*batch}))) values.push_back(value);
    return InvokeResult::Ready;
  }, limit, {}, 2);
  query->Wait();
  CHECK(output->finished && !output->failed && blocked == sizes.size());
  CHECK(values.size() == FilteredPageScan::kPages * FilteredPageScan::kKept);
  for (std::size_t i = 0; i < values.size(); ++i) CHECK(values[i] == int64_t(i));
  if (tight) CHECK(sizes == std::vector<uint64_t>(FilteredPageScan::kPages, FilteredPageScan::kKept));
  else CHECK(sizes.size() < FilteredPageScan::kPages / 2);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// As many rows in a batch as the reader asks for, up to a page.
struct AskedRowsScan : ScanPlan {
  static constexpr uint64_t kRows = 50'000, kPage = 1000;
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  mutable std::atomic<uint64_t> taken{0}, batches{0};
  const Schema& schema() const override { return fields; }
  struct State : ScanState {
    const AskedRowsScan& plan;
    std::shared_ptr<QueryBudget> budget;
    std::vector<std::optional<Batch>> filters, output;
    State(const AskedRowsScan& plan, std::shared_ptr<QueryBudget> budget, std::size_t contexts)
        : plan(plan), budget(std::move(budget)), filters(contexts), output(contexts) {}
    std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(std::size_t context, uint32_t, std::span<const uint32_t> selection) override {
      output[context] = Compact(budget, *filters[context], selection);
      return {Columns(*output[context]), true};
    }
    ScanResult Next(QueryState&, std::size_t context, uint64_t max_rows, ScanWork&) override {
      const auto begin = plan.taken.fetch_add(std::min(max_rows, kPage));
      if (begin >= kRows) return {ScanStatus::Finished, {}, 0};
      const auto rows = std::min({max_rows, kPage, kRows - begin});
      ++plan.batches;
      auto data = MutableBuffer::Allocate(budget, rows * sizeof(int64_t));
      for (uint64_t r = 0; r < rows; ++r) {
        const int64_t value = begin + r;
        std::memcpy(data.data() + r * sizeof(value), &value, sizeof(value));
      }
      Column column{std::move(data).Freeze(), {}, 0};
      filters[context] = MakeBatch(budget, plan.fields, rows, {&column, 1});
      return {ScanStatus::Ready, Columns(*filters[context]), rows, begin};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection&, std::size_t contexts, std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this, std::move(budget), contexts);
  }
};

// The guess for a long text makes the first batches small. Rows that a filter rejects have no text, so the next
// batches have to grow, also for a stage that takes them in any order.
void BatchesGrowWhileNoRowIsLeft() {
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  auto source = std::make_shared<AskedRowsScan>();
  const auto result = QueryAccess::Make(session, std::make_shared<Input>(source)).Filter(Col("x").Less(Lit(int64_t{0})))
      .Select({Col("x").Cast(Type::Utf8).Repeat(Lit(int64_t{1'000'000})).Alias("text"), Col("x")})
      .Sort({{"text"}, {"x"}}).Collect();
  CHECK(result.num_rows() == 0 && source->taken >= AskedRowsScan::kRows);
  CHECK(source->batches < 10 * AskedRowsScan::kRows / AskedRowsScan::kPage);
}

Executor* observed_cpu = nullptr;
std::unique_ptr<Executor> ObserveCpu(std::size_t count) {
  auto executor = MakeTestExecutor(count);
  observed_cpu = executor.get();
  return executor;
}

void GroupedBackpressureQuiesces() {
  auto runtime = RuntimeAccess::Make({1, 1, 32 << 20}, ObserveCpu);
  Session session(runtime, 24 << 20);
  auto source = std::make_shared<SmallPageScan>();
  source->release.count_down();
  auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(source->schema()), {Col("x")}, {CountRows()}));
  auto output = std::make_shared<OutputState>();
  auto body = MakePipeline(std::make_shared<Input>(source), plan, output, false, 1, 24 << 20).invoke;
  std::atomic<int> calls{0};
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, std::size_t index) {
    // Turn a runaway rescheduling bug into a finite test failure.
    if (++calls > 100) throw std::runtime_error("grouped output did not quiesce");
    return body(state, index);
  }, {}, [output] { output->Fail(); });
  observed_cpu->Drain();
  const auto settled_calls = calls.load();
  bool ready;
  { std::lock_guard lock(output->mutex); ready = !output->failed && output->batch.has_value(); }
  query->Cancel();
  try { query->Wait(); } catch (const std::exception&) {}
  if (!ready || settled_calls >= 20)
    throw std::runtime_error("grouped scan did not settle with queued output; invocations=" + std::to_string(settled_calls));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// A reader may hold an old top-K bound, but never one row's key with another
// row's position: that pair could drop a tie that belongs in the result.
void CutoffSnapshotsStayPaired() {
  TopKCutoff cutoff(0, Type::Int64, {0, false, false}, true);
  constexpr int64_t rows = 20000;
  std::latch start{4};
  std::atomic<bool> done{false};
  auto write = [&](int64_t parity) {
    start.arrive_and_wait();
    for (int64_t key = rows + parity; key > 0; key -= 2) cutoff.Tighten(key, 7 * static_cast<uint64_t>(key));
  };
  auto read = [&] {
    TopKCutoff::View view;
    start.arrive_and_wait();
    for (auto last = view.bound; !done; last = view.bound) {
      cutoff.Refresh(view);
      CHECK(view.bound <= last);
      if (view.active()) CHECK(cutoff.Rank(view.bound.ordinal / 7) == view.bound.rank);
    }
  };
  {
    std::jthread a(read), b(read);
    { std::jthread c(write, 0), d(write, 1); }
    done = true;
  }
  TopKCutoff::View view;
  cutoff.Tighten(-3, 90);
  cutoff.Tighten(-3, 95);
  cutoff.Tighten(5, 10);
  cutoff.Refresh(view);
  CHECK((view.bound == TopKCutoff::Bound{cutoff.Rank(-3), 90}));
}

void SmallPages() {
  const GiveWayAtOnce at_once;
  auto runtime = MakeTestRuntime({1, 1, 16 << 20});
  Session session(runtime, 4 << 20);
  auto source = std::make_shared<SmallPageScan>();
  auto query = QueryAccess::Make(session, std::make_shared<Input>(source));
  auto stream = query.Select({Col("x").Sum()}).Stream({{}, 1});
  source->entered.wait();
  auto short_query = RuntimeAccess::Start(session, [source](QueryState&, std::size_t) {
    // Several pages run together, but yield at the row budget even though the
    // page size does not divide it. The short query must precede the next slice.
    CHECK(source->rows == 32768);
    return InvokeResult::Finished;
  });
  source->release.count_down();
  short_query->Wait();
  auto result = stream.Next();
  CHECK(result && Values(Table::FromBatches(stream.schema(), {*result})) ==
        (std::vector<Cell>{4833460360}));
  CHECK(!stream.Next());

  // Collect and pull streaming preserve all rows across quantum boundaries.
  for (const bool collect : {true, false}) {
    auto projected_source = std::make_shared<SmallPageScan>();
    projected_source->release.count_down();
    auto projected = QueryAccess::Make(session, std::make_shared<Input>(projected_source));
    std::vector<Batch> batches;
    if (collect) {
      auto table = projected.Collect({{}, 1});
      batches.assign(table.batches().begin(), table.batches().end());
    } else {
      auto output = projected.Stream({{}, 1});
      while (auto batch = output.Next()) batches.push_back(std::move(*batch));
    }
    const auto values = Values(Table::FromBatches(projected_source->schema(), batches));
    CHECK(values.size() == 98321);
    for (std::size_t i = 0; i < values.size(); ++i) CHECK(values[i] == int64_t(i));
  }

  auto cancelled_source = std::make_shared<SmallPageScan>();
  auto cancelled = QueryAccess::Make(session, std::make_shared<Input>(cancelled_source))
      .Select({Col("x").Sum()}).Stream({{}, 1});
  cancelled_source->entered.wait();
  session.Cancel();
  cancelled_source->release.count_down();
  bool caught = false;
  try { (void)cancelled.Next(); }
  catch (const EngineError& error) { caught = error.code() == ErrorCode::Cancelled; }
  CHECK(caught && cancelled_source->rows == 1000);
}

// Fake ScanPlan supporting FetchPositions to test late-materialized top-K
// lifecycle: require_positions, failures, cancellation, mismatches, and chunked gather.
struct FakePositionScan : ScanPlan {
  struct Config {
    uint64_t total_rows = 2000;
    uint64_t batch_rows = 250;
    size_t extra_payload_cols = 0;
    size_t payload_string_bytes = 0;
    bool fail_phase1 = false;
    bool fail_between_throw = false;
    bool fail_between_null = false;
    bool fail_phase2_open = false;
    bool fail_phase2_next = false;
    bool mismatch_drop_row = false;
    bool latch_phase1 = false;
    bool latch_between = false;
    bool latch_phase2 = false;
  };
  Schema fields{{{"k", Type::Int64, true, {}}, {"p", Type::Int64, false, {}}}, {}};
  std::shared_ptr<Config> cfg;
  std::shared_ptr<const std::pmr::vector<uint64_t>> positions;
  mutable std::atomic<int> phase1_opens{0}, phase2_opens{0}, phase2_next_calls{0};
  mutable std::atomic<bool> saw_require_positions{false};
  mutable std::atomic<size_t> phase1_columns{0};
  mutable std::atomic<uint64_t> phase2_open_used_bytes{0}, phase2_positions_cap_bytes{0};
  mutable std::latch entered{1}, release{1};
  std::shared_ptr<FakePositionScan> root;

  explicit FakePositionScan(Config config)
      : cfg(std::make_shared<Config>(config)) {
    for (size_t i = 0; i < cfg->extra_payload_cols; ++i)
      fields.fields.push_back({"p" + std::to_string(i), Type::Int64, false, {}});
    if (cfg->payload_string_bytes)
      fields.fields.push_back({"payload_str", Type::Utf8, false, {}});
  }

  const Schema& schema() const override { return fields; }
  bool CanFetchPositions() const override { return !positions; }
  bool IsPositionFetch() const override { return positions != nullptr; }
  std::optional<uint64_t> EstimatedRows() const override { return cfg->total_rows; }

  std::shared_ptr<ScanPlan> FetchPositions(
      std::shared_ptr<const std::pmr::vector<uint64_t>> pos) const override {
    if (cfg->latch_between) {
      entered.count_down();
      release.wait();
    }
    if (cfg->fail_between_throw) throw EngineError(ErrorCode::IO, "between-phase fetch failure");
    if (cfg->fail_between_null) return {};
    auto copy = std::make_shared<FakePositionScan>(*cfg);
    copy->positions = std::move(pos);
    copy->root = const_cast<FakePositionScan*>(this)->shared_from_parent();
    return copy;
  }

  std::shared_ptr<FakePositionScan> shared_from_parent() { return root ? root : self_ref.lock(); }
  std::weak_ptr<FakePositionScan> self_ref;

  struct State : ScanState {
    const FakePositionScan& plan;
    std::shared_ptr<QueryBudget> budget;
    std::vector<size_t> outputs;
    std::atomic<uint64_t> next_row{0};
    std::vector<std::optional<Batch>> buffers;

    State(const FakePositionScan& p, std::shared_ptr<QueryBudget> b,
          const ScanProjection& proj, size_t contexts)
        : plan(p), budget(std::move(b)), outputs(proj.outputs), buffers(contexts) {}

    std::optional<std::span<const Column>> BorrowOutput(std::size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(std::size_t context, uint32_t, std::span<const uint32_t> selection) override {
      auto cols = Columns(*buffers[context]);
      std::vector<Column> out;
      out.reserve(cols.size());
      for (size_t i = 0; i < cols.size(); ++i)
        out.push_back(GatherColumn(budget, plan.fields.fields[outputs[i]], cols[i], selection));
      Schema sub;
      for (auto c : outputs) sub.fields.push_back(plan.fields.fields[c]);
      buffers[context] = MakeBatch(budget, sub, selection.size(), out);
      return {Columns(*buffers[context]), true};
    }

    ScanResult Next(QueryState& query, std::size_t context, uint64_t max_rows, ScanWork&) override {
      auto* owner = plan.root ? plan.root.get() : &plan;
      if (plan.positions) {
        ++owner->phase2_next_calls;
        if (plan.cfg->latch_phase2) {
          if (next_row.load() == 0) {
            owner->entered.count_down();
            owner->release.wait();
          }
          if (query.IsTerminal()) return {ScanStatus::Waiting, {}, 0};
        }
        if (plan.cfg->fail_phase2_next) throw EngineError(ErrorCode::IO, "phase2 next failure");
        const auto total = plan.positions->size();
        const auto start = next_row.fetch_add(std::min<uint64_t>(max_rows, plan.cfg->batch_rows));
        if (start >= total) return {ScanStatus::Finished, {}, 0};
        auto count = std::min<uint64_t>({max_rows, plan.cfg->batch_rows, total - start});
        if (plan.cfg->mismatch_drop_row && start == 0 && count > 0) --count;
        if (!count) return {ScanStatus::Finished, {}, 0};
        Schema sub;
        std::vector<Column> cols;
        for (auto c : outputs) {
          sub.fields.push_back(plan.fields.fields[c]);
          if (plan.fields.fields[c].type == Type::Utf8) {
            const size_t w = plan.cfg->payload_string_bytes;
            auto offsets = MutableBuffer::Allocate(budget, (count + 1) * sizeof(int32_t));
            auto values = MutableBuffer::Allocate(budget, count * w);
            auto* off = reinterpret_cast<int32_t*>(offsets.data());
            auto* dst = reinterpret_cast<char*>(values.data());
            for (uint64_t i = 0; i < count; ++i) {
              off[i] = static_cast<int32_t>(i * w);
              std::memset(dst + i * w, 'a' + static_cast<int>((*plan.positions)[start + i] % 26), w);
            }
            off[count] = static_cast<int32_t>(count * w);
            cols.emplace_back(std::move(values).Freeze(), Buffer{}, 0, 0, std::move(offsets).Freeze(), 4);
          } else {
            auto buf = MutableBuffer::Allocate(budget, count * sizeof(int64_t));
            auto* dst = reinterpret_cast<int64_t*>(buf.data());
            for (uint64_t i = 0; i < count; ++i) {
              const uint64_t pos = (*plan.positions)[start + i];
              dst[i] = c == 0 ? static_cast<int64_t>(pos % 17) : static_cast<int64_t>(pos * 10 + 3);
            }
            cols.push_back({std::move(buf).Freeze(), {}});
          }
        }
        buffers[context] = MakeBatch(budget, sub, count, cols);
        return {ScanStatus::Ready, Columns(*buffers[context]), count, start};
      }

      // Phase 1 full scan
      if (plan.cfg->latch_phase1) {
        if (next_row.load() == 0) {
          owner->entered.count_down();
          owner->release.wait();
        }
        if (query.IsTerminal()) return {ScanStatus::Waiting, {}, 0};
      }
      if (plan.cfg->fail_phase1) throw EngineError(ErrorCode::IO, "phase1 next failure");
      const auto chunk = std::min<uint64_t>(max_rows, plan.cfg->batch_rows);
      const auto start = next_row.fetch_add(chunk);
      if (start >= plan.cfg->total_rows) return {ScanStatus::Finished, {}, 0};
      const auto count = std::min<uint64_t>(chunk, plan.cfg->total_rows - start);
      Schema sub;
      std::vector<Column> cols;
      for (auto c : outputs) {
        sub.fields.push_back(plan.fields.fields[c]);
        if (plan.fields.fields[c].type == Type::Utf8) {
          const size_t w = plan.cfg->payload_string_bytes;
          auto offsets = MutableBuffer::Allocate(budget, (count + 1) * sizeof(int32_t));
          auto values = MutableBuffer::Allocate(budget, count * w);
          auto* off = reinterpret_cast<int32_t*>(offsets.data());
          auto* dst = reinterpret_cast<char*>(values.data());
          for (uint64_t i = 0; i < count; ++i) {
            off[i] = static_cast<int32_t>(i * w);
            std::memset(dst + i * w, 'a' + static_cast<int>((start + i) % 26), w);
          }
          off[count] = static_cast<int32_t>(count * w);
          cols.emplace_back(std::move(values).Freeze(), Buffer{}, 0, 0, std::move(offsets).Freeze(), 4);
        } else {
          auto buf = MutableBuffer::Allocate(budget, count * sizeof(int64_t));
          auto* dst = reinterpret_cast<int64_t*>(buf.data());
          for (uint64_t i = 0; i < count; ++i) {
            const uint64_t pos = start + i;
            dst[i] = c == 0 ? static_cast<int64_t>(pos % 17) : static_cast<int64_t>(pos * 10 + 3);
          }
          cols.push_back({std::move(buf).Freeze(), {}});
        }
      }
      buffers[context] = MakeBatch(budget, sub, count, cols);
      return {ScanStatus::Ready, Columns(*buffers[context]), count, start};
    }
  };

  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
      const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter>) const override {
    auto* owner = root ? root.get() : this;
    if (positions) {
      ++owner->phase2_opens;
      owner->phase2_open_used_bytes = budget->state()->used.load(std::memory_order_relaxed);
      owner->phase2_positions_cap_bytes = positions->capacity() * sizeof(uint64_t);
      if (cfg->fail_phase2_open) throw EngineError(ErrorCode::IO, "phase2 open failure");
    } else {
      ++owner->phase1_opens;
      owner->saw_require_positions = projection.require_positions;
      owner->phase1_columns = projection.outputs.size();
    }
    return std::make_unique<State>(*this, std::move(budget), projection, contexts);
  }
};

std::shared_ptr<FakePositionScan> MakeFakePositionScan(FakePositionScan::Config cfg = {}) {
  auto scan = std::make_shared<FakePositionScan>(cfg);
  scan->self_ref = scan;
  return scan;
}

void LateTopKLifecycleTests() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session(runtime, 32 << 20);

  // 1. Happy path: verify require_positions, single-column phase 1, ties, offset, 1 & 4 threads, collect & stream.
  for (size_t threads : {size_t{1}, size_t{4}}) {
    for (bool collect : {true, false}) {
      auto scan = MakeFakePositionScan({.total_rows = 2000, .batch_rows = 123});
      auto q = QueryAccess::Make(session, std::make_shared<Input>(scan))
          .Sort({{"k", true, false}}).Limit(12, 5);
      std::vector<Batch> batches;
      std::optional<QueryProfile> prof;
      if (collect) {
        auto res = q.Collect({.max_contexts = threads, .profile = true});
        prof = res.profile();
        batches.assign(res.batches().begin(), res.batches().end());
      } else {
        auto st = q.Stream({.max_contexts = threads, .profile = true});
        while (auto b = st.Next()) batches.push_back(std::move(*b));
        prof = st.profile();
      }
      CHECK(scan->phase1_opens == 1 && scan->phase2_opens == 1);
      CHECK(scan->saw_require_positions.load());
      CHECK(scan->phase1_columns.load() == 1);  // Only 'k' read in Phase 1!
      CHECK(prof.has_value());
      bool has_topk = false, has_fetch = false, has_gather = false;
      for (const auto& op : prof->operators) {
        if (op.name == "TopK") has_topk = true;
        if (op.name == "Fetch") has_fetch = true;
        if (op.name == "RankGather") has_gather = true;
      }
      CHECK(has_topk && has_fetch && has_gather);
      auto tbl = Table::FromBatches(scan->schema(), batches);
      auto ks = Values(tbl, 0), ps = Values(tbl, 1);
      CHECK(ks.size() == 12);
      // Max key is 16 (positions 16, 33, 50, ...). Offset 5 picks indices 5..16 -> pos = 16 + 17*(5+i).
      for (size_t i = 0; i < 12; ++i) {
        const int64_t expected_pos = 16 + 17 * static_cast<int64_t>(5 + i);
        CHECK(ks[i] == Cell{int64_t{16}});
        CHECK(ps[i] == Cell{expected_pos * 10 + 3});
      }
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0);

  // 2. Zero survivors in Phase 1 -> Phase 2 never opens, empty result with right schema.
  {
    auto scan = MakeFakePositionScan({.total_rows = 2000, .batch_rows = 250});
    auto res = QueryAccess::Make(session, std::make_shared<Input>(scan))
        .Filter(Col("k").Less(Lit(int64_t{0})))
        .Sort({{"k", true}}).Limit(10).Collect({.max_contexts = 4});
    CHECK(res.num_rows() == 0 && res.schema() == scan->schema());
    CHECK(scan->phase1_opens == 1 && scan->phase2_opens == 0);
  }

  // 3. Multi-chunk RankGather (> 4,096 rows exercises chunked ResolveRanks and Emit),
  //    and declining above kLateTopKMaxRows (16,384).
  {
    auto scan = MakeFakePositionScan({.total_rows = 700000, .batch_rows = 32768});
    // Use K = 10000 (<= 700000/64 = 10937 and <= 16384).
    auto q = QueryAccess::Make(session, std::make_shared<Input>(scan))
        .Sort({{"k", true}}).Limit(10000);
    auto st = q.Stream({.max_contexts = 4, .profile = true});
    uint64_t total = 0;
    size_t batch_count = 0;
    while (auto b = st.Next()) {
      total += b->num_rows();
      ++batch_count;
    }
    CHECK(total == 10000 && batch_count >= 3);
    CHECK(scan->phase2_opens == 1);
    CHECK(scan->phase2_positions_cap_bytes >= 10000 * sizeof(uint64_t));
    CHECK(scan->phase2_open_used_bytes >= scan->phase2_positions_cap_bytes);
  }
  {
    // K = 16385 exceeds kLateTopKMaxRows even though 16385 <= 2000000/64.
    auto scan = MakeFakePositionScan({.total_rows = 2000000, .batch_rows = 32768});
    auto q = QueryAccess::Make(session, std::make_shared<Input>(scan))
        .Sort({{"k", true}}).Limit(16385);
    auto st = q.Stream({.max_contexts = 4});
    uint64_t total = 0;
    while (auto b = st.Next()) total += b->num_rows();
    CHECK(total == 16385 && scan->phase2_opens == 0);
  }
  CHECK(runtime->stats().working_live_bytes == 0);

  // 4. Errors in Phase 1, between phases, Phase 2 Open, Phase 2 Next, and row mismatch.
  auto expect_error = [&](FakePositionScan::Config cfg, ErrorCode expected, bool expect_phase2) {
    auto scan = MakeFakePositionScan(cfg);
    bool caught = false;
    try {
      (void)QueryAccess::Make(session, std::make_shared<Input>(scan))
          .Sort({{"k", true}}).Limit(10).Collect({.max_contexts = 2});
    } catch (const EngineError& e) {
      caught = (e.code() == expected);
    }
    CHECK(caught);
    CHECK((scan->phase2_opens > 0) == expect_phase2);
    CHECK(runtime->stats().working_live_bytes == 0);
  };
  expect_error({.fail_phase1 = true}, ErrorCode::IO, false);
  expect_error({.fail_between_throw = true}, ErrorCode::IO, false);
  expect_error({.fail_between_null = true}, ErrorCode::Internal, false);
  expect_error({.fail_phase2_open = true}, ErrorCode::IO, true);
  expect_error({.fail_phase2_next = true}, ErrorCode::IO, true);
  expect_error({.mismatch_drop_row = true}, ErrorCode::Internal, true);

  // 5. Cancellation in Phase 1, between phases, and in Phase 2.
  for (int stage = 0; stage < 3; ++stage) {
    Session cancel_session(runtime, 16 << 20);
    FakePositionScan::Config cfg;
    cfg.latch_phase1 = (stage == 0);
    cfg.latch_between = (stage == 1);
    cfg.latch_phase2 = (stage == 2);
    auto scan = MakeFakePositionScan(cfg);
    auto st = QueryAccess::Make(cancel_session, std::make_shared<Input>(scan))
        .Sort({{"k", true}}).Limit(10).Stream({.max_contexts = 1});
    scan->entered.wait();
    cancel_session.Cancel();
    scan->release.count_down();
    bool caught = false;
    try { while (st.Next()) {} }
    catch (const EngineError& e) { caught = (e.code() == ErrorCode::Cancelled); }
    CHECK(caught);
    CHECK(runtime->stats().working_live_bytes == 0);
  }

  // 6. Memory limit exceeded in Phase 2 / RankGather: Phase 1 only scans 1 Int64 key
  //    column and fits comfortably, while Phase 2 fetches 66 columns and exhausts the budget.
  {
    auto small_rt = MakeTestRuntime({1, 1, 2 << 20});
    Session tight(small_rt, 160 << 10);
    auto scan = MakeFakePositionScan({.total_rows = 20000, .batch_rows = 200, .extra_payload_cols = 64});
    bool caught = false;
    try {
      (void)QueryAccess::Make(tight, std::make_shared<Input>(scan))
          .Sort({{"k", true}}).Limit(250).Collect({.max_contexts = 1});
    } catch (const EngineError& e) {
      caught = (e.code() == ErrorCode::ResourceLimit);
    }
    CHECK(caught);
    CHECK(scan->phase1_opens == 1);
    CHECK(scan->phase2_opens == 1);
    CHECK(scan->phase2_next_calls > 0);
    CHECK(small_rt->stats().working_live_bytes == 0);
  }

  // 7. Streaming with spill enabled keeps the spill-capable plan when fetched rows
  //    exceed the query budget, while still rewriting small fixed-width streams.
  {
    const auto spill_dir = MakeTestDirectory("quixote-late-topk-spill");
    {
      auto spill_rt = MakeTestRuntime({1, 1, 4 << 20, spill_dir});
      // 1,000 selected rows x (16 + 512) B = 528 KiB > 256 KiB query budget, while
      // 64-row input batches (34 KiB) let SortState spill runs and stream cleanly.
      Session tight(spill_rt, 256 << 10);
      auto wide = MakeFakePositionScan({.total_rows = 70000, .batch_rows = 64, .payload_string_bytes = 512});
      auto st = QueryAccess::Make(tight, std::make_shared<Input>(wide))
          .Sort({{"k", true}}).Limit(1000).Stream({.max_contexts = 1});
      uint64_t rows = 0;
      while (auto b = st.Next()) {
        auto ks = Values(Table::FromBatches(wide->schema(), {*b}), 0);
        for (const auto& cell : ks) CHECK(cell == Cell{int64_t{16}});
        rows += b->num_rows();
      }
      CHECK(rows == 1000);
      CHECK(wide->phase2_opens == 0);
      CHECK(spill_rt->stats().total_spilled_bytes > 0);
      CHECK(spill_rt->stats().working_live_bytes == 0);

      // Small fixed-width stream fits well within limit / 4 and still uses late top-K.
      auto small_scan = MakeFakePositionScan({.total_rows = 2000, .batch_rows = 200});
      auto small_st = QueryAccess::Make(tight, std::make_shared<Input>(small_scan))
          .Sort({{"k", true}}).Limit(10).Stream({.max_contexts = 1});
      uint64_t small_rows = 0;
      while (auto b = small_st.Next()) small_rows += b->num_rows();
      CHECK(small_rows == 10 && small_scan->phase2_opens == 1);
      CHECK(spill_rt->stats().working_live_bytes == 0);
    }
    std::filesystem::remove_all(spill_dir);
  }

  // 8. Parallel multi-key TopK lifts the old 512-row parallel multi-key cap:
  //    multi-key K = 1,000 now rewrites cleanly on multiple contexts with exact results.
  {
    auto check_rule = [&](std::vector<SortKey> keys, size_t threads, uint64_t k, bool expect_late) {
      auto scan = MakeFakePositionScan({.total_rows = 100000, .batch_rows = 4096, .extra_payload_cols = 1});
      auto res = QueryAccess::Make(session, std::make_shared<Input>(scan))
          .Sort(keys).Limit(k).Collect({.max_contexts = threads});
      CHECK(res.num_rows() == k);
      CHECK((scan->phase2_opens == 1) == expect_late);
      return res;
    };
    auto r1 = check_rule({{"k", true}, {"p", false}}, 1, 1000, true);
    auto r4 = check_rule({{"k", true}, {"p", false}}, 4, 1000, true);
    CHECK(Values(r1, 0) == Values(r4, 0) && Values(r1, 1) == Values(r4, 1));
    check_rule({{"k", true}, {"p", false}}, 4, 512, true);
    check_rule({{"k", true}}, 4, 1000, true);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
}

int main() {
  LateTopKLifecycleTests();
  GroupedBackpressureQuiesces();
  GatheredBatchesArriveOnce(false);
  GatheredBatchesArriveOnce(true);
  BatchesGrowWhileNoRowIsLeft();
  CutoffSnapshotsStayPaired();
  SmallPages();
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  auto source = std::make_shared<DelayedScan>();
  auto query = QueryAccess::Make(session, std::make_shared<Input>(source));
  auto stream = query.Stream({{}, 2});
  source->reading.wait(); source->later.wait();
  CHECK(!stream.WaitFor(0ms));
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto short_result = session.FromTable(Table::FromBatches(schema,
      {FixtureBatch(schema, {{7}})})).Collect();
  CHECK(Values(short_result) == (std::vector<Cell>{7}));
  source->release.count_down();
  std::vector<Batch> batches;
  while (auto batch = stream.Next()) batches.push_back(*batch);
  CHECK(Values(Table::FromBatches(schema, batches)) == (std::vector<Cell>{10, 11, 12, 13, 14, 15, 16}));
  CHECK(source->finished_reads == 2);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  // One context finishes while its peer waits for I/O. The aggregate must
  // wake the dormant context and settle after the final input completes.
  auto aggregate_source = std::make_shared<DelayedScan>();
  auto aggregate = QueryAccess::Make(session, std::make_shared<Input>(aggregate_source))
      .Select({Col("x").Sum()}).Stream({{}, 2});
  aggregate_source->reading.wait();
  aggregate_source->later_finished.wait();
  CHECK(!aggregate.WaitFor(0ms));
  aggregate_source->release.count_down();
  auto sum = aggregate.Next();
  CHECK(sum && Values(Table::FromBatches(aggregate.schema(), {*sum})) ==
        (std::vector<Cell>{91}));
  CHECK(!aggregate.Next());
  CHECK(aggregate_source->finished_reads == 2);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  for (const auto limit : {13, 10}) {
    auto filtered_source = std::make_shared<DelayedScan>();
    filtered_source->release.count_down();
    auto filtered = QueryAccess::Make(session, std::make_shared<Input>(filtered_source))
        .Filter(Col("x").Less(Lit(int64_t{limit}))).Collect({{}, 2});
    CHECK(Values(filtered) == (limit == 13 ? std::vector<Cell>{10, 11, 12} : std::vector<Cell>{}));
  }
}
