// SPDX-License-Identifier: MIT
#include <array>
#include <atomic>
#include <iostream>
#include <latch>
#include "check.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "runtime.h"
#include "quixote/error.h"
#include "array_fixture.h"
#include "pipeline.h"

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

void CpuParallelismWithinQuery() {
  auto runtime = MakeTestRuntime({2, 1, 1 << 20});
  Session session(runtime, 1 << 18);
  std::latch entered(2), release(1);
  std::atomic<int> active{0}, peak{0}, calls{0};
  auto query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    const int running = ++active;
    auto old = peak.load();
    while (old < running && !peak.compare_exchange_weak(old, running)) {}
    if (++calls <= 2) entered.count_down();
    release.wait();  // The external test caller releases these CPU bodies.
    --active;
    return InvokeResult::Finished;
  }, {}, {}, 4);
  entered.wait();
  release.count_down();
  query->Wait();
  CHECK(calls == 4 && peak == 2 && active == 0);
}

void OrderedWindow() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  BudgetResource resource(budget);
  OrderedBatches window(2, 1, &resource);
  window.Reserve(0, 0, 1); window.Reserve(1, 1, 1);
  CHECK(window.full() && !window.available(0) && !window.available(1));
  window.Publish(1, FixtureBatch(schema, {{20}}));
  CHECK(!window.front_ready() && window.full());
  window.Publish(0, FixtureBatch(schema, {{10}}));
  CHECK(window.front_ready());
  auto head = window.Take();
  CHECK(Values(Table::FromBatches(schema, {*head})) == (std::vector<Cell>{10}));
  CHECK(window.available(0)); window.Reserve(0, 2, 1);
  window.Publish(0, {});  // An entirely filtered morsel still settles.
  CHECK(window.front_ready());
  head = window.Take();
  CHECK(Values(Table::FromBatches(schema, {*head})) == (std::vector<Cell>{20}));
  CHECK(window.front_ready() && !window.Take() && window.empty());
}

// With several slots each, a context that finished a later batch starts
// another while an earlier batch is outstanding, until enough rows wait.
void OrderedRunAhead() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  BudgetResource resource(budget);
  auto values = [&](const std::optional<Batch>& batch) { return Values(Table::FromBatches(schema, {*batch})); };
  OrderedBatches window(2, 3, &resource);
  CHECK(window.FreeSlot(0, 8) == 0);
  window.Reserve(0, 0, 1);  // Context 0 is still producing the first batch.
  CHECK(window.FreeSlot(0, 8) == 2);
  CHECK(window.FreeSlot(1, 8) == 1);
  window.Reserve(1, 1, 1);
  window.Publish(1, FixtureBatch(schema, {{20, 21}}));
  CHECK(window.FreeSlot(1, 8) == 3);
  window.Reserve(3, 2, 1);
  window.Publish(3, FixtureBatch(schema, {{30}}));
  CHECK(!window.front_ready());
  // Three rows wait. A context may not take an extra slot once that many do.
  CHECK(window.FreeSlot(1, 4) == 5 && window.FreeSlot(1, 3) == SIZE_MAX);
  // Empty filtered batches release their slot immediately so scanning can run
  // ahead, while their ordinal range still settles in order.
  window.Reserve(5, 3, 1);
  window.Publish(5, {});
  CHECK(window.FreeSlot(1, 8) == 5);
  window.Reserve(5, 4, 1);
  window.Publish(5, FixtureBatch(schema, {{40}}));
  CHECK(window.FreeSlot(1, 8) == SIZE_MAX);  // All of its slots hold live batches.
  window.Publish(0, FixtureBatch(schema, {{10}}));
  CHECK(values(window.Take()) == (std::vector<Cell>{10}));
  CHECK(window.FreeSlot(0, 0) == 0);  // Its first slot never depends on the rows waiting.
  CHECK(values(window.Take()) == (std::vector<Cell>{20, 21}));
  CHECK(values(window.Take()) == (std::vector<Cell>{30}));
  CHECK(values(window.Take()) == (std::vector<Cell>{40}));
  CHECK(window.empty() && !window.front_ready());

  // Bounded empty-range bookkeeping: once empty_ranges hits its cap while
  // ordinal 0 is stalled, excess empty results stay in reserved slots and
  // throttle context 1 without blocking context 0 from draining everything.
  OrderedBatches bounded(2, 3, &resource, true, 2);
  bounded.Reserve(0, 0, 1);  // Context 0 stalled on ordinal 0.
  for (uint64_t ord = 1; ord <= 2; ++ord) {
    CHECK(bounded.FreeSlot(1, 8) == 1);
    bounded.Reserve(1, ord, 1);
    bounded.Publish(1, {});  // Stored in empty_ranges; slot 1 is freed.
  }
  // Third empty result exceeds cap=2, so it stays in slot 1 and blocks further run-ahead.
  CHECK(bounded.FreeSlot(1, 8) == 1);
  bounded.Reserve(1, 3, 1);
  bounded.Publish(1, {});
  CHECK(bounded.FreeSlot(1, 8) == SIZE_MAX);
  // Context 0 finishes ordinal 0; ordinals 1..2 drain via empty_ranges, then ordinal 3 takes cleanly.
  bounded.Publish(0, FixtureBatch(schema, {{99}}));
  CHECK(values(bounded.Take()) == (std::vector<Cell>{99}));
  CHECK(bounded.front_ready() && !bounded.Take());
  CHECK(bounded.empty() && !bounded.front_ready());

  // Without an order, any finished batch can leave.
  OrderedBatches any(2, 2, &resource, false);
  any.Reserve(0, 0, 1);
  any.Reserve(3, 7, 1);
  CHECK(!any.front_ready());
  any.Publish(3, FixtureBatch(schema, {{70}}));
  CHECK(any.front_ready() && values(any.Take()) == (std::vector<Cell>{70}) && !any.front_ready());
  any.Publish(0, FixtureBatch(schema, {{1}}));
  CHECK(values(any.Take()) == (std::vector<Cell>{1}) && any.empty());
}

// One context finishes many batches before the first one is there, as with a large row group. It gets more slots for them as
// long as there is memory, and the batches still leave in order. Then it takes the slots that are free again.
void OrderedSlotsGrow() {
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20), small_budget = std::make_shared<QueryBudget>(ledger, 4096);
  BudgetResource resource(budget), little(small_budget);
  OrderedBatches window(3, 2, &resource);
  window.Reserve(0, 0, 1);
  std::set<size_t> slots{0};
  for (int64_t ordinal = 1; ordinal <= 1000; ++ordinal) {
    const auto slot = window.SlotAhead(1);
    CHECK(slot % 3 == 1 && slots.insert(slot).second);
    window.Reserve(slot, ordinal, 1);
    window.Publish(slot, FixtureBatch(schema, {{ordinal}}), 5);
  }
  CHECK(window.waiting_bytes() == 5000 && !window.front_ready());
  window.Publish(0, FixtureBatch(schema, {{0}}));
  for (int64_t ordinal = 0; ordinal <= 1000; ++ordinal) {
    CHECK(Values(Table::FromBatches(schema, {*window.Take()})) == (std::vector<Cell>{ordinal}));
    if (ordinal % 3 != 1) continue;
    const auto slot = window.SlotAhead(1);
    CHECK(slots.contains(slot) && window.available(slot));
    window.Reserve(slot, 1001 + ordinal / 3, 1);
  }
  CHECK(window.count() == 334 && window.waiting_bytes() == 0);

  // Without memory for more slots, those that it has still work.
  OrderedBatches tight(3, 2, &little);
  size_t taken = 0;
  for (size_t slot; (slot = tight.SlotAhead(1)) != SIZE_MAX; ++taken) tight.Reserve(slot, taken + 1, 1);
  CHECK(taken > 1 && taken < 40 && tight.FreeSlot(0, 0) == 0);
}

void ParallelQueries(std::size_t workers, std::size_t contexts) {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  std::vector<Cell> values;
  for (int i = 0; i < 49152; ++i) values.insert(values.end(), {1, {}, 600, 3});
  auto input = Table::FromBatches(schema, {FixtureBatch(schema, {values})});
  auto runtime = MakeTestRuntime({workers, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  auto query = session.FromTable(input).Filter(Col("x").Less(Lit(int64_t{512})))
      .Select({Col("x").Add(Lit(int64_t{10})).Alias("y")});
  const ExecutionOptions options{{}, contexts};
  auto result = query.Collect(options);
  const auto actual = Values(result);
  CHECK(actual.size() == 98304);
  for (std::size_t i = 0; i < actual.size(); i += 2) CHECK(actual[i] == 11 && actual[i+1] == 13);
  auto reduced = query.Select({Col("y").Sum().Alias("total"), Col("y").Count().Alias("n")}).Collect(options);
  CHECK(Values(reduced, 0) == (std::vector<Cell>{1179648}));
  CHECK(Values(reduced, 1) == (std::vector<Cell>{98304}));
  auto stream = query.Stream(options);
  std::vector<Batch> batches;
  while (auto batch = stream.Next()) batches.push_back(*batch);
  runtime->Close();
  CHECK(Values(Table::FromBatches(result.schema(), batches)) == actual);
}

void IndependentReadiness(std::size_t workers) {
  auto runtime = MakeTestRuntime({workers, 1, 1 << 20});
  Session session(runtime, 1 << 18);
  std::array<int, 4> steps{}, values{};
  std::array<std::atomic<int>, 4> active{};
  std::latch first_read(1), release(1), all_requested(4);
  std::atomic<int> reads{0}, peak{0};
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    CHECK(++active[index] == 1);
    if (steps[index]++ == 0) {
      state.StartIO(index, [&, index] {
        int n = ++reads;
        auto old = peak.load();
        while (old < n && !peak.compare_exchange_weak(old, n)) {}
        if (index == 0) { first_read.count_down(); release.wait(); }
        values[index] = 10 + static_cast<int>(index);
        --reads;
      });
      all_requested.count_down();
      --active[index];
      return InvokeResult::Waiting;
    }
    CHECK(values[index] == 10 + static_cast<int>(index));
    --active[index];
    return InvokeResult::Finished;
  }, {}, {}, 4);
  first_read.wait();
  all_requested.wait();
  CHECK(runtime->stats().active_reserved_bytes == (1 << 18));
  query->Wake();  // Must not resume a context before its accepted read settles.
  auto short_query = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
    return InvokeResult::Finished;
  });
  const bool short_finished = short_query->WaitFor(2s);
  const bool premature = query->WaitFor(0ms);
  release.count_down();
  query->Wait(); short_query->Wait();
  CHECK(short_finished && !premature && peak == 1);
  CHECK((steps == std::array<int, 4>{2, 2, 2, 2}));
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void FailureDrainsSiblings() {
  auto runtime = MakeTestRuntime({2, 2, 1 << 20});
  Session session(runtime, 1 << 18);
  std::latch reading(1), release(1), failed(1), waiting(1);
  std::array<int, 2> steps{};
  std::atomic<int> settled{0};
  std::atomic<bool> fail_now{false};
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    if (index == 0) {
      if (steps[0]++ == 0) {
        state.StartIO(index, [&] { reading.count_down(); release.wait(); ++settled;
          throw EngineError(ErrorCode::IO, "later I/O error"); });
        return InvokeResult::Waiting;
      }
      throw std::runtime_error("cancelled context resumed");
    }
    if (steps[1]++ == 0) waiting.count_down();
    if (!fail_now) return InvokeResult::Waiting;
    state.Fail(std::make_exception_ptr(EngineError(ErrorCode::Type, "first error")));
    failed.count_down();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  reading.wait(); waiting.wait();
  fail_now = true;
  query->Wake();
  failed.wait();
  const bool premature = query->WaitFor(0ms);
  query->Wake(); query->Cancel();
  release.count_down();
  bool correct_error = false;
  try { query->Wait(); }
  catch (const EngineError& error) { correct_error = error.code() == ErrorCode::Type; }
  CHECK(!premature && correct_error && settled == 1);
  CHECK(steps[0] == 1 && steps[1] <= 2);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void SharedWorkingBudget() {
  auto runtime = MakeTestRuntime({2, 1, 1 << 20});
  Session session(runtime, 512 << 10);
  auto query = RuntimeAccess::Start(session, [owned = Buffer{}](QueryState& state, std::size_t) mutable {
    owned = MutableBuffer::Allocate(state.budget(), 200 << 10).Freeze();
    return InvokeResult::Waiting;
  }, {}, {}, 4);
  bool exhausted = false;
  try { query->Wait(); }
  catch (const EngineError& error) { exhausted = error.code() == ErrorCode::ResourceLimit; }
  CHECK(exhausted);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

int main() {
  try {
    RUN(CpuParallelismWithinQuery());
    RUN(OrderedWindow());
    RUN(OrderedRunAhead());
  RUN(OrderedSlotsGrow());
    RUN(IndependentReadiness(1));
    RUN(IndependentReadiness(2));
    RUN(FailureDrainsSiblings());
    RUN(SharedWorkingBudget());
    RUN(ParallelQueries(1, 1));
    RUN(ParallelQueries(1, 4));
    RUN(ParallelQueries(3, 4));
  } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
