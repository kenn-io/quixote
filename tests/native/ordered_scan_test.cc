// SPDX-License-Identifier: MIT
// An ordered scan combines the few rows that a filter leaves of each page. Scripts say what each context
// reads and when, so that the tests do not depend on the scheduler.
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "runtime_factory.h"
#include "scan.h"
#include "test_platform.h"
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <optional>
#include <random>
#include <span>
#include <thread>
#include <vector>

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

namespace {
constexpr uint64_t kLimit = 512 << 20;

struct ScriptedScan : ScanPlan {
  // A context reads `rows` rows from `ordinal` on. The first `kept` of them pass the filter, and their
  // values are their row numbers. A step that is not a page reports the rows as skipped, or starts a read.
  struct Step {
    enum class Kind { Page, Skip, Read } kind = Kind::Page;
    uint64_t ordinal = 0, rows = 0, kept = 0;
    bool last_in_group = false;
    // The context stays in this step until the condition holds.
    std::function<bool()> until{};
  };
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  std::vector<std::vector<Step>> scripts;
  // Leaves enough of the budget to filter a page, but not to copy eight of them into one batch.
  bool tight = false;
  // How often each context has asked for more, and how often it has waited for room.
  mutable std::vector<std::atomic<size_t>> calls;
  std::vector<std::atomic<size_t>> waits;
  explicit ScriptedScan(size_t contexts) : scripts(contexts), calls(contexts), waits(contexts) {}
  const Schema& schema() const override { return fields; }

  struct State : ScanState {
    struct Context {
      size_t step = 0;
      MutableBuffer hoard;
      std::optional<Batch> filters, output;
    };
    const ScriptedScan& plan;
    std::shared_ptr<QueryBudget> budget;
    std::vector<Context> contexts;
    State(const ScriptedScan& plan, std::shared_ptr<QueryBudget> budget)
        : plan(plan), budget(std::move(budget)), contexts(plan.scripts.size()) {}
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t index, uint32_t, std::span<const uint32_t> selection) override {
      auto& context = contexts[index];
      auto column = GatherColumn(budget, plan.fields.fields[0], Columns(*context.filters)[0], selection);
      context.output = MakeBatch(budget, plan.fields, selection.size(), {&column, 1});
      return {Columns(*context.output), true};
    }
    ScanResult Next(QueryState& query, size_t index, uint64_t, ScanWork&) override {
      auto& context = contexts[index];
      context.hoard = {};
      ++plan.calls[index];
      const auto& script = plan.scripts[index];
      if (context.step == script.size()) return {ScanStatus::Finished, {}, 0};
      const auto& step = script[context.step++];
      while (step.until && !step.until() && !query.IsTerminal()) std::this_thread::yield();
      if (step.kind == Step::Kind::Skip) return {ScanStatus::Skipped, {}, step.rows, step.ordinal};
      if (step.kind == Step::Kind::Read) {
        query.StartIO(index, [] {});
        return {.status = ScanStatus::Waiting, .columns = {}, .rows = 0, .ordinal = 0, .first_in_group = step.last_in_group};
      }
      auto data = MutableBuffer::Allocate(budget, step.rows * sizeof(int64_t));
      for (uint64_t r = 0; r < step.rows; ++r) {
        const int64_t value = r < step.kept ? int64_t(step.ordinal + r) : -1;
        std::memcpy(data.data() + r * sizeof(value), &value, sizeof(value));
      }
      Column column{std::move(data).Freeze(), {}, 0};
      context.filters = MakeBatch(budget, plan.fields, step.rows, {&column, 1});
      if (plan.tight && index == 1)
        if (const auto free = budget->state()->Available(); free > (60 << 10))
          context.hoard = MutableBuffer::Allocate(budget, free - (60 << 10));
      return {.status = ScanStatus::Ready, .columns = Columns(*context.filters), .rows = step.rows, .ordinal = step.ordinal,
              .last_in_group = step.last_in_group};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection&, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    CHECK(contexts == scripts.size());
    return std::make_unique<State>(*this, std::move(budget));
  }
};
using Step = ScriptedScan::Step;

struct Received {
  std::vector<uint64_t> sizes;
  std::vector<Cell> values;
};

// Runs the scan with a filter for a consumer that takes each batch at once. `on_batch` sees what has arrived.
Received Run(const std::shared_ptr<ScriptedScan>& source, const std::function<void(const Received&)>& on_batch = {}) {
  const auto contexts = source->scripts.size();
  auto runtime = MakeTestRuntime({contexts, 1, 2 * kLimit});
  Session session(runtime, kLimit);
  auto plan = std::make_shared<BoundPlan>(BindFilter(BindInput(source->schema()), Col("x").Greater(Lit(int64_t{-1}))));
  auto output = std::make_shared<OutputState>();
  output->internal_sink = true;
  auto body = MakePipeline(std::make_shared<Input>(source), plan, output, false, contexts, kLimit).invoke;
  Received received;
  auto query = RuntimeAccess::Start(session, [&, body = std::move(body)](QueryState& state, size_t index) {
    auto result = body(state, index);
    if (result == InvokeResult::Waiting) ++source->waits[index];
    bool wake = false;
    {
      std::lock_guard lock(output->mutex);
      while (auto batch = output->TakeBatch(&wake)) {
        received.sizes.push_back(batch->num_rows());
        for (const auto& value : Values(Table::FromBatches(source->schema(), {*batch}))) received.values.push_back(value);
        if (on_batch) on_batch(received);
        // A context that took a batch comes back for the next one, as in a query.
        result = InvokeResult::Ready;
      }
      if (output->finished) wake = true;
    }
    if (wake) state.Wake();
    return output->finished ? InvokeResult::Finished : result == InvokeResult::OutputBlocked ? InvokeResult::Ready : result;
  }, kLimit, [output] { output->Fail(); }, contexts);
  const bool finished = query->WaitFor(20s);
  if (!finished) query->Cancel();
  CHECK(finished);
  query->Wait();
  query.reset();
  CHECK(output->finished && !output->failed);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  return received;
}

// The rows that pass the filter, in the order of the file.
std::vector<Cell> Expected(const ScriptedScan& source) {
  std::vector<Cell> rows;
  for (const auto& script : source.scripts)
    for (const auto& step : script)
      for (uint64_t r = 0; r < step.kept; ++r) rows.push_back(int64_t(step.ordinal + r));
  std::ranges::sort(rows);
  return rows;
}

// A row group of eight pages, each of which loses one row to the filter.
std::vector<Step> Group(uint64_t ordinal) {
  std::vector<Step> steps;
  for (uint64_t page = 0; page < 8; ++page)
    steps.push_back({.ordinal = ordinal + 501 * page, .rows = 501, .kept = 500, .last_in_group = page == 7});
  return steps;
}

// The second context has read its row group before the first one begins.
void ALaterGroupArrivesInOneBatch(bool tight) {
  auto source = std::make_shared<ScriptedScan>(2);
  source->tight = tight;
  source->scripts = {Group(0), Group(8 * 501)};
  source->scripts[0][0].until = [&calls = source->calls, &waits = source->waits, tight] {
    return tight ? (calls[1] == 8 && waits[1] > 0) : calls[1] > 8;
  };
  const auto received = Run(source);
  CHECK(received.values == Expected(*source));
  // Without room for a copy the rows arrive as they were read.
  CHECK(received.sizes.back() == (tight ? 500 : 8 * 500));
}

// The second context has a row and then reads on for long. The row must not wait for that.
void AHeldRowGoesOutInItsTurn() {
  auto source = std::make_shared<ScriptedScan>(2);
  std::atomic<size_t> arrived{0};
  source->scripts = {{{.ordinal = 0, .rows = 10, .kept = 1, .last_in_group = true}},
                     {{.ordinal = 10, .rows = 10, .kept = 1}, {.ordinal = 20, .rows = 10, .kept = 1, .last_in_group = true}}};
  source->scripts[0][0].until = [&calls = source->calls] { return calls[1] == 2; };
  source->scripts[1][1].until = [&] { return arrived == 2; };
  const auto received = Run(source, [&](const Received& all) { arrived = all.values.size(); });
  CHECK(received.values == Expected(*source));
}

// Pages of all sizes, pages and ranges without matches, and reads, in random row groups.
void RandomScriptsKeepTheOrder() {
  std::mt19937 random(7);
  auto pick = [&](uint64_t n) { return std::uniform_int_distribution<uint64_t>(0, n - 1)(random); };
  for (int round = 0; round < 150; ++round) {
    const size_t contexts = 2 + pick(3);
    auto source = std::make_shared<ScriptedScan>(contexts);
    source->tight = false;
    uint64_t ordinal = 0;
    for (size_t group = 0, groups = pick(12); group < groups; ++group) {
      auto& script = source->scripts[pick(contexts)];
      if (pick(3)) script.push_back({.kind = Step::Kind::Read, .last_in_group = true});
      for (size_t page = 0, pages = 1 + pick(10); page < pages; ++page) {
        if (!pick(6)) script.push_back({.kind = Step::Kind::Read});
        const uint64_t rows = 1 + pick(pick(4) ? 50 : 5000);
        if (!pick(4)) script.push_back({.kind = Step::Kind::Skip, .ordinal = ordinal, .rows = rows});
        else script.push_back({.ordinal = ordinal, .rows = rows, .kept = pick(3) ? pick(std::min<uint64_t>(rows, 4) + 1) : pick(rows + 1),
                               .last_in_group = page + 1 == pages});
        ordinal += rows;
      }
    }
    CHECK(Run(source).values == Expected(*source));
  }
}
}

int main() {
  ALaterGroupArrivesInOneBatch(false);
  ALaterGroupArrivesInOneBatch(true);
  AHeldRowGoesOutInItsTurn();
  RandomScriptsKeepTheOrder();
}
