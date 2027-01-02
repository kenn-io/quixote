// SPDX-License-Identifier: MIT
// Small rounds of a recursion run on a few threads, often on one. What happens in such a round is news for these alone: if it woke
// all threads of the query, the others would get up, find nothing and sleep again, which can take far longer than the round.
// But whoever belongs to a round must never miss its news, and all others must hear of what comes after it.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "end_if_stuck.h"
#include "iterate.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "scan.h"
#include "shared_subplan.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr size_t kContexts = 5;
constexpr uint64_t kMemory = 1 << 30;  // If less than half is free, all threads wake. And the branches of a union run one after the other.

struct Fixture {
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made = ChosenOrder::Make({kContexts, 1, 2 * kMemory});
  ChosenOrder* const order = made.second;
  Session session{made.first, kMemory};
};

struct RowsPerContext {
  explicit RowsPerContext(uint64_t rows) : before(RoundRowsPerContext().exchange(rows)) {}
  ~RowsPerContext() { RoundRowsPerContext() = before; }
  const uint64_t before;
};

// Five contexts sleep. The first one brings news for the first `size`, and nobody else gets up. Then it brings news for all.
void AWakeForAFew() {
  for (const size_t size : {1, 2, 4, 5})
    for (const bool smaller_inside : {false, true}) {
      if (smaller_inside && size == kContexts) continue;  // In a part of all contexts, one of a few is told apart.
      Fixture f;
      std::vector<size_t> came(kContexts);
      enum { Nothing, ForAFew, ForAll, End } news = Nothing;
      const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
        ++came[index];
        if (news == End) return InvokeResult::Finished;
        if (index) return InvokeResult::Waiting;
        const auto what = std::exchange(news, Nothing);
        std::optional<QueryState::Team> few, fewer;
        if (what == ForAFew) few.emplace(state, size);
        if (what == ForAFew && smaller_inside) fewer.emplace(state, 1);
        if (what != Nothing) state.Wake();
        return InvokeResult::Waiting;
      }, {}, {}, kContexts);
      f.order->RunAll();
      for (const auto [what, up_to] : {std::pair{ForAFew, size}, std::pair{ForAll, kContexts}, std::pair{ForAFew, size}}) {
        const auto before = came;
        news = what;
        {
          const QueryState::Team first(*query, 1);
          query->Wake();
        }
        f.order->RunAll();
        for (size_t i = 0; i < kContexts; ++i) CHECK((came[i] > before[i]) == (i < up_to));
      }
      news = End;
      query->Wake();
      f.order->RunToEnd(*query);
    }
}

// In two pairs of threads, one hands over to the other again and again. Each sleeps in between, and one that goes to sleep at the
// moment of the other's news must not miss it. The news is for the first four contexts. The other two never get up.
void HandOverAmongAFew() {
  const auto look = LookTime().exchange(0);  // Nobody waits for news awake.
  constexpr int kTurns = 100000;
  auto runtime = MakeTestRuntime({6, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  struct alignas(64) Pair { std::atomic<int> turn{0}; };
  std::array<Pair, 2> pairs;
  std::atomic<int> others{0}, slept{0};
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (std::ranges::all_of(pairs, [](const auto& pair) { return pair.turn.load() == kTurns; })) {
      state.Wake();
      return InvokeResult::Finished;
    }
    if (index >= 4) {
      ++others;
      return InvokeResult::Waiting;
    }
    auto& turn = pairs[index / 2].turn;
    const auto now = turn.load(std::memory_order_acquire);
    if (now == kTurns || size_t(now % 2) != index % 2) {
      ++slept;
      return InvokeResult::Waiting;
    }
    turn.store(now + 1, std::memory_order_release);
    if (now + 1 == kTurns) {
      state.Wake();  // Perhaps the end, which is news for all.
    } else {
      const QueryState::Team team(state, 4);
      state.Wake();
    }
    return InvokeResult::Waiting;
  }, {}, {}, 6);
  query->Wait();
  LookTime() = look;
  CHECK(others < 100 && slept > kTurns / 10);
}

// Rounds of 1 to 2,000 rows, which one to all contexts run. Each time, contexts join that slept through the rounds before, and
// others stay behind. For a slow caller, all sleep now and then. One more wake must find nothing to do then.
void RoundsThatGrowAndShrink() {
  const RowsPerContext few(64);
  Fixture f;
  Session writes(MakeTestRuntime());
  f.session.RegisterTable("z", writes.Sql("SELECT * FROM (VALUES (1, 1), (2, 100), (3, 2000), (4, 3), (5, 150), (6, 250), (7, 1), (8, 900), (9, 70), (10, 160)) "
                                          "AS v(d, n)").Collect());
  f.session.RegisterTable("e", writes.Sql("SELECT i AS a, i + 1 AS b FROM range(12) AS r(i)").Collect());
  // Each round begins with the row 0 of the one before, which `from` finds, and makes as many rows as `z` says.
  const auto sizes = [](const std::string& from) {
    return "WITH RECURSIVE s(i, d) AS (SELECT 0::BIGINT, 0::BIGINT UNION ALL SELECT u.i, q.d + 1 FROM " + from +
           " q JOIN z ON z.d = q.d + 1, LATERAL (SELECT unnest(range(z.n)) AS i) u WHERE q.i = 0) ";
  };
  const auto plain = sizes("s");
  // Another recursion in each round.
  const std::string deep = "WITH RECURSIVE s(i, d) AS (SELECT 0::BIGINT, 0 UNION SELECT e.b, d + 1 FROM s JOIN e ON e.a = s.i WHERE d < 5 AND e.b IN (WITH "
                           "RECURSIVE q(k) AS (SELECT 1::BIGINT UNION ALL SELECT e.b FROM q JOIN e ON e.a = q.k WHERE k < 9) SELECT k FROM q)) ";
  const std::string back = ", r(i, d) AS (SELECT 5::BIGINT, 0 UNION SELECT i - 1, d + 1 FROM r WHERE i > 0) ";
  struct Case { std::string sql; uint64_t rows; };
  const std::vector<Case> cases{
      {plain + "SELECT * FROM s", 3636}, {plain + "SELECT d, count(*) AS n FROM s GROUP BY d", 11}, {plain + "SELECT s.i, e.b FROM s JOIN e ON e.a = s.i", 90},
      {plain + "SELECT i FROM s WHERE i > 1 LIMIT 1500", 1500}, {sizes("(SELECT i, max(d) AS d FROM s GROUP BY i)") + "SELECT * FROM s", 3636},
      {sizes("(SELECT row_number() OVER (ORDER BY i) - 1 AS i, d FROM s)") + "SELECT * FROM s", 3636}, {deep + "SELECT * FROM s", 6},
      // In a branch of a union and beside another one, one after the other or in any order.
      {plain + "SELECT a, b FROM e UNION ALL SELECT * FROM s", 3648}, {plain + "SELECT i, count(*) AS n FROM (SELECT a AS i, b FROM e UNION ALL SELECT * FROM s) u GROUP BY i", 2000},
      {deep + back + "SELECT i, count(*) AS n FROM (SELECT * FROM r UNION ALL SELECT * FROM s) u GROUP BY i", 6}, {plain + back + "SELECT s.i, r.d FROM s JOIN r ON r.i = s.i", 48}};
  for (uint64_t seed = 0; seed < 12; ++seed)
    for (const auto& [sql, expected] : cases) {
      const size_t threads = seed % 2 ? 3 : 1;
      f.order->Seed(seed);
      f.order->LetSomeWait(seed % 3 ? 8 : 1);
      uint64_t rows = 0;
      try {
        rows = f.order->RunForASlowCaller(f.session, f.session.Sql(sql), kMemory, threads);
      } catch (const std::exception& error) {
        throw std::runtime_error("seed " + std::to_string(seed) + ", " + error.what() + ": " + sql);
      }
      if (rows != expected) throw std::runtime_error(std::to_string(rows) + " rows: " + sql);
    }
}

// The number 1, as a scan. `ends` runs whenever a query lets go of its state, as a round of a recursion does when it is over.
struct One : ScanPlan {
  std::function<void()> ends;
  Schema fields{{{"n", Type::Int64, false, {}}}, {}};
  const Schema& schema() const override { return fields; }
  std::optional<uint64_t> EstimatedRows() const override { return 1; }
  struct State : ScanState {
    explicit State(const One& plan) : plan(plan), output(FixtureBatch(plan.fields, {{1}})) {}
    ~State() override { plan.ends(); }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanResult Next(QueryState&, size_t, uint64_t, ScanWork&) override {
      if (taken.exchange(true)) return {ScanStatus::Finished, {}, 0, 0};
      return {ScanStatus::Ready, Columns(output), 1, 0};
    }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { return {Columns(output), false}; }
    const One& plan;
    const Batch output;
    std::atomic<bool> taken{false};
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t,
                                  std::span<const ScanKeyFilter>) const override { return std::make_unique<State>(*this); }
};

// Whoever ends a round leaves the work before the next one to all, and goes on with it itself. But the stages after the recursion come
// first, and one of them can stop it: if its own rows wait for room there, it sleeps at once. So it has to say that it owes the others
// a wake. Those who got up for the last rows of the round have looked before, and found nothing yet. Here the first context takes the
// steps of all, and the others only count how often they are woken.
void WorkBetweenRoundsIsTold() {
  constexpr size_t kRounds = 20;
  const RowsPerContext all(1);
  Fixture f;
  const auto one = std::make_shared<One>();
  f.session.RegisterQuery("one", QueryAccess::Make(f.session, std::make_shared<Input>(one)));
  const auto sql = f.session.Sql("WITH RECURSIVE s(k) AS (SELECT n FROM one UNION ALL SELECT k + n FROM s JOIN one ON n <= k WHERE k < " + std::to_string(kRounds) + ") SELECT k FROM s");
  auto plan = std::make_shared<IteratePlan>(*QueryAccess::Data(sql).input->iterate);
  plan->round.root = {plan->step->input, plan->step->Plan()};
  const auto seed = std::make_shared<OutputState>(), output = std::make_shared<OutputState>();
  seed->internal_sink = output->internal_sink = true;
  seed->PushBatch(FixtureBatch(one->fields, {{1}}));
  seed->finished = true;
  const auto recursion = std::make_shared<Iteration>(plan, seed, std::vector<SharedReader>{}, output, QueryAccess::Data(sql).input->schema, kContexts, kMemory, std::nullopt, false);
  size_t steps = 0, came = 0, ended = 0, rounds = 0, silent = 0, rows = 0;
  one->ends = [&] {
    f.order->RunOthers();
    came = 0;
    ++ended;
  };
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
    if (output->finished) return InvokeResult::Finished;
    if (index) {
      ++came;
      return InvokeResult::Waiting;
    }
    ended = 0;
    TakeOwedWake();
    const auto result = recursion->Invoke(state, steps++ % kContexts);
    const bool owes = TakeOwedWake();
    if (ended) {
      f.order->RunOthers();
      ++rounds, silent += result == InvokeResult::Ready && !came && !owes;
    }
    while (const auto batch = output->TakeBatch(nullptr)) rows += batch->num_rows();
    if (output->finished) state.Wake();
    return output->finished ? InvokeResult::Finished : steps < 100 * kRounds * kContexts ? InvokeResult::Ready : InvokeResult::Waiting;
  }, {}, [output] { output->Fail(); }, kContexts);
  f.order->RunToEnd(*query);
  one->ends = [] {};
  if (rows != kRounds || rounds < kRounds / 2 || silent)
    throw std::runtime_error(std::to_string(rows) + " rows, and nobody heard of " + std::to_string(silent) + " of " + std::to_string(rounds) + " rounds");
}

// A round of one or three contexts goes through 60,000 rows in many steps. That costs the others nothing. Only the step that takes
// the row of the round wakes them, once.
void SmallRoundsLeaveOthersAlone() {
  Fixture f;
  Session writes(MakeTestRuntime());
  f.session.RegisterTable("e", writes.Sql("SELECT i AS a, i + 1 AS b FROM range(60000) AS r(i)").Collect());
  for (const auto [size, each] : {std::pair{size_t{1}, 100000}, std::pair{size_t{3}, 25000}}) {
    const RowsPerContext rows(each);
    const auto steps = [&](int rounds) {
      const auto output = std::make_shared<OutputState>();
      auto plan = PrepareQuery(QueryAccess::Data(f.session.Sql("WITH RECURSIVE s(id, d) AS (SELECT 0, 0 UNION ALL SELECT e.b, d + 1 FROM s JOIN e ON e.a = s.id "
                                                               "WHERE d < " + std::to_string(rounds) + ") SELECT count(*) AS n FROM s")), output, true, kContexts, kMemory);
      std::array<double, kContexts> came{};
      const auto query = RuntimeAccess::Start(f.session, [&, invoke = std::move(plan.invoke)](QueryState& state, size_t index) mutable {
        ++came[index];
        const auto result = output->table ? InvokeResult::Finished : invoke(state, index);
        if (output->table) state.Wake();  // With the table the query is over. A caller would end it here.
        return output->table ? InvokeResult::Finished : result;
      }, {}, [output] { output->Fail(); }, kContexts);
      f.order->RunToEnd(*query);
      CHECK(Values(*output->table) == std::vector<Cell>{rounds + 1});
      return came;
    };
    const auto few = steps(10), many = steps(50);
    for (size_t i = 0; i < kContexts; ++i) {
      const auto of_round = (many[i] - few[i]) / 40;
      if (i < size ? of_round < 4 : of_round > 2)
        throw std::runtime_error("round of " + std::to_string(size) + ", context " + std::to_string(i) + ": " + std::to_string(of_round) + " steps for each round");
    }
  }
}
}  // namespace

int main() {
  const EndIfStuck watch(std::chrono::seconds(60));
  RUN(AWakeForAFew());
  RUN(HandOverAmongAFew());
  RUN(RoundsThatGrowAndShrink());
  RUN(WorkBetweenRoundsIsTold());
  RUN(SmallRoundsLeaveOthersAlone());
}
