// SPDX-License-Identifier: MIT
// Small rounds of a recursion run on a few threads, often on one. What happens in such a round is news for these alone: if it woke
// all threads of the query, the others would get up, find nothing and sleep again, which can take far longer than the round.
// But whoever belongs to a round must never miss its news, and all others must hear of what comes after it.
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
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
#include "shared_subplan.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr size_t kContexts = 5;

struct Fixture {
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made = ChosenOrder::Make({kContexts, 1, 256 << 20});
  ChosenOrder* const order = made.second;
  Session session{made.first, 128 << 20};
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
  struct Rows {
    ~Rows() { RoundRowsPerContext() = before; }
    const uint64_t before = RoundRowsPerContext().exchange(64);
  } const few;
  Fixture f;
  Session writes(MakeTestRuntime());
  f.session.RegisterTable("z", writes.Sql("SELECT * FROM (VALUES (1, 1), (2, 50), (3, 2000), (4, 3), (5, 900), (6, 1), (7, 300), (8, 40)) AS v(d, n)").Collect());
  f.session.RegisterTable("e", writes.Sql("SELECT i AS a, i + 1 AS b FROM range(12) AS r(i)").Collect());
  const std::string sizes = "WITH RECURSIVE s(i, d) AS (SELECT 0::BIGINT, 0 UNION ALL SELECT u.i, s.d + 1 FROM s JOIN z ON z.d = s.d + 1, "
                            "LATERAL (SELECT unnest(range(z.n)) AS i) u WHERE s.i = 0) ";
  struct Case { std::string sql; uint64_t rows; };
  const std::vector<Case> cases{
      {sizes + "SELECT * FROM s", 3296}, {sizes + "SELECT d, count(*) AS n FROM s GROUP BY d", 9}, {sizes + "SELECT s.i, e.b FROM s JOIN e ON e.a = s.i", 66},
      {sizes + "SELECT * FROM s UNION ALL SELECT a, b FROM e", 3308}, {sizes + "SELECT i FROM s WHERE i > 1 LIMIT 1500", 1500},
      // Another recursion in each round, and two that run beside each other.
      {"WITH RECURSIVE s(i, d) AS (SELECT 0::BIGINT, 0 UNION SELECT e.b, d + 1 FROM s JOIN e ON e.a = s.i WHERE d < 5 AND e.b IN (WITH RECURSIVE q(k) AS "
       "(SELECT 1::BIGINT UNION ALL SELECT e.b FROM q JOIN e ON e.a = q.k WHERE k < 9) SELECT k FROM q)) SELECT * FROM s", 6},
      {sizes + ", r(i, d) AS (SELECT 5::BIGINT, 0 UNION ALL SELECT i - 1, d + 1 FROM r WHERE i > 0) SELECT s.i, r.d FROM s JOIN r ON r.i = s.i", 36}};
  for (uint64_t seed = 0; seed < 24; ++seed)
    for (const auto& [sql, expected] : cases) {
      const size_t threads = seed % 2 ? 3 : 1;
      f.order->Seed(seed);
      f.order->LetSomeWait(seed % 3 ? 8 : 1);
      const auto output = std::make_shared<OutputState>();
      auto plan = PrepareQuery(QueryAccess::Data(f.session.Sql(sql)), output, false, kContexts, 128 << 20);
      const auto query = RuntimeAccess::Start(f.session, std::move(plan.invoke), {}, [output] { output->Fail(); }, kContexts);
      uint64_t rows = 0;
      for (bool ended = false; !ended;) {
        f.order->RunAll(threads);
        const auto steps = f.order->steps();
        query->Wake();
        f.order->RunAll(threads);
        if (f.order->steps() - steps > kContexts) throw std::runtime_error("seed " + std::to_string(seed) + ", somebody slept beside work: " + sql);
        bool blocked = false;
        std::optional<Batch> taken;
        {
          std::lock_guard lock(output->mutex);
          taken = output->TakeBatch(&blocked);
          ended = !taken;
        }
        if (taken) rows += taken->num_rows();
        CHECK(!ended || output->finished);
        if (blocked) query->Wake();
      }
      f.order->RunToEnd(*query, threads);
      if (rows != expected) throw std::runtime_error(std::to_string(rows) + " rows: " + sql);
    }
}

// A round that one context runs costs the others nothing, although it goes through 60,000 rows in many steps. Only the step that
// takes its row wakes them, once.
void SmallRoundsLeaveOthersAlone() {
  Fixture f;
  Session writes(MakeTestRuntime());
  f.session.RegisterTable("e", writes.Sql("SELECT i AS a, i + 1 AS b FROM range(60000) AS r(i)").Collect());
  const auto steps_of_others = [&](int rounds) {
    const auto output = std::make_shared<OutputState>();
    auto plan = PrepareQuery(QueryAccess::Data(f.session.Sql("WITH RECURSIVE s(id, d) AS (SELECT 0, 0 UNION ALL SELECT e.b, d + 1 FROM s JOIN e ON e.a = s.id "
                                                             "WHERE d < " + std::to_string(rounds) + ") SELECT count(*) AS n FROM s")), output, true, kContexts, 128 << 20);
    size_t others = 0;
    const auto query = RuntimeAccess::Start(f.session, [&, invoke = std::move(plan.invoke)](QueryState& state, size_t index) mutable {
      others += index > 0;
      const auto result = output->table ? InvokeResult::Finished : invoke(state, index);
      if (output->table) state.Wake();  // With the table the query is over. A caller would end it here.
      return output->table ? InvokeResult::Finished : result;
    }, {}, [output] { output->Fail(); }, kContexts);
    f.order->RunToEnd(*query);
    CHECK(Values(*output->table) == std::vector<Cell>{rounds + 1});
    return others;
  };
  const auto each = double(steps_of_others(50) - steps_of_others(10)) / 40;
  if (each > kContexts) throw std::runtime_error(std::to_string(each) + " steps of other contexts for each round");
}
}  // namespace

int main() {
  const EndIfStuck watch(std::chrono::seconds(60));
  RUN(AWakeForAFew());
  RUN(HandOverAmongAFew());
  RUN(RoundsThatGrowAndShrink());
  RUN(SmallRoundsLeaveOthersAlone());
}
