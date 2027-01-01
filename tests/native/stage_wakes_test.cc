// SPDX-License-Identifier: MIT
// Threads that find nothing to do sleep until another one has news for them. These tests run the steps of a query in
// many orders. It must never stand still, and nobody must be left asleep who could help.
#include <filesystem>
#include <iostream>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "iterate.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
using Cells = std::vector<Cell>;
constexpr size_t kContexts = 5;
const Schema kPairs{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, false, {}}}, {}};

struct Fixture {
  explicit Fixture(size_t contexts = kContexts, std::filesystem::path spill = {}, uint64_t limit = 128 << 20)
      : made(ChosenOrder::Make({contexts, 1, 2 * limit, std::move(spill)})), session(made.first, limit) {}
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  ChosenOrder* const order = made.second;
  Session session;
};

struct SpillDirectory {
  ~SpillDirectory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-stage-wakes");
};

// The table `t` with 42 rows. Over a single table of this size, a query would have only one context, so it is a union.
void RegisterRows(Session& session) {
  std::vector<Query> halves;
  for (int64_t half = 0; half < 2; ++half) {
    std::vector<Batch> batches;
    for (int64_t batch = 4 * half; batch < 4 + 3 * half; ++batch) {
      std::vector<Cell> a, b;
      for (int64_t i = 0; i < 6; ++i) {
        a.push_back((batch + i) % 4);
        b.push_back(batch * 10 + i);
      }
      batches.push_back(FixtureBatch(kPairs, {a, b}));
    }
    halves.push_back(session.FromTable(Table::FromBatches(kPairs, std::move(batches))));
  }
  session.RegisterQuery("t", halves[0].UnionAll(halves[1]));
}

// Each query has a step for which others wait: one context merges small groups, and all others can sleep meanwhile or take
// the last input and end the stage before.
void NothingStandsStill(size_t contexts) {
  Fixture f(contexts);
  RegisterRows(f.session);
  const std::pair<const char*, uint64_t> queries[]{
      {"SELECT n, count(*) FROM (SELECT a, count(*) AS n FROM t GROUP BY a) GROUP BY n", 2},
      {"SELECT a, b, count(*) FROM t GROUP BY CUBE (a, b)", 4 + 42 + 42 + 1},
      {"SELECT a, count(*) FROM (SELECT DISTINCT a, b FROM t) GROUP BY a", 4},
      {"SELECT x.a, count(*) FROM t x JOIN t y ON x.b = y.b GROUP BY x.a", 4},
      {"SELECT a, count(*) FROM (SELECT a FROM t UNION ALL SELECT a + 4 FROM t UNION ALL SELECT a + 8 FROM t) GROUP BY a", 12},
      {"SELECT a, sum(r) FROM (SELECT a, row_number() OVER (PARTITION BY a ORDER BY b) AS r FROM t) GROUP BY a ORDER BY a", 4},
      {"WITH s AS MATERIALIZED (SELECT a, sum(b) AS n FROM t GROUP BY a) SELECT x.a FROM s x JOIN s y ON x.a = y.a", 4}};
  for (const auto& [sql, expected] : queries) {
    for (const auto threads : {size_t{1}, size_t{3}}) {
      for (uint64_t seed = 0; seed < 3; ++seed) {
        f.order->Seed(seed);
        auto stream = f.session.Sql(sql).Stream();
        CHECK(f.order->waiting() == contexts);
        uint64_t rows = 0;
        try { rows = f.order->TakeAll(stream, threads); }
        catch (const std::exception& error) {
          throw std::runtime_error(std::to_string(contexts) + " contexts on " + std::to_string(threads) + " threads, seed " +
                                   std::to_string(seed) + ", " + sql + ": " + error.what());
        }
        CHECK(rows == expected);
      }
    }
  }
}

// If only one certain context could do a step, all others would wait until its thread has got up, in every small join and
// grouping. So these end without any work of the first context.
void TheOthersDoNotWaitForTheFirst() {
  for (const std::string sql : {"SELECT a, count(*) FROM t GROUP BY a", "SELECT a, count(*) FROM t GROUP BY a LIMIT 2",
                                "SELECT x.a, sum(y.b) FROM t x JOIN t y ON x.b = y.b GROUP BY x.a", "SELECT count(*) FROM t x JOIN t y ON x.b = y.b",
                                "SELECT a, count(*) FROM (SELECT a FROM t JOIN (SELECT a FROM t WHERE b < 0) AS none USING (a)) GROUP BY a",
                                "SELECT a, b, count(*) FROM t GROUP BY CUBE (a, b)"}) {
    for (uint64_t seed = 0; seed < 25; ++seed) {
      Fixture f;
      RegisterRows(f.session);
      f.order->Seed(seed);
      const auto output = std::make_shared<OutputState>();
      const auto planned = f.session.Sql(sql);
      auto pipeline = PrepareQuery(QueryAccess::Data(planned), output, true, kContexts, 64 << 20);
      const auto query = RuntimeAccess::Start(f.session, [&, invoke = std::move(pipeline.invoke)](QueryState& state, size_t index) mutable {
        if (output->table) return InvokeResult::Finished;
        const auto result = index ? invoke(state, index) : InvokeResult::Waiting;
        if (!output->table) return result;
        state.Wake();  // With the table the query is over. A caller would end it here.
        return InvokeResult::Finished;
      }, {}, [output] { output->Fail(); }, kContexts);
      try { f.order->RunToEnd(*query); }
      catch (const std::exception& error) { throw std::runtime_error("seed " + std::to_string(seed) + ", " + sql + ": " + error.what()); }
      CHECK(output->table);
    }
  }
}

// With a place to spill, a further step keeps the rows of a shared part, and nobody is woken for each batch. With much
// memory it leaves them in the channel, and with little it takes each one.
void SharedRowsAreTaken(size_t contexts) {
  const SpillDirectory directory;
  std::vector<Batch> batches;
  for (int64_t batch = 0; batch < 9; ++batch)
    batches.push_back(FixtureBatch(kPairs, {Cells(5, Cell(batch % 3)), Cells{batch * 5, batch * 5 + 1, batch * 5 + 2, batch * 5 + 3, batch * 5 + 4}}));
  const std::pair<const char*, uint64_t> queries[]{
      {"WITH s AS (SELECT a, b FROM t LIMIT 40) SELECT b FROM s UNION ALL SELECT max(b) FROM s", 41},
      {"WITH s AS (SELECT a + 1 AS a, b FROM t WHERE b % 5 < 4 LIMIT 40) SELECT a, count(*) FROM s GROUP BY a UNION ALL SELECT 0, sum(b) FROM s", 4},
      {"WITH s AS (SELECT a, b FROM t ORDER BY b LIMIT 40) SELECT b FROM s UNION ALL SELECT max(b) FROM s", 41},
      {"WITH s AS (SELECT a, b, row_number() OVER (ORDER BY b) AS r FROM t) SELECT x.r FROM s x JOIN s y ON x.r = y.r + 1", 44},
      {"WITH s AS (SELECT a, any_value(b) AS b FROM t GROUP BY a) SELECT b FROM s UNION ALL SELECT max(b) FROM s", 4}};
  for (const uint64_t limit : {uint64_t{8} << 20, uint64_t{1} << 30}) {
    Fixture f(contexts, directory.path, limit);
    f.session.RegisterQuery("t", f.session.FromTable(Table::FromBatches(kPairs, batches)));
    for (const auto& [sql, expected] : queries)
      for (const auto threads : {size_t{1}, size_t{3}})
        // Two wakes behind a sort are missed only if threads meet at the right moment, in one order of 100 or 200.
        for (uint64_t seed = 0; seed < (threads == 3 && std::string(sql).find("ORDER BY b LIMIT") != std::string::npos ? 25 : 4); ++seed) {
          f.order->Seed(seed);
          auto stream = f.session.Sql(sql).Stream();
          uint64_t rows = 0;
          try { rows = f.order->TakeAll(stream, threads); }
          catch (const std::exception& error) {
            throw std::runtime_error(std::to_string(contexts) + " contexts on " + std::to_string(threads) + " threads, seed " +
                                     std::to_string(seed) + ", limit " + std::to_string(limit) + ", " + sql + ": " + error.what());
          }
          CHECK(rows == expected);
        }
  }
}

// Nobody is woken for the last batches of a shared part, so the context that finds them unread has to ask for them itself.
// Here it comes from three readers of another part whose rows nobody takes yet, and has asked for those before. Both
// contexts have to be in the stage at the same time for that, so this takes several threads and many rounds.
void ReadersInFrontDoNotHideAPart() {
  const SpillDirectory directory;
  Fixture f(2, directory.path, uint64_t{1} << 30);
  std::vector<Batch> batches;
  for (int64_t batch = 0; batch < 4; ++batch) batches.push_back(FixtureBatch(kPairs, {Cells{1, 1}, Cells{2 * batch, 2 * batch + 1}}));
  const auto numbered = [&](std::vector<Batch> rows, const std::string& name) {
    return f.session.FromTable(Table::FromBatches(kPairs, std::move(rows))).Window({}, {}, {RowNumber().Alias(name)}).Select({Col(name)});
  };
  const auto few = numbered({FixtureBatch(kPairs, {Cells{1, 1, 1}, Cells{1, 2, 3}})}, "few");
  const auto part = numbered(std::move(batches), "x0");
  auto query = part.Join(part.Select({Col("x0").Alias("y")}), {"x0"}, {"y"}).Select({Col("x0")});
  for (int reader = 1; reader <= 3; ++reader) {
    const auto last = "x" + std::to_string(reader - 1), next = "x" + std::to_string(reader);
    query = few.Join(query, {}, {}, JoinType::Inner, Col("few").Less(Lit(int64_t{2})).And(Col(last).Greater(Lit(int64_t{0}))))
                .Select({Col(last).Alias(next)});
  }
  for (uint64_t seed = 0; seed < 60; ++seed) {
    f.order->Seed(seed);
    auto stream = query.Stream();
    CHECK(f.order->TakeAll(stream, 3) == 8);
  }
}

// Once the rows of a shared part go to disk, the step that keeps them takes one batch at a time, and all others wait in the
// stage before it. Whoever hands on one of these and has nothing else to do must not go to sleep without asking that step.
// Each kind of stage has its own reasons to wait.
void NoRowsAreLeftBeforeTheDisk() {
  const SpillDirectory directory;
  // The filter leaves batches that are smaller than what one write takes. After a write, all contexts look again.
  const std::string rows = "(SELECT range AS k, range + 1 AS u, range + 2 AS v FROM range(750000) WHERE range % 30 = 0)";
  const std::string parts[]{
      "SELECT k, u, v FROM " + rows,
      "SELECT k, u, v FROM " + rows + " LIMIT 500000",
      "SELECT x.k, x.u, y.v FROM " + rows + " x JOIN " + rows + " y ON x.k = y.k",
      "SELECT k, max(u) AS u, max(v) AS v FROM " + rows + " GROUP BY k",
      "SELECT k, u, v FROM " + rows + " ORDER BY k % 1000",
      "SELECT k, u, r AS v FROM (SELECT k, u, row_number() OVER (ORDER BY k DESC) AS r FROM " + rows + ")",
      "SELECT k, u, v FROM " + rows + " WHERE k < 375000 UNION ALL SELECT k, u, v FROM " + rows + " WHERE k >= 375000"};
  bool spilled = false;
  for (const size_t contexts : {2, 3}) {
    Fixture f(contexts, directory.path, (contexts + 2) << 20);
    std::vector<Batch> batches;
    for (int64_t batch = 0; batch < 6; ++batch) {
      Cells keys;
      for (int64_t i = 0; i < 6; ++i) keys.push_back(batch * 120000 + i * 30);
      batches.push_back(FixtureBatch(kPairs, {keys, keys}));
    }
    const auto few = f.session.FromTable(Table::FromBatches(kPairs, std::move(batches)));
    for (const auto& sql : parts) {
      const auto part = f.session.Sql(sql);
      const auto query = few.Join(part, {"a"}, {"k"})
                             .Join(part.Select({Col("k").Alias("again"), Col("u").Alias("u2"), Col("v").Alias("v2")}), {"a"}, {"again"})
                             .Select({Col("u"), Col("v"), Col("u2"), Col("v2")});
      f.order->Seed(0);
      try {
        auto stream = query.Stream();
        CHECK(f.order->TakeAll(stream) == 36);
        spilled |= f.made.first->stats().peak_spilled_bytes > 0;
      } catch (const std::exception& error) {
        throw std::runtime_error(std::to_string(contexts) + " contexts, " + sql + ": " + error.what());
      }
    }
  }
  CHECK(spilled);
}

// A filter leaves few rows of each batch, so a scan in order holds them back until it has more, or until their turn comes and
// the next stage has nothing to do. The step that keeps the rows of a shared part has nothing to do either, but it leaves
// batches in front of it. That must not look like work, or both wait for each other. For that, the context with these rows
// has to sleep while the others are far ahead.
void HeldRowsGoOutInTheirTurn() {
  const SpillDirectory directory;
  struct Lead {
    ~Lead() { ReadAheadSettings().first_rows = before; }
    const uint64_t before = ReadAheadSettings().first_rows.exchange(1);  // Contexts are soon too far ahead.
  } const lead;
  for (const size_t contexts : {2, 3}) {
    Fixture f(contexts, directory.path, uint64_t{1} << 30);
    RegisterRows(f.session);
    f.order->LetSomeWait(20);
    f.order->Seed(0);
    auto stream = f.session.Sql("SELECT a, a IN (SELECT range FROM range(12000000) WHERE range % 40 = 1) AS found FROM t").Stream();
    try { CHECK(f.order->TakeAll(stream) == 42); }
    catch (const std::exception& error) { throw std::runtime_error(std::to_string(contexts) + " contexts: " + error.what()); }
  }
}

Table Counts(const std::vector<Cells>& counts) {
  const Schema schema{{{"c", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (const auto& batch : counts) batches.push_back(FixtureBatch(schema, {batch}));
  return Table::FromBatches(schema, std::move(batches));
}

// Between its steps a thread keeps the memory that it works with. A long text of another one may need that, although the
// stage thought that the text is short. The thread with the text waits, and only the engine wakes it.
void ALongTextWaitsForMemory() {
  constexpr uint64_t kLimit = 8 << 20;
  constexpr int64_t kLong = 7'750'000;
  // After the batches without texts, the stage takes whole ones. The next one leaves a block of 512 KiB behind.
  std::vector<Cells> counts(8, Cells(4096, Cell(int64_t{0})));
  counts.insert(counts.end(), {Cells(4096, Cell(int64_t{200})), {kLong, int64_t{1}, int64_t{2}, int64_t{3}, int64_t{4}}, Cells(10, Cell(int64_t{5}))});
  Cells all;
  for (const auto& batch : counts) all.insert(all.end(), batch.begin(), batch.end());
  // In about half of the orders, the first context gives its memory back in time.
  bool waited = false;
  for (uint64_t seed = 0; !waited; ++seed) {
    CHECK(seed < 20);
    Fixture f(2);
    f.order->Seed(seed);
    f.session.RegisterTable("t", Counts(counts));
    const auto sql = f.session.Sql("SELECT length(repeat('x', c)) AS x FROM t");
    const auto& data = QueryAccess::Data(sql);
    const auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(data.input, data.plan, output, true, 2, kLimit).invoke;
    const auto ended = [&] {
      std::lock_guard lock(output->mutex);
      return output->table.has_value();
    };
    // The first context goes on until it keeps that. Then it sleeps, and again after the news of its own step. From there on
    // the second one goes on, and only the engine wakes anybody.
    int asleep = 0;
    const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
      if (ended()) return InvokeResult::Finished;
      if (asleep < 2 && index == 1) return InvokeResult::Ready;
      if (asleep == 1) {
        ++asleep;
        return InvokeResult::Waiting;
      }
      const auto result = invoke(state, index);
      if (!asleep) {
        if (state.budget()->state()->Used() < 700 << 10) return result;
        ++asleep;
        return InvokeResult::Waiting;
      }
      waited |= index == 1 && result == InvokeResult::Waiting && !ended();
      if (!ended()) return result;
      state.Wake();  // All rows are done. Usually whoever takes the result ends the query.
      return InvokeResult::Finished;
    }, kLimit, [output] { output->Fail(); }, 2);
    f.order->RunToEnd(*query);
    CHECK(output->table && Values(*output->table) == all);
  }
}

// The first batches make no long texts, so all contexts take whole batches of those that do. Not all of them fit at the same
// time. Some contexts take their rows again, while others wait for the turn of these rows or for the end.
void LongTextsAfterAQuietStretch() {
  Fixture f(3, {}, 8 << 20);
  std::vector<Cells> counts(14, Cells(20, Cell(int64_t{100'000})));
  std::fill_n(counts.begin(), 8, Cells(20, Cell(int64_t{1})));
  f.session.RegisterTable("t", Counts(counts));
  const std::pair<const char*, uint64_t> queries[]{{"SELECT repeat('x', c) AS x FROM t", 280},
                                                   {"SELECT repeat('x', c) AS x FROM t WHERE c > 1", 120},
                                                   // The limit ends a stage that still keeps rows.
                                                   {"SELECT c FROM t WHERE length(repeat('x', c)) + length(repeat('y', c)) > 2 LIMIT 47", 47},
                                                   // Aggregates hand on no texts. What they keep of them must be a copy.
                                                   {"SELECT max(repeat('x', c)) FROM t", 1},
                                                   {"SELECT count(*) FROM t WHERE length(repeat('x', c)) > 1", 1},
                                                   {"SELECT repeat('x', c) AS x, count(*) FROM t GROUP BY x", 2},
                                                   {"SELECT count(DISTINCT repeat('x', c)) FROM t", 1}};
  for (const auto& [sql, expected] : queries)
    for (const auto threads : {size_t{1}, size_t{3}})
      for (uint64_t seed = 0; seed < 2; ++seed) {
        f.order->Seed(seed);
        auto stream = f.session.Sql(sql).Stream();
        CHECK(f.order->TakeAll(stream, threads) == expected);
      }
}

// A thread can take a batch that nobody else has heard of, since it has made it itself. If the batch is too large for one
// step, the others get a part. With little memory and a place to spill, a step takes less than 100 rows.
void OthersTakeTheRestOfABatch() {
  constexpr uint64_t kLimit = 1 << 20;
  constexpr int64_t kRows = 600;
  const SpillDirectory directory;
  Fixture f(kContexts, directory.path, kLimit);
  const auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(kPairs), {Col("a")}, {Col("b").Sum()}));
  const auto output = std::make_shared<OutputState>();
  auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit, {}, {.spill = true}).invoke;
  size_t asleep = 0;
  bool alone = false;
  std::vector<int> steps(kContexts);
  const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
    if (output->table) return InvokeResult::Finished;
    if (alone) {
      if (index != 0) { ++asleep; return InvokeResult::Waiting; }
      if (asleep + 1 < kContexts) return InvokeResult::Ready;  // Not before all others sleep.
      alone = false;
    }
    const auto result = invoke(state, index);
    if (result == InvokeResult::Ready) ++steps[index];
    return output->table ? InvokeResult::Finished : result;
  }, {}, [output] { output->Fail(); }, kContexts);
  f.order->RunAll();  // Nobody finds anything.
  {
    std::lock_guard lock(channel->mutex);
    channel->PushBatch(FixtureBatch(kPairs, {Cells(kRows, Cell(int64_t{1})), Cells(kRows, Cell(int64_t{2}))}));
    channel->Notify();
  }
  alone = true;
  query->Wake();
  f.order->RunAll();
  CHECK(steps[0] > 0 && std::accumulate(steps.begin() + 1, steps.end(), 0) > 0);
  channel->finished = true;
  query->Wake();
  f.order->RunToEnd(*query);
  CHECK(output->table && Values(*output->table, 1) == Cells{2 * kRows});
}

// A channel-fed stage skips its mutex while its upstream channel is empty and no internal work is pending.
// Verify under ChosenOrder that batches arriving after all contexts park, zero-batch EOF, sliced batches that
// empty the channel while rows remain in current_, LIMIT 0 on an open channel, and cancellation never lose a wake.
void EmptyChannelSkipsWithoutLosingWakes() {
  constexpr uint64_t kLimit = 64 << 20;
  // 1. Batches arriving after all contexts park, and 2. zero-batch EOF on both aggregate and projection stages.
  for (const bool empty_input : {false, true}) {
    for (const auto& bound : {BindGroupBy(BindInput(kPairs), {Col("a")}, {Col("b").Sum()}),
                              BindSelect(BindInput(kPairs), {Col("a"), Col("b").Add(Lit(int64_t{1}))})}) {
      for (const size_t threads : {size_t{1}, size_t{3}}) {
        for (uint64_t seed = 0; seed < 3; ++seed) {
          Fixture f(kContexts, {}, kLimit);
          f.order->Seed(seed);
          const auto channel = std::make_shared<OutputState>();
          channel->internal_sink = true;
          channel->max_buffered = 4;
          const auto plan = std::make_shared<BoundPlan>(bound);
          const auto output = std::make_shared<OutputState>();
          auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit).invoke;
          const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
            if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
            const auto result = invoke(state, index);
            if (output->complete.load(std::memory_order_acquire)) {
              state.Wake();
              return InvokeResult::Finished;
            }
            return result;
          }, {}, [output] { output->Fail(); }, kContexts);
          CHECK(f.order->waiting() == kContexts);
          f.order->RunAll(threads);
          CHECK(f.order->waiting() == 0);
          if (!empty_input) {
            {
              std::lock_guard lock(channel->mutex);
              channel->PushBatch(FixtureBatch(kPairs, {{int64_t{1}, int64_t{2}, int64_t{1}}, {int64_t{10}, int64_t{20}, int64_t{30}}}));
              channel->Notify();
            }
            query->Wake();
            f.order->RunAll(threads);
            CHECK(f.order->waiting() == 0);
          }
          channel->finished = true;
          query->Wake();
          f.order->RunToEnd(*query, threads);
          CHECK(output->table);
          CHECK(output->table->num_rows() == (empty_input ? 0u : (bound.aggregate ? 2u : 3u)));
        }
      }
    }
  }
  // 3. Sliced batch: 7 rows with step_rows = 2 and a producer that sends batch 2 only after all 7 rows
  // of batch 1 are out AND batch 1's foreign release callback has run.
  {
    const struct ResetStep {
      ~ResetStep() { ReadAheadSettings().step_rows = rows; }
      const uint64_t rows = ReadAheadSettings().step_rows.exchange(2);
    } reset;
    auto make_tracked_batch = [&](size_t rows, int64_t a_val, int64_t b_val, std::atomic<int>& released) {
      struct Storage {
        std::vector<int64_t> a, b;
        std::atomic<int>* released;
        ~Storage() { released->fetch_add(1, std::memory_order_relaxed); }
      };
      auto storage = std::make_shared<Storage>();
      storage->a.assign(rows, a_val);
      storage->b.assign(rows, b_val);
      storage->released = &released;
      auto* raw = storage.get();
      std::shared_ptr<void> owner = std::move(storage);
      auto ledger = std::make_shared<MemoryLedger>();
      auto budget = std::make_shared<QueryBudget>(ledger, kLimit);
      Column col_a{Buffer::Import(ledger, owner, std::as_bytes(std::span<const int64_t>(raw->a))), {}, 0, 0};
      Column col_b{Buffer::Import(ledger, owner, std::as_bytes(std::span<const int64_t>(raw->b))), {}, 0, 0};
      std::array<Column, 2> cols{std::move(col_a), std::move(col_b)};
      return MakeBatch(budget, kPairs, rows, cols);
    };
    // 3a. Projection: wait for all 7 rows to be emitted and batch 1 to be released before pushing batch 2.
    for (const size_t threads : {size_t{1}, size_t{3}}) {
      for (uint64_t seed = 0; seed < 4; ++seed) {
        Fixture f(kContexts, {}, kLimit);
        f.order->Seed(seed);
        const auto channel = std::make_shared<OutputState>();
        channel->internal_sink = true;
        const auto plan = std::make_shared<BoundPlan>(BindSelect(BindInput(kPairs), {Col("a"), Col("b").Add(Lit(int64_t{1}))}));
        const auto output = std::make_shared<OutputState>();
        output->internal_sink = true;
        output->max_buffered = 16;
        auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, false, kContexts, kLimit).invoke;
        uint64_t emitted = 0;
        const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
          {
            std::lock_guard lock(output->mutex);
            while (output->batch) {
              bool wake = false;
              emitted += output->TakeBatch(&wake)->num_rows();
              if (wake) state.Wake();
            }
            if (output->finished) return InvokeResult::Finished;
          }
          return invoke(state, index);
        }, {}, [output] { output->Fail(); }, kContexts);
        CHECK(f.order->waiting() == kContexts);
        f.order->RunAll(threads);
        CHECK(f.order->waiting() == 0);
        std::atomic<int> released1{0}, released2{0};
        {
          std::lock_guard lock(channel->mutex);
          channel->PushBatch(make_tracked_batch(7, 7, 3, released1));
          channel->Notify();
        }
        query->Wake();
        f.order->RunAll(threads);
        {
          std::lock_guard lock(output->mutex);
          while (output->batch) {
            bool wake = false;
            emitted += output->TakeBatch(&wake)->num_rows();
          }
        }
        CHECK(emitted == 7);
        CHECK(released1.load() == 1);
        {
          std::lock_guard lock(channel->mutex);
          channel->PushBatch(make_tracked_batch(3, 7, 5, released2));
          channel->Notify();
        }
        query->Wake();
        f.order->RunAll(threads);
        channel->finished = true;
        query->Wake();
        f.order->RunToEnd(*query, threads);
        {
          std::lock_guard lock(output->mutex);
          while (output->batch) {
            bool wake = false;
            emitted += output->TakeBatch(&wake)->num_rows();
          }
        }
        CHECK(emitted == 10);
        CHECK(released2.load() == 1);
      }
    }
    // 3b. Aggregate: all 7 rows consumed and batch 1 released before batch 2 or EOF arrives.
    for (const size_t threads : {size_t{1}, size_t{3}}) {
      for (uint64_t seed = 0; seed < 4; ++seed) {
        Fixture f(kContexts, {}, kLimit);
        f.order->Seed(seed);
        const auto channel = std::make_shared<OutputState>();
        channel->internal_sink = true;
        const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(kPairs), {Col("a")}, {Col("b").Sum()}));
        const auto output = std::make_shared<OutputState>();
        auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit).invoke;
        const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
          if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
          const auto result = invoke(state, index);
          if (output->complete.load(std::memory_order_acquire)) {
            state.Wake();
            return InvokeResult::Finished;
          }
          return result;
        }, {}, [output] { output->Fail(); }, kContexts);
        CHECK(f.order->waiting() == kContexts);
        f.order->RunAll(threads);
        CHECK(f.order->waiting() == 0);
        std::atomic<int> released1{0};
        {
          std::lock_guard lock(channel->mutex);
          channel->PushBatch(make_tracked_batch(7, 7, 3, released1));
          channel->Notify();
        }
        query->Wake();
        f.order->RunAll(threads);
        CHECK(released1.load() == 1);
        channel->finished = true;
        query->Wake();
        f.order->RunToEnd(*query, threads);
        CHECK(output->table && Values(*output->table, 1) == Cells{int64_t{21}});
      }
    }
  }
  // 4. LIMIT 0 on an open empty channel finishes immediately without waiting for channel->finished.
  {
    Fixture f(kContexts, {}, kLimit);
    const auto channel = std::make_shared<OutputState>();
    channel->internal_sink = true;
    auto limited = BindSelect(BindInput(kPairs), {Col("a"), Col("b")});
    limited.row_limit = 0;
    const auto plan = std::make_shared<BoundPlan>(std::move(limited));
    const auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit).invoke;
    const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
      if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
      const auto result = invoke(state, index);
      if (output->complete.load(std::memory_order_acquire)) {
        state.Wake();
        return InvokeResult::Finished;
      }
      return result;
    }, {}, [output] { output->Fail(); }, kContexts);
    f.order->RunToEnd(*query, 3);
    CHECK(output->table && output->table->num_rows() == 0);
  }
  // 5. Cancellation while all contexts are parked on an empty channel ends cleanly.
  {
    Fixture f(kContexts, {}, kLimit);
    const auto channel = std::make_shared<OutputState>();
    channel->internal_sink = true;
    const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(kPairs), {Col("a")}, {Col("b").Sum()}));
    const auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit).invoke;
    const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
      return invoke(state, index);
    }, {}, [output] { output->Fail(); }, kContexts);
    CHECK(f.order->waiting() == kContexts);
    f.order->RunAll(3);
    CHECK(f.order->waiting() == 0);
    query->Cancel();
    try {
      f.order->RunToEnd(*query, 3);
      CHECK(!"expected cancellation");
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Cancelled);
    }
  }
}
// A step takes two rows of a table or a stage, and all threads take part in each round of a recursion.
struct SmallSteps {
  ~SmallSteps() { ReadAheadSettings().step_rows = rows, RoundRowsPerContext() = round_rows; }
  const uint64_t rows = ReadAheadSettings().step_rows.exchange(2), round_rows = RoundRowsPerContext().exchange(1);
};

// When all threads sleep because the caller has not taken its rows, one more wake must find nothing to do. Else somebody slept
// beside work: whoever knew of it was stopped by the full output and told nobody. Several threads run the steps, since each
// step alone leaves nothing half done.
void NobodySleepsBesideWork() {
  const SmallSteps small;
  constexpr size_t kThreads = 3;
  Session writes(MakeTestRuntime());
  const auto edges = writes.Sql("SELECT i AS a, i + 1 AS b, 'n' || i AS s FROM range(12) AS r(i)").Collect();
  const std::string one = "WITH RECURSIVE s(id, d) AS (SELECT 0, 0 UNION ALL SELECT e.b, d + 1 FROM s JOIN e ON e.a = s.id WHERE d < 9) ";
  const std::string some = "WITH RECURSIVE s(id, d) AS (SELECT a, 0 FROM t WHERE a < 9 UNION ALL SELECT e.b, d + 1 FROM s JOIN e ON e.a = s.id WHERE d < 4) ";
  const std::vector<std::string> queries{
      one + "SELECT * FROM s", one + "SELECT id + 1 AS x FROM s", one + "SELECT s.id, e.s FROM s JOIN e ON e.a = s.id", some + "SELECT * FROM s",
      some + "SELECT upper('x' || id) AS x FROM s", one + "SELECT * FROM s UNION ALL SELECT a, b FROM t", "SELECT t.a + 1 AS x FROM t JOIN e USING (a) WHERE t.b > 0",
      "SELECT x + 1 AS y FROM (SELECT a AS x FROM t UNION ALL SELECT b FROM e) u", "SELECT x.a FROM (SELECT t.a, t.b FROM t JOIN e USING (a)) x JOIN t y ON x.b = y.b"};
  Fixture f;
  RegisterRows(f.session);
  f.session.RegisterTable("e", edges);
  for (uint64_t seed = 0; seed < 4; ++seed)
    for (const auto& sql : queries) {
      f.order->Seed(seed);
      f.order->LetSomeWait(seed % 2 ? 8 : 1);
      const auto output = std::make_shared<OutputState>();
      auto plan = PrepareQuery(QueryAccess::Data(f.session.Sql(sql)), output, false, kContexts, 128 << 20);
      const auto query = RuntimeAccess::Start(f.session, std::move(plan.invoke), {}, [output] { output->Fail(); }, kContexts);
      for (bool ended = false; !ended;) {
        f.order->RunAll(kThreads);
        const auto steps = f.order->steps();
        query->Wake();
        f.order->RunAll();
        if (f.order->steps() - steps > kContexts) throw std::runtime_error("seed " + std::to_string(seed) + ", somebody slept beside work: " + sql);
        // Nobody goes on before the output has been full.
        for (bool blocked = false; !blocked && !ended;) {
          std::lock_guard lock(output->mutex);
          ended = !output->TakeBatch(&blocked);
        }
        CHECK(!ended || output->finished);
        if (!ended) query->Wake();
      }
      f.order->RunToEnd(*query, kThreads);
    }
}

// The rounds of a recursion can give one row each. If all threads woke for each of these rows, that would take far longer than the
// rows. So whoever takes a batch wakes the others only if there is something that they can wait for.
void NobodyWakesForASingleRow() {
  constexpr uint64_t kLimit = 64 << 20;
  const SmallSteps small;
  const auto batch = [](int64_t first, size_t rows) {
    std::vector<Cells> columns(2);
    for (size_t i = 0; i < rows; ++i) columns[0].push_back(first + int64_t(i)), columns[1].push_back(1);
    return FixtureBatch(kPairs, columns);
  };
  struct News { const char* what; std::vector<size_t> batches; bool little_memory, others; };
  const auto input = BindInput(kPairs);
  const auto sums = BindSelect(input, {Col("a"), Col("b").Add(Lit(int64_t{1}))});
  // Whoever takes the row carries it on to the next stage, here a sort.
  for (const auto& [kind, bound] : {std::pair{"grouped", BindGroupBy(input, {Col("a")}, {Col("b").Sum()})}, std::pair{"computed", sums},
                                    std::pair{"sorted", BindSort(sums, {{"a", true}})}})
    for (const auto& news : {News{"one row", {1}, false, false}, News{"more than one step", {3}, false, true}, News{"two batches", {1, 1}, false, true},
                             News{"one row and little memory", {1}, true, true}}) {
      Fixture f(kContexts, {}, kLimit);
      const auto channel = std::make_shared<OutputState>();
      channel->internal_sink = true;
      channel->max_buffered = 4;
      const auto plan = std::make_shared<BoundPlan>(bound);
      const auto output = std::make_shared<OutputState>();
      auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit).invoke;
      bool alone = false;
      size_t asleep = 0, came = 0;
      const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
        if (output->table) return InvokeResult::Finished;
        if (alone) {
          if (index) { ++asleep; return InvokeResult::Waiting; }
          if (asleep + 1 < kContexts) return InvokeResult::Ready;  // Not before all others sleep.
          alone = false;
        } else if (index) {
          ++came;
        }
        const auto result = invoke(state, index);
        if (output->table) state.Wake();  // With the table the query is over. A caller would end it here.
        return output->table ? InvokeResult::Finished : result;
      }, {}, [output] { output->Fail(); }, kContexts);
      BudgetResource memory(query->budget());
      f.order->RunAll();  // Nobody finds anything.
      void* const held = news.little_memory ? memory.allocate(kLimit / 16 * 15) : nullptr;
      int64_t rows = 0;
      {
        std::lock_guard lock(channel->mutex);
        // Of the query's own memory. Everybody wakes when memory of the application is given back.
        for (const auto n : news.batches) channel->PushBatch(OwnSharedBuffers(query->budget(), &memory, batch(rows, n), true)), rows += int64_t(n);
        channel->Notify();
      }
      came = 0;
      alone = true;
      query->Wake();
      f.order->RunAll();
      if ((came > 0) != news.others) throw std::runtime_error(std::string(news.what) + ", " + kind + ": others came " + std::to_string(came) + " times");
      if (held) memory.deallocate(held, kLimit / 16 * 15);
      channel->finished = true;
      query->Wake();
      f.order->RunToEnd(*query);
      CHECK(output->table && int64_t(output->table->num_rows()) == rows);
    }
}

// A context that hands over a write to disk says that it is ready, but it comes back only when the write has ended. If it has spared
// the others a wake for the rows that it carried to the sort, they must hear of that before.
void AWriteTellsTheOthers() {
  const SpillDirectory directory;
  constexpr uint64_t kLimit = 1 << 20;
  constexpr size_t kRows = 500;
  Fixture f(kContexts, directory.path, kLimit);
  const auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  channel->max_buffered = 4;
  const auto sums = BindSelect(BindInput(kPairs), {Col("a"), Col("b").Add(Lit(int64_t{1}))});
  const auto output = std::make_shared<OutputState>();
  auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), std::make_shared<BoundPlan>(BindSort(sums, {{"a", true}})), output, false, kContexts,
                             kLimit, {}, {.spill = true}).invoke;
  bool alone = false;
  size_t asleep = 0, came = 0, writes = 0, silent = 0;
  const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
    if (alone) {
      if (index) { ++asleep; return InvokeResult::Waiting; }
      if (asleep + 1 < kContexts) return InvokeResult::Ready;  // Not before all others sleep.
      alone = false;
    } else if (index) {
      ++came;
    }
    return invoke(state, index);
  }, {}, [output] { output->Fail(); }, kContexts);
  BudgetResource memory(query->budget());
  f.order->HoldIo();
  f.order->RunAll();  // Nobody finds anything.
  for (int64_t batch = 0; batch < 100; ++batch) {
    std::vector<Cells> columns(2);
    for (size_t i = 0; i < kRows; ++i) columns[0].push_back(int64_t(i * 7919 % 1000)), columns[1].push_back(batch);
    {
      std::lock_guard lock(channel->mutex);
      channel->PushBatch(OwnSharedBuffers(query->budget(), &memory, FixtureBatch(kPairs, columns), true));
      channel->Notify();
    }
    came = asleep = 0;
    alone = true;
    query->Wake();
    f.order->RunAll();
    if (f.order->LetIoGo()) ++writes, silent += !came;
    while (f.order->RunAll(), f.order->LetIoGo()) {}
  }
  query->Cancel();
  f.order->RunAll();
  if (!writes || silent) throw std::runtime_error("the others did not hear of " + std::to_string(silent) + " of " + std::to_string(writes) + " writes");
}

// Between its steps a thread keeps the memory that it works with. A long text of another one may need that. The query must
// not fail because the steps come in an unlucky order: whoever has too little waits until the others give theirs back.
// Only that wakes it here. The test wakes nobody while a context waits, so the query stands still if the engine does not.
void LongTextsWaitForRoom() {
  constexpr int64_t kStep = 32768, kEach = 2 * kStep + 1;  // Three steps for each of two contexts.
  constexpr uint64_t kLimit = 3 << 20;
  const Schema schema{{{"c", Type::Int64, false, {}}}, {}};
  const auto run = [&](Fixture& f, const Cells& counts, size_t threads, const auto& in_order) {
    const auto values = std::make_shared<std::vector<int64_t>>();
    for (const auto& count : counts) values->push_back(*count);
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    const Column column(Buffer::Import(budget->state()->ledger, values, std::as_bytes(std::span(*values))));
    f.session.RegisterTable("t", Table::FromBatches(schema, {MakeBatch(budget, schema, values->size(), std::span(&column, 1))}));
    const auto sql = f.session.Sql("SELECT length(repeat('x', c)) AS x FROM t WHERE c > 0");
    const auto& data = QueryAccess::Data(sql);
    const auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(data.input, data.plan, output, true, 2, kLimit, {}, {.spill = true}).invoke;
    const auto ended = [&] {
      std::lock_guard lock(output->mutex);
      return output->table.has_value();
    };
    const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
      if (ended()) return InvokeResult::Finished;
      const auto result = in_order(state, index, [&] { return invoke(state, index); });
      if (!ended()) return result;
      state.Wake();  // All rows are done. Usually whoever takes the result ends the query.
      return InvokeResult::Finished;
    }, kLimit, [output] { output->Fail(); }, 2);
    f.order->RunToEnd(*query, threads);
    CHECK(output->table && Values(*output->table) == counts);
  };

  // A text of 2 million letters fits beside the results. It does not fit beside the memory for a step with short texts.
  constexpr int64_t kLong = 2'000'000;
  Cells counts(2 * kEach, Cell(1));
  counts[kEach] = kLong;
  {
    Fixture f(2);
    // Whose turn it is. The first context makes a step and keeps its memory. The second one goes on until it has to wait.
    // Then one more step of the first one, and the second one can go on before the first one has finished.
    const size_t turns[]{0, 1, 0, 1};
    size_t turn = 0;
    run(f, counts, 1, [&](QueryState& state, size_t index, const auto& step) {
      // Until the second one waits, the other one is asked again and again. From then on it sleeps between its turns.
      if (turn < std::size(turns) && index != turns[turn]) return turn < 2 ? InvokeResult::Ready : InvokeResult::Waiting;
      const auto result = step();
      if (turn == std::size(turns) || (turn == 1 && result == InvokeResult::Ready)) return result;
      CHECK(result == (turn == 1 ? InvokeResult::Waiting : InvokeResult::Ready));
      if (++turn == std::size(turns)) state.Wake();  // The first one. The second one has its memory.
      return turn == 3 ? InvokeResult::Waiting : result;
    });
    CHECK(turn == std::size(turns));
  }
  // The query is cancelled, or the first context fails, while the second one waits for memory. Then it ends.
  for (const auto code : {ErrorCode::Cancelled, ErrorCode::Type}) {
    Fixture f(2);
    size_t turn = 0;
    try {
      run(f, counts, 1, [&](QueryState& state, size_t index, const auto& step) {
        if (index != turn % 2) return InvokeResult::Ready;
        if (turn == 2) {  // The second context sleeps.
          if (code == ErrorCode::Type) throw EngineError(code, "another step failed");
          state.Cancel();
          return InvokeResult::Waiting;
        }
        const auto result = step();
        if (turn == 1 && result == InvokeResult::Ready) return result;
        CHECK(result == (turn ? InvokeResult::Waiting : InvokeResult::Ready));
        ++turn;
        return result;
      });
      CHECK(!"an error is missing");
    } catch (const EngineError& error) {
      CHECK(turn == 2 && error.code() == code);
    }
  }
  // In any order, also if both have a long text, for which there is never room at the same time.
  for (const bool both : {false, true}) {
    if (both) counts[0] = kLong;
    for (uint64_t seed = 0; seed < 4; ++seed) {
      Fixture f(2);
      f.order->Seed(seed);
      run(f, counts, 1 + seed % 2, [](QueryState&, size_t, const auto& step) { return step(); });
    }
  }
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"SharedRowsAreTaken", [] {
        for (const auto contexts : {size_t{1}, size_t{2}, size_t{5}, size_t{32}}) SharedRowsAreTaken(contexts);
      }},
      {"ReadersInFrontDoNotHideAPart", ReadersInFrontDoNotHideAPart}, {"NoRowsAreLeftBeforeTheDisk", NoRowsAreLeftBeforeTheDisk},
      {"HeldRowsGoOutInTheirTurn", HeldRowsGoOutInTheirTurn},
      {"ALongTextWaitsForMemory", ALongTextWaitsForMemory}, {"LongTextsAfterAQuietStretch", LongTextsAfterAQuietStretch},
      {"NothingStandsStill", [] {
        for (const auto contexts : {size_t{1}, size_t{2}, size_t{5}, size_t{32}}) NothingStandsStill(contexts);
      }},
      {"TheOthersDoNotWaitForTheFirst", TheOthersDoNotWaitForTheFirst}, {"OthersTakeTheRestOfABatch", OthersTakeTheRestOfABatch},
      {"EmptyChannelSkipsWithoutLosingWakes", EmptyChannelSkipsWithoutLosingWakes},
      {"NobodyWakesForASingleRow", NobodyWakesForASingleRow}, {"NobodySleepsBesideWork", NobodySleepsBesideWork}, {"AWriteTellsTheOthers", AWriteTellsTheOthers}, {"LongTextsWaitForRoom", LongTextsWaitForRoom}};
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
