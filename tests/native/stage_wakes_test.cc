// SPDX-License-Identifier: MIT
// Threads that find nothing to do sleep until another one has news for them. These tests run the steps of a query in
// many orders. It must never stand still, and nobody must be left asleep who could help.
#include <barrier>
#include <filesystem>
#include <iostream>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "grouping.h"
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
    auto invoke = MakePipeline(data.input, data.Plan(), output, true, 2, kLimit).invoke;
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

// Lock-free scalar aggregate over an in-memory table: exercise end-of-input transitions under
// ChosenOrder across last batch vs last context, empty tables, more contexts than batches,
// sliced batches, errors in one context, and cancellation.
void LockFreeTableAggregateEndsCleanly() {
  constexpr uint64_t kLimit = 64 << 20;
  const auto sum_plan = BindGroupBy(BindInput(kPairs), {}, {Col("b").Sum(), Col("a").Count()});
  const auto make_table = [](size_t num_batches, size_t rows_per_batch, int64_t val = 3) {
    std::vector<Batch> batches;
    for (size_t i = 0; i < num_batches; ++i) {
      batches.push_back(FixtureBatch(kPairs, {Cells(rows_per_batch, Cell(int64_t{1})),
                                              Cells(rows_per_batch, Cell(val))}));
    }
    return Table::FromBatches(kPairs, std::move(batches));
  };

  // 1. Empty table (0 batches and 1 empty batch), 2. more contexts than batches (1 and 2 batches on 5 contexts),
  // and 3. many batches (9 batches on 5 contexts), both collect and streaming, 1 and 3 threads.
  for (const auto& [num_batches, rows_per_batch] : std::vector<std::pair<size_t, size_t>>{{0, 0}, {1, 0}, {1, 5}, {2, 4}, {9, 3}}) {
    const Table table = make_table(num_batches, rows_per_batch, 3);
    const int64_t total_rows = static_cast<int64_t>(num_batches * rows_per_batch);
    const Cell want_sum = total_rows ? Cell(total_rows * 3) : Cell{};
    for (const bool collect : {true, false}) {
      for (const size_t threads : {size_t{1}, size_t{3}}) {
        for (uint64_t seed = 0; seed < 4; ++seed) {
          Fixture f(kContexts, {}, kLimit);
          f.order->Seed(seed);
          const auto plan = std::make_shared<BoundPlan>(sum_plan);
          const auto output = std::make_shared<OutputState>();
          if (!collect) {
            output->internal_sink = true;
            output->max_buffered = 4;
          }
          auto invoke = MakePipeline(std::make_shared<Input>(table), plan, output, collect, kContexts, kLimit).invoke;
          std::optional<Batch> streamed;
          const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
            if (collect) {
              if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
              const auto result = invoke(state, index);
              if (output->complete.load(std::memory_order_acquire)) {
                state.Wake();
                return InvokeResult::Finished;
              }
              return result;
            }
            {
              std::lock_guard lock(output->mutex);
              while (output->batch) {
                bool wake = false;
                streamed = output->TakeBatch(&wake);
                if (wake) state.Wake();
              }
              if (output->finished) return InvokeResult::Finished;
            }
            return invoke(state, index);
          }, {}, [output] { output->Fail(); }, kContexts);
          f.order->RunToEnd(*query, threads);
          if (collect) {
            CHECK(output->table && Values(*output->table, 0) == Cells{want_sum} &&
                  Values(*output->table, 1) == Cells{total_rows});
          } else {
            {
              std::lock_guard lock(output->mutex);
              while (output->batch) {
                bool wake = false;
                streamed = output->TakeBatch(&wake);
              }
            }
            CHECK(streamed);
            const auto out_table = Table::FromBatches(streamed->schema(), {*streamed});
            CHECK(Values(out_table, 0) == Cells{want_sum} && Values(out_table, 1) == Cells{total_rows});
          }
        }
      }
    }
  }

  // 4. Last context finishes after the last batch (context 0 is withheld until others finish, and vice versa).
  for (const bool skip_first : {true, false}) {
    const Table table = make_table(6, 4, 5);
    for (uint64_t seed = 0; seed < 5; ++seed) {
      Fixture f(kContexts, {}, kLimit);
      f.order->Seed(seed);
      const auto plan = std::make_shared<BoundPlan>(sum_plan);
      const auto output = std::make_shared<OutputState>();
      auto invoke = MakePipeline(std::make_shared<Input>(table), plan, output, true, kContexts, kLimit).invoke;
      const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
        if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
        if (skip_first && index == 0) return InvokeResult::Waiting;
        const auto result = invoke(state, index);
        if (output->complete.load(std::memory_order_acquire)) {
          state.Wake();
          return InvokeResult::Finished;
        }
        return result;
      }, {}, [output] { output->Fail(); }, kContexts);
      f.order->RunToEnd(*query, 3);
      CHECK(output->table && Values(*output->table, 0) == Cells{int64_t{120}} &&
            Values(*output->table, 1) == Cells{int64_t{24}});
    }
  }

  // 5. Large single batch split and exact-multiple-of-step_rows tables (both split, grouped small batches, and exact-size).
  {
    const struct ResetStep {
      ~ResetStep() { ReadAheadSettings().step_rows = rows; }
      const uint64_t rows = ReadAheadSettings().step_rows.exchange(4);
    } reset;
    for (const auto& [nb, rpb] : std::vector<std::pair<size_t, size_t>>{{1, 11}, {1, 12}, {6, 2}, {4, 4}}) {
      const Table table = make_table(nb, rpb, 7);
      const int64_t total_rows = static_cast<int64_t>(nb * rpb);
      for (const size_t threads : {size_t{1}, size_t{3}}) {
        for (uint64_t seed = 0; seed < 4; ++seed) {
          Fixture f(kContexts, {}, kLimit);
          f.order->Seed(seed);
          const auto plan = std::make_shared<BoundPlan>(sum_plan);
          const auto output = std::make_shared<OutputState>();
          auto invoke = MakePipeline(std::make_shared<Input>(table), plan, output, true, kContexts, kLimit).invoke;
          const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
            if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
            const auto result = invoke(state, index);
            if (output->complete.load(std::memory_order_acquire)) {
              state.Wake();
              return InvokeResult::Finished;
            }
            return result;
          }, {}, [output] { output->Fail(); }, kContexts);
          f.order->RunToEnd(*query, threads);
          CHECK(output->table && Values(*output->table, 0) == Cells{total_rows * 7} &&
                Values(*output->table, 1) == Cells{total_rows});
        }
      }
    }
  }

  // 6. Error in one batch (int64 overflow in sum(b)) propagates cleanly without hanging peers.
  {
    const struct ResetStep {
      ~ResetStep() { ReadAheadSettings().step_rows = rows; }
      const uint64_t rows = ReadAheadSettings().step_rows.exchange(2);
    } reset;
    std::vector<Batch> batches;
    batches.push_back(FixtureBatch(kPairs, {{int64_t{1}, int64_t{2}}, {int64_t{10}, int64_t{20}}}));
    batches.push_back(FixtureBatch(kPairs, {{int64_t{3}, int64_t{4}}, {INT64_MAX, int64_t{1}}}));
    batches.push_back(FixtureBatch(kPairs, {{int64_t{5}, int64_t{6}}, {int64_t{30}, int64_t{40}}}));
    batches.push_back(FixtureBatch(kPairs, {{int64_t{7}, int64_t{8}}, {int64_t{50}, int64_t{60}}}));
    const Table table = Table::FromBatches(kPairs, std::move(batches));
    for (const size_t threads : {size_t{1}, size_t{3}}) {
      for (uint64_t seed = 0; seed < 5; ++seed) {
        Fixture f(kContexts, {}, kLimit);
        f.order->Seed(seed);
        const auto plan = std::make_shared<BoundPlan>(sum_plan);
        const auto output = std::make_shared<OutputState>();
        auto invoke = MakePipeline(std::make_shared<Input>(table), plan, output, true, kContexts, kLimit).invoke;
        const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
          if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
          const auto result = invoke(state, index);
          if (output->complete.load(std::memory_order_acquire)) {
            state.Wake();
            return InvokeResult::Finished;
          }
          return result;
        }, {}, [output] { output->Fail(); }, kContexts);
        bool overflowed = false;
        try {
          f.order->RunToEnd(*query, threads);
        } catch (const EngineError& error) {
          overflowed = error.code() == ErrorCode::Invalid;
        }
        CHECK(overflowed);
      }
    }
  }

  // 7. Cancellation after one step ends cleanly across all contexts.
  {
    const struct ResetStep {
      ~ResetStep() { ReadAheadSettings().step_rows = rows; }
      const uint64_t rows = ReadAheadSettings().step_rows.exchange(4);
    } reset;
    const Table table = make_table(20, 4, 2);
    for (const size_t threads : {size_t{1}, size_t{3}}) {
      for (uint64_t seed = 0; seed < 4; ++seed) {
        Fixture f(kContexts, {}, kLimit);
        f.order->Seed(seed);
        const auto plan = std::make_shared<BoundPlan>(sum_plan);
        const auto output = std::make_shared<OutputState>();
        auto invoke = MakePipeline(std::make_shared<Input>(table), plan, output, true, kContexts, kLimit).invoke;
        std::atomic<int> steps{0};
        std::atomic<bool> checked_incomplete{false};
        const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
          const auto result = invoke(state, index);
          if (steps.fetch_add(1, std::memory_order_relaxed) == 2) {
            CHECK(!output->complete.load(std::memory_order_acquire));
            checked_incomplete.store(true, std::memory_order_relaxed);
            state.Cancel();
          }
          return result;
        }, {}, [output] { output->Fail(); }, kContexts);
        bool cancelled = false;
        try {
          f.order->RunToEnd(*query, threads);
        } catch (const EngineError& error) {
          cancelled = error.code() == ErrorCode::Cancelled;
        }
        CHECK(cancelled && checked_incomplete.load(std::memory_order_relaxed));
      }
    }
  }

  // 8. Tight query memory limit falls back to the locked path instead of failing on table_slices_.
  {
    const struct ResetStep {
      ~ResetStep() { ReadAheadSettings().step_rows = rows; }
      const uint64_t rows = ReadAheadSettings().step_rows.exchange(4);
    } reset;
    // 10,000 rows at step_rows=4 -> 2,500 slices (~80 KiB), exceeding a 64 KiB query memory limit.
    constexpr size_t kRows = 10000;
    const Table table = make_table(1, kRows, 3);
    constexpr uint64_t kTight = 64 << 10;
    const auto runtime = MakeTestRuntime({4, 1, 16 << 20});
    Session session(runtime, kTight);
    session.RegisterTable("tight_t", table);
    const auto got = session.Sql("SELECT sum(b), count(a) FROM tight_t").Collect();
    CHECK(Values(got, 0) == Cells{static_cast<int64_t>(kRows * 3)} &&
          Values(got, 1) == Cells{static_cast<int64_t>(kRows)});
  }
}

// Lock-free scalar aggregate over a scan (`InvokeDirectScanAgg`): exercise end-of-input transitions
// under ChosenOrder across empty scans, fewer/more batches than contexts, Skipped summaries + Yield,
// OutputBlocked on a full downstream channel, scan/accumulate errors mid-scan, cancellation, and
// filtered late-column Hydrate.
void LockFreeScanAggregateEndsCleanly() {
  constexpr uint64_t kLimit = 64 << 20;
  struct MockScanState final : ScanState {
    MockScanState(std::vector<Batch> batches, std::vector<size_t> filter_cols, std::vector<size_t> output_cols,
                  size_t yield_every, size_t skip_summary_every, size_t fail_at)
        : batches_(std::move(batches)), filter_cols_(std::move(filter_cols)), output_cols_(std::move(output_cols)),
          yield_every_(yield_every), skip_summary_every_(skip_summary_every), fail_at_(fail_at) {}

    ScanResult Next(QueryState&, size_t context, uint64_t, ScanWork&) override {
      if (yield_every_ && (calls_[context]++ % yield_every_) == 1) return {ScanStatus::Yield, {}, 0, 0};
      const size_t i = next_.fetch_add(1, std::memory_order_relaxed);
      if (i >= batches_.size()) return {ScanStatus::Finished, {}, 0, 0};
      if (i == fail_at_) throw EngineError(ErrorCode::IO, "synthetic scan error");
      const auto& batch = batches_[i];
      const uint64_t rows = batch.num_rows();
      if (skip_summary_every_ && (i % skip_summary_every_) == 0) {
        auto& sum = summaries_[context];
        sum.extremes.clear();
        sum.present.clear();
        for (const size_t col : output_cols_) {
          // Each mock batch has constant values per column; min == max == row 0.
          auto c = Columns(batch)[col];
          auto two = FixtureBatch(Schema{{batch.schema().fields[col]}}, {{ValueAt(c, 0), ValueAt(c, 0)}});
          summary_batches_[context].push_back(std::move(two));
          sum.extremes.push_back(Columns(summary_batches_[context].back())[0]);
          sum.present.push_back(rows);
        }
        return {ScanStatus::Skipped, {}, rows, i * rows, {}, &sum};
      }
      current_batch_[context] = i;
      auto& cols = projected_[context];
      cols.clear();
      const auto& wanted = filter_cols_.empty() ? output_cols_ : filter_cols_;
      for (const size_t col : wanted) cols.push_back(Columns(batch)[col]);
      return {ScanStatus::Ready, cols, rows, i * rows};
    }

    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }

    ScanOutput Hydrate(size_t context, uint32_t, std::span<const uint32_t>) override {
      auto& cols = hydrated_[context];
      cols.clear();
      const auto& batch = batches_[current_batch_[context]];
      for (const size_t col : output_cols_) cols.push_back(Columns(batch)[col]);
      return {cols, false};
    }

    static Cell ValueAt(const Column& col, size_t row) {
      return Cell(reinterpret_cast<const int64_t*>(col.values.data())[col.offset + row]);
    }

    std::vector<Batch> batches_;
    std::vector<size_t> filter_cols_, output_cols_;
    size_t yield_every_ = 0, skip_summary_every_ = 0, fail_at_ = SIZE_MAX;
    std::atomic<size_t> next_{0};
    std::array<size_t, 8> calls_{};
    std::array<size_t, 8> current_batch_{};
    std::array<std::vector<Column>, 8> projected_{}, hydrated_{};
    std::array<ScanSummary, 8> summaries_{
        ScanSummary(std::pmr::get_default_resource()), ScanSummary(std::pmr::get_default_resource()),
        ScanSummary(std::pmr::get_default_resource()), ScanSummary(std::pmr::get_default_resource()),
        ScanSummary(std::pmr::get_default_resource()), ScanSummary(std::pmr::get_default_resource()),
        ScanSummary(std::pmr::get_default_resource()), ScanSummary(std::pmr::get_default_resource())};
    std::array<std::vector<Batch>, 8> summary_batches_{};
  };

  struct MockScan final : ScanPlan {
    MockScan(Schema s, std::vector<Batch> batches, size_t yield_every = 0, size_t skip_summary_every = 0,
             size_t fail_at = SIZE_MAX)
        : schema_(std::move(s)), batches_(std::move(batches)), yield_every_(yield_every),
          skip_summary_every_(skip_summary_every), fail_at_(fail_at) {}
    const Schema& schema() const override { return schema_; }
    std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection, size_t,
                                    std::span<const ScanKeyFilter>) const override {
      return std::make_unique<MockScanState>(
          batches_, projection.filtering ? projection.filters : std::vector<size_t>{},
          projection.outputs, yield_every_, skip_summary_every_, fail_at_);
    }
    Schema schema_;
    std::vector<Batch> batches_;
    size_t yield_every_, skip_summary_every_, fail_at_;
  };

  const auto make_batches = [](size_t num_batches, size_t rows_per_batch, int64_t val = 3) {
    std::vector<Batch> batches;
    for (size_t i = 0; i < num_batches; ++i) {
      batches.push_back(FixtureBatch(kPairs, {Cells(rows_per_batch, Cell(static_cast<int64_t>(i + 1))),
                                              Cells(rows_per_batch, Cell(val))}));
    }
    return batches;
  };
  const auto sum_plan = BindGroupBy(BindInput(kPairs), {}, {Col("b").Sum(), Col("a").Count()});

  // 1. Empty scan, fewer batches than contexts, and many batches, collect + streaming, 1 and 3 threads.
  for (const auto& [num_batches, rows_per_batch] : std::vector<std::pair<size_t, size_t>>{{0, 0}, {1, 5}, {2, 4}, {12, 3}}) {
    const int64_t total_rows = static_cast<int64_t>(num_batches * rows_per_batch);
    const Cell want_sum = total_rows ? Cell(total_rows * 3) : Cell{};
    for (const bool collect : {true, false}) {
      for (const size_t threads : {size_t{1}, size_t{3}}) {
        for (uint64_t seed = 0; seed < 3; ++seed) {
          Fixture f(kContexts, {}, kLimit);
          f.order->Seed(seed);
          const auto scan = std::make_shared<MockScan>(kPairs, make_batches(num_batches, rows_per_batch, 3));
          const auto plan = std::make_shared<BoundPlan>(sum_plan);
          const auto output = std::make_shared<OutputState>();
          if (!collect) {
            output->internal_sink = true;
            output->max_buffered = 4;
          }
          auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, collect, kContexts, kLimit).invoke;
          std::optional<Batch> streamed;
          const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
            if (collect) {
              if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
              const auto result = invoke(state, index);
              if (output->complete.load(std::memory_order_acquire)) {
                state.Wake();
                return InvokeResult::Finished;
              }
              return result;
            }
            {
              std::lock_guard lock(output->mutex);
              while (output->batch) {
                bool wake = false;
                streamed = output->TakeBatch(&wake);
                if (wake) state.Wake();
              }
              if (output->finished) return InvokeResult::Finished;
            }
            return invoke(state, index);
          }, {}, [output] { output->Fail(); }, kContexts);
          f.order->RunToEnd(*query, threads);
          if (collect) {
            CHECK(output->table && Values(*output->table, 0) == Cells{want_sum} &&
                  Values(*output->table, 1) == Cells{total_rows});
          } else {
            {
              std::lock_guard lock(output->mutex);
              while (output->batch) {
                bool wake = false;
                streamed = output->TakeBatch(&wake);
              }
            }
            CHECK(streamed);
            const auto out_table = Table::FromBatches(streamed->schema(), {*streamed});
            CHECK(Values(out_table, 0) == Cells{want_sum} && Values(out_table, 1) == Cells{total_rows});
          }
        }
      }
    }
  }

  // 2. Skipped summaries + Yield mixed with Ready slices (same shape as ClickBench Q00/Q06).
  {
    const auto minmax_plan = BindGroupBy(BindInput(kPairs), {}, {Col("b").Min(), Col("b").Max(), CountRows()});
    std::vector<Batch> batches;
    for (int64_t i = 0; i < 10; ++i) {
      batches.push_back(FixtureBatch(kPairs, {Cells(4, Cell(i)), Cells(4, Cell(100 + i * 10))}));
    }
    for (uint64_t seed = 0; seed < 4; ++seed) {
      Fixture f(kContexts, {}, kLimit);
      f.order->Seed(seed);
      const auto scan = std::make_shared<MockScan>(kPairs, batches, /*yield_every=*/3, /*skip_summary_every=*/2);
      const auto plan = std::make_shared<BoundPlan>(minmax_plan);
      const auto output = std::make_shared<OutputState>();
      auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, kContexts, kLimit).invoke;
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
      CHECK(output->table && Values(*output->table, 0) == Cells{int64_t{100}} &&
            Values(*output->table, 1) == Cells{int64_t{190}} &&
            Values(*output->table, 2) == Cells{int64_t{40}});
    }
  }

  // 3. OutputBlocked at EOF when downstream channel is full, then drained cleanly via scan_eof_ fallback.
  for (uint64_t seed = 0; seed < 4; ++seed) {
    Fixture f(kContexts, {}, kLimit);
    f.order->Seed(seed);
    const auto scan = std::make_shared<MockScan>(kPairs, make_batches(8, 3, 5));
    const auto plan = std::make_shared<BoundPlan>(sum_plan);
    const auto output = std::make_shared<OutputState>();
    output->internal_sink = true;
    output->max_buffered = 1;
    // Pre-fill channel with a sentinel batch so EnterScanEof's Finish(query) hits OutputBlocked.
    output->PushBatch(FixtureBatch(plan->schema, {{int64_t{-1}}, {int64_t{-1}}}), 0);
    auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, false, kContexts, kLimit).invoke;
    std::atomic<bool> saw_blocked{false};
    std::vector<Batch> drained;
    const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
      if (saw_blocked.load(std::memory_order_acquire)) {
        std::lock_guard lock(output->mutex);
        while (output->batch) {
          bool wake = false;
          if (auto b = output->TakeBatch(&wake)) drained.push_back(std::move(*b));
          if (wake) state.Wake();
        }
        if (output->finished) return InvokeResult::Finished;
      }
      const auto result = invoke(state, index);
      if (result == InvokeResult::OutputBlocked) {
        saw_blocked.store(true, std::memory_order_release);
        std::lock_guard lock(output->mutex);
        while (output->batch) {
          bool wake = false;
          if (auto b = output->TakeBatch(&wake)) drained.push_back(std::move(*b));
          if (wake) state.Wake();
        }
        state.Wake();
      }
      return result;
    }, {}, [output] { output->Fail(); }, kContexts);
    f.order->RunToEnd(*query, 3);
    {
      std::lock_guard lock(output->mutex);
      while (output->batch) {
        bool wake = false;
        if (auto b = output->TakeBatch(&wake)) drained.push_back(std::move(*b));
      }
    }
    CHECK(saw_blocked.load() && drained.size() == 2);
    const auto out_table = Table::FromBatches(drained[1].schema(), {drained[1]});
    CHECK(Values(out_table, 0) == Cells{int64_t{120}} && Values(out_table, 1) == Cells{int64_t{24}});
  }

  // 4. Filtered scan with late-column Hydrate (`WHERE a > 3`, `sum(b), count(a)`).
  {
    const auto filt_plan = BindGroupBy(BindFilter(BindInput(kPairs), Col("a").Greater(Lit(int64_t{3}))), {},
                                       {Col("b").Sum(), Col("a").Count()});
    for (uint64_t seed = 0; seed < 3; ++seed) {
      Fixture f(kContexts, {}, kLimit);
      f.order->Seed(seed);
      const auto scan = std::make_shared<MockScan>(kPairs, make_batches(8, 3, 4));
      const auto plan = std::make_shared<BoundPlan>(filt_plan);
      const auto output = std::make_shared<OutputState>();
      auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, kContexts, kLimit).invoke;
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
      // Batches 4..8 (i=3..7, a=4..8) pass -> 5 * 3 = 15 rows, sum(b) = 60.
      CHECK(output->table && Values(*output->table, 0) == Cells{int64_t{60}} &&
            Values(*output->table, 1) == Cells{int64_t{15}});
    }
  }

  // 5. Mid-scan IO error and mid-accumulate overflow both propagate cleanly without emitting partial results.
  for (const bool scan_io_error : {true, false}) {
    std::vector<Batch> batches = make_batches(10, 2, 10);
    if (!scan_io_error) {
      batches[3] = FixtureBatch(kPairs, {{int64_t{1}, int64_t{2}}, {INT64_MAX, int64_t{1}}});
    }
    for (const size_t threads : {size_t{1}, size_t{3}}) {
      for (uint64_t seed = 0; seed < 4; ++seed) {
        Fixture f(kContexts, {}, kLimit);
        f.order->Seed(seed);
        const auto scan = std::make_shared<MockScan>(kPairs, batches, 0, 0, scan_io_error ? size_t{3} : SIZE_MAX);
        const auto plan = std::make_shared<BoundPlan>(sum_plan);
        const auto output = std::make_shared<OutputState>();
        auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, kContexts, kLimit).invoke;
        const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
          if (output->complete.load(std::memory_order_acquire)) return InvokeResult::Finished;
          const auto result = invoke(state, index);
          if (output->complete.load(std::memory_order_acquire)) {
            state.Wake();
            return InvokeResult::Finished;
          }
          return result;
        }, {}, [output] { output->Fail(); }, kContexts);
        bool got_expected = false;
        try {
          f.order->RunToEnd(*query, threads);
        } catch (const EngineError& error) {
          got_expected = error.code() == (scan_io_error ? ErrorCode::IO : ErrorCode::Invalid);
        }
        CHECK(got_expected && !output->table);
      }
    }
  }

  // 6. Cancellation mid-scan ends cleanly across all contexts before completion.
  for (const size_t threads : {size_t{1}, size_t{3}}) {
    for (uint64_t seed = 0; seed < 4; ++seed) {
      Fixture f(kContexts, {}, kLimit);
      f.order->Seed(seed);
      const auto scan = std::make_shared<MockScan>(kPairs, make_batches(20, 4, 2));
      const auto plan = std::make_shared<BoundPlan>(sum_plan);
      const auto output = std::make_shared<OutputState>();
      auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, kContexts, kLimit).invoke;
      std::atomic<int> steps{0};
      std::atomic<bool> checked_incomplete{false};
      const auto query = RuntimeAccess::Start(f.session, [&, invoke](QueryState& state, size_t index) mutable {
        const auto result = invoke(state, index);
        if (steps.fetch_add(1, std::memory_order_relaxed) == 2) {
          CHECK(!output->complete.load(std::memory_order_acquire));
          checked_incomplete.store(true, std::memory_order_relaxed);
          state.Cancel();
        }
        return result;
      }, {}, [output] { output->Fail(); }, kContexts);
      bool cancelled = false;
      try {
        f.order->RunToEnd(*query, threads);
      } catch (const EngineError& error) {
        cancelled = error.code() == ErrorCode::Cancelled;
      }
      CHECK(cancelled && checked_incomplete.load(std::memory_order_relaxed));
    }
  }

  // 7. Re-invoking finished contexts concurrently with the final context calling Finish() (`locals_.clear()`).
  // A finished context that passed `scan_eof_ == false` just before the final context cleared `locals_`
  // must not touch `locals_` or read `locals_.size()` after `finished_inputs_.fetch_add(1)`.
  for (int round = 0; round < 64; ++round) {
    constexpr size_t kWorkers = 4;
    const auto runtime = MakeTestRuntime({kWorkers, 1, 128 << 20});
    Session session(runtime, kLimit);
    const auto scan = std::make_shared<MockScan>(kPairs, make_batches(1, 4, 3));
    const auto plan = std::make_shared<BoundPlan>(sum_plan);
    const auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, kWorkers, kLimit).invoke;
    std::barrier ready(kWorkers);
    std::atomic<bool> stop{false};
    std::atomic<size_t> finished_early{0};
    auto query = RuntimeAccess::Start(session, [&, invoke](QueryState& state, size_t i) mutable {
      ready.arrive_and_wait();
      if (i + 1 < kWorkers) {
        while (!stop.load(std::memory_order_acquire)) {
          const auto r = invoke(state, i);
          if (r == InvokeResult::Waiting) {
            finished_early.fetch_add(1, std::memory_order_acq_rel);
            break;
          }
          if (r == InvokeResult::Finished) return InvokeResult::Finished;
        }
        while (!stop.load(std::memory_order_acquire)) {
          const auto r = invoke(state, i);
          if (r == InvokeResult::Finished) return InvokeResult::Finished;
        }
        return InvokeResult::Finished;
      }
      while (finished_early.load(std::memory_order_acquire) < kWorkers - 1) std::this_thread::yield();
      while (!output->complete.load(std::memory_order_acquire)) {
        const auto r = invoke(state, i);
        if (r == InvokeResult::Finished) break;
      }
      stop.store(true, std::memory_order_release);
      state.Wake();
      return InvokeResult::Finished;
    }, {}, [output] { output->Fail(); }, kWorkers);
    query->Wait();
    CHECK(output->table && Values(*output->table, 0) == Cells{int64_t{12}} &&
          Values(*output->table, 1) == Cells{int64_t{4}});
  }

  // 8. Deterministic interleaving: context 0 finishes its scan, is re-invoked and pauses inside
  // InvokeDirectScanAgg (after observing !scan_eof_), context 1 completes Finish() (`locals_.clear()`),
  // and context 0 resumes. Must never touch `locals_` after `locals_.clear()`.
  {
    struct HookState {
      std::atomic<bool> armed{false};
      std::atomic<bool> paused{false};
      std::atomic<bool> release{false};
    };
    static HookState* active_hook = nullptr;
    HookState hs;
    active_hook = &hs;
    struct ResetHook {
      ~ResetHook() {
        ReadAheadSettings().on_direct_scan_agg_enter.store(nullptr, std::memory_order_release);
        active_hook = nullptr;
      }
    } reset;
    ReadAheadSettings().on_direct_scan_agg_enter.store(
        +[](size_t idx) {
          if (idx == 0 && active_hook && active_hook->armed.exchange(false, std::memory_order_acq_rel)) {
            active_hook->paused.store(true, std::memory_order_release);
            while (!active_hook->release.load(std::memory_order_acquire)) std::this_thread::yield();
          }
        },
        std::memory_order_release);
    constexpr size_t kWorkers = 2;
    const auto runtime = MakeTestRuntime({kWorkers, 1, 128 << 20});
    Session session(runtime, kLimit);
    const auto scan = std::make_shared<MockScan>(kPairs, make_batches(1, 4, 3));
    const auto plan = std::make_shared<BoundPlan>(sum_plan);
    const auto output = std::make_shared<OutputState>();
    auto invoke = MakePipeline(std::make_shared<Input>(scan), plan, output, true, kWorkers, kLimit).invoke;
    std::barrier ready(kWorkers);
    auto query = RuntimeAccess::Start(session, [&, invoke](QueryState& state, size_t i) mutable {
      ready.arrive_and_wait();
      if (i == 0) {
        // Consume scan until context 0 hits Finished (returns Waiting).
        while (invoke(state, 0) != InvokeResult::Waiting) {}
        // Arm the pause hook and re-invoke context 0 while scan_eof_ is still false.
        hs.armed.store(true, std::memory_order_release);
        (void)invoke(state, 0);
        return InvokeResult::Finished;
      }
      // Wait until context 0 is paused inside InvokeDirectScanAgg (past !scan_eof_).
      while (!hs.paused.load(std::memory_order_acquire)) std::this_thread::yield();
      // Finish context 1 -> EnterScanEof -> Finish() -> locals_.clear().
      while (!output->complete.load(std::memory_order_acquire)) {
        if (invoke(state, 1) == InvokeResult::Finished) break;
      }
      // Now release context 0 to resume inside InvokeDirectScanAgg after locals_.clear().
      hs.release.store(true, std::memory_order_release);
      state.Wake();
      return InvokeResult::Finished;
    }, {}, [output] { output->Fail(); }, kWorkers);
    query->Wait();
    CHECK(output->table && Values(*output->table, 0) == Cells{int64_t{12}} &&
          Values(*output->table, 1) == Cells{int64_t{4}});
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
    auto invoke = MakePipeline(data.input, data.Plan(), output, true, 2, kLimit, {}, {.spill = true}).invoke;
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
  quixote::detail::PrepareMergeHooks().all_begin = true;  // These tests say which context gets which rows, or count on tables in all of them.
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
      {"LockFreeTableAggregateEndsCleanly", LockFreeTableAggregateEndsCleanly},
      {"LockFreeScanAggregateEndsCleanly", LockFreeScanAggregateEndsCleanly},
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
