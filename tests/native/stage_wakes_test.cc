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
#include "pipeline.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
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

// Each query has a step for which a sleeping thread is needed: only the first context merges small groups, and it can
// sleep while the others take the last input or end the stage before.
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
      for (uint64_t seed = 0; seed < 25; ++seed) {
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

// A thread can take a batch that nobody else has heard of, since it has made it itself. If the batch is too large for one
// step, the others get a part. With little memory and a place to spill, a step takes less than 100 rows.
void OthersTakeTheRestOfABatch() {
  constexpr uint64_t kLimit = 1 << 20;
  constexpr int64_t kRows = 600;
  const struct Directory {
    ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-stage-wakes");
  } directory;
  Fixture f(kContexts, directory.path, kLimit);
  const auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(kPairs), {Col("a")}, {Col("b").Sum()}));
  const auto output = std::make_shared<OutputState>();
  auto invoke = MakePipeline(std::make_shared<Input>(kPairs, channel), plan, output, true, kContexts, kLimit, {}, true).invoke;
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
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{{"NothingStandsStill", [] {
        for (const auto contexts : {size_t{1}, size_t{2}, size_t{5}, size_t{32}}) NothingStandsStill(contexts);
      }},
      {"TheOthersDoNotWaitForTheFirst", TheOthersDoNotWaitForTheFirst}, {"OthersTakeTheRestOfABatch", OthersTakeTheRestOfABatch}};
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
