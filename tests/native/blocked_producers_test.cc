// SPDX-License-Identifier: MIT
// A context that has a batch for the next stage and finds its channel full goes to sleep with the batch. Whoever makes room has
// to wake it. Others sleep until there are rows, or until the rows before theirs are done. In a query somebody else often wakes
// them a little later, for another reason, so a missing wake stays unseen until it is the only one. Here the test is the stage
// before, or chooses the moment, so that nobody but the stage under test can wake them.
#include <atomic>
#include <filesystem>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "give_way.h"
#include "iterate.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/aggregate_function.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "scan.h"
#include "shared_subplan.h"
#include "sort.h"
#include "test_platform.h"
#include "timeseries/asof_join.h"
#include "timeseries/series_probe.h"
#include "window.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kLimit = 16 << 20;
constexpr uint64_t kSeeds = 5;
// For a wake that is the only one in some orders of the steps: in a third to a sixth of them.
constexpr uint64_t kManySeeds = 30;
const Schema kRows{{{"k", Type::Int64, false, {}}}, {}};

std::shared_ptr<OutputState> Channel() {
  auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  return channel;
}

// Gives `batches` to `channel`, one at a time. This context sleeps while there is no room.
struct Producer {
  std::shared_ptr<OutputState> channel;
  std::vector<Batch> batches;
  std::function<void(QueryState&)> half_time{};  // Called when half of them are given.
  bool ends = true;  // Otherwise the input stays open after the last batch.
  size_t next = 0;

  InvokeResult Step(QueryState& query) {
    if (half_time && 2 * next >= batches.size()) std::exchange(half_time, {})(query);
    {
      std::lock_guard lock(channel->mutex);
      if (channel->finished || channel->stopped) return InvokeResult::Finished;
      if (next == batches.size() && !ends) return InvokeResult::Waiting;
      if (next == batches.size()) channel->finished = true;
      else if (channel->Full()) return channel->BlockProducer();
      else channel->PushBatch(batches[next++]);
      channel->Notify();
    }
    query.Wake();  // For the stage under test. This context comes back by itself.
    return InvokeResult::Ready;
  }
};

uint64_t CountRows(const std::vector<Batch>& batches) {
  uint64_t rows = 0;
  for (const auto& batch : batches) rows += batch.num_rows();
  return rows;
}

std::vector<Batch> Batches(int64_t count, int64_t rows) {
  std::vector<Batch> batches;
  for (int64_t batch = 0; batch < count; ++batch) {
    std::vector<Cell> keys;
    for (int64_t row = 0; row < rows; ++row) keys.push_back(batch * rows + row);
    batches.push_back(FixtureBatch(kRows, {std::move(keys)}));
  }
  return batches;
}

// A runtime with one context more than the stage under test has, for the producer. The seed chooses the order of the steps.
struct Fixture {
  Fixture(uint64_t seed, size_t contexts, uint64_t limit = kLimit, std::filesystem::path spill = {})
      : contexts(contexts), limit(limit),
        made(ChosenOrder::Make({contexts + 1, 1, 4 * limit, std::move(spill)}, ChosenOrder::Calls::AreSteps)), session(made.first, limit) {
    made.second->Seed(seed);
    session.RegisterTable("t", Table::FromBatches(kRows, Batches(20, 10)));
  }

  // Runs the stage and the producer, and returns what comes out. Throws if all contexts sleep.
  std::vector<Batch> Run(Invocation stage, const std::shared_ptr<OutputState>& output, Producer producer, size_t threads = 1) {
    const GiveWayAtOnce others;  // Otherwise a context does all it can before another one comes.
    std::vector<Batch> rows;
    std::vector<Invocation> invocations(contexts, std::move(stage));
    const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      if (index == contexts) return producer.Step(state);
      // As in the loop of the stages, the end of a step is news for all, and it stops the steps before.
      if (output->finished) return InvokeResult::Finished;
      const auto result = invocations[index](state, index);
      if (output->finished && !producer.channel->stopped.exchange(true)) state.Wake();
      // What the stage has made is taken at once, and whoever waits for that hears of it.
      bool room = false;
      {
        std::lock_guard lock(output->mutex);
        while (auto batch = output->TakeBatch(&room)) rows.push_back(std::move(*batch));
      }
      if (room) state.Wake();
      return result;
    }, limit, [output] { output->Fail(); }, contexts + 1);
    made.second->RunToEnd(*query, threads);
    return rows;
  }

  std::vector<Batch> RunSteps(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan, Producer producer, size_t threads = 1) {
    const auto output = Channel();
    return Run(MakePipeline(std::move(input), std::move(plan), output, false, contexts, limit).invoke, output, std::move(producer), threads);
  }

  const size_t contexts;
  const uint64_t limit;
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  Session session;
};

// Calls `test` with the numbers of contexts and seeds, and says with which one it failed.
void ForEachOrder(const std::string& what, const std::function<void(size_t contexts, uint64_t seed)>& test, std::initializer_list<size_t> contexts = {1, 3},
                  uint64_t seeds = kSeeds) {
  for (const auto count : contexts)
    for (uint64_t seed = 0; seed < seeds; ++seed) {
      try {
        test(count, seed);
      } catch (const std::exception& error) {
        throw std::runtime_error(what + ", " + std::to_string(count) + " contexts, seed " + std::to_string(seed) + ": " + error.what());
      }
    }
}

// A side of a join that is there from the start.
std::shared_ptr<OutputState> Complete(Batch batch) {
  auto channel = Channel();
  channel->PushBatch(std::move(batch));
  channel->finished = true;
  return channel;
}

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-blocked-producers");
};

// Each side of a join comes in small batches, without a spill directory, with one, and on disk. All of them together are too few for
// a write before the end, which would wake the producer too.
void Joins() {
  const Directory directory;
  enum class Mode { Memory, Directory, Disk };
  for (const auto& [name, mode] : {std::pair{"in memory", Mode::Memory}, {"with a directory", Mode::Directory}, {"on disk", Mode::Disk}})
    for (const bool left : {false, true})
      ForEachOrder(std::string("the ") + (left ? "left" : "right") + " side of a join " + name, [&](size_t contexts, uint64_t seed) {
        Fixture f(seed, contexts, kLimit, mode == Mode::Memory ? std::filesystem::path() : directory.path);
        const auto table = f.session.Sql("SELECT k FROM t");
        const auto plan = QueryAccess::Data(table.Join(table, {"k"}, {"k"})).input->join;
        const auto one = Complete(Batches(1, 50).front()), many = Channel(), output = Channel();
        const JoinsGoToDisk disk(mode == Mode::Disk);
        auto join = MakeJoinPipeline(plan, left ? many : one, left ? one : many, output, std::make_shared<std::atomic<bool>>(false), contexts, nullptr);
        CHECK(CountRows(f.Run(std::move(join), output, {many, Batches(20, 10)})) == 50);
        CHECK((f.made.first->stats().total_spilled_bytes > 0) == (mode == Mode::Disk));
      });
}

// A scan that calls `asked` when a join asks it, for the first time, whether a filter would be of use.
struct AskedScan final : ScanPlan {
  AskedScan(std::shared_ptr<ScanPlan> scan, std::function<void()> asked) : scan(std::move(scan)), asked(std::move(asked)) {}
  const Schema& schema() const override { return scan->schema(); }
  bool NeedsRuntimeFilter(size_t, const RuntimeFilter&) const override {
    if (asked) std::exchange(asked, {})();
    return true;
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter> keys) const override {
    return scan->Open(std::move(budget), projection, contexts, keys);
  }
  const std::shared_ptr<ScanPlan> scan;
  mutable std::function<void()> asked;
};

// The scan of the left side begins when one context has ended the right side, and ends only when all contexts have seen that. So
// those that have looked too early have to hear of it. Here they all look during the last step for the right side. It asks the scan
// if there is too little memory for an index, but enough for a bitmap.
void LeftSideAfterTheRightOne() {
  const Directory directory;
  ForEachOrder("a join whose filter is enough", [&](size_t contexts, uint64_t seed) {
    constexpr uint64_t kMemory = 12 << 20;
    // Without a directory, the join would not think of its memory.
    Fixture f(seed, contexts, kMemory, directory.path);
    // All have a partner, and they fill one whole step of the scan. If its last step were not full, that would wake all.
    const auto left = f.session.Sql("SELECT k FROM generate_series(0, 32767 * 15, 15) AS t(k)");
    const auto right = f.session.Sql("SELECT i * 7919 % 120000 * 15 AS k FROM generate_series(0, 119999) AS t(i)");
    auto data = QueryAccess::Data(left.Join(right, {"k"}, {"k"}, JoinType::LeftSemi).GroupBy({}, std::vector<Expr>{quixote::CountRows().Alias("n")}));
    const auto input = std::make_shared<Input>(*data.input), scanned = std::make_shared<Input>(*input->join->left.input);
    const auto join = std::make_shared<JoinPlan>(*input->join);
    size_t looks = 0;
    scanned->scan = std::make_shared<AskedScan>(scanned->scan, [&] { looks = f.made.second->RunOthers(); });
    join->left.input = scanned;
    input->join = join;
    data.input = input;
    auto stream = QueryAccess::Of(std::make_shared<QueryData>(std::move(data))).Stream();
    CHECK(f.made.second->TakeAll(stream) == 1);
    CHECK(looks >= contexts && !f.made.first->stats().total_spilled_bytes);
  }, {2});
}

// The same for as-of joins, with an index and as if there were no memory for one. Without an index, two wakes stand in for each other:
// one for whoever waits for room, and one after each step. If both are gone, the query stands still.
void AsofJoins() {
  struct WithoutIndex {
    explicit WithoutIndex(bool always) { series_step_rows.spill = always; }
    ~WithoutIndex() { series_step_rows.spill = false; }
  };
  const Directory directory;
  for (const bool index : {true, false})
    for (const bool left : {false, true})
      ForEachOrder(std::string("the ") + (left ? "left" : "right") + " side of an as-of join" + (index ? "" : " without an index"), [&](size_t contexts, uint64_t seed) {
        Fixture f(seed, contexts, kLimit, index ? std::filesystem::path() : directory.path);
        const auto plan = QueryAccess::Data(f.session.Sql("SELECT k FROM t").AsofJoin(f.session.Sql("SELECT k AS m FROM t"), {}, {}, "k", "m")).input->join;
        const auto one = Complete(Batches(1, 50).front()), many = Channel(), output = Channel();
        const WithoutIndex without(!index);
        auto join = MakeAsofPipeline(plan, left ? many : one, left ? one : many, output, std::make_shared<std::atomic<bool>>(false), contexts);
        CHECK(CountRows(f.Run(std::move(join), output, {many, Batches(20, 10)})) == (left ? 200 : 50));
      });
}

// Without the wake, a subquery with two rows would stand still and not give its error.
void OneRow() {
  ForEachOrder("a subquery with two rows", [](size_t contexts, uint64_t seed) {
    Fixture f(seed, contexts);
    const auto channel = Channel();
    const auto query = QueryAccess::SingleRow(f.session.Sql("SELECT k FROM t"));
    auto step = std::make_shared<BoundPlan>(*QueryAccess::Data(query).plan);
    step->upstream = {};
    std::string message;
    try { f.RunSteps(std::make_shared<Input>(kRows, channel), step, {channel, Batches(2, 1)}); }
    catch (const EngineError& error) { message = error.what(); }
    CHECK(message.find("more than one row") != std::string::npos);
  });
}

// The query needs no more rows than the first part of the recursion gives, so no round begins.
void Recursions() {
  ForEachOrder("the first part of a recursion", [](size_t contexts, uint64_t seed) {
    Fixture f(seed, contexts);
    const auto query = f.session.Sql("WITH RECURSIVE s(k) AS (SELECT k FROM t UNION ALL SELECT k + 1 FROM s) SELECT k FROM s");
    auto plan = std::make_shared<IteratePlan>(*QueryAccess::Data(query).input->iterate);
    plan->round.root = {std::make_shared<Input>(kRows), std::make_shared<BoundPlan>(BindInput(kRows))};
    const auto channel = Channel(), output = Channel();
    const auto recursion = std::make_shared<Iteration>(plan, channel, std::vector<SharedReader>{}, output, kRows, contexts, kLimit, 200, false);
    const auto rows = f.Run([recursion](QueryState& state, size_t index) { return recursion->Invoke(state, index); }, output, {channel, Batches(20, 10)});
    CHECK(CountRows(rows) == 200);
  });
}

// Contexts work on ranges of rows side by side, and hand them on in turn or as they are ready. In the middle the memory gets short.
// Then one context takes all rows that are left, and has to wait for the ranges before. Nobody waits for room in the output.
void RangesOfWindows() {
  struct SmallRanges {
    ~SmallRanges() { sort_step_rows = before; }
    const SortStepRows before = sort_step_rows;
  } const restore;
  sort_step_rows.output = 16;
  constexpr uint64_t kLarge = 256 << 20, kUsed = 200 << 20;
  for (const bool ordered : {false, true})
    for (const std::string sql : {"SELECT row_number() OVER (ORDER BY k) AS n FROM t", "SELECT sum(k) OVER (PARTITION BY k) AS n FROM t"})
      ForEachOrder(sql + (ordered ? ", in order" : ""), [&](size_t contexts, uint64_t seed) {
        Fixture f(seed, contexts, kLarge);
        const auto query = f.session.Sql(sql);
        const auto* window = QueryAccess::Data(query).plan.get();
        while (!window->window) window = window->upstream.get();
        auto step = std::make_shared<BoundPlan>(*window);
        step->upstream = {};
        const auto channel = Channel(), output = Channel();
        output->ordered_output = ordered;
        output->max_buffered = 1000;
        std::shared_ptr<BudgetState> budget;
        const auto use = [&](QueryState& state) { (budget = state.budget()->state())->Reserve(kUsed); };
        const auto rows = f.Run(MakeWindowPipeline(std::make_shared<Input>(window->upstream->schema, channel), step, output, contexts), output, {channel, Batches(40, 10), use});
        budget->ReleaseWorking(kUsed);
        CHECK(CountRows(rows) == 400);
      }, {3}, kManySeeds);
}

// The stages that read a channel, for the two tests below: a grouping, which keeps what it reads, and a step that hands it on, in any
// order and in the order of the rows.
struct Reader { const char* sql; bool ordered; };
constexpr Reader kReaders[] = {{"SELECT count(k) AS n FROM t", false}, {"SELECT k + 1 AS n FROM t", false}, {"SELECT k + 1 AS n FROM t", true}, {"SELECT k, count(*) AS n FROM t GROUP BY k", false}};

// Takes what a stage has made, as the next one would, and tells those who wait for room or for the end. Returns how many rows that were.
uint64_t TakeAll(OutputState& output, QueryState& query) {
  uint64_t rows = 0;
  bool news = false;
  {
    std::lock_guard lock(output.mutex);
    while (const auto batch = output.TakeBatch(&news)) rows += batch->num_rows();
    news |= output.finished;
  }
  if (news) query.Wake();
  return rows;
}

std::shared_ptr<const BoundPlan> OnlyStep(const Query& query) {
  auto step = std::make_shared<BoundPlan>(*QueryAccess::Data(query).plan);
  while (step->upstream && !step->aggregate) step = std::make_shared<BoundPlan>(*step->upstream);
  step->upstream = {};
  return step;
}

// A context looks at its channel, finds nothing, and sleeps. Each batch and the end of the input come right after such a look, when
// the stage has returned and the runtime does not know yet that this context has nothing to do. Nobody tells it later.
void NewsRightAfterALook() {
  for (const auto& [sql, ordered] : kReaders)
    ForEachOrder(std::string(sql) + (ordered ? ", in order" : "") + ", news right after a look", [&, sql = sql, ordered = ordered](size_t contexts, uint64_t seed) {
      Fixture f(seed, contexts);
      const auto plan = OnlyStep(f.session.Sql(sql));
      const auto channel = Channel(), output = Channel();
      output->ordered_output = ordered;
      const auto stage = MakePipeline(std::make_shared<Input>(kRows, channel), plan, output, false, contexts, kLimit).invoke;
      const auto batches = Batches(7, 3);
      size_t given = 0, fruitless = 0;
      uint64_t rows = 0;
      std::vector<Invocation> invocations(contexts, stage);
      const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
        if (output->finished) return InvokeResult::Finished;
        const auto result = invocations[index](state, index);
        rows += TakeAll(*output, state);
        if (result != InvokeResult::Waiting || output->finished || channel->finished) return result;
        ++fruitless;
        {
          std::lock_guard lock(channel->mutex);
          if (channel->batch) return result;
          if (given == batches.size()) channel->finished = true;
          else channel->PushBatch(batches[given++]);
          channel->Notify();
        }
        state.Wake();
        return result;
      }, kLimit, [output] { output->Fail(); }, contexts);
      f.made.second->RunToEnd(*query);
      CHECK(given == batches.size() && fruitless > given && rows == (sql == kReaders[0].sql ? 1 : 21));
    });
}

// The same with two threads, and the news at any moment: one context gives a batch whenever the channel is empty, a little later each
// time, and sleeps until somebody has taken it. So each of them sleeps again and again, and a lost wake leaves both asleep.
void NewsAtAnyMoment() {
  constexpr int64_t kBatches = 1000;
  for (const auto& [sql, ordered] : kReaders)
    ForEachOrder(std::string(sql) + (ordered ? ", in order" : "") + ", news at any moment", [&, sql = sql, ordered = ordered](size_t contexts, uint64_t seed) {
      if (seed > 1) return;
      Fixture f(seed, contexts);
      const auto plan = OnlyStep(f.session.Sql(sql));
      const auto channel = Channel(), output = Channel();
      output->ordered_output = ordered;
      const auto stage = MakePipeline(std::make_shared<Input>(kRows, channel), plan, output, false, contexts, kLimit).invoke;
      const auto batches = Batches(1, 1);
      std::atomic<int64_t> rows = 0;
      int64_t given = 0;
      std::vector<Invocation> invocations(contexts, stage);
      const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
        if (output->finished) return InvokeResult::Finished;
        if (index == contexts) {
          for (volatile int64_t wait = given * 7 % 400; wait > 0; wait = wait - 1) {}
          {
            std::lock_guard lock(channel->mutex);
            if (channel->finished) return InvokeResult::Waiting;
            if (channel->Full()) return channel->BlockProducer();
            if (given == kBatches) channel->finished = true;
            else channel->PushBatch(batches.front()), ++given;
            channel->Notify();
          }
          state.Wake();
          return InvokeResult::Ready;
        }
        const auto result = invocations[index](state, index);
        rows += TakeAll(*output, state);
        return result;
      }, kLimit, [output] { output->Fail(); }, contexts + 1);
      f.made.second->RunToEnd(*query, 2);
      CHECK(given == kBatches && rows == (plan->aggregate ? 1 : kBatches));
    });
}

// A step takes two rows of a batch, which belongs to the application. The next batch comes only when all rows of this one have gone on
// and the application has its memory back. The channel is empty all that time. That the memory is back is news for this producer alone,
// so the release function says so.
void ABatchOfSeveralSteps() {
  struct SmallSteps {
    ~SmallSteps() { ReadAheadSettings().step_rows = before; }
    const uint64_t before = ReadAheadSettings().step_rows.exchange(2);
  } const small;
  constexpr uint64_t kSize = 7, kCount = 5;
  for (const bool ordered : {false, true})
    ForEachOrder(std::string("a batch of several steps") + (ordered ? ", in order" : ""), [&](size_t contexts, uint64_t seed) {
      Fixture f(seed, contexts);
      const auto plan = OnlyStep(f.session.Sql("SELECT k + 1 AS n FROM t"));
      const auto channel = Channel(), output = Channel();
      output->ordered_output = ordered;
      const auto ledger = std::make_shared<MemoryLedger>();
      uint64_t given = 0, told = 0, rows = 0;
      std::atomic<uint64_t> back = 0;
      std::atomic<QueryState*> running = nullptr;
      const auto give = [&] {
        const std::shared_ptr<std::vector<int64_t>> numbers(new std::vector<int64_t>(kSize, int64_t(given)), [&](std::vector<int64_t>* data) {
          delete data;
          ++back;
          running.load()->Wake();
        });
        const Column column(Buffer::Import(ledger, numbers, std::as_bytes(std::span(*numbers))));
        return MakeBatch(std::make_shared<QueryBudget>(ledger, kLimit), kRows, kSize, {&column, 1});
      };
      std::vector<Invocation> invocations(contexts, MakePipeline(std::make_shared<Input>(kRows, channel), plan, output, false, contexts, kLimit).invoke);
      const GiveWayAtOnce others;
      const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
        running = &state;
        if (output->finished) return InvokeResult::Finished;
        if (index < contexts) {
          const auto result = invocations[index](state, index);
          rows += TakeAll(*output, state);
          // The producer waits for both.
          if (rows == given * kSize && back == given && std::exchange(told, given) != given) state.Wake();
          return result;
        }
        if (channel->finished || rows < given * kSize || back < given) return InvokeResult::Waiting;
        {
          std::lock_guard lock(channel->mutex);
          if (given == kCount) channel->finished = true;
          else channel->PushBatch(give()), ++given;
          channel->Notify();
        }
        state.Wake();
        return InvokeResult::Ready;
      }, kLimit, [output] { output->Fail(); }, contexts + 1);
      f.made.second->RunToEnd(*query);
      CHECK(rows == kSize * kCount);
    });
}

// A LIMIT has all rows that it needs after the first batch. Nobody gives more and nobody ends the input, and still the query has to end.
// The batch is large and wakes all contexts, so the others look at the empty channel while one of them still works on it.
void EnoughIsTheEnd() {
  for (const std::string sql : {"SELECT DISTINCT k FROM t LIMIT 7", "SELECT k FROM t WHERE k > 0 LIMIT 7"})
    ForEachOrder(sql + " without an end of the input", [&](size_t contexts, uint64_t seed) {
      Fixture f(seed, contexts);
      const auto query = f.session.Sql(sql);
      const auto channel = Channel();
      const auto rows = f.RunSteps(std::make_shared<Input>(kRows, channel), QueryAccess::Data(query).plan, {.channel = channel, .batches = Batches(1, 30000), .ends = false}, contexts + 1);
      CHECK(CountRows(rows) == 7);
    });
}

// Counts its rows.
AggregateFunction Counting() {
  using Counts = AggregateStates<int64_t>;
  return Aggregate<int64_t>{
      .arguments = {Type::Int64}, .result = Type::Int64, .create = [](const AggregateRequest&) { return int64_t{0}; },
      .update = [](const Batch&, Counts states) { for (size_t i = 0; i < states.size(); ++i) ++states[i]; },
      .merge = [](Counts from, Counts into) { for (size_t i = 0; i < from.size(); ++i) into[i] += from[i]; },
      .finish = [](AggregateStates<const int64_t> states) {
        std::vector<Cell> counts;
        for (size_t i = 0; i < states.size(); ++i) counts.push_back(states[i]);
        return FixtureBatch(Schema{{{"n", Type::Int64, true, {}}}, {}}, {counts});
      }};
}

struct Same : FunctionEvaluator {
  Batch Evaluate(const Batch& arguments) override { return arguments; }
  void RequestCancel() noexcept override {}
};

// The steps from number `first` on and before number `end`.
std::shared_ptr<const BoundPlan> Steps(const std::vector<const BoundPlan*>& steps, size_t first, size_t end) {
  std::shared_ptr<const BoundPlan> plan;
  for (size_t i = first; i < end; ++i) {
    auto step = std::make_shared<BoundPlan>(*steps[i]);
    step->upstream = plan;
    plan = std::move(step);
  }
  return plan;
}

// Each step of a query gets the rows of the steps before it from the producer, in batches of ten rows.
void EachStepOf(const std::string& sql, uint64_t seeds) {
  Fixture alone(0, 1);
  alone.session.RegisterFunction("acme_same", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Same>(); }});
  alone.session.RegisterAggregate("acme_count", Counting());
  const auto query = alone.session.Sql(sql);
  const auto& data = QueryAccess::Data(query);
  const auto expected = CountRows(alone.RunSteps(data.input, data.plan, {Channel(), {}}));
  std::vector<const BoundPlan*> steps;
  for (auto* step = data.plan.get(); step; step = step->upstream.get()) steps.insert(steps.begin(), step);
  const Session plain(MakeTestRuntime());
  for (size_t at = 0; at < steps.size(); ++at) {
    const auto schema = at ? steps[at - 1]->schema : data.input->schema;
    const auto before = at ? alone.RunSteps(data.input, Steps(steps, 0, at), {Channel(), {}}) : Batches(20, 10);
    const auto table = plain.FromTable(Table::FromBatches(schema, before));
    std::vector<Batch> small;
    for (uint64_t offset = 0; offset < CountRows(before); offset += 10) {
      const auto some = table.Limit(10, offset).Collect();
      small.insert(small.end(), some.batches().begin(), some.batches().end());
    }
    ForEachOrder(sql + ", step " + std::to_string(at), [&](size_t contexts, uint64_t seed) {
      Fixture f(seed, contexts);
      const auto channel = Channel();
      CHECK(CountRows(f.RunSteps(std::make_shared<Input>(schema, channel), Steps(steps, at, steps.size()), {channel, small})) == expected);
    }, {1, 3}, seeds);
  }
}

void EachStep() {
  for (const std::string sql :
       {"SELECT k FROM t ORDER BY k LIMIT 7", "SELECT k, row_number() OVER (ORDER BY k) AS n FROM t",
        "SELECT k, sum(k) OVER (PARTITION BY k % 3 ORDER BY k) AS n FROM t", "SELECT unnest([k, k + 1]) AS n FROM t",
        "SELECT unnest(range(k - k)) AS n FROM t", "SELECT k % 7 AS a, acme_count(k) AS n FROM t GROUP BY a", "SELECT acme_same(k) AS n FROM t",
        "SELECT k, count(*) AS n FROM t GROUP BY k LIMIT 7", "SELECT DISTINCT k FROM t LIMIT 7"}) EachStepOf(sql, kSeeds);
  EachStepOf("SELECT k % 7 AS a, count(DISTINCT k) AS n FROM t GROUP BY a", kManySeeds);
}

// One context fails on a row in a scalar table aggregate. Before the runtime hears of that, all others go on until
// they have nothing to do. None of them may end the aggregate then, because its result would lack the failed rows.
void AnErrorBeforeTheEnd(bool where_last, uint64_t step_rows) {
  const struct ResetStep {
    ~ResetStep() { ReadAheadSettings().step_rows = rows; }
    const uint64_t rows;
  } reset{ReadAheadSettings().step_rows.exchange(step_rows)};
  ForEachOrder("an error in a batch", [&](size_t contexts, uint64_t seed) {
    Fixture f(seed, contexts);
    std::vector<Batch> batches = Batches(6, 4);
    const std::string row = where_last ? "23" : "9";
    const auto table = Table::FromBatches(kRows, batches);
    f.session.RegisterTable("u", table);
    const auto query = f.session.Sql("SELECT sum(CAST(CASE WHEN k = " + row + " THEN 1000 ELSE k END AS TINYINT)) AS s FROM u");
    const auto& data = QueryAccess::Data(query);
    const auto output = Channel();
    std::vector<Invocation> invocations(contexts, MakePipeline(data.input, data.plan, output, false, contexts, kLimit).invoke);
    size_t failed = 0;
    bool ended = false;
    const GiveWayAtOnce others;
    const auto running = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
      try {
        return invocations[index](state, index);
      } catch (const EngineError&) {
        ++failed;
        f.made.second->RunOthers();
        ended = output->finished || output->batch;
        throw;
      }
    }, kLimit, [output] { output->Fail(); }, contexts);
    std::string message;
    try { f.made.second->RunToEnd(*running); } catch (const EngineError& error) { message = error.what(); }
    CHECK(failed == 1 && message.find("overflow") != std::string::npos);
    CHECK(!ended);
  }, {2, 5}, 20);
}

// A batch of numbers that does not belong to the query.
Batch Numbers(int64_t count, const std::function<int64_t(int64_t row)>& number) {
  const auto ledger = std::make_shared<MemoryLedger>();
  const auto numbers = std::make_shared<std::vector<int64_t>>(count);
  for (int64_t row = 0; row < count; ++row) (*numbers)[row] = number(row);
  const Column column(Buffer::Import(ledger, numbers, std::as_bytes(std::span(*numbers))));
  return MakeBatch(std::make_shared<QueryBudget>(ledger, kLimit), kRows, count, {&column, 1});
}

// A sort orders many rows in slices and hands them on in pieces, and all contexts can take part in both. Without a wake the answer
// would be the same, but one context would do all of it while the others sleep. So this counts the steps that one does in a row
// while nobody else is awake. Between the parts that all share there are a few that only one can do.
void AllHelpToSort() {
  struct SmallPieces {
    ~SmallPieces() { sort_step_rows = before; }
    const SortStepRows before = sort_step_rows;
  } const restore;
  sort_step_rows.order = 1024;
  sort_step_rows.output = 256;
  constexpr int64_t kCount = 10000;
  constexpr uint64_t kMemory = 256 << 20;
  const auto batch = Numbers(kCount, [](int64_t row) { return row * 7919 % kCount; });
  ForEachOrder("a sort by all contexts", [&](size_t contexts, uint64_t seed) {
    Fixture f(seed, contexts, kMemory);
    const auto query = f.session.Sql("SELECT k FROM t ORDER BY k");
    const auto sort = std::make_shared<BoundPlan>(*QueryAccess::Data(query).plan);
    sort->upstream = {};
    const auto output = Channel();
    std::vector<Invocation> invocations(contexts, MakePipeline(std::make_shared<Input>(kRows, Complete(batch)), sort, output, false, contexts, kMemory).invoke);
    uint64_t rows = 0;
    size_t alone = 0, most = 0;
    const GiveWayAtOnce others;
    const auto running = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
      if (output->finished) return InvokeResult::Finished;
      const bool nobody = !f.made.second->waiting();
      const auto result = invocations[index](state, index);
      rows += TakeAll(*output, state);
      if (result == InvokeResult::Ready) alone = nobody ? alone + 1 : 0, most = std::max(most, alone);
      return result;
    }, kMemory, [output] { output->Fail(); }, contexts);
    f.made.second->RunToEnd(*running);
    CHECK(rows == kCount);
    if (most > 6) throw std::runtime_error("one context did " + std::to_string(most) + " steps in a row while the others slept");
  }, {4}, 16);
}

// Groups `batches` and gives each one only when all contexts sleep, so there is a pause before it. Calls `pause` then, with the steps
// that each context has done since its input was empty. If that returns false, the batch waits for the next step.
void GroupWithPauses(Fixture& f, const std::vector<Batch>& batches, const std::function<bool(QueryState&, const std::vector<size_t>& steps)>& pause) {
  const auto plan = OnlyStep(f.session.Sql("SELECT k, count(*) AS n FROM t GROUP BY k"));
  const auto channel = Channel(), output = Channel();
  std::vector<Invocation> invocations(f.contexts, MakePipeline(std::make_shared<Input>(kRows, channel), plan, output, false, f.contexts, f.limit).invoke);
  std::vector<size_t> steps(f.contexts);
  size_t given = 0;
  uint64_t groups = 0;
  const GiveWayAtOnce others;
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, size_t index) {
    if (output->finished) return InvokeResult::Finished;
    const bool empty = !channel->has_batch && !channel->finished;
    const auto result = invocations[index](state, index);
    groups += TakeAll(*output, state);
    steps[index] += empty && result == InvokeResult::Ready;
    if (result != InvokeResult::Waiting || f.made.second->waiting() || channel->has_batch || channel->finished || !pause(state, steps)) return result;
    steps.assign(f.contexts, 0);
    {
      std::lock_guard lock(channel->mutex);
      if (given == batches.size()) channel->finished = true;
      else channel->PushBatch(batches[given++]);
      channel->Notify();
    }
    state.Wake();
    return result;
  }, f.limit, [output] { output->Fail(); }, f.contexts);
  f.made.second->RunToEnd(*query);
  CHECK(groups == CountRows(batches));
}

// With many groups the contexts change from tables of their own to partitions for all. Each then hands over the groups of its table,
// also if no row comes for a while. Until then that table stays in memory.
void TablesAreHandedOverInAPause() {
  struct FewGroups {
    FewGroups() { PartitionedGroupingActivationGroups() = 512; }
    ~FewGroups() { PartitionedGroupingActivationGroups() = 0; }
  } const few;
  constexpr int64_t kCount = 256;
  std::vector<Batch> batches;
  for (int64_t batch = 0; batch < 12; ++batch)
    batches.push_back(Numbers(kCount, [&](int64_t row) { return static_cast<int64_t>(static_cast<uint64_t>(batch * kCount + row) * 0x9e3779b97f4a7c15); }));
  ForEachOrder("a pause after the partitions are made", [&](size_t contexts, uint64_t seed) {
    Fixture f(seed, contexts);
    bool all = false;
    GroupWithPauses(f, batches, [&](QueryState&, const std::vector<size_t>& steps) {
      all |= std::ranges::all_of(steps, [](size_t count) { return count > 0; });
      return true;
    });
    CHECK(all);
  }, {2}, 2);
}

// A grouping with a directory writes its groups when it holds a third of the memory, also if no row comes for a while. The next batch
// waits for that, as the rows of a scan do when memory is short. One step takes a whole batch. Between two steps of a larger one the
// groups could go to disk as well, and then nothing would be left to do in the pause.
void GroupsAreWrittenInAPause() {
  constexpr int64_t kCount = 128;
  static constexpr uint64_t kMemory = 1 << 20;
  const Directory directory;
  std::vector<Batch> batches;
  for (int64_t batch = 0; batch < 100; ++batch) batches.push_back(Numbers(kCount, [&](int64_t row) { return batch * kCount + row; }));
  ForEachOrder("a pause after the memory gets short", [&](size_t contexts, uint64_t seed) {
    Fixture f(seed, contexts, kMemory, directory.path);
    GroupWithPauses(f, batches, [](QueryState& state, const std::vector<size_t>&) { return state.budget()->state()->Used() < kMemory / 3; });
    CHECK(f.made.first->stats().total_spilled_bytes > 0);
  }, {2});
}
}  // namespace

int main() {
  try {
    Joins();
    LeftSideAfterTheRightOne();
    AsofJoins();
    OneRow();
    Recursions();
    RangesOfWindows();
    EachStep();
    ABatchOfSeveralSteps();
    EnoughIsTheEnd();
    NewsRightAfterALook();
    NewsAtAnyMoment();
    AnErrorBeforeTheEnd(false, 4);
    AnErrorBeforeTheEnd(true, 4);
    AnErrorBeforeTheEnd(false, 8);
    AnErrorBeforeTheEnd(true, 32768);
    AllHelpToSort();
    TablesAreHandedOverInAPause();
    GroupsAreWrittenInAPause();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
