// SPDX-License-Identifier: MIT
// An open result that nobody reads keeps only the memory that it uses. Other queries can have the rest, and it gets it back before it
// goes on.

#include <algorithm>
#include <array>
#include <functional>
#include <numeric>
#include <random>
#include <semaphore>
#include <thread>

#include "array_fixture.h"
#include "check.h"
#include "controlled_source.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "scan.h"

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

namespace {
constexpr uint64_t M = 1 << 20;
constexpr int64_t kRows = 400'000;

// Only the test moves this clock. The threads that wait look at it every millisecond.
std::atomic<int64_t> clock_now{1};
void Forward(std::chrono::nanoseconds time) { clock_now += time.count(); }
constexpr auto kUntilIdle = 30s;
constexpr auto kPatience = 30s;

struct Engine {
  std::shared_ptr<Runtime> runtime;
  Session session;
  const uint64_t limit;
  explicit Engine(uint64_t memory = 64 * M, size_t threads = 4) : runtime(MakeTestRuntime({threads, 1, memory})), session(runtime, memory / 4), limit(memory) {}
  Query Numbers(int64_t rows = kRows) const { return session.Sql("SELECT range AS x FROM range(" + std::to_string(rows) + ")"); }
  // It holds its rows until they are read.
  Query Sorted(int64_t rows) const {
    return session.Sql("SELECT x FROM (SELECT range * 7919 % " + std::to_string(rows) + " AS x FROM range(" + std::to_string(rows) + ")) ORDER BY x");
  }
  uint64_t reserved() const { return runtime->stats().active_reserved_bytes; }
  uint64_t used() const { return runtime->stats().working_live_bytes; }
  // Nothing is left over, and there was never more promised than there is.
  ~Engine() noexcept(false) {
    session.Close();
    if (!std::uncaught_exceptions()) CHECK(reserved() == 0 && used() == 0 && runtime->stats().peak_reserved_bytes <= limit);
  }
};

// An open result, and what has come of it so far.
struct Open {
  ResultStream stream;
  uint64_t expected = kRows;
  uint64_t rows = 0;
  bool failed = false;
  bool Read() {
    const auto batch = stream.Next();
    CHECK(batch || rows == expected);
    if (!batch) return false;
    rows += batch->num_rows();
    return true;
  }
  uint64_t ReadAll() {
    while (Read()) {}
    return rows;
  }
};
template <class Work> void OnAnotherThread(Work&& work) { std::thread(std::forward<Work>(work)).join(); }
// A thread that stays, so that no other one can be taken for it.
class Worker {
 public:
  Worker() : thread_([this] {
    for (std::function<void()> work; (work = Next()); done_.release()) work();
  }) {}
  ~Worker() { Begin({}), thread_.join(); }
  void Begin(std::function<void()> work) { work_ = std::move(work), begun_.release(); }
  void End() { done_.acquire(); }
  void Do(std::function<void()> work) { Begin(std::move(work)), End(); }

 private:
  std::function<void()> Next() { return begun_.acquire(), std::move(work_); }
  std::binary_semaphore begun_{0}, done_{0};
  std::function<void()> work_;
  std::thread thread_;
};
bool Works(const Engine& engine) { return engine.session.Sql("SELECT 1 AS one").Collect().num_rows() == 1; }

// Each query may use a quarter of the memory. One thread opens more than four, and then reads them in any order.
void OneThreadReadsManyResults(uint32_t seed) {
  Engine engine(128 * M);
  std::mt19937 random(seed);
  std::vector<Open> open;
  for (int i = 0; i < 12; ++i) {
    open.push_back({(i % 3 ? engine.Numbers() : engine.Sorted(kRows / 2)).Stream({.profile = random() % 2 == 0}), i % 3 ? uint64_t{kRows} : kRows / 2});
    if (random() % 4) CHECK(open.back().Read());
    CHECK(Works(engine));
  }
  uint64_t rows = 0;
  while (!open.empty()) {
    const auto place = random() % open.size();
    if (random() % 50 == 0) CHECK(Works(engine));
    if (random() % 60 == 0) open[place].stream.Close();
    else if (open[place].Read()) continue;
    rows += open[place].rows;
    open.erase(open.begin() + static_cast<std::ptrdiff_t>(place));
  }
  CHECK(rows > 0 && Works(engine));
}
void AllRowsCome() {
  Engine engine(128 * M);
  std::vector<Open> open;
  for (int i = 0; i < 9; ++i) open.push_back({(i % 3 ? engine.Numbers() : engine.Sorted(kRows)).Stream()});
  for (bool any = true; any;) {
    any = false;
    for (auto& one : open) any |= one.Read();
  }
  for (const auto& one : open) CHECK(one.rows == kRows);
}

// A runtime with room for four queries, and four open results that have been read on another thread.
struct Full {
  Engine engine;
  std::vector<Open> open;
  explicit Full(const std::function<Query(const Engine&)>& make = [](const Engine& engine) { return engine.Numbers(); }) {
    OnAnotherThread([&] {
      for (int i = 0; i < 4; ++i) open.push_back({make(engine).Stream()});
      for (auto& one : open) CHECK(one.Read());
    });
    // Their contexts have filled the output again and have nothing to do. Nobody waits for memory, so nothing is given back.
    CHECK(engine.reserved() == engine.limit);
  }
};

// Another thread reads them, and can come back any moment. So they keep their memory for long.
void AResultThatIsReadKeepsItsMemory() {
  Full full;
  auto query = QueryAccess::StartCollect(full.engine.session.Sql("SELECT 1 AS one"), {});
  CHECK(!query.WaitFor(5ms));
  for (int i = 0; i < 6; ++i) {
    Forward(kUntilIdle - 1ms);
    CHECK(!query.WaitFor(2ms) && full.engine.reserved() == full.engine.limit);
    OnAnotherThread([&] { for (auto& one : full.open) CHECK(one.Read()); });
  }
  Forward(kUntilIdle);
  CHECK(query.Finish().num_rows() == 1);
  // It takes two of them, since each keeps a little, or only one if no other has come to rest yet. Then the query begins with a small part.
  // The others have given nothing back.
  CHECK(full.engine.reserved() > full.engine.limit / 2 && full.engine.reserved() < 7 * full.engine.limit / 8);
  for (auto& one : full.open) CHECK(one.ReadAll() == kRows);
}

// Who only asks whether there are rows does not read, and can do that for ever.
void AskingIsNotReading() {
  Full full;
  auto query = QueryAccess::StartCollect(full.engine.session.Sql("SELECT 1 AS one"), {});
  for (int i = 0; i < 3; ++i) {
    // This thread is not their reader either, although it asks, and waits for a query of its own.
    for (auto& one : full.open)
      while (!one.stream.WaitFor(1ms)) {}
    CHECK(!query.WaitFor(2ms));
    Forward(kUntilIdle / 3);
    OnAnotherThread([&] {
      for (auto& one : full.open)
        while (!one.stream.WaitFor(1ms)) {}
    });
  }
  Forward(kUntilIdle / 3);
  CHECK(query.Finish().num_rows() == 1);
  for (auto& one : full.open) CHECK(one.ReadAll() == kRows);
}

Query Large(const Engine& engine) { return engine.Sorted(kRows); }

void AQueryFailsIfOnlyReadersCouldHelp() {
  Full full(Large);
  // What the sorts do not use is not quite enough for this one. It is once one of them is over.
  const auto used = full.engine.used(), limit = full.engine.limit - used + used / 16;
  auto query = QueryAccess::StartCollect(Large(full.engine), {.memory_limit = limit});
  Forward(kPatience - 1s);
  CHECK(!query.WaitFor(5ms));
  // Somebody reads, so there is hope again.
  OnAnotherThread([&] { CHECK(full.open[2].Read()); });
  Forward(kPatience - 1s);
  CHECK(!query.WaitFor(5ms));
  // The other three have waited long enough to give memory back. A small query needs no more than that, and this one only tries it.
  CHECK(Works(full.engine));
  Forward(1s);
  std::string message;
  try { (void)query.Finish(); } catch (const EngineError& error) {
    CHECK(error.code() == ErrorCode::ResourceLimit);
    message = error.what();
  }
  CHECK(message.starts_with("4 open results hold ") && message.find("MiB of memory, and nobody has read any of them for 30 seconds") != std::string::npos);
  CHECK(message.find("the program keeps") == std::string::npos);
  // When one of them is over, there is room.
  CHECK(full.open[0].ReadAll() == kRows);
  CHECK(Large(full.engine).Collect({.memory_limit = limit}).num_rows() == kRows);
  for (auto& one : full.open) CHECK(one.ReadAll() == kRows);
}

// A query that has begun with a little memory can have to wait for more while its caller sleeps. Then the caller has to look at the time.
void WhoSleepsHearsThatTheQueryWaits() {
  Full full(Large);
  Forward(kUntilIdle);
  const auto& waiting = RuntimeAccess::Ledger(RuntimeAccess::Bind(full.engine.session))->waiting;
  const auto many = full.engine.session.Sql("SELECT count(*) AS n FROM (SELECT range % 1000003 AS g FROM range(3000000) GROUP BY g)");
  auto query = QueryAccess::StartCollect(many, {.memory_limit = full.engine.limit - full.engine.used() + M});
  bool failed = false;
  std::thread caller([&] {
    try { (void)query.Finish(); } catch (const EngineError& error) { failed = error.code() == ErrorCode::ResourceLimit; }
  });
  while (!waiting) std::this_thread::yield();
  Forward(kPatience);
  caller.join();
  CHECK(failed);
}

// What the program has got counts too, and only the program can let go of it.
void TheErrorNamesWhatTheProgramKeeps() {
  Full full(Large);
  Forward(kUntilIdle);  // So that they let this query begin.
  const auto kept = full.engine.Numbers(kRows).Collect({.memory_limit = 12 * M});
  const auto held = full.engine.runtime->stats().held_bytes;
  CHECK(held > 2 * M);
  auto query = QueryAccess::StartCollect(Large(full.engine), {.memory_limit = full.engine.limit - held - full.engine.used() + M});
  CHECK(!query.WaitFor(5ms));
  Forward(kPatience);
  std::string message;
  try { (void)query.Finish(); } catch (const EngineError& error) { message = error.what(); }
  CHECK(message.find(", the program keeps ") != std::string::npos && message.find(", let go of rows that you no longer need, or give") != std::string::npos);
}

// A query that runs, and ends when the test says so.
struct Running {
  ControlledCall body;
  std::shared_ptr<QueryState> query;
  Running(Engine& engine, uint64_t limit) {
    query = RuntimeAccess::Start(engine.session, [this](QueryState&, size_t) {
      body();
      return InvokeResult::Finished;
    }, limit);
    (void)query->WaitFor(1ms);
  }
  void End() {
    body.release.count_down();
    query->Wait();
  }
};

// What has begun goes on before what has not.
void AReaderWaitsForQueriesThatRun() {
  Engine engine;
  Open open{engine.Numbers().Stream()};
  CHECK(open.Read());
  Running running(engine, 60 * M);
  running.body.entered.wait();
  CHECK(engine.reserved() > 60 * M && engine.reserved() < engine.limit);
  // From here on another thread reads, and the clock stands still, so the result gives nothing back any more.
  OnAnotherThread([&] {
    // The finished batches are there without more memory.
    while (open.stream.WaitFor(5ms)) CHECK(open.Read());
  });
  const auto before = open.rows;
  CHECK(before < kRows);
  Running next(engine, 50 * M);
  OnAnotherThread([&] { CHECK(!open.stream.WaitFor(5ms)); });
  CHECK(!next.query->WaitFor(5ms));
  running.End();
  // Now one of the two fits.
  OnAnotherThread([&] { CHECK(open.Read() && open.rows > before); });
  CHECK(!next.query->WaitFor(2ms) && !next.body.entered.try_wait());
  OnAnotherThread([&] { CHECK(open.ReadAll() == kRows); });
  next.body.entered.wait();
  next.End();
}

// Each of these needs more than half of the memory, so they can only take turns.
void TwoThatNeverFitTogetherTakeTurns() {
  Engine engine;
  Open a{engine.Numbers().Stream({.memory_limit = 50 * M})}, b{engine.Numbers().Stream({.memory_limit = 50 * M})};
  for (bool any = true; any;) any = a.Read() | b.Read();
  CHECK(a.rows == kRows && b.rows == kRows);
  // Also if one of them holds much. What it does not hold alone would fit beside the other, but not all that it may use.
  Open sorted{engine.Sorted(500'000).Stream({.memory_limit = 40 * M}), 500'000};
  CHECK(sorted.Read() && engine.used() > 4 * M);
  Open c{engine.Numbers().Stream({.memory_limit = 40 * M})};
  for (bool any = true; any;) any = c.Read() | sorted.Read();
  CHECK(c.rows == kRows && sorted.rows == 500'000);
}

// It had to give memory back, and the others that have it hold on to it. What is left is enough to go on. And while it rests with less
// than it was promised, it is in nobody's way.
void AReaderGoesOnWithLess(bool in_turns) {
  Engine engine;
  Open small{engine.Numbers().Stream({.memory_limit = 50 * M})};
  CHECK(small.Read());
  Open large{engine.Sorted(1'400'000).Stream({.memory_limit = 50 * M}), 1'400'000};
  // Too much for the first one to get all of its 50 MiB again.
  CHECK(large.Read() && engine.used() > 15 * M);
  for (bool any = in_turns; any;) any = small.Read() | large.Read();
  CHECK(small.ReadAll() == kRows);
  CHECK(large.ReadAll() == 1'400'000);
}

// A source with two batches of one row. The second comes at some time, and then somebody from outside wakes the query. No source of the
// engine does that now: each of them keeps a task of the query busy until there is news.
struct LateScan : ScanPlan {
  Schema fields{{{"x", Type::Int64, false, {}}}, {}};
  mutable std::atomic<bool> ready{false};
  mutable std::atomic<QueryState*> query{nullptr};
  const Schema& schema() const override { return fields; }
  struct State : ScanState {
    const LateScan& plan;
    std::optional<Batch> batch;
    uint64_t rows = 0;
    explicit State(const LateScan& plan) : plan(plan) {}
    std::optional<uint64_t> NextOrdinal(size_t) const override { return rows; }
    std::optional<std::span<const Column>> BorrowOutput(size_t, uint32_t) override { return {}; }
    ScanOutput Hydrate(size_t, uint32_t, std::span<const uint32_t>) override { return {}; }
    ScanResult Next(QueryState& query, size_t, uint64_t, ScanWork&) override {
      plan.query = &query;
      if (rows == 2) return {ScanStatus::Finished, {}, 0, 0};
      if (rows == 1 && !plan.ready) return {ScanStatus::Waiting, {}, 0, 0};
      batch = FixtureBatch(plan.fields, {{static_cast<int64_t>(rows)}});
      return {ScanStatus::Ready, Columns(*batch), 1, rows++};
    }
  };
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection&, size_t, std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*this);
  }
};

// The reader sleeps already when the news come, and then there is no memory to go on. Nobody tells the reader, so it has to look by itself.
void NewsFromOutsideComeWhileSomebodyReads() {
  Engine engine;
  const auto source = std::make_shared<LateScan>();
  Open late{QueryAccess::Make(engine.session, std::make_shared<Input>(source)).Stream({.max_contexts = 1}), 2};
  CHECK(late.Read());
  Open other{engine.Numbers().Stream({.memory_limit = 60 * M})};
  // This thread has read the first one, so that gives its memory to the second as soon as it rests. Another thread reads that one after
  // this, and so it keeps the memory for a while.
  CHECK(other.Read());
  OnAnotherThread([&] { CHECK(other.Read()); });
  CHECK(engine.reserved() > 60 * M && engine.reserved() < engine.limit);
  // Whoever reads it now can be asleep before the news come, so the reader has to know this before it sleeps.
  CHECK(source->query.load()->WaitsForMemory());
  std::atomic<bool> reading{false};
  std::thread reader([&] {
    reading = true;
    CHECK(late.Read() && late.rows == 2);
  });
  while (!reading) std::this_thread::yield();
  source->ready = true;
  source->query.load()->Wake();
  Forward(kUntilIdle);
  reader.join();
  CHECK(!late.Read() && other.ReadAll() == kRows);
}

// Each of them asks for a quarter of the memory, and looks at no more than it has to while it waits.
void ManyQueriesWait() {
  Engine engine;
  Open open{engine.Numbers().Stream()};
  CHECK(open.Read());
  std::vector<std::thread> threads;
  for (int t = 0; t < 200; ++t)
    threads.emplace_back([&] { for (int i = 0; i < 5; ++i) CHECK(Works(engine)); });
  for (auto& thread : threads) thread.join();
  CHECK(open.ReadAll() == kRows);
}

// Six results with a thread for each. They begin with little, and keep much later. Once some have got that far, the next one needs more
// than they leave. It has to wait until they are done, as if it had not begun. If it went on with too little, it would fail, and without
// results that give memory back it would have worked.
void AReaderWaitsForOtherReaders() {
  Engine engine;
  constexpr int64_t kLater = 700'000;
  const auto sql = "SELECT range AS x FROM range(" + std::to_string(kRows) + ") UNION ALL SELECT x FROM (SELECT range * 7919 % " + std::to_string(kLater) +
                   " AS x FROM range(" + std::to_string(kLater) + ") ORDER BY x)";
  std::array<Worker, 6> workers;
  std::vector<Open> open;
  open.reserve(workers.size());
  for (size_t i = 0; i < workers.size(); ++i) {
    workers[i].Do([&] {
      open.push_back({engine.session.Sql(sql).Stream({.memory_limit = 24 * M}), kRows + kLater});
      CHECK(open[i].Read());
    });
    Forward(kUntilIdle);  // Nobody has read the others for so long that they give their memory to the next one.
  }
  // A tenth of a second between two reads, which is nothing. Whoever gets no memory comes again later.
  for (size_t i = 0; i < 5; ++i) {
    workers[i].Do([&] { while (open[i].rows <= kRows && open[i].stream.WaitFor(20ms)) CHECK(open[i].Read()); });
    Forward(100ms);
  }
  for (const size_t i : {0, 1, 2, 3, 4, 5}) workers[i].Begin([&, i] { CHECK(open[i].ReadAll() == kRows + kLater); });
  for (auto& worker : workers) worker.End();
}

// One that went on with less than it was promised asks again after a rest. If a query runs then, it waits for that.
void AReaderWithLessAsksAgain() {
  Engine engine;
  Open small{engine.Numbers().Stream({.memory_limit = 50 * M})};
  CHECK(small.Read());
  {
    Open large{engine.Sorted(1'400'000).Stream({.memory_limit = 50 * M}), 1'400'000};
    CHECK(large.Read() && engine.used() > 15 * M);
    while (small.rows < kRows / 2) CHECK(small.Read());
    large.stream.Close();
  }
  const auto has = engine.reserved();
  if (has > 45 * M) return;  // It was still at work when the memory came free, and has all of it again.
  // This one fits beside that and the batch that the reader holds, so nobody asks the result for memory.
  Running running(engine, engine.limit - has - M);
  running.body.entered.wait();
  // What is finished comes out. Then it waits, and does not go on with less again.
  while (small.stream.WaitFor(20ms)) CHECK(small.Read());
  CHECK(small.rows < kRows);
  running.End();
  CHECK(small.ReadAll() == kRows);
}

// The budget itself.
void GivingBackAndTakingBack() {
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->memory_limit = 100;
  const auto claim = [](QueryBudget& budget, uint64_t bytes) {
    try { (void)budget.state()->Reserve(bytes); } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      return std::string(error.what());
    }
    return std::string("ok");
  };
  {
    QueryBudget a(ledger, 60);
    CHECK(claim(a, 30) == "ok");
    a.GiveBack(0);
    CHECK(ledger->counters.active_reserved_bytes == 30 && ledger->idle_results == 1 && ledger->idle_bytes == 30);
    // The reader has taken a batch.
    a.state()->ReleaseWorking(20);
    CHECK(a.state()->Available() == 20 && ledger->counters.active_reserved_bytes == 30);
    a.GiveBack(0);
    CHECK(ledger->counters.active_reserved_bytes == 10 && ledger->idle_results == 1 && ledger->idle_bytes == 10 && a.state()->given_back == 50);
    {
      QueryBudget b(ledger, 80, std::nullopt, nullptr, 0, true);
      CHECK(b.state()->active && !a.TakeBack(false) && a.state()->Available() == 0);
      b.GiveBack(30);  // It keeps 30 that it does not use yet.
      CHECK(ledger->counters.active_reserved_bytes == 40 && a.TakeBack(false));
      CHECK(ledger->counters.active_reserved_bytes == 90 && ledger->idle_results == 1 && a.state()->Available() == 50);
      // Only 10 are free, so it goes on with 40 of its 80.
      CHECK(!b.TakeBack(false) && b.TakeBack(true) && b.state()->Available() == 40 && ledger->idle_results == 0);
      CHECK(claim(b, 40) == "ok");
      const auto refused = claim(b, 1);
      CHECK(refused.find("gave memory back while nobody read its rows, and now others have it") != std::string::npos);
      CHECK(claim(b, 41).find("limit=80") != std::string::npos);  // More than it may ever use.
      CHECK(claim(a, 40) == "ok");
      a.GiveBack(0);
      CHECK(claim(b, 11).find("1 open result holds ") != std::string::npos);
      // Before it fails, it lets go of what it can do without.
      struct Spare { QueryBudget& budget; bool given = false; } spare{b};
      b.state()->AddSpare(&spare, [](void* owner) noexcept {
        auto& spare = *static_cast<Spare*>(owner);
        if (!std::exchange(spare.given, true)) spare.budget.state()->ReleaseWorking(5);
      });
      CHECK(claim(b, 11) == "ok" && spare.given);
      b.state()->RemoveSpare(&spare);
      b.state()->ReleaseWorking(6);
      // What it was promised comes as soon as it is free.
      a.state()->ReleaseWorking(40);
      a.GiveBack(0);
      CHECK(claim(b, 20) == "ok" && claim(b, 21).find("limit=80") != std::string::npos);
      CHECK(ledger->counters.active_reserved_bytes <= 100);
      b.state()->ReleaseWorking(60);
    }
    CHECK(ledger->counters.active_reserved_bytes == 10 && a.TakeBack(false) && a.state()->Available() == 50);
    a.state()->ReleaseWorking(10);
  }
  CHECK(ledger->counters.active_reserved_bytes == 0 && ledger->idle_results == 0 && ledger->idle_bytes == 0);
}

// Several threads, each with open results of its own. Each can wait for memory that the results of the others hold. Then a new query
// fails in the end. A result that has given rows never does, unless there are some that may use more than half of the memory.
void ManyThreads(uint32_t seed, bool large_limits) {
  Engine engine;
  std::atomic<uint64_t> read{0}, refused{0};
  std::vector<std::thread> threads;
  for (uint32_t t = 0; t < 5; ++t)
    threads.emplace_back([&, t] {
      std::mt19937 random(seed * 100 + t);
      std::vector<Open> open;
      const auto begin = [&](const Query& query) {
        Open one{query.Stream({.memory_limit = (large_limits && random() % 3 == 0 ? 40 : 16) * M}), 100'000};
        try { CHECK(one.Read()); } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::ResourceLimit && std::string(error.what()).find(" and nobody has read any of them for ") != std::string::npos);
          ++refused;
          open.clear();  // So that the others get on.
          return;
        }
        open.push_back(std::move(one));
      };
      const auto go_on = [&](Open& one) {
        try {
          return !one.failed && one.Read();
        } catch (const EngineError& error) {
          CHECK(large_limits && std::string(error.what()).find("gave memory back while nobody read its rows") != std::string::npos);
          one.failed = true;
          return false;
        }
      };
      for (int step = 0; step < 60; ++step) {
        const auto what = random() % 10;
        if (open.size() < 4 && what < 4) begin(random() % 3 ? engine.Numbers(100'000) : engine.Sorted(100'000));
        else if (!open.empty()) {
          const auto place = random() % open.size();
          if (random() % 8 && go_on(open[place])) continue;
          open.erase(open.begin() + static_cast<std::ptrdiff_t>(place));
          ++read;
        }
      }
      for (; !open.empty(); open.pop_back(), ++read) {
        while (go_on(open.back())) {}
        CHECK(open.back().rows == 100'000 || open.back().failed);
      }
    });
  for (auto& thread : threads) thread.join();
  CHECK(read > 20);
}
}  // namespace

int main() {
  auto& settings = IdleTimeSettings();
  settings.now = [] { return clock_now.load(); };
  settings.look = 1'000'000;
  for (const uint32_t seed : {1, 2, 3, 4}) RUN(OneThreadReadsManyResults(seed));
  RUN(AllRowsCome());
  RUN(AResultThatIsReadKeepsItsMemory());
  RUN(AskingIsNotReading());
  RUN(AQueryFailsIfOnlyReadersCouldHelp());
  RUN(WhoSleepsHearsThatTheQueryWaits());
  RUN(TheErrorNamesWhatTheProgramKeeps());
  RUN(AReaderWaitsForQueriesThatRun());
  RUN(TwoThatNeverFitTogetherTakeTurns());
  for (const bool in_turns : {false, true}) RUN(AReaderGoesOnWithLess(in_turns));
  RUN(NewsFromOutsideComeWhileSomebodyReads());
  RUN(ManyQueriesWait());
  RUN(AReaderWaitsForOtherReaders());
  RUN(AReaderWithLessAsksAgain());
  RUN(GivingBackAndTakingBack());
  // Nobody else is there to move it: each look takes 20 milliseconds.
  settings.now = [] { return clock_now.fetch_add(20'000'000); };
  settings.until_idle = 500'000'000;
  settings.patience = 1'000'000'000;
  for (const uint32_t seed : {1, 2, 3}) for (const bool large_limits : {false, true}) RUN(ManyThreads(seed, large_limits));
}
