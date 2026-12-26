// SPDX-License-Identifier: MIT
// A context that finds nothing looks for a wake before its thread sleeps. Here it looks for an hour. So a query ends in
// these tests only if the look ends as soon as there is a wake or somebody else has work.
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

#include "array_fixture.h"
#include "check.h"
#include "executor.h"
#include "memory.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct LookForAnHour {
  LookForAnHour() { LookTime() = std::chrono::nanoseconds(std::chrono::hours(1)).count(); }
  ~LookForAnHour() { LookTime() = before; }
  const int64_t before = LookTime();
};

struct Fixture {
  explicit Fixture(std::size_t threads) : runtime(MakeTestRuntime({threads, 1, 16 << 20})), session(runtime, 1 << 20) {}
  std::shared_ptr<Runtime> runtime;
  Session session;
};

// Waits until a context looks. It has returned Waiting then, and is about to look or does so already.
struct Looker {
  InvokeResult operator()() {
    if (!told.exchange(true)) waits.count_down();
    return InvokeResult::Waiting;
  }
  std::atomic<bool> told{false};
  std::latch waits{1};
};

void AWakeEndsIt() {
  Fixture f(2);
  Looker looker;
  std::atomic<bool> news{false};
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, std::size_t index) {
    if (index == 0) return news ? InvokeResult::Finished : looker();
    looker.waits.wait();
    news = true;
    state.Wake();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  query->Wait();
}

// Both contexts have one thread. The second one brings the news.
void AnotherContextGetsTheThread() {
  Fixture f(1);
  std::atomic<bool> news{false};
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, std::size_t index) {
    if (index == 0) return news ? InvokeResult::Finished : InvokeResult::Waiting;
    news = true;
    state.Wake();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  query->Wait();
}

void AnotherQueryGetsTheThread() {
  Fixture f(1);
  Looker looker;
  std::atomic<bool> news{false};
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) { return news ? InvokeResult::Finished : looker(); });
  looker.waits.wait();
  RuntimeAccess::Start(f.session, [](QueryState&, std::size_t) { return InvokeResult::Finished; })->Wait();
  news = true;
  query->Wake();
  query->Wait();
}

// A query that sleeps is dropped by a thread that must not clean up itself. The only I/O worker is busy, and another
// query looks on the only CPU worker. So that one has to stop looking and clean up.
void ACleanupGetsTheThread() {
  Fixture f(1);
  std::latch reads{1}, release{1};
  bool started = false;
  const auto busy = RuntimeAccess::Start(f.session, [&](QueryState& state, std::size_t index) {
    if (started) return InvokeResult::Finished;
    started = true;
    state.StartIO(index, [&] {
      reads.count_down();
      release.wait();
    });
    return InvokeResult::Waiting;
  });
  reads.wait();
  Looker first, second;
  const auto asleep = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) { return first(); });
  first.waits.wait();
  const auto looks = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) { return second(); });
  second.waits.wait();
  const auto cancelled = [](QueryState& query) {
    try { query.Wait(); }
    catch (const EngineError& error) { return error.code() == ErrorCode::Cancelled; }
    return false;
  };
  asleep->Drop();
  CHECK(cancelled(*asleep));
  looks->Cancel();
  CHECK(cancelled(*looks));
  release.count_down();
  busy->Wait();
}

// Work that belongs to no query, such as the planning of another one. Both threads look.
void AHelperGetsTheThread() {
  Fixture f(2);
  Looker lookers[2];
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t index) { return lookers[index](); }, {}, {}, 2);
  for (auto& looker : lookers) looker.waits.wait();
  std::latch both{2};
  RuntimeAccess::Share(RuntimeAccess::Bind(f.session), 1, [&] { both.arrive_and_wait(); });
  query->Cancel();
  try { query->Wait(); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
}

void ACancelEndsIt() {
  Fixture f(1);
  Looker looker;
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) { return looker(); });
  looker.waits.wait();
  query->Cancel();
  try { query->Wait(); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
  CHECK(f.runtime->stats().active_reserved_bytes == 0);
}

// The thread that cancels runs the hook, not the only worker, which sees the cancel at once.
void ACancelKeepsItsHook() {
  Fixture f(1);
  for (int i = 0; i < 40; ++i) {
    Looker looker;
    std::thread::id hook;
    const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) { return looker(); }, {},
                                            [&] { hook = std::this_thread::get_id(); });
    looker.waits.wait();
    query->Cancel();
    try { query->Wait(); }
    catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
    CHECK(hook == std::this_thread::get_id());
  }
}

void AnErrorEndsIt() {
  Fixture f(2);
  Looker looker;
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t index) {
    if (index == 0) return looker();
    looker.waits.wait();
    throw EngineError(ErrorCode::IO, "broken");
  }, {}, {}, 2);
  try { query->Wait(); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
}

// A context does not look while it reads, since the end of its read is no wake. The end of another one's is seen.
void AReadEndsIt() {
  Fixture f(1);
  std::atomic<int> reads{0};
  int steps[2]{};
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState& state, std::size_t index) {
    if (steps[index]++ == 0) {
      state.StartIO(index, [&] { ++reads; });
      return InvokeResult::Waiting;
    }
    if (index == 0 && reads < 2) return InvokeResult::Waiting;
    if (index == 1) state.Wake();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  query->Wait();
  CHECK(reads == 2);
}

// The read ends before the context says that it waits for it.
void AReadThatIsOverEndsIt() {
  Fixture f(1);
  bool started = false;
  RuntimeAccess::Start(f.session, [&](QueryState& state, std::size_t index) {
    if (started) return InvokeResult::Finished;
    started = true;
    state.StartIO(index, [] {});
    while (state.HasOutstandingIO(index)) std::this_thread::yield();
    return InvokeResult::Waiting;
  })->Wait();
}

// A step lets go of memory of the application, which can be waited for. So it goes before the look, not after it.
void MemoryOfTheApplicationGoesFirst() {
  Fixture f(1);
  std::latch gone{1};
  std::shared_ptr<std::byte> memory(new std::byte[1], [&](const std::byte* bytes) {
    delete[] bytes;
    gone.count_down();
  });
  auto rows = Buffer::Import(std::make_shared<MemoryLedger>(), memory, {memory.get(), 1});
  memory.reset();
  std::atomic<bool> news{false};
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) {
    if (news) return InvokeResult::Finished;
    rows = {};
    return InvokeResult::Waiting;
  });
  gone.wait();
  news = true;
  query->Wake();
  query->Wait();
}

// Counts the tasks that run. A context that sleeps has ended its task, or its thread went on with another context.
struct Running {
  std::mutex mutex;
  std::condition_variable changed;
  int tasks = 0;
} running;
class CountsTasks final : public Executor {
 public:
  explicit CountsTasks(std::unique_ptr<Executor> inner) : inner_(std::move(inner)) {}
  bool Submit(std::function<void()> task) override {
    return inner_->Submit([task = std::move(task)] {
      Add(1);
      task();
      Add(-1);
    });
  }
  std::size_t capacity() const noexcept override { return inner_->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return inner_->metadata_bytes(); }
  bool CanContinueInPlace(std::size_t queued) const noexcept override { return inner_->CanContinueInPlace(queued); }
  bool IsWorker() const noexcept override { return inner_->IsWorker(); }
  void Drain() override { inner_->Drain(); }
  void Close() override { inner_->Close(); }

 private:
  static void Add(int count) {
    std::lock_guard lock(running.mutex);
    running.tasks += count;
    running.changed.notify_all();
  }
  const std::unique_ptr<Executor> inner_;
};

std::shared_ptr<Runtime> MakeCountingRuntime(std::size_t threads, uint64_t memory) {
  return RuntimeAccess::Make({threads, 1, memory},
      [](std::size_t count) -> std::unique_ptr<Executor> { return std::make_unique<CountsTasks>(MakeThreadPool(count)); });
}
void WaitForTasks(int count) {
  std::unique_lock lock(running.mutex);
  running.changed.wait(lock, [&] { return running.tasks == count; });
}

// With many threads, only four look. All others sleep, although the look takes an hour. All contexts begin to look
// together: one that looks while another has yet to begin would give way to it, and then sleep.
void FewOfManyLook() {
  constexpr int kThreads = 20;
  auto runtime = MakeCountingRuntime(kThreads, 16 << 20);
  Session session(runtime, 1 << 20);
  std::atomic<bool> news{false};
  std::latch all{kThreads};
  bool began[kThreads]{};
  const auto query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t index) {
    if (news) return InvokeResult::Finished;
    if (!std::exchange(began[index], true)) all.arrive_and_wait();
    return InvokeResult::Waiting;
  }, {}, {}, kThreads);
  all.wait();
  WaitForTasks(4);
  news = true;
  query->Wake();
  query->Wait();
}

// When all rows of a collected result are there, only the caller can go on. If a thread still looks when it comes, the
// caller has to sleep once more until that one has ended the query.
void ACompleteResultEndsIt() {
  RowsPerContext() = 1;
  const Schema schema{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, false, {}}}, {}};
  for (const std::size_t threads : {1, 3}) {
    Session session(MakeCountingRuntime(threads, 256 << 20), 64 << 20);
    // Over a single table of this size, a query has only one context, so `t` is a union.
    const auto half = [&](int64_t first) {
      return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{first, first, first + 1}, {1, 2, 3}})}));
    };
    session.RegisterQuery("t", half(0).UnionAll(half(1)));
    session.RegisterQuery("u", half(1));
    const std::pair<const char*, uint64_t> queries[]{
        {"SELECT 1", 1}, {"SELECT a, b FROM t", 6}, {"SELECT b FROM u WHERE a = 1", 2}, {"SELECT sum(b) FROM t", 1},
        {"SELECT a, count(*) FROM t GROUP BY a", 3}, {"SELECT a, b FROM t ORDER BY b, a", 6},
        {"SELECT a, b FROM t ORDER BY b, a LIMIT 2", 2}, {"SELECT t.b FROM t JOIN u ON t.a = u.a WHERE u.b = 3", 1},
        {"SELECT row_number() OVER (ORDER BY b) FROM t", 6}};
    for (const auto& [sql, rows] : queries) {
      auto collection = QueryAccess::StartCollect(session.Sql(sql));
      while (!collection.WaitFor(std::chrono::hours(1))) {}
      WaitForTasks(0);
      CHECK(collection.Finish().num_rows() == rows);
    }
  }
}

void TheRuntimeCloses() {
  Fixture f(2);
  Looker looker;
  const auto query = RuntimeAccess::Start(f.session, [&](QueryState&, std::size_t) { return looker(); }, {}, {}, 2);
  looker.waits.wait();
  f.runtime->Close();
}
}  // namespace

int main() {
  const LookForAnHour look;
  const std::pair<const char*, void (*)()> tests[]{{"AWakeEndsIt", AWakeEndsIt}, {"AnotherContextGetsTheThread", AnotherContextGetsTheThread},
      {"AnotherQueryGetsTheThread", AnotherQueryGetsTheThread}, {"ACleanupGetsTheThread", ACleanupGetsTheThread},
      {"AHelperGetsTheThread", AHelperGetsTheThread}, {"ACancelEndsIt", ACancelEndsIt}, {"ACancelKeepsItsHook", ACancelKeepsItsHook}, {"AnErrorEndsIt", AnErrorEndsIt},
      {"AReadEndsIt", AReadEndsIt}, {"AReadThatIsOverEndsIt", AReadThatIsOverEndsIt}, {"MemoryOfTheApplicationGoesFirst", MemoryOfTheApplicationGoesFirst}, {"FewOfManyLook", FewOfManyLook},
      {"ACompleteResultEndsIt", ACompleteResultEndsIt}, {"TheRuntimeCloses", TheRuntimeCloses}};
  int failed = 0;
  for (const auto& [name, test] : tests) {
    std::cerr << name << std::endl;  // At once, so that the log of a run that hangs ends with it.
    try { for (int run = 0; run < 50; ++run) test(); }
    catch (const std::exception& error) {
      std::cerr << "  failed: " << error.what() << std::endl;
      ++failed;
    }
  }
  return failed;
}
