// SPDX-License-Identifier: MIT
// Sources and functions of the application can wait for as long as they like. Nothing else waits for them.
// A test that fails here can also hang, until the watch ends it. The last name in the output is the one.
#include <array>
#include <atomic>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <set>
#include <span>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "array_fixture.h"
#include "c_producer.h"
#include "controlled_source.h"
#include "end_if_stuck.h"
#include "executor.h"
#include "failing_new.h"
#include "memory.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/interchange.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "stack_guard.h"

using namespace quixote;
using detail::Executor;
using detail::MakeWaitingThreads;

namespace {
constexpr uint64_t MiB = 1 << 20;
// A sanitizer makes a new thread, an exception and most of all a fork far slower. Some tests here do the same many times,
// and then do so less often.
constexpr int Rounds(int usual, int sanitized) { return detail::kFrameScale > 1 ? sanitized : usual; }
using Cells = std::vector<Cell>;
const Schema kX{{{"x", Type::Int64, false, {}}}, {}};

Batch Row(int64_t x) { return FixtureBatch(kX, {{x}}); }

// Gives `rows`, one batch for each, and then does what the test says.
class Source : public BatchSource {
 public:
  Source(Cells rows, std::function<void()> then, std::function<void()> on_cancel = [] {})
      : rows_(std::move(rows)), then_(std::move(then)), on_cancel_(std::move(on_cancel)) {}
  const Schema& schema() const override { return kX; }
  std::optional<Batch> Next() override {
    if (next_ < rows_.size()) return Row(*rows_[next_++]);
    then_();
    return {};
  }
  void RequestCancel() noexcept override { on_cancel_(); }

 private:
  const Cells rows_;
  std::size_t next_ = 0;
  const std::function<void()> then_, on_cancel_;
};

// Waits in the read after its last row until the query is cancelled or needs no more.
std::shared_ptr<Source> Waiting(Cells rows, std::shared_ptr<std::latch> reached = std::make_shared<std::latch>(1)) {
  auto cancelled = std::make_shared<std::latch>(1);
  return std::make_shared<Source>(std::move(rows), [=] { reached->count_down(); cancelled->wait(); },
                                  [=] { cancelled->count_down(); });
}

class Function : public FunctionEvaluator {
 public:
  explicit Function(std::function<void()> body = [] {}) : body_(std::move(body)) {}
  Batch Evaluate(const Batch& arguments) override { body_(); return arguments; }
  void RequestCancel() noexcept override {}

 private:
  const std::function<void()> body_;
};
void Register(Session& session, const std::string& name) {
  session.RegisterFunction(name, {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Function>(); }});
}

template <class F>
EngineError Fails(F&& run) {
  try { run(); }
  catch (const EngineError& error) { return error; }
  throw std::runtime_error("expected an error");
}

// A sort that does not fit into the 192 KiB of its session.
void SortWithFiles(const Session& session) {
  Cells many;
  for (int64_t i = 0; i < 60'000; ++i) many.push_back(i * 7919 % 60'000);
  auto sorted = session.FromTable(Table::FromBatches(kX, {FixtureBatch(kX, {many})})).Sort({{"x"}}).Stream();
  int64_t expected = 0;
  while (auto batch = sorted.Next())
    for (const auto& x : Values(Table::FromBatches(kX, {*batch}))) CHECK(x == expected++);
  CHECK(expected == 60'000);
}

void AWaitingSourceStopsNoOtherSession() {
  // The engine refuses a spill directory below a symbolic link, which macOS has here.
  const auto directory = std::filesystem::canonical(std::filesystem::temp_directory_path());
  auto runtime = MakeTestRuntime({2, 1, 64 * MiB, directory, 1ULL << 30});
  Session waits(runtime, 16 * MiB), other(runtime, 192 << 10);
  auto reached = std::make_shared<std::latch>(1);
  auto stream = waits.FromSource(Waiting({}, reached)).Stream();
  reached->wait();

  Register(other, "acme_same");
  other.RegisterTable("t", Table::FromBatches(kX, {Row(7)}));
  CHECK(Values(other.Sql("SELECT acme_same(x) FROM t").Collect()) == Cells{7});
  CHECK(Values(other.FromSource(std::make_shared<Source>(Cells{1, 2}, [] {})).Select({Col("x").Sum()}).Collect()) == Cells{3});
  SortWithFiles(other);
  CHECK(runtime->stats().total_spilled_bytes > 0);

  waits.Cancel();
  CHECK(Fails([&] { (void)stream.Next(); }).code() == ErrorCode::Cancelled);
}

void AQueryDoesNotStopItself() {
  // The source waits after its first row. That row is enough, but both functions have to see it first.
  for (const std::size_t threads : {1, 2, 4}) {
    auto runtime = MakeTestRuntime({threads, 1, 64 * MiB});
    Session session(runtime, 16 * MiB);
    Register(session, "acme_a");
    Register(session, "acme_b");
    session.RegisterQuery("t", session.FromSource(kX, [](const ScanRequest&) { return Waiting({5}); }));
    CHECK(Values(session.Sql("SELECT y FROM (SELECT acme_b(acme_a(x)) AS y FROM t) WHERE y > 0 LIMIT 1").Collect()) == Cells{5});
  }
}

// Counts the calls of the host that a runtime has made, and can hold back or refuse their threads.
class Observed final : public Executor {
 public:
  static inline std::atomic<int> calls{0}, allowed{0};  // `allowed` more calls get a thread.
  static inline std::atomic<ControlledCall*> hold{nullptr};  // The next thread takes long to start.
  static inline std::chrono::nanoseconds idle_time{};
  static inline Observed* last = nullptr;
  Observed() { last = this; }
  static std::shared_ptr<Runtime> Make(RuntimeOptions options, std::chrono::nanoseconds idle = std::chrono::seconds(2)) {
    calls = 0;
    allowed = 1'000'000;
    idle_time = idle;
    return detail::RuntimeAccess::Make(options, MakeTestExecutor,
                                       []() -> std::unique_ptr<Executor> { return std::make_unique<Observed>(); });
  }
  bool Submit(std::function<void()> task) override {
    ++calls;
    // As pthread_create() does when the process may have no more threads.
    if (--allowed < 0) throw std::system_error(EAGAIN, std::generic_category(), "no thread");
    if (auto* held = hold.exchange(nullptr))
      return threads_->Submit([held, task = std::move(task)] { (*held)(); task(); });
    return threads_->Submit(std::move(task));
  }
  std::size_t capacity() const noexcept override { return threads_->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return threads_->metadata_bytes(); }
  bool IsWorker() const noexcept override { return threads_->IsWorker(); }
  void Drain() override { threads_->Drain(); }
  void Close() override { threads_->Close(); }

 private:
  std::unique_ptr<Executor> threads_ = MakeWaitingThreads(idle_time);
};

void CheckIdle(Runtime& runtime) {
  const auto stats = runtime.stats();
  CHECK(stats.active_reserved_bytes == 0 && stats.working_live_bytes == 0 && stats.held_bytes == 0);
}

void ManySessionsWaitAtOnce() {
  constexpr int kSessions = 40;
  auto runtime = MakeTestRuntime({2, 1, 64 * MiB});
  // Each source gives its row only when all of them are inside their read.
  std::barrier together(kSessions);
  std::vector<std::unique_ptr<Session>> sessions;
  std::vector<ResultStream> streams;
  for (int64_t i = 0; i < kSessions; ++i) {
    sessions.push_back(std::make_unique<Session>(runtime, MiB));
    streams.push_back(sessions.back()->FromSource(std::make_shared<Source>(Cells{}, [&] { together.arrive_and_wait(); }))
                          .Select({CountRows().Alias("rows")}).Stream());
  }
  for (auto& stream : streams) CHECK(stream.Next()->num_rows() == 1);
  streams.clear();
  CheckIdle(*runtime);
}

void OrdinaryQueriesNeedNoSuchThread() {
  const auto directory = std::filesystem::canonical(std::filesystem::temp_directory_path());
  auto runtime = Observed::Make({2, 1, 64 * MiB, directory, 1ULL << 30});
  Session session(runtime, 192 << 10);
  SortWithFiles(session);
  CHECK(runtime->stats().total_spilled_bytes > 0 && Observed::calls == 0);
  Register(session, "acme_same");
  CHECK(session.Sql("SELECT acme_same(1::BIGINT)").Collect().num_rows() == 1 && Observed::calls == 1);
}

void ACancelWhileTheThreadStarts() {
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  Session session(runtime, 16 * MiB);
  bool opened = false;
  session.RegisterFunction("acme_same", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    opened = true;
    return std::make_shared<Function>();
  }});
  session.RegisterTable("t", Table::FromBatches(kX, {Row(7)}));
  ControlledCall start;
  Observed::hold = &start;
  auto stream = session.Sql("SELECT acme_same(x) FROM t").Stream();
  start.entered.wait();
  session.Cancel();
  start.release.count_down();
  CHECK(Fails([&] { (void)stream.Next(); }).code() == ErrorCode::Cancelled);
  CHECK(!opened);
  // The thread is free again.
  CHECK(Values(session.Sql("SELECT acme_same(x) FROM t").Collect()) == Cells{7});
}

// The query ends in other ways too while the thread starts. The call never begins, and the query keeps its result.
void AQueryEndsWhileTheThreadStarts() {
  enum class End { Finished, Error, OutputTaken };
  for (const auto end : {End::Finished, End::Error, End::OutputTaken}) {
    auto runtime = Observed::Make({1, 1, MiB});
    Session session(runtime, 4096);
    ControlledCall start;
    Observed::hold = &start;
    const auto held = std::make_shared<int>(0);
    bool called = false;
    auto query = detail::RuntimeAccess::Start(session, [&, held](detail::QueryState& state, std::size_t) {
      state.StartHostCall([&, held] { called = true; });
      if (end == End::Error) throw EngineError(ErrorCode::Type, "the query failed");
      return end == End::Finished ? detail::InvokeResult::Finished : detail::InvokeResult::Waiting;
    });
    start.entered.wait();
    if (end == End::OutputTaken) query->FinishOutput();
    while (!query->IsTerminal()) std::this_thread::yield();
    start.release.count_down();
    if (end == End::Error) CHECK(Fails([&] { query->Wait(); }).code() == ErrorCode::Type);
    else query->Wait();
    query.reset();
    CHECK(!called && held.use_count() == 1);
  }
}

// A query publishes its result, such as a file, after all of its other work. A call counts from the moment that somebody
// asks for its thread. Nothing else runs when it ends, so its thread has to see that the last step is due.
void AResultWaitsForTheCall() {
  auto runtime = Observed::Make({1, 1, MiB});
  Session session(runtime, 4096), other(runtime, 256 << 10);
  ControlledCall start;
  Observed::hold = &start;
  std::atomic<bool> called{false}, published{false}, early{false};
  auto query = detail::RuntimeAccess::Start(session, [&, asked = false](detail::QueryState& state, std::size_t index) mutable {
    if (published) return detail::InvokeResult::Finished;
    if (!std::exchange(asked, true)) {
      state.StartHostCall([&] { called = true; });
      state.StartPublish(index, [&] { early = !called; published = true; });
    }
    return detail::InvokeResult::Waiting;
  });
  start.entered.wait();
  // The only I/O worker and the only CPU worker have time for this, so they had time to publish.
  auto reads = detail::RuntimeAccess::Start(other, [asked = false](detail::QueryState& state, std::size_t index) mutable {
    if (std::exchange(asked, true)) return detail::InvokeResult::Finished;
    state.StartIO(index, [] {});
    return detail::InvokeResult::Waiting;
  });
  reads->Wait();
  CHECK(!published);
  start.release.count_down();
  query->Wait();
  CHECK(called && published && !early);
}

void WithoutAThreadTheQueryFails() {
  auto runtime = Observed::Make({4, 1, 64 * MiB});
  Session session(runtime, 32 * MiB);
  Register(session, "acme_same");
  // A join of 12 sources, which are all read at the same time.
  std::string join = "SELECT count(*) FROM s0";
  for (int i = 0; i < 12; ++i) {
    const auto name = "s" + std::to_string(i);
    session.RegisterQuery(name, session.FromSource(kX, [](const ScanRequest&) {
      return std::make_shared<Source>(Cells{1, 2}, [] {});
    }));
    if (i) join += " JOIN " + name + " ON " + name + ".x = s0.x";
  }
  CHECK(Values(session.Sql(join).Collect()) == Cells{2});
  const int needed = Observed::calls;
  CHECK(needed >= 24);
  for (const auto& sql : {join, std::string("SELECT acme_same(x) FROM s0")}) {
    for (int allowed = 0; allowed < (sql == join ? 24 : 3); allowed += sql == join ? Rounds(1, 5) : 1) {
      Observed::allowed = allowed;
      const auto error = Fails([&] { (void)session.Sql(sql).Collect(); });
      CHECK(error.code() == ErrorCode::ResourceLimit);
      const std::string text = error.what();
      CHECK(text.starts_with("cannot start a thread for a source or a function of the application: "));
      CHECK(text.ends_with(std::generic_category().message(EAGAIN)));
      CheckIdle(*runtime);
      // The next query tries again.
      Observed::allowed = 1'000'000;
      CHECK(Values(session.Sql("SELECT sum(acme_same(x)) FROM s0").Collect()) == Cells{3});
    }
  }
}

// A source that never ends. It notes how often it was asked, and does what the test says at each call.
class Endless final : public BatchSource {
 public:
  Endless(std::atomic<int>& calls, int rows, std::function<void(int)> at = [](int) {})
      : calls_(calls), batch_(FixtureBatch(kX, {Cells(rows, Cell(1))})), at_(std::move(at)) {}
  const Schema& schema() const override { return kX; }
  std::optional<Batch> Next() override { at_(calls_++); return batch_; }
  void RequestCancel() noexcept override { ++cancels; }
  std::atomic<int> cancels{0};

 private:
  std::atomic<int>& calls_;
  const Batch batch_;
  const std::function<void(int)> at_;
};
Query From(const Session& session, std::shared_ptr<BatchSource> source) {
  return session.FromSource(kX, [source = std::move(source)](const ScanRequest&) { return source; });
}

// Whatever the clock says, each call of a source counts as quick, or none does. Also without another query.
struct Quick {
  explicit Quick(bool all, bool beside_others = false) {
    settings.quick_call = all ? INT64_MAX : 0;
    settings.beside_others = beside_others;
  }
  ~Quick() { settings.quick_call = before, settings.beside_others = true; }
  detail::ReadAheadLimits& settings = detail::ReadAheadSettings();
  const int64_t before = settings.quick_call;
};

// While the calls are quick, a thread makes as many of them as the query has already taken. Otherwise each may wait, and
// has a hand-over of its own.
void QuickCallsStayOnOneThread() {
  for (const bool all : {true, false}) for (const bool stream : {false, true}) {
    const Quick quick(all);
    auto runtime = Observed::Make({2, 1, 64 * MiB});
    Session session(runtime, 32 * MiB);
    const auto source = From(session, std::make_shared<Source>(Cells(100, Cell(1)), [] {}));
    if (stream) {
      // The caller could stop this one early. It only gets no further ahead than the caller has got.
      auto rows = source.Select({Col("x").Add(Lit(int64_t{1}))}).Stream();
      int count = 0;
      while (rows.Next()) ++count;
      CHECK(count == 100);
    } else {
      CHECK(Values(source.Select({Col("x").Sum()}).Collect()) == Cells{100});
    }
    // One, one, two, four and so on, so it is mostly 8. Each time that a thread is held up at the wrong moment, it is one more.
    if (all) CHECK(Observed::calls < 50);
    else CHECK(Observed::calls == 101);
  }
}

// A query alone waits for each batch anyway. Beside another one that works, its source is asked ahead.
void OneQueryAloneAsksForOneBatch() {
  const Quick quick(true, true);
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  const auto calls = [&] {
    Session session(runtime, 16 * MiB);
    Observed::calls = 0;
    CHECK(Values(From(session, std::make_shared<Source>(Cells(100, Cell(1)), [] {})).Select({Col("x").Sum()}).Collect()) == Cells{100});
    return Observed::calls.load();
  };
  CHECK(calls() == 101);
  Session other(runtime, 16 * MiB);
  // It holds a worker until the end. Between two steps, it would not be at work for a moment.
  std::latch works(1), stop(1);
  const auto busy = detail::RuntimeAccess::Start(other, [&](detail::QueryState&, std::size_t) {
    works.count_down();
    stop.wait();
    return detail::InvokeResult::Finished;
  });
  works.wait();
  const int beside = calls();
  stop.count_down();
  busy->Wait();
  CHECK(beside < 50);  // As above.
}

// The caller gets the rows of all calls before, although the next one waits and nobody knew that it would.
void RowsDoNotWaitForTheNextCall() {
  const Quick quick(true);
  for (const std::size_t threads : {1, 4}) {
    auto runtime = Observed::Make({threads, 1, 64 * MiB});
    Session session(runtime, 32 * MiB);
    std::latch taken(1);
    auto stream = From(session, std::make_shared<Source>(Cells{1, 2, 3, 4, 5}, [&] { taken.wait(); })).Select({Col("x").Add(Lit(int64_t{1}))}).Stream();
    uint64_t rows = 0;
    while (rows < 5) rows += stream.Next()->num_rows();
    taken.count_down();
    CHECK(!stream.Next());
  }
}

// The caller stops taking rows. The source is asked for as many more as one step can take, and at first only for as many
// as were taken before.
void ASourceIsAskedOnlySoFarAhead() {
  const Quick quick(true);
  auto runtime = Observed::Make({4, 1, 256 * MiB});
  for (const int taken : {1, 5, 100}) {
    Session session(runtime, 128 * MiB);
    std::atomic<int> calls{0};
    auto stream = From(session, std::make_shared<Endless>(calls, 1000)).Select({Col("x").Add(Lit(int64_t{1}))}).Stream();
    for (int i = 0; i < taken; ++i) CHECK(stream.Next()->num_rows() == 1000);
    // Four contexts have a batch each, and so many wait in the queue of the stream.
    const int used = taken + 4 + 4;
    for (int i = 0; i < 1000; ++i) std::this_thread::yield();
    Observed::last->Drain();
    CHECK(calls <= used + std::min(used, 33));
  }
  // With one context, a reader that stops after its first batch has asked for one more.
  Session session(runtime, 128 * MiB);
  std::atomic<int> calls{0};
  auto stream = From(session, std::make_shared<Endless>(calls, 1000)).Stream({.max_contexts = 1});
  CHECK(stream.Next()->num_rows() == 1000);
  for (int i = 0; i < 1000; ++i) std::this_thread::yield();
  Observed::last->Drain();
  CHECK(calls <= 2);
}

// Where the order leaves two rows equal, `first` and `last` go by their places in the source. So the batches keep them,
// although one thread asks for many at once, some are empty, and several contexts take them.
void TiesGoByThePlaceInTheSource() {
  const Schema schema{{{"x", Type::Int64, false, {}}, {"t", Type::Int64, false, {}}}, {}};
  struct Numbered final : BatchSource {
    explicit Numbered(const Schema& s) : names(s) {}
    const Schema& schema() const override { return names; }
    std::optional<Batch> Next() override {
      if (batch == 400) return {};
      Cells x, t;
      // Every third batch is empty, and each value of `t` is that of many batches.
      if (batch % 3 != 1)
        for (int i = 0; i < 1 + batch % 4; ++i) x.emplace_back(rows++), t.emplace_back(int64_t{batch / 100});
      ++batch;
      return FixtureBatch(names, {x, t});
    }
    void RequestCancel() noexcept override {}
    const Schema names;
    int batch = 0;
    int64_t rows = 0;
  };
  auto runtime = Observed::Make({4, 1, 64 * MiB});
  for (const bool all : {false, true}) {
    const Quick quick(all);
    for (int round = 0; round < 10; ++round) {
      Session session(runtime, 32 * MiB);
      const auto source = std::make_shared<Numbered>(schema);
      session.RegisterQuery("s", session.FromSource(schema, [&](const ScanRequest&) { return source; }));
      const auto result = session.Sql("SELECT first(x ORDER BY t) AS a, last(x ORDER BY t) AS b, last(x ORDER BY t DESC) AS c FROM s").Collect();
      int64_t end_of_first = 0;  // The last row of the batches with the least `t`.
      for (int batch = 0; batch < 100; ++batch) end_of_first += batch % 3 != 1 ? 1 + batch % 4 : 0;
      CHECK(Values(result, 0) == Cells{0} && Values(result, 1) == Cells{source->rows - 1} && Values(result, 2) == Cells{end_of_first - 1});
    }
  }
}

// The reader stops, and then the source has nothing but empty batches. It is not asked for them for ever. Whether its thread
// is on its way at that moment depends on where they begin.
void EmptyBatchesCountToo() {
  const Quick quick(true);
  struct Emptied final : BatchSource {
    Emptied(int f, std::atomic<int>& c) : full(f), calls(c) {}
    const Schema& schema() const override { return kX; }
    std::optional<Batch> Next() override { return calls++ < full ? Row(1) : FixtureBatch(kX, {Cells{}}); }
    void RequestCancel() noexcept override {}
    const int full;
    std::atomic<int>& calls;
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  // Eight are taken, one waits for the reader, and one for that place.
  for (int full = 10; full < 20; ++full) {
    Session session(runtime, 32 * MiB);
    std::atomic<int> calls{0};
    auto stream = From(session, std::make_shared<Emptied>(full, calls)).Select({Col("x").Add(Lit(int64_t{1}))}).Stream({.max_contexts = 1});
    for (int i = 0; i < 8; ++i) CHECK(stream.Next()->num_rows() == 1);
    for (int i = 0; i < 1000; ++i) std::this_thread::yield();
    Observed::last->Drain();
    CHECK(calls <= 2 * 10);
  }
}

// Batches of one row that hold a large array. If each has an array of its own, few of them may wait, also if they share
// another buffer: texts of the same length can have the same offsets. If all are slices of the same array, they take no more
// memory than one of them.
void LargeArraysDoNotPileUp() {
  const Quick quick(true);
  enum class Kind { Own, Texts, Same };
  struct Large final : BatchSource {
    Large(Kind k, std::atomic<int>& c) : kind(k), names{{{"x", k == Kind::Texts ? Type::Utf8 : Type::Int64, false, {}}}, {}}, calls(c) {}
    const Schema& schema() const override { return names; }
    std::optional<Batch> Next() override {
      if (calls >= 100) return {};
      ++calls;
      const auto import = [&](auto values) { return detail::Buffer::Import(ledger, values, std::as_bytes(std::span(*values))); };
      if (kind != Kind::Same || !values) values = std::make_shared<std::vector<int64_t>>(4000, 0x6161616161616161);
      std::vector<detail::Column> columns;
      columns.emplace_back(import(values));
      if (kind == Kind::Texts) columns.back().offsets = import(offsets);
      else columns.back().offset = 3999;
      return detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger, 1 << 20), names, 1, columns);
    }
    void RequestCancel() noexcept override {}
    const Kind kind;
    const Schema names;
    std::atomic<int>& calls;
    std::shared_ptr<std::vector<int64_t>> values;
    const std::shared_ptr<std::vector<int32_t>> offsets = std::make_shared<std::vector<int32_t>>(std::initializer_list<int32_t>{0, 32000});
    std::shared_ptr<detail::MemoryLedger> ledger = std::make_shared<detail::MemoryLedger>();
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  for (const auto kind : {Kind::Own, Kind::Texts, Kind::Same}) {
    // A sixteenth of the memory limit is as much as two arrays.
    Session session(runtime, 1 * MiB);
    std::atomic<int> calls{0};
    const auto from = [&] {
      calls = 0;
      const auto source = std::make_shared<Large>(kind, calls);
      return session.FromSource(source->schema(), [source](const ScanRequest&) { return source; });
    };
    auto stream = from().Stream({.max_contexts = 1});
    for (int i = 0; i < 40; ++i) CHECK(stream.Next()->num_rows() == 1);
    for (int i = 0; i < 1000; ++i) std::this_thread::yield();
    Observed::last->Drain();
    if (kind != Kind::Same) CHECK(calls <= 40 + 2 + 3);
    stream.Close();
    Observed::calls = 0;
    CHECK(from().Collect().num_rows() == 100);
    if (kind == Kind::Same) CHECK(Observed::calls <= 20);  // Mostly 8, and more than 30 for arrays of their own.
  }
}

// Each C++ allocation after a batch was given can fail. If its rows go on the thread of the call, their release function
// waits until the source is cancelled. So the query has to know of the error by then, or there must be none.
void ABatchNeedsNoMemoryToWait() {
  const Quick quick(true);
  struct Failing final : BatchSource {
    Failing(int a, int n) : at(a), allocations(n) {}
    const Schema& schema() const override { return kX; }
    std::optional<Batch> Next() override {
      FailNewAfter(-1);
      if (calls == 40) return {};
      const std::shared_ptr<std::vector<int64_t>> values(new std::vector<int64_t>(1, 1), [this, caller = std::this_thread::get_id()](auto* data) {
        if (std::this_thread::get_id() == caller) { FailNewAfter(-1); cancelled.wait(); }
        delete data;
      });
      std::vector<detail::Column> columns;
      columns.emplace_back(detail::Buffer::Import(ledger, values, std::as_bytes(std::span(*values))));
      auto batch = detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger, 1 << 20), kX, 1, columns);
      if (calls++ == at) FailOneNewAfter(allocations);
      return batch;
    }
    void RequestCancel() noexcept override { cancelled.count_down(); }
    const int at, allocations;
    int calls = 0;
    std::latch cancelled{1};
    std::shared_ptr<detail::MemoryLedger> ledger = std::make_shared<detail::MemoryLedger>();
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  int failed = 0;
  for (const int at : {0, 1, 20}) {
    for (int allocations = 0; allocations < 6; ++allocations) {
      Session session(runtime, 32 * MiB);
      const auto source = std::make_shared<Failing>(at, allocations);
      try { CHECK(Values(From(session, source).Select({Col("x").Sum()}).Collect()) == Cells{40}); }
      catch (const std::bad_alloc&) { ++failed; }
      catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); ++failed; }
    }
  }
  CHECK(failed > 0);
}

// The error of a call that was made ahead comes after the rows of the calls before it, and reaches the caller as it is.
void AnErrorComesAfterTheRowsBeforeIt() {
  for (const bool all : {false, true}) {
    const Quick quick(all);
    auto runtime = Observed::Make({2, 1, 64 * MiB});
    for (const int fails : {0, 1, 2, 3, 7, 12, 40}) {
      Session session(runtime, 32 * MiB);
      std::atomic<int> calls{0};
      std::atomic<bool> failed{false};
      const auto source = std::make_shared<Endless>(calls, 1, [&](int call) {
        if (call == fails) { failed = true; throw std::out_of_range("the server is gone"); }
      });
      auto stream = From(session, source).Select({Col("x").Add(Lit(int64_t{1}))}).Stream({.max_contexts = 1});
      int rows = 0;
      try {
        for (;; ++rows) {
          // Often time enough for the source to get ahead of the caller, and to fail.
          for (int i = 0; i < 200 && !failed; ++i) std::this_thread::yield();
          CHECK(stream.Next()->num_rows() == 1);
        }
      } catch (const std::out_of_range& error) {
        CHECK(std::string(error.what()) == "the server is gone");
      }
      CHECK(rows == fails && calls == fails + 1);
    }
  }
}

// Between two calls that one thread makes, the query is cancelled. The source is told once and not asked again.
void ACancelEndsTheCalls() {
  const Quick quick(true);
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  for (const int at : {0, 1, 5, 50}) {
    Session session(runtime, 32 * MiB);
    std::atomic<int> calls{0};
    const auto source = std::make_shared<Endless>(calls, 1, [&](int call) { if (call == at) session.Cancel(); });
    const auto query = From(session, source).Select({Col("x").Sum()});
    CHECK(Fails([&] { (void)query.Collect(); }).code() == ErrorCode::Cancelled);
    CHECK(calls == at + 1 && source->cancels == 1);
    CheckIdle(*runtime);
  }
}

// Of a C stream, everything is released once, also batches that nobody has taken.
void AStreamIsReleasedOnce() {
  const Quick quick(true);
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  for (const int taken : {0, 1, 20}) {
    const auto counts = std::make_shared<CCounts>();
    {
      Session session(runtime, 32 * MiB);
      ArrowArrayStream input{
          [](ArrowArrayStream* s, ArrowSchema* out) { ProduceSchema(out, *static_cast<std::shared_ptr<CCounts>*>(s->private_data)); return 0; },
          [](ArrowArrayStream* s, ArrowArray* out) {
            const auto& counts = *static_cast<std::shared_ptr<CCounts>*>(s->private_data);
            ++counts->pulls;
            ProduceArray(out, counts);
            return 0;
          },
          [](ArrowArrayStream*) -> const char* { return nullptr; },
          [](ArrowArrayStream* s) {
            const std::unique_ptr<std::shared_ptr<CCounts>> counts(static_cast<std::shared_ptr<CCounts>*>(s->private_data));
            ++(*counts)->streams;
            s->release = nullptr;
          },
          new std::shared_ptr<CCounts>(counts)};
      const auto query = session.FromSource(ImportStream(&input));
      auto stream = query.Stream();
      for (int i = 0; i < taken; ++i) CHECK(stream.Next()->num_rows() > 0);
      for (int i = 0; i < 200; ++i) std::this_thread::yield();
      stream.Close();
    }
    CHECK(counts->streams == 1 && counts->arrays == counts->pulls);
    CheckIdle(*runtime);
  }
}

// A query that can end early asks as if each call took long.
void ALimitAsksForNoMoreRows() {
  for (const std::string sql : {"SELECT x FROM s LIMIT 5", "SELECT x + 1 AS x FROM s WHERE x = 1 LIMIT 5",
                                "SELECT sum(x) FROM (SELECT x FROM s LIMIT 5)", "SELECT DISTINCT x FROM s LIMIT 1"}) {
    int most[2]{};
    for (const bool all : {false, true}) {
      const Quick quick(all);
      auto runtime = Observed::Make({1, 1, 64 * MiB});
      for (int i = 0; i < 20; ++i) {
        Session session(runtime, 32 * MiB);
        std::atomic<int> calls{0};
        session.RegisterQuery("s", From(session, std::make_shared<Endless>(calls, 1)));
        (void)session.Sql(sql).Collect({.max_contexts = 1});
        most[all] = std::max<int>(most[all], calls);
      }
    }
    CHECK(most[true] == most[false] && most[true] <= 6);
  }
}

void ALongUnionOfSources() {
  constexpr int kSources = Rounds(2'000, 400);
  auto runtime = Observed::Make({4, 1, 256 * MiB});
  Session session(runtime, 128 * MiB);
  std::atomic<int> ended{0};
  std::vector<Query> sources;
  for (int i = 0; i < kSources; ++i) {
    sources.push_back(session.FromSource(kX, [&ended](const ScanRequest&) {
      return std::make_shared<Source>(Cells{1}, [&ended] { ++ended; });
    }));
  }
  const auto sum = detail::UnionAllInOrder(sources).Select({Col("x").Sum()});
  CHECK(Values(sum.Collect()) == Cells{kSources});
  CHECK(ended == kSources);
  // The limit of the system is met in the middle.
  Observed::allowed = kSources;
  CHECK(Fails([&] { (void)sum.Collect(); }).code() == ErrorCode::ResourceLimit);
  CheckIdle(*runtime);
}

// A source whose destructor does what the test says.
struct Ending : Source {
  Ending(std::function<void()> then, std::function<void()> end) : Source({}, std::move(then)), end(std::move(end)) {}
  ~Ending() override { end(); }
  const std::function<void()> end;
};

// The thread of a call cleans up when its query waited only for that. The destructor of a source can wait there, and
// others need threads meanwhile.
void ACleanupThatWaitsKeepsOnlyItsThread() {
  auto runtime = MakeTestRuntime({1, 1, 64 * MiB});
  Session session(runtime, 16 * MiB), other(runtime, 16 * MiB);
  Register(other, "acme_same");
  other.RegisterTable("t", Table::FromBatches(kX, {Row(7)}));
  ControlledCall call, destroyed;
  auto stream = session.FromSource(std::make_shared<Ending>([&] { call(); }, [&] { destroyed(); })).Stream();
  call.entered.wait();
  // The only CPU worker runs this after the step that made the call. Before that, it could be the one that cleans up.
  CHECK(Values(other.Sql("SELECT x FROM t").Collect()) == Cells{7});
  session.Cancel();
  call.release.count_down();
  destroyed.entered.wait();
  CHECK(Values(other.Sql("SELECT acme_same(x) FROM t").Collect()) == Cells{7});
  destroyed.release.count_down();
  CHECK(Fails([&] { (void)stream.Next(); }).code() == ErrorCode::Cancelled);
}

// Another query waits for somebody to run its cancel hook. If the thread did that first, a CPU worker or an I/O worker
// would get the cleanup of its own query.
void ACleanupComesBeforeThoseOfOthers() {
  auto runtime = MakeTestRuntime({1, 1, 64 * MiB});
  Session first(runtime, 16 * MiB), session(runtime, 16 * MiB), last(runtime, 16 * MiB);
  std::latch destroyed{1}, cancelled{1}, over{1};
  auto hooked = detail::RuntimeAccess::Start(first, [](detail::QueryState&, std::size_t) {
    return detail::InvokeResult::Waiting;
  }, {}, [&] { destroyed.wait(); });
  ControlledCall call;
  std::thread::id caller, destroyer;
  auto stream = session.FromSource(std::make_shared<Ending>([&] {
    caller = std::this_thread::get_id();
    call();
    // A read that returns wakes its query, and that gives the hook to the I/O worker already.
    throw EngineError(ErrorCode::Cancelled, "the read was cancelled");
  }, [&] {
    destroyer = std::this_thread::get_id();
    destroyed.count_down();
  })).Stream();
  call.entered.wait();
  session.Cancel();
  // On the only CPU worker, which has no time for the hook then.
  auto busy = detail::RuntimeAccess::Start(last, [&](detail::QueryState&, std::size_t) {
    first.Cancel();
    cancelled.count_down();
    over.wait();
    return detail::InvokeResult::Finished;
  });
  cancelled.wait();
  call.release.count_down();
  destroyed.wait();
  over.count_down();
  busy->Wait();
  CHECK(Fails([&] { hooked->Wait(); }).code() == ErrorCode::Cancelled);
  CHECK(Fails([&] { (void)stream.Next(); }).code() == ErrorCode::Cancelled);
  CHECK(caller == destroyer);
}

// After a call that fails, its thread runs the cancel hook and then the cleanup. In between, the only CPU worker ends one
// task after the other, and each time it looks for a cleanup.
void ACallThatFailsCleansUpItself() {
  auto runtime = MakeTestRuntime({1, 1, 64 * MiB});
  Session other(runtime, 16 * MiB);
  const auto small = [&] {
    detail::RuntimeAccess::Start(other, [](detail::QueryState&, std::size_t) { return detail::InvokeResult::Finished; })->Wait();
  };
  std::atomic<bool> stop{false};
  std::thread busy([&] { while (!stop) small(); });
  int elsewhere = 0;
  for (int i = 0; i < 500; ++i) {
    ControlledCall call;
    std::thread::id caller, destroyer;
    std::optional<Session> session(std::in_place, runtime, 16 * MiB);
    auto stream = session->FromSource(std::make_shared<Ending>([&] {
      caller = std::this_thread::get_id();
      call();
      throw EngineError(ErrorCode::Type, "the read failed");
    }, [&] { destroyer = std::this_thread::get_id(); })).Stream();
    call.entered.wait();
    small();  // The step that made the call is over then.
    call.release.count_down();
    CHECK(Fails([&] { (void)stream.Next(); }).code() == ErrorCode::Type);
    session.reset();  // The query is over after that.
    elsewhere += caller != destroyer;
  }
  stop = true;
  busy.join();
  CHECK(elsewhere == 0);
}

// Runs `body` when the thread that called Set() ends, in the destructor of a thread-local object of the host.
struct AtThreadEnd {
  ~AtThreadEnd() { if (body) body(); }
  static void Set(std::function<void()> body) {
    static thread_local AtThreadEnd end;
    end.body = std::move(body);
  }
  std::function<void()> body;
};

// A thread that ends is still one of its runtime: whatever the host does there with Quixote does not wait for it.
void ThreadLocalObjectsOfTheHost() {
  enum class Use { StartsAQuery, ClosesASession, DropsTheRuntime };
  for (const auto use : {Use::StartsAQuery, Use::ClosesASession, Use::DropsTheRuntime}) {
    // Without idle time each thread ends after its call. With it, the end of the runtime ends the thread.
    for (const auto idle : {std::chrono::hours(0), std::chrono::hours(1)}) {
      if (idle.count() && use == Use::DropsTheRuntime) continue;  // Then this thread would own the runtime itself.
      std::latch ended{1};
      std::optional<ErrorCode> waited;
      auto runtime = Observed::Make({2, 1, 64 * MiB}, idle);
      auto session = std::make_shared<Session>(runtime, 16 * MiB);
      auto inner = std::make_shared<Session>(runtime, 16 * MiB);
      session->FromSource(std::make_shared<Source>(Cells{1}, [&, runtime, inner] {
        AtThreadEnd::Set([&, use, runtime = runtime, inner = inner]() mutable {
          if (use == Use::StartsAQuery) {
            // It must not wait here. A stream is started and dropped, unless the runtime is closed already.
            try {
              const auto query = inner->FromTable(Table::FromBatches(kX, {Row(1)}));
              auto stream = query.Stream();
              try { (void)stream.Next(); } catch (const EngineError& error) { waited = error.code(); }
            } catch (const EngineError& error) { waited = error.code(); }
          }
          inner.reset();
          runtime.reset();
          ended.count_down();
        });
      })).Collect();
      inner.reset();
      const std::weak_ptr<Runtime> alive = runtime;
      if (idle.count()) {
        // Close() ends the thread and waits for that.
        session->Close();
        runtime->Close();
        CHECK(ended.try_wait());
      }
      session.reset();
      runtime.reset();
      ended.wait();
      CHECK(alive.expired());
      CHECK(waited == (use == Use::StartsAQuery ? std::optional(ErrorCode::Invalid) : std::nullopt));
    }
  }
}

#ifndef _WIN32
// The child has none of the threads, neither the idle ones nor those that wait in a source. Three threads use the waiting
// threads of the runtime all the time, so one of them often holds their lock when the process forks.
void AForkedChildEnds() {
  for (const bool waits : {false, true}) {  // A query that runs keeps the runtime in the child.
    auto runtime = Observed::Make({2, 1, 64 * MiB}, std::chrono::hours(1));
    auto session = std::make_unique<Session>(runtime, 16 * MiB);
    auto reached = std::make_shared<std::latch>(1);
    std::optional<ResultStream> stream;
    if (waits) {
      stream = session->FromSource(Waiting({}, reached)).Stream();
      reached->wait();
    }
    std::atomic<bool> stop{false};
    std::latch begun{3};
    std::vector<std::thread> busy;
    for (int i = 0; i < 3; ++i) {
      busy.emplace_back([&, threads = Observed::last] {
        begun.count_down();
        while (!stop) {
          std::latch done{1};
          (void)threads->Submit([&] { done.count_down(); });
          done.wait();
        }
      });
    }
    begun.wait();
    bool ended = true;
    for (int i = 0; i < Rounds(40, 8) && ended; ++i) {
      const auto child = fork();
      if (child == 0) {
        alarm(10);
        stream.reset();
        session.reset();
        runtime->Close();
        runtime.reset();
        _exit(0);
      }
      int status = 0;
      ended = child > 0 && waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0;
    }
    stop = true;
    for (auto& thread : busy) thread.join();
    CHECK(ended);
    session->Cancel();
    if (stream) CHECK(Fails([&] { (void)stream->Next(); }).code() == ErrorCode::Cancelled);
  }
}
#endif

void NoTaskWaitsForAnother() {
  auto threads = MakeWaitingThreads(std::chrono::hours(1));
  std::latch together{20};
  for (int round = 0; round < 2; ++round) {
    for (int i = 0; i < 10; ++i) CHECK(threads->Submit([&] { together.arrive_and_wait(); }));
    // The second ten come while the first ten wait, and let them go.
  }
  threads->Drain();
}

// A thread that has just finished takes a task that was given to another one. None gets lost on the way or waits behind
// one that is at work.
void TasksMoveBetweenThreads() {
  auto threads = MakeWaitingThreads(std::chrono::hours(1));
  constexpr int kRounds = 200, kTogether = 6, kQuick = 5;
  std::atomic<int> quick{0};
  for (int round = 0; round < kRounds; ++round) {
    std::latch together{kTogether};
    for (int i = 0; i < kTogether; ++i) {
      for (int q = 0; q < kQuick; ++q) CHECK(threads->Submit([&] { ++quick; }));
      CHECK(threads->Submit([&] { together.arrive_and_wait(); }));
    }
    threads->Drain();
  }
  CHECK(quick == kRounds * kTogether * kQuick);
}

// If the system gives no more threads, tasks stand in line for those that are there.
void TasksStandInLineWithoutMoreThreads() {
  auto threads = MakeWaitingThreads(std::chrono::hours(1), 2);
  for (int round = 0; round < 2; ++round) {
    ControlledCall first, second;
    CHECK(threads->Submit([&] { first(); }) && threads->Submit([&] { second(); }));
    first.entered.wait();
    second.entered.wait();
    std::latch ran{10};
    for (int i = 0; i < 10; ++i) CHECK(threads->Submit([&] { ran.count_down(); }));
    CHECK(!ran.try_wait());
    first.release.count_down();
    ran.wait();
    second.release.count_down();
    threads->Drain();
  }
  // Many tasks at once meet the limit while the first threads are being made.
  for (int round = 0; round < 50; ++round) {
    auto few = MakeWaitingThreads(std::chrono::nanoseconds(round % 2 ? 0 : 1'000'000'000), 1 + round % 3);
    std::atomic<int> count{0};
    {
      std::vector<std::jthread> callers;
      for (int c = 0; c < 8; ++c)
        callers.emplace_back([&] { for (int i = 0; i < 20; ++i) CHECK(few->Submit([&] { ++count; })); });
    }
    few->Drain();
    CHECK(count == 160);
  }
  // Only without any thread does a task fail.
  auto none = MakeWaitingThreads(std::chrono::hours(1), 0);
  bool failed = false;
  try { (void)none->Submit([] {}); }
  catch (const std::system_error&) { failed = true; }
  CHECK(failed);
  none->Drain();
}

// The same for queries. Each source and function waits for its turn.
void QueriesShareTheThreadsThatThereAre() {
  auto runtime = detail::RuntimeAccess::Make({4, 1, 64 * MiB}, MakeTestExecutor,
                                             [] { return MakeWaitingThreads(std::chrono::hours(1), 2); });
  {
    std::vector<std::jthread> users;
    std::atomic<int> right{0};
    for (int u = 0; u < 12; ++u) {
      users.emplace_back([&] {
        Session session(runtime, 4 * MiB);
        Register(session, "acme_same");
        session.RegisterQuery("s", session.FromSource(kX, [](const ScanRequest&) { return std::make_shared<Source>(Cells{1, 2, 3}, [] {}); }));
        right += Values(session.Sql("SELECT sum(acme_same(x)) FROM s").Collect()) == Cells{6};
      });
    }
    users.clear();
    CHECK(right == 12);
  }
  CheckIdle(*runtime);
}

void OneThreadTakesWhatOneCanDo() {
  // After a burst, single tasks go to one thread. The others get none, so they would end after their idle time.
  auto threads = MakeWaitingThreads(std::chrono::hours(1));
  std::latch together{8};
  for (int i = 0; i < 8; ++i) (void)threads->Submit([&] { together.arrive_and_wait(); });
  threads->Drain();
  std::set<std::thread::id> used;
  for (int i = 0; i < 20; ++i) {
    (void)threads->Submit([&] { used.insert(std::this_thread::get_id()); });
    threads->Drain();
  }
  CHECK(used.size() == 1);
}

void IdleThreadsEnd() {
  // Eight threads each, since all tasks run at the same time.
  std::latch brief_together{8}, lasting_together{8}, ended{8};
  std::atomic<int> closed{0};
  {
    auto brief = MakeWaitingThreads(std::chrono::nanoseconds(0)), lasting = MakeWaitingThreads(std::chrono::hours(1));
    for (int i = 0; i < 8; ++i) {
      (void)brief->Submit([&] {
        AtThreadEnd::Set([&] { ended.count_down(); });
        brief_together.arrive_and_wait();
      });
      (void)lasting->Submit([&] {
        AtThreadEnd::Set([&] { ++closed; });
        lasting_together.arrive_and_wait();
      });
    }
    ended.wait();
    lasting->Drain();
    CHECK(closed == 0);
  }
  // The end of the object ends the others, and waits for them.
  CHECK(closed == 8);
}

#ifndef _WIN32
// A thread-local object of the host can wait in its destructor. The threads that end later do not wait for that thread.
// Not on Windows, where this hangs: these objects are destroyed under the loader lock of the process, and without that
// lock no thread can start or end.
void AThreadThatCannotEndStopsNoOther() {
  auto threads = MakeWaitingThreads(std::chrono::nanoseconds(0));
  ControlledCall first;
  (void)threads->Submit([&] { AtThreadEnd::Set([&] { first(); }); });
  first.entered.wait();
  std::latch together{3}, ended{3};  // Three threads, since the tasks run at the same time.
  for (int i = 0; i < 3; ++i) {
    (void)threads->Submit([&] {
      AtThreadEnd::Set([&] { ended.count_down(); });
      together.arrive_and_wait();
    });
  }
  ended.wait();
  first.release.count_down();
}
#endif

void ATaskWithoutMemoryLeavesTheRestAlone() {
  auto threads = MakeWaitingThreads(std::chrono::hours(1));
  bool ran = false;
  for (int call = 0; !ran; ++call) {
    const auto held = std::make_shared<int>(0);
    const std::function<void()> task = [&ran, held, padding = std::array<char, 64>{}] { ran = !padding[0]; };
    FailOneNewAfter(call);
    try { (void)threads->Submit(task); }
    catch (const std::bad_alloc&) {}
    FailNewAfter(-1);
    threads->Drain();
    CHECK(held.use_count() == 2);  // Here and in `task`.
    CHECK(call < 20);
  }
}
// A source fills the same memory for each batch, and gives the query a new one made from it. It waits until the memory is
// free again. That is so when the call that let go of it is over.
void ASourceReusesItsMemory() {
  struct Reuses final : BatchSource {
    const Schema& schema() const override { return kX; }
    std::optional<Batch> Next() override {
      if (calls++ == 100) return {};
      released.acquire();
      const std::shared_ptr<int64_t> value(&memory, [this](auto*) { released.release(); });
      std::vector<detail::Column> columns;
      columns.emplace_back(detail::Buffer::Import(ledger, value, std::as_bytes(std::span(value.get(), 1))));
      (void)detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger, 1 << 20), kX, 1, columns);
      return Row(1);
    }
    void RequestCancel() noexcept override {}
    int64_t memory = 1;
    int calls = 0;
    std::counting_semaphore<> released{1};
    std::shared_ptr<detail::MemoryLedger> ledger = std::make_shared<detail::MemoryLedger>();
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  for (const bool all : {false, true}) {
    const Quick quick(all);
    Session session(runtime, 32 * MiB);
    CHECK(Values(From(session, std::make_shared<Reuses>()).Select({Col("x").Sum()}).Collect()) == Cells{100});
  }
}

// Until the query knows that a call has failed, its contexts still come by: the other sources wake them all the time. None
// may call the source again. It has ended, and that would pass for the end of its rows. Without that rule, about every
// fifth run makes such a call.
void NobodyCallsASourceThatHasFailed() {
  auto runtime = Observed::Make({4, 1, 64 * MiB});
  for (int run = 0; run < 200; ++run) {
    Session session(runtime, 32 * MiB);
    std::atomic<int> calls{0};
    // Not opened by the query, so that each call gets here.
    session.RegisterQuery("a", session.FromSource(std::make_shared<Endless>(calls, 1, [](int call) {
      if (call) throw std::out_of_range("the server is gone");
    })));
    std::string sql = "SELECT a.x FROM range(10) AS r JOIN a ON a.x = r.range";
    for (const std::string name : {"b", "c", "d", "e", "f", "g"}) {
      session.RegisterQuery(name, session.FromSource(std::make_shared<Source>(Cells(50, Cell(2)), [] {})));
      sql += " JOIN " + name + " ON " + name + ".x = r.range";
    }
    bool failed = false;
    try { (void)session.Sql(sql).Collect(); }
    catch (const std::out_of_range&) { failed = true; }
    CHECK(failed);
    CHECK(calls == 2);
  }
}

// The same within one call, which can be one of a function too.
void ACallWaitsForItsOwnMemory() {
  const auto lets_go_and_waits = [] {
    std::latch gone{1};
    {
      const std::shared_ptr<int64_t> value(new int64_t(1), [&](auto* data) { gone.count_down(); delete data; });
      const auto memory = detail::Buffer::Import(std::make_shared<detail::MemoryLedger>(), value, std::as_bytes(std::span(value.get(), 1)));
    }
    gone.wait();
  };
  struct Waits final : BatchSource {
    explicit Waits(std::function<void()> body) : body(std::move(body)) {}
    const Schema& schema() const override { return kX; }
    std::optional<Batch> Next() override {
      body();
      if (calls++ == 20) return {};
      return Row(1);
    }
    void RequestCancel() noexcept override {}
    const std::function<void()> body;
    int calls = 0;
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  Session session(runtime, 32 * MiB);
  session.RegisterFunction("acme_waits", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<Function>(lets_go_and_waits); }});
  session.RegisterQuery("t", From(session, std::make_shared<Waits>(lets_go_and_waits)));
  CHECK(Values(session.Sql("SELECT CAST(sum(acme_waits(x)) AS BIGINT) AS n FROM t").Collect()) == Cells{20});
}

// A source can also keep memory until it is destroyed, which the engine does at the end of the read. That is no call of the
// application: the query has to know of the end before a release function runs, which can wait for the result.
void AResultComesBeforeTheMemoryOfItsSource() {
  struct Keeps final : BatchSource {
    explicit Keeps(std::function<void()> release)
        : value(new int64_t(1), [release = std::move(release)](auto* data) { release(); delete data; }),
          memory(detail::Buffer::Import(std::make_shared<detail::MemoryLedger>(), value, std::as_bytes(std::span(value.get(), 1)))) {
      value.reset();
    }
    const Schema& schema() const override { return kX; }
    std::optional<Batch> Next() override { return calls++ < 3 ? std::optional(Row(1)) : std::nullopt; }
    void RequestCancel() noexcept override {}
    std::shared_ptr<int64_t> value;
    const detail::Buffer memory;
    int calls = 0;
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  Session session(runtime, 32 * MiB);
  const auto check = [&](const Query& query, int64_t sum, std::latch& received) {
    auto stream = query.Select({Col("x").Sum()}).Stream();
    CHECK(Values(Table::FromBatches(stream.schema(), {*stream.Next()})) == Cells{sum});
    received.count_down();
    CHECK(!stream.Next());
  };
  {
    std::latch received{1};
    check(session.FromSource(kX, [&](const ScanRequest&) { return std::make_shared<Keeps>([&] { received.wait(); }); }), 3, received);
  }
  // Memory that goes with a C stream: with the table in it, which our own export drops at the end, or when it is released.
  for (const bool in_the_table : {true, false}) {
    struct Stream { ArrowArrayStream rows{}; detail::Buffer memory; };
    std::latch received{1};
    auto stream = std::make_unique<Stream>();
    std::shared_ptr<int64_t> value(new int64_t(7), [&](auto* data) { received.wait(); delete data; });
    stream->memory = detail::Buffer::Import(std::make_shared<detail::MemoryLedger>(), value, std::as_bytes(std::span(value.get(), 1)));
    std::vector<detail::Column> columns;
    columns.emplace_back(stream->memory);
    ExportTable(in_the_table ? Table::FromBatches(kX, {detail::MakeBatch(std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 20), kX, 1, columns)})
                             : Table::FromBatches(kX, {Row(7)}), &stream->rows);
    columns.clear();
    if (in_the_table) stream->memory = {};
    value.reset();
    ArrowArrayStream input{
        [](ArrowArrayStream* s, ArrowSchema* out) { auto& rows = static_cast<Stream*>(s->private_data)->rows; return rows.get_schema(&rows, out); },
        [](ArrowArrayStream* s, ArrowArray* out) { auto& rows = static_cast<Stream*>(s->private_data)->rows; return rows.get_next(&rows, out); },
        [](ArrowArrayStream*) -> const char* { return nullptr; },
        [](ArrowArrayStream* s) {
          const std::unique_ptr<Stream> stream(static_cast<Stream*>(s->private_data));
          stream->rows.release(&stream->rows);
          s->release = nullptr;
        },
        stream.release()};
    check(session.FromSource(ImportStream(&input)), 7, received);
  }
}

// A batch does not have the schema that the source had, or the source throws while it holds one. Its release function waits
// until the source is cancelled.
void AnErrorIsToldFirst(bool throws) {
  struct Changing final : BatchSource {
    Changing(int a, bool t) : at(a), throws(t) {}
    const Schema& schema() const override { return kX; }
    std::optional<Batch> Next() override {
      const bool wrong = calls++ == at;
      const std::shared_ptr<std::vector<int64_t>> values(new std::vector<int64_t>(1, 1), [this, wrong](auto* data) { if (wrong) cancelled.wait(); delete data; });
      std::vector<detail::Column> columns;
      columns.emplace_back(detail::Buffer::Import(ledger, values, std::as_bytes(std::span(*values))));
      if (wrong && throws) throw EngineError(ErrorCode::Type, "a broken row");
      return detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger, 1 << 20), wrong ? other : kX, 1, columns);
    }
    void RequestCancel() noexcept override { cancelled.count_down(); }
    const Schema other{{{"y", Type::Int64, false, {}}}, {}};
    const int at;
    const bool throws;
    int calls = 0;
    std::latch cancelled{1};
    std::shared_ptr<detail::MemoryLedger> ledger = std::make_shared<detail::MemoryLedger>();
  };
  auto runtime = Observed::Make({2, 1, 64 * MiB});
  for (const bool all : {false, true}) for (const int at : {0, 1, 5, 30}) {
    const Quick quick(all);
    Session session(runtime, 32 * MiB);
    CHECK(Fails([&] { (void)session.FromSource(std::make_shared<Changing>(at, throws)).Select({Col("x").Sum()}).Collect(); }).code() == ErrorCode::Type);
  }
}

}  // namespace

int main(int count, char** names) {
  const EndIfStuck watch(std::chrono::seconds(80));  // Four threads for twenty seconds.
  const std::vector<std::pair<std::string, void (*)()>> tests = {
      {"sessions", AWaitingSourceStopsNoOtherSession},
      {"itself", AQueryDoesNotStopItself},
      {"many", ManySessionsWaitAtOnce},
      {"ordinary", OrdinaryQueriesNeedNoSuchThread},
      {"cancel", ACancelWhileTheThreadStarts},
      {"starting", AQueryEndsWhileTheThreadStarts},
      {"publish", AResultWaitsForTheCall},
      {"refused", WithoutAThreadTheQueryFails},
      {"quick", QuickCallsStayOnOneThread},
      {"alone", OneQueryAloneAsksForOneBatch},
      {"rows first", RowsDoNotWaitForTheNextCall},
      {"ahead", ASourceIsAskedOnlySoFarAhead},
      {"limit", ALimitAsksForNoMoreRows},
      {"ties", TiesGoByThePlaceInTheSource},
      {"empty", EmptyBatchesCountToo},
      {"large", LargeArraysDoNotPileUp},
      {"no memory", ABatchNeedsNoMemoryToWait},
      {"changed", [] { AnErrorIsToldFirst(false); }},
      {"throws", [] { AnErrorIsToldFirst(true); }},
      {"reuses", ASourceReusesItsMemory},
      {"failed", NobodyCallsASourceThatHasFailed},
      {"waits for itself", ACallWaitsForItsOwnMemory},
      {"result first", AResultComesBeforeTheMemoryOfItsSource},
      {"errors", AnErrorComesAfterTheRowsBeforeIt},
      {"calls end", ACancelEndsTheCalls},
      {"released", AStreamIsReleasedOnce},
      {"union", ALongUnionOfSources},
      {"cleanup", ACleanupThatWaitsKeepsOnlyItsThread},
      {"order", ACleanupComesBeforeThoseOfOthers},
      {"fails", ACallThatFailsCleansUpItself},
      {"thread_local", ThreadLocalObjectsOfTheHost},
#ifndef _WIN32
      {"fork", AForkedChildEnds},
#endif
      {"tasks", NoTaskWaitsForAnother},
      {"moving", TasksMoveBetweenThreads},
      {"in line", TasksStandInLineWithoutMoreThreads},
      {"queries in line", QueriesShareTheThreadsThatThereAre},
      {"one", OneThreadTakesWhatOneCanDo},
      {"idle", IdleThreadsEnd},
#ifndef _WIN32
      {"stuck", AThreadThatCannotEndStopsNoOther},
#endif
      {"memory", ATaskWithoutMemoryLeavesTheRestAlone},
  };
  try {
    for (const auto& [name, test] : tests) {
      if (count > 1 && name != names[1]) continue;
      std::cerr << name << std::endl;
      test();
    }
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
