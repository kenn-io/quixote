// SPDX-License-Identifier: MIT
#include "run_test.h"
#include "runtime_factory.h"
#include <atomic>
#include <iostream>
#include <future>
#include <latch>
#include <thread>
#include <utility>
#include "array_fixture.h"
#include "controlled_source.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "query.h"

using namespace quixote;
using namespace std::chrono_literals;

void WorkerCannotConsumeAnExternalCollection() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 65536);
  auto batch = FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{7}});
  auto collection = detail::QueryAccess::StartCollect(
      session.FromTable(Table::FromBatches(batch.schema(), {batch})));
  CHECK(collection.WaitFor(1s));
  struct Source final : BatchSource {
    Source(detail::Collection& collection, Batch batch)
        : collection(collection), batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (std::exchange(read, true)) return {};
      try { collection.Finish(); }
      catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      return batch;
    }
    void RequestCancel() noexcept override {}
    detail::Collection& collection;
    Batch batch;
    bool read = false, rejected = false;
  };
  auto source = std::make_shared<Source>(collection, batch);
  CHECK(Values(session.FromSource(source).Collect()) == std::vector<Cell>{7});
  CHECK(source->rejected);
  CHECK(collection.WaitFor(1s));
  std::optional<Table> result;
  try { result.emplace(collection.Finish()); }
  catch (const EngineError&) {}
  CHECK(result.has_value());
  CHECK(Values(*result) == std::vector<Cell>{7});
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void NestedCollectionRejectsBeforeWaiting() {
  struct Child final : BatchSource {
    explicit Child(Batch batch) : batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      ++calls;
      return std::exchange(read, true) ? std::nullopt : std::optional(batch);
    }
    void RequestCancel() noexcept override {}
    Batch batch;
    bool read = false;
    std::atomic<int> calls{0};
  };
  struct Parent final : BatchSource {
    Parent(Query child, Batch batch) : child(std::move(child)), batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (std::exchange(read, true)) return {};
      entered.count_down();
      bool invalid = false;
      try { child.Collect(); }
      catch (const EngineError& error) { invalid = error.code() == ErrorCode::Invalid; }
      returned.set_value(invalid);
      return batch;
    }
    void RequestCancel() noexcept override {}
    Query child;
    Batch batch;
    bool read = false;
    std::latch entered{1};
    std::promise<bool> returned;
  };
  std::vector<bool> prompt, untouched;
  for (std::size_t io : {1, 2}) {
    auto runtime = MakeTestRuntime({1, io, 4 << 20});
    Session session(runtime, 65536), other(runtime, 65536);
    auto batch = FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{7}});
    auto child = std::make_shared<Child>(batch);
    auto query = other.FromSource(child);
    auto parent = std::make_shared<Parent>(query, batch);
    auto rejected = parent->returned.get_future();
    std::packaged_task<Table()> collect([&] { return session.FromSource(parent).Collect(); });
    auto result = collect.get_future();
    std::jthread caller(std::move(collect));
    parent->entered.wait();
    const bool ready = rejected.wait_for(1s) == std::future_status::ready;
    // Release the old single-worker cycle before asserting or joining.
    other.Cancel();
    caller.join();
    CHECK(rejected.get());
    CHECK(Values(result.get()) == std::vector<Cell>{7});
    prompt.push_back(ready);
    untouched.push_back(child->calls == 0);
    std::cerr << "nested collection: io=" << io << " prompt=" << ready
              << " child_reads=" << child->calls << '\n';
    if (ready && child->calls == 0) {
      CHECK(Values(query.Collect()) == std::vector<Cell>{7});
      CHECK(child->calls == 2);
    }
    CHECK(runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
  CHECK(prompt == (std::vector<bool>{true, true}));
  CHECK(untouched == (std::vector<bool>{true, true}));
}

const Schema kX{{{"x", Type::Int64, false, {}}}, {}};

// A source that a test writes in place.
struct Scripted final : BatchSource {
  explicit Scripted(std::function<std::optional<Batch>()> next, std::function<void()> cancel = {})
      : next(std::move(next)), cancel(std::move(cancel)) {}
  const Schema& schema() const override { return kX; }
  std::optional<Batch> Next() override { return next(); }
  void RequestCancel() noexcept override { if (cancel) cancel(); }
  ~Scripted() override { if (destroyed) destroyed(); }
  std::function<std::optional<Batch>()> next;
  std::function<void()> cancel, destroyed;
  // What the source owns. The engine destroys it with the source.
  std::shared_ptr<Session> session;
  std::optional<ResultStream> stream;
};
std::shared_ptr<Scripted> OneRow() {
  return std::make_shared<Scripted>([read = false]() mutable {
    return std::exchange(read, true) ? std::nullopt : std::optional(FixtureBatch(kX, {{7}}));
  });
}

// Host code that a worker runs can start a stream and drop it. The query must end by itself.
void WorkerDropsAStreamItStarted() {
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20), all(runtime, 4 << 20);
  // The host holds a lock while it drops the stream, and takes it when it hears of the cancel.
  std::mutex mutex;
  std::latch reading{1};
  const auto endless = session.FromSource(std::make_shared<Scripted>(
      [&, read = false]() mutable {
        if (!std::exchange(read, true)) reading.count_down();
        return FixtureBatch(kX, {{7}});
      },
      [&] { std::lock_guard lock(mutex); }));
  const auto parent = std::make_shared<Scripted>([&, read = false]() mutable -> std::optional<Batch> {
    if (std::exchange(read, true)) return {};
    std::optional<ResultStream> stream = endless.Stream();
    reading.wait();
    std::lock_guard lock(mutex);
    stream.reset();
    return FixtureBatch(kX, {{7}});
  });
  CHECK(Values(session.FromSource(parent).Collect()) == std::vector<Cell>{7});
  // This query needs all the memory. It waits until the dropped one has given its part back.
  const auto table = Table::FromBatches(kX, {FixtureBatch(kX, {{7}})});
  CHECK(Values(all.FromTable(table).Sort({{"x"}}).Collect()) == std::vector<Cell>{7});
}

// A source can own its session. When the caller has dropped everything but the stream, the worker
// that destroys the source destroys the session too.
void WorkerDestroysTheSessionOfItsSource() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  auto source = OneRow();
  source->session = std::make_shared<Session>(runtime, 1 << 20);
  const std::weak_ptr<Session> session = source->session;
  auto stream = source->session->FromSource(source).Stream();
  source.reset();
  runtime.reset();
  const auto first = stream.Next();
  CHECK(first && Values(Table::FromBatches(kX, {*first})) == std::vector<Cell>{7});
  CHECK(!stream.Next());
  CHECK(session.expired());
}

// The same without a stream of the caller. Then the worker destroys the runtime as well, whose end
// it cannot wait for: it is one of its threads.
void WorkerDestroysTheRuntime() {
  std::weak_ptr<detail::MemoryLedger> ledger;  // The last thing that a runtime gives up.
  const auto call = std::make_shared<ControlledCall>();  // The worker can use it longer than this test waits.
  {
    auto runtime = MakeTestRuntime({1, 1, 4 << 20});
    auto source = std::make_shared<Scripted>([] { return std::nullopt; });
    source->session = std::make_shared<Session>(runtime, 1 << 20);
    ledger = detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(*source->session));
    source->next = [call, source = source.get()]() -> std::optional<Batch> {
      (*call)();
      source->stream.reset();
      return {};
    };
    auto stream = source->session->FromSource(source).Stream();
    call->entered.wait();
    source->stream.emplace(std::move(stream));
  }
  CHECK(!ledger.expired());
  call->release.count_down();
  while (!ledger.expired()) std::this_thread::yield();
}

// Lets a test wait between the end of a CPU task and the end of what the task holds.
class SlowToForget final : public detail::Executor {
 public:
  static inline std::atomic<ControlledCall*> gate{nullptr};  // A task sets this for itself.
  static std::unique_ptr<Executor> Make(std::size_t workers) { return std::make_unique<SlowToForget>(workers); }
  explicit SlowToForget(std::size_t workers) : pool_(MakeTestExecutor(workers)) {}
  bool Submit(std::function<void()> body) override {
    return pool_->Submit([body = std::move(body)]() mutable {
      body();
      if (auto* const own = gate.exchange(nullptr)) (*own)();
      body = {};
    });
  }
  std::size_t capacity() const noexcept override { return pool_->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + pool_->metadata_bytes(); }
  bool IsWorker() const noexcept override { return pool_->IsWorker(); }
  void Drain() override { pool_->Drain(); }
  void Close() override { pool_->Close(); }

 private:
  std::unique_ptr<Executor> pool_;
};

// A query keeps the exception that it failed with. If its caller is faster, the worker destroys both after
// the end of its task. The exception of the host can own a stream.
void WorkerDropsTheStreamOfAnException() {
  auto runtime = detail::RuntimeAccess::Make({1, 2, 4 << 20}, SlowToForget::Make);
  Session session(runtime, 1 << 20);
  // The cancel of the stream needs the lock that the host holds while it drops the stream.
  std::mutex mutex;
  ControlledCall call, forget;
  // It also frees a result under that lock, which wakes the runtime.
  struct Owner {
    std::mutex& mutex;
    std::optional<ResultStream> stream;
    std::optional<Table> result;
    ~Owner() {
      std::lock_guard lock(mutex);
      stream.reset();
      result.reset();
    }
  };
  struct HostError : std::runtime_error {
    explicit HostError(std::shared_ptr<Owner> owner) : runtime_error("host"), owner(std::move(owner)) {}
    std::shared_ptr<Owner> owner;
  };
  auto owner = std::make_shared<Owner>(mutex, session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { call(); return {}; },
      [&] {
        std::lock_guard lock(mutex);
        call.release.count_down();
      })).Stream(), session.FromSource(OneRow()).Sort({{"x"}}).Collect());
  CHECK(runtime->stats().held_bytes > 0);
  const std::weak_ptr<Owner> alive = owner;
  call.entered.wait();
  // The start must be over when the task ends. Otherwise the cleanup is left to the only CPU worker, which
  // this test holds.
  std::latch started{1};
  auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState&, std::size_t) -> detail::InvokeResult {
    started.wait();
    SlowToForget::gate = &forget;
    throw HostError(std::move(owner));
  });
  started.count_down();
  bool failed = false;
  try { query->Wait(); }
  catch (const HostError&) { failed = true; }
  CHECK(failed);
  forget.entered.wait();
  query.reset();
  CHECK(!alive.expired());
  forget.release.count_down();
  call.release.wait();  // Hangs if nobody delivers the cancel, or if the worker does it under the lock.
  CHECK(alive.expired());
}

// A query has failed already when a second read of it throws. Nobody gets that exception, so the worker
// destroys it, and with it a stream.
void WorkerDropsTheStreamOfASecondException() {
  auto runtime = MakeTestRuntime({1, 3, 4 << 20});
  Session session(runtime, 1 << 20);
  std::latch connected{1}, reading{1}, failed{1}, released{1};
  struct HostError : std::runtime_error {
    explicit HostError(ResultStream stream)
        : runtime_error("second"), stream(std::make_shared<ResultStream>(std::move(stream))) {}
    std::shared_ptr<ResultStream> stream;
  };
  std::optional<ResultStream> stream = session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { connected.count_down(); released.wait(); return {}; },
      [&] { released.count_down(); })).Stream();
  connected.wait();
  bool started[2]{};
  auto query = detail::RuntimeAccess::Start(session, [&](detail::QueryState& state, std::size_t context) {
    if (std::exchange(started[context], true)) return detail::InvokeResult::Waiting;
    state.StartHostCall([&, context] {
      if (context == 0) {
        reading.wait();
        throw std::runtime_error("first");
      }
      reading.count_down();
      failed.wait();
      throw HostError(*std::exchange(stream, std::nullopt));
    });
    return detail::InvokeResult::Waiting;
  }, {}, [&] { failed.count_down(); }, 2);
  released.wait();  // Hangs if the stream goes while the runtime is locked.
  std::string error;
  try { query->Wait(); }
  catch (const std::exception& e) { error = e.what(); }
  CHECK(error == "first");
}

// The session has the result of a query, and frees it. That wakes the runtime while the host still
// holds a lock around the destructor, which it also takes when it hears of the cancel.
void DroppedSessionFreesItsTablesUnderALock() {
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  std::mutex mutex;
  auto dropped = std::make_shared<Session>(runtime, 1 << 20);
  dropped->RegisterTable("result", dropped->FromSource(OneRow()).Sort({{"x"}}).Collect());
  CHECK(runtime->stats().held_bytes > 0);
  ControlledCall call;
  auto stream = dropped->FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { call(); return {}; },
      [&] {
        std::lock_guard lock(mutex);
        call.release.count_down();
      })).Stream();
  call.entered.wait();
  const auto host = std::make_shared<Scripted>([&, read = false]() mutable -> std::optional<Batch> {
    if (std::exchange(read, true)) return {};
    std::lock_guard lock(mutex);
    dropped.reset();
    return FixtureBatch(kX, {{7}});
  });
  CHECK(Values(session.FromSource(host).Collect()) == std::vector<Cell>{7});
  std::optional<ErrorCode> code;
  try { (void)stream.Next(); }
  catch (const EngineError& error) { code = error.code(); }
  CHECK(code == ErrorCode::Cancelled);
}

// The session destroys its functions. What they own can take long, here until the cancel of a query comes.
void DroppedSessionCancelsBeforeItFreesItsFunctions() {
  auto runtime = MakeTestRuntime({1, 3, 8 << 20});
  Session session(runtime, 1 << 20);
  std::latch connected{1}, released{1};
  struct Slow {
    std::latch& released;
    ~Slow() { released.wait(); }
  };
  auto dropped = std::make_shared<Session>(runtime, 1 << 20);
  dropped->RegisterFunction("acme_slow", {{Type::Int64}, Type::Int64,
                            [slow = std::shared_ptr<Slow>(new Slow{released})](const CallRequest&) {
                              return std::shared_ptr<FunctionEvaluator>();
                            }});
  auto stream = dropped->FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { connected.count_down(); released.wait(); return {}; },
      [&] { released.count_down(); })).Stream();
  connected.wait();
  const auto host = std::make_shared<Scripted>([&, read = false]() mutable -> std::optional<Batch> {
    if (std::exchange(read, true)) return {};
    dropped.reset();
    return FixtureBatch(kX, {{7}});
  });
  CHECK(Values(session.FromSource(host).Collect()) == std::vector<Cell>{7});
}

// One thread drops the session of a query while another drops its stream. Each of them passes over the
// query then. The session frees a result after that, which wakes the runtime under the lock of the host.
void TwoThreadsDropTheSameQuery() {
  auto runtime = MakeTestRuntime({1, 3, 8 << 20});
  Session session(runtime, 1 << 20);
  std::mutex mutex;
  std::latch ready{2}, go{1}, closing{1}, stream_dropped{1}, session_dropped{1}, busy{1}, idle{1};
  auto dropped = std::make_shared<Session>(runtime, 1 << 20);
  dropped->RegisterTable("result", dropped->FromSource(OneRow()).Sort({{"x"}}).Collect());
  // The session gives up its functions before its tables. In between, the other thread drops the stream.
  struct Gate {
    std::latch &closing, &open;
    ~Gate() { closing.count_down(); open.wait(); }
  };
  dropped->RegisterFunction("acme_gate", {{Type::Int64}, Type::Int64,
                            [gate = std::shared_ptr<Gate>(new Gate{closing, stream_dropped})](const CallRequest&) {
                              return std::shared_ptr<FunctionEvaluator>();
                            }});
  ControlledCall call;
  std::optional<ResultStream> stream = dropped->FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { call(); return {}; },
      [&] {
        std::lock_guard lock(mutex);
        call.release.count_down();
      })).Stream();
  call.entered.wait();
  auto first = session.FromSource(std::make_shared<Scripted>([&]() -> std::optional<Batch> {
    ready.count_down();
    go.wait();
    {
      std::lock_guard lock(mutex);
      dropped.reset();
    }
    session_dropped.count_down();
    return {};
  })).Stream();
  auto second = session.FromSource(std::make_shared<Scripted>([&]() -> std::optional<Batch> {
    ready.count_down();
    closing.wait();
    stream.reset();
    stream_dropped.count_down();
    session_dropped.wait();  // Outside of this call, this thread could deliver the cancel.
    return {};
  })).Stream();
  ready.wait();
  // No CPU worker can deliver the cancel meanwhile.
  auto blocker = detail::RuntimeAccess::Start(session, [&](detail::QueryState&, std::size_t) {
    busy.count_down();
    idle.wait();
    return detail::InvokeResult::Finished;
  });
  busy.wait();
  go.count_down();
  session_dropped.wait();
  idle.count_down();
  CHECK(!first.Next() && !second.Next());
  blocker->Wait();
  runtime->Close();  // Hangs if nobody delivered the cancel.
}

// A query that waits for memory has no worker. The thread that closes its stream cleans it up.
void CallerDestroysTheSessionOfAQuery() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session all(runtime, 4 << 20);
  ControlledCall call;
  auto running = all.FromSource(std::make_shared<Scripted>([&]() -> std::optional<Batch> { call(); return {}; })).Stream();
  call.entered.wait();
  auto source = OneRow();
  source->session = std::make_shared<Session>(runtime, 1 << 20);
  const std::weak_ptr<Session> session = source->session;
  auto waiting = source->session->FromSource(source).Stream();
  source.reset();
  CHECK(!session.expired());
  waiting.Close();
  CHECK(session.expired());
  call.release.count_down();
  CHECK(!running.Next());
}

// The query of the stream ends only after the call that drops it.
void RequestCancelDropsItsOwnStream() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  ControlledCall call;
  auto source = std::make_shared<Scripted>([&]() -> std::optional<Batch> { call(); return {}; });
  source->cancel = [&call, source = source.get()] {
    source->stream.reset();
    call.release.count_down();
  };
  auto stream = session.FromSource(source).Stream();
  call.entered.wait();
  source->stream.emplace(std::move(stream));
  session.Cancel();
  session.Close();  // Another thread can run RequestCancel(), so this waits for it.
  CHECK(!source->stream);
}

// The host drops a stream and goes on with something that only the cancel of that stream ends, such as
// waiting for the connection that its source holds.
void CancelOfADroppedStreamDoesNotWaitForTheHost() {
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  std::latch connected{1}, released{1};
  const auto child = session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { connected.count_down(); released.wait(); return {}; },
      [&] { released.count_down(); }));
  const auto parent = std::make_shared<Scripted>([&, read = false]() mutable -> std::optional<Batch> {
    if (std::exchange(read, true)) return {};
    std::optional<ResultStream> stream = child.Stream();
    connected.wait();
    stream.reset();
    released.wait();
    return FixtureBatch(kX, {{7}});
  });
  CHECK(Values(session.FromSource(parent).Collect()) == std::vector<Cell>{7});
}

// The same in the destructor of a source, which the only CPU worker can run.
void CancelOfADroppedStreamDoesNotWaitForADestructor() {
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  std::latch connected{1}, released{1};
  std::optional<ResultStream> stream = session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { connected.count_down(); released.wait(); return {}; },
      [&] { released.count_down(); })).Stream();
  connected.wait();
  auto source = OneRow();
  source->destroyed = [&] {
    stream.reset();
    released.wait();
  };
  auto query = session.FromSource(std::exchange(source, nullptr));
  auto rows = query.Stream();
  query = session.FromTable(Table::FromBatches(kX, {}));  // The stream is the last to hold the source.
  CHECK(rows.Next() && !rows.Next());
  CHECK(!stream);
}

// The only CPU worker calls a cancel hook that waits for the cancel of the stream. So that one must not queue
// up behind it.
void CancelOfADroppedStreamDoesNotQueueBehindAHook() {
  auto runtime = MakeTestRuntime({1, 3, 4 << 20});
  Session session(runtime, 1 << 20);
  std::latch connected{1}, reading{1}, hooking{1}, released{1};
  std::optional<ResultStream> stream = session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { connected.count_down(); released.wait(); return {}; },
      [&] { released.count_down(); })).Stream();
  connected.wait();
  auto parent = session.FromSource(std::make_shared<Scripted>([&]() -> std::optional<Batch> {
    reading.count_down();
    hooking.wait();
    stream.reset();
    return {};
  })).Stream();
  reading.wait();
  auto query = detail::RuntimeAccess::Start(session, [](detail::QueryState&, std::size_t) {
    return detail::InvokeResult::Cancelled;
  }, {}, [&] {
    hooking.count_down();
    released.wait();
  });
  released.wait();
  CHECK(!parent.Next());
  std::optional<ErrorCode> code;
  try { query->Wait(); }
  catch (const EngineError& error) { code = error.code(); }
  CHECK(code == ErrorCode::Cancelled);
}

// A caller can be the last to hold a failed query while it cleans it up. The error of the query can own a
// stream, whose cancel needs a lock that the host holds while it drops the stream.
void CallerDropsTheStreamOfAnException() {
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 4 << 20), small(runtime, 1 << 20);
  std::mutex mutex;
  ControlledCall call;
  struct HostError : std::runtime_error {
    HostError(std::mutex& mutex, ResultStream stream)
        : runtime_error("host"), owned(std::make_shared<Owned>(mutex, std::move(stream))) {}
    struct Owned {
      std::mutex& mutex;
      std::optional<ResultStream> stream;
      ~Owned() {
        std::lock_guard lock(mutex);
        stream.reset();
      }
    };
    std::shared_ptr<Owned> owned;
  };
  auto stream = session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { call(); return {}; },
      [&] {
        std::lock_guard lock(mutex);
        call.release.count_down();
      })).Stream();
  call.entered.wait();
  // The stream has all the memory, so this one has no task, and the call that ends it also cleans it up.
  auto query = detail::RuntimeAccess::Start(small, [](detail::QueryState&, std::size_t) {
    return detail::InvokeResult::Finished;
  });
  std::exception_ptr error;
  try { throw HostError(mutex, std::move(stream)); }
  catch (...) { error = std::current_exception(); }
  auto& last = *query;
  query.reset();
  last.Fail(std::exchange(error, nullptr));  // In libc++ and on Windows, a move only copies it.
  call.release.wait();  // Hangs if this thread called the hook under the lock.
}

// A write that has published its file drops a cancel that came too late. That error can own a stream too.
void PublishingDropsTheStreamOfACancel() {
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20);
  struct HostCancel : EngineError {
    explicit HostCancel(ResultStream stream)
        : EngineError(ErrorCode::Cancelled, "host"), stream(std::make_shared<ResultStream>(std::move(stream))) {}
    std::shared_ptr<ResultStream> stream;
  };
  std::latch connected{1}, released{1};
  auto stream = session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { connected.count_down(); released.wait(); return {}; },
      [&] { released.count_down(); })).Stream();
  connected.wait();
  auto query = detail::RuntimeAccess::Start(session, [](detail::QueryState&, std::size_t) {
    return detail::InvokeResult::Waiting;
  });
  std::exception_ptr error;
  try { throw HostCancel(std::move(stream)); }
  catch (...) { error = std::current_exception(); }
  query->Fail(std::exchange(error, nullptr));
  query->MarkPublished();  // Hangs if the stream goes while the runtime is locked.
  released.wait();
  query->Wait();
}

// Such a call would wait for itself. It fails on every thread, not only on a worker.
void RequestCancelMayNotWait() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  ControlledCall call;
  std::atomic<int> refused{0};
  std::optional<ResultStream> stream;
  const auto refuses = [&](auto wait) {
    try { wait(); }
    catch (const EngineError& error) { refused += error.code() == ErrorCode::Invalid; }
  };
  stream.emplace(session.FromSource(std::make_shared<Scripted>(
      [&]() -> std::optional<Batch> { call(); return {}; },
      [&] {
        refuses([&] { stream->Close(); });
        refuses([&] { (void)stream->Next(); });
        refuses([&] { session.Close(); });
        call.release.count_down();
      })).Stream());
  call.entered.wait();
  session.Cancel();
  session.Close();
  CHECK(refused == 3);
}

class GatedSource : public BatchSource {
 public:
  explicit GatedSource(bool fail) : fail_(fail), batch_(FixtureBatch(
      Schema{{{"x", Type::Int64, false, {}}}, {}}, {{5, 9}})) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    ++calls;
    gate();
    if (fail_) throw EngineError(ErrorCode::IO, "late producer failure");
    return batch_;
  }
  void RequestCancel() noexcept override { ++cancels; }
  ControlledCall gate;
  std::atomic<int> calls{0}, cancels{0};
 private:
  bool fail_;
  Batch batch_;
};

void CancellationReadinessWaitsForSettlement(bool late_failure) {
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536), other(runtime, 65536);
  auto source = std::make_shared<GatedSource>(late_failure);
  auto stream = session.FromSource(source).Stream();
  source->gate.entered.wait();
  session.Cancel();
  // A ready terminal pull must not hide an unbounded drain inside Next().
  const bool prematurely_ready = stream.WaitFor(0ms);
  auto input = FixtureBatch(source->schema(), {{3}});
  auto independent = other.FromTable(Table::FromBatches(source->schema(), {input})).Collect();
  source->gate.release.count_down();
  CHECK(stream.WaitFor(1s));
  bool cancelled = false;
  try { stream.Next(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && source->calls == 1 && source->cancels == 1);
  CHECK(Values(independent) == std::vector<Cell>{3});
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(!prematurely_ready);
}

class FailingSource : public BatchSource {
 public:
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    ++calls;
    throw EngineError(ErrorCode::IO, "first producer failure");
  }
  void RequestCancel() noexcept override {
    if (++cancels == 1) failed.count_down();
  }
  std::latch failed{1};
  std::atomic<int> calls{0}, cancels{0};
 private:
  const Schema schema_{{{"x", Type::Int64, false, {}}}, {}};
};

void FailureWinsBeforeLaterCancellation() {
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536);
  auto source = std::make_shared<FailingSource>();
  auto stream = session.FromSource(source).Stream();
  source->failed.wait();  // Runtime recorded failure before invoking cancellation.
  session.Cancel();
  bool original = false;
  try { stream.Next(); }
  catch (const EngineError& error) {
    original = error.code() == ErrorCode::IO && std::string(error.what()) == "first producer failure";
  }
  CHECK(original && source->calls == 1 && source->cancels == 1);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

class RepeatingSource : public BatchSource {
 public:
  RepeatingSource() : batch_(FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{5, 9}})) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override { ++calls; return batch_; }
  void RequestCancel() noexcept override { ++cancels; }
  std::atomic<int> calls{0}, cancels{0};
 private:
  Batch batch_;
};

void FullSinkLeavesCpuAvailableAndCloseKeepsDeliveredOutput() {
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536), other(runtime, 65536);
  auto source = std::make_shared<RepeatingSource>();
  auto stream = session.FromSource(source).Select({Col("x").Add(Lit(int64_t{1})).Alias("x")}).Stream();
  auto retained = stream.Next();
  CHECK(retained && stream.WaitFor(1s));  // Leave the second output slot full.
  auto input = FixtureBatch(source->schema(), {{3}});
  auto completed = other.FromTable(Table::FromBatches(source->schema(), {input})).Collect();
  CHECK(Values(completed) == std::vector<Cell>{3});
  CHECK(source->calls == 2);
  stream.Close();
  session.Cancel();  // Completion won for the already-returned independent result.
  CHECK(source->calls == 2 && source->cancels == 1);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(Values(Table::FromBatches(retained->schema(), {*retained})) == (std::vector<Cell>{6, 10}));
  retained.reset();
  // The independent result also owns descriptors; its values remain valid.
  CHECK(Values(completed) == std::vector<Cell>{3});
}

void SourceRequestCancelAtMostOnce() {
  struct CountingSource final : BatchSource {
    CountingSource(Batch batch, bool unblock_on_cancel)
        : batch_(std::move(batch)), unblock_on_cancel_(unblock_on_cancel) {}
    const Schema& schema() const override { return batch_.schema(); }
    std::optional<Batch> Next() override {
      std::unique_lock lock(mutex_);
      if (!sent_) {
        sent_ = true;
        return batch_;
      }
      cv_.wait(lock, [&] { return released_ || (unblock_on_cancel_ && cancels_ > 0); });
      return std::nullopt;
    }
    void RequestCancel() noexcept override {
      std::lock_guard lock(mutex_);
      ++cancels_;
      cv_.notify_all();
    }
    bool WaitCancelled() {
      std::unique_lock lock(mutex_);
      return cv_.wait_for(lock, 5s, [&] { return cancels_ > 0; });
    }
    void Release() {
      std::lock_guard lock(mutex_);
      released_ = true;
      cv_.notify_all();
    }
    int cancels() {
      std::lock_guard lock(mutex_);
      return cancels_;
    }
    Batch batch_;
    bool unblock_on_cancel_, sent_ = false, released_ = false;
    int cancels_ = 0;
    std::mutex mutex_;
    std::condition_variable cv_;
  };

  auto runtime = MakeTestRuntime({4, 1, 8 << 20});
  const auto batch = FixtureBatch(kX, {{1, 2, 3}});

  // 1. Multiple downstream LIMIT stages stopping the same upstream BatchSource stage.
  const auto up = [](const Query& q) { return q.Select({Col("x").Add(Lit(int64_t{1})).Alias("x")}); };
  for (int form = 0; form < 3; ++form) {
    Session session(runtime, 2 << 20);
    auto source = std::make_shared<CountingSource>(batch, true);
    const auto rows = session.FromSource(source);
    auto q = form == 0 ? up(rows.Limit(3)).Limit(1)
           : form == 1 ? up(up(rows.Limit(3)).Limit(2)).Limit(1)
                       : rows.Limit(10).GroupBy({Col("x")}, {}).Limit(2).GroupBy({Col("x")}, {}).Limit(1);
    auto table = q.Collect();
    CHECK(table.num_rows() == 1);
    CHECK(source->cancels() == 1);
  }
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);

  // 2. Downstream LIMIT stops the source, then session.Cancel() runs the cancel hook while Next() is still blocked.
  {
    Session session(runtime, 2 << 20);
    auto source = std::make_shared<CountingSource>(batch, false);
    auto stream = session.FromSource(source).Limit(10).GroupBy({Col("x")}, {}).Limit(1).Stream();
    CHECK(source->WaitCancelled());
    session.Cancel();
    source->Release();
    try {
      while (stream.Next()) {}
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Cancelled);
    }
    stream.Close();
    CHECK(source->cancels() == 1);
  }
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

int main() {
  try {
    RUN(WorkerCannotConsumeAnExternalCollection());
    RUN(NestedCollectionRejectsBeforeWaiting());
    RUN(WorkerDropsAStreamItStarted());
    RUN(WorkerDestroysTheSessionOfItsSource());
    RUN(WorkerDestroysTheRuntime());
    RUN(WorkerDropsTheStreamOfAnException());
    RUN(WorkerDropsTheStreamOfASecondException());
    RUN(DroppedSessionFreesItsTablesUnderALock());
    RUN(DroppedSessionCancelsBeforeItFreesItsFunctions());
    RUN(TwoThreadsDropTheSameQuery());
    RUN(CallerDestroysTheSessionOfAQuery());
    RUN(RequestCancelDropsItsOwnStream());
    RUN(CancelOfADroppedStreamDoesNotWaitForTheHost());
    RUN(CancelOfADroppedStreamDoesNotWaitForADestructor());
    RUN(CancelOfADroppedStreamDoesNotQueueBehindAHook());
    RUN(CallerDropsTheStreamOfAnException());
    RUN(PublishingDropsTheStreamOfACancel());
    RUN(RequestCancelMayNotWait());
    RUN(CancellationReadinessWaitsForSettlement(false));
    RUN(CancellationReadinessWaitsForSettlement(true));
    RUN(FailureWinsBeforeLaterCancellation());
    RUN(FullSinkLeavesCpuAvailableAndCloseKeepsDeliveredOutput());
    RUN(SourceRequestCancelAtMostOnce());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
