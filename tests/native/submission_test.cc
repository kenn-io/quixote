// SPDX-License-Identifier: MIT
#include <atomic>
#include <array>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

#include "check.h"
#include "memory.h"
#include "runtime.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "quixote/error.h"

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

namespace {
enum class Mode { BeforeAccept, AfterAccept, Reject, Throw, ForeignThrow };
struct Control {
  std::atomic<bool> armed{false};
  Mode mode = Mode::BeforeAccept;
  std::latch entered{1}, release{1};
  Executor* delegate = nullptr;
  std::function<void()> error_cleanup;
};
Control* current;
struct Release {
  explicit Release(const std::function<void()>& action) : action(action) {}
  std::function<void()> action;
  ~Release() { action(); }
};
struct OwnedBadAlloc : std::bad_alloc {
  explicit OwnedBadAlloc(const std::function<void()>& action)
      : owner(std::make_shared<Release>(action)) {}
  std::shared_ptr<Release> owner;
};

class PausedSubmission final : public Executor {
 public:
  explicit PausedSubmission(std::size_t count) : pool_(MakeTestExecutor(count)), control_(*current) {
    control_.delegate = pool_.get();
  }
  bool Submit(std::function<void()> body) override {
    std::unique_lock lock(submit_mutex_);
    if (!control_.armed.exchange(false)) return pool_->Submit(std::move(body));
    bool accepted = false;
    if (control_.mode == Mode::AfterAccept) {
      accepted = pool_->Submit(std::move(body));
      lock.unlock();
    }
    control_.entered.count_down();
    control_.release.wait();
    if (control_.mode == Mode::Reject) return false;
    if (control_.mode == Mode::Throw) throw std::bad_alloc();
    if (control_.mode == Mode::ForeignThrow) throw OwnedBadAlloc(control_.error_cleanup);
    return control_.mode == Mode::AfterAccept ? accepted : pool_->Submit(std::move(body));
  }
  std::size_t capacity() const noexcept override { return pool_->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + pool_->metadata_bytes(); }
  bool IsWorker() const noexcept override { return pool_->IsWorker(); }
  void Drain() override { pool_->Drain(); }
  void Close() override { pool_->Close(); }
 private:
  std::unique_ptr<Executor> pool_;
  Control& control_;
  std::mutex submit_mutex_;
};
std::unique_ptr<Executor> MakeCpu(std::size_t count) {
  return std::make_unique<PausedSubmission>(count);
}

void Cancellation(Mode mode) {
  Control control;
  current = &control;
  control.mode = mode;
  auto runtime = RuntimeAccess::Make({1, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 4096);
  std::atomic<bool> error_released{false};
  control.error_cleanup = [&] {
    auto other = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
    other->Wait();
    error_released = true;
  };
  std::atomic<unsigned> calls{0};
  auto query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    return ++calls == 1 ? InvokeResult::Waiting : InvokeResult::Finished;
  });
  control.delegate->Drain();
  control.armed = true;
  std::thread wake([&] { query->Wake(); });
  control.entered.wait();
  std::promise<void> cancelled;
  auto result = cancelled.get_future();
  std::thread cancel([&] { session.Cancel(); cancelled.set_value(); });
  const bool cancel_progressed = result.wait_for(2s) == std::future_status::ready;
  control.release.count_down();
  wake.join();
  cancel.join();
  bool cancelled_error = false;
  try { query->Wait(); }
  catch (const EngineError& error) { cancelled_error = error.code() == ErrorCode::Cancelled; }
  auto next = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  next->Wait();
  runtime->Close();
  CHECK(cancel_progressed);
  CHECK(cancelled_error && calls == 1);
  if (mode == Mode::ForeignThrow) CHECK(error_released);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void EarlyCompletion() {
  Control control;
  current = &control;
  control.mode = Mode::AfterAccept;
  auto runtime = RuntimeAccess::Make({1, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 4096);
  auto owner = std::make_shared<int>(73);
  std::weak_ptr<int> weak = owner;
  unsigned calls = 0;
  auto query = RuntimeAccess::Start(session, [&, owned = owner](QueryState&, std::size_t) {
    CHECK(*owned == 73);
    return ++calls == 1 ? InvokeResult::Waiting : InvokeResult::Finished;
  });
  owner.reset();
  control.delegate->Drain();
  control.armed = true;
  std::thread wake([&] { query->Wake(); });
  control.entered.wait();
  control.delegate->Drain();
  const bool finished_during_submit = query->WaitFor(0ms);
  const bool owner_during_submit = !weak.expired();
  control.release.count_down();
  wake.join();
  query->Wait();
  runtime->Close();
  CHECK(!finished_during_submit && owner_during_submit);
  CHECK(calls == 2 && weak.expired());
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

// A query is cancelled while a caller that woke it still hands over a task. That caller finds the
// query without tasks and with a hook that is due, but the wake can come under a lock that the hook needs.
void HandoverLeavesTheHookToOthers() {
  Control control;
  current = &control;
  control.mode = Mode::AfterAccept;
  auto runtime = RuntimeAccess::Make({1, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 4096);
  const auto idle = [](QueryState&, std::size_t) { return InvokeResult::Waiting; };
  std::latch busy(1), free(1);
  std::atomic<std::thread::id> ran{};
  auto first = RuntimeAccess::Start(session, idle, {}, [&] { busy.count_down(); free.wait(); });
  auto query = RuntimeAccess::Start(session, idle, {}, [&] { ran = std::this_thread::get_id(); });
  control.delegate->Drain();
  control.armed = true;
  std::thread wake([&] { query->Wake(); });
  control.entered.wait();
  control.delegate->Drain();
  std::thread cancel([&] { session.Cancel(); });
  busy.wait();
  control.release.count_down();
  const auto waker = wake.get_id();
  wake.join();
  free.count_down();
  cancel.join();
  for (auto& state : {first, query}) {
    bool cancelled = false;
    try { state->Wait(); }
    catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
    CHECK(cancelled);
  }
  runtime->Close();
  CHECK(ran.load() != std::thread::id() && ran.load() != waker);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

// A query is refused when another one hands out its memory, and the CPU task that shall clean it up cannot
// start. Then an I/O worker does it. If all of them are busy, the next one that ends its task does.
void CleanupThatCannotBeHandedOverIsNotLost(Mode mode, bool io_busy) {
  constexpr uint64_t kMiB = 1 << 20;
  Control control;
  current = &control;
  control.mode = mode;
  auto runtime = RuntimeAccess::Make({1, 1, 8 * kMiB}, MakeCpu);
  Session session(runtime, 6 * kMiB);
  Buffer held;
  std::latch parked(1);
  auto active = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    if (held.size()) return InvokeResult::Finished;
    held = MutableBuffer::Allocate(state.budget(), 3 * kMiB).Freeze();
    parked.count_down();
    return InvokeResult::Waiting;
  }, 4 * kMiB);
  parked.wait();
  std::latch reading(1), read(1);
  auto reader = RuntimeAccess::Start(session, [&, started = false](QueryState& state, std::size_t index) mutable {
    if (!io_busy || std::exchange(started, true)) return InvokeResult::Finished;
    state.StartIO(index, [&] { reading.count_down(); read.wait(); });
    return InvokeResult::Waiting;
  }, kMiB);
  if (io_busy) reading.wait();
  else reader->Wait();
  control.delegate->Drain();
  std::atomic<std::thread::id> cleaned{};
  auto queued = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; },
                                     {}, [&] { cleaned = std::this_thread::get_id(); });
  CHECK(!queued->WaitFor(0ms));
  control.release.count_down();
  control.armed = true;
  active->Export(held);
  const bool waited = !io_busy || !queued->WaitFor(0ms);
  read.count_down();
  bool refused = false;
  try { queued->Wait(); }
  catch (const EngineError& error) { refused = error.code() == ErrorCode::ResourceLimit; }
  CHECK(refused && waited && !control.armed);
  CHECK(cleaned.load() != std::thread::id() && cleaned.load() != std::this_thread::get_id());
  reader->Wait();
  active->Wake();
  active->Wait();
  held = {};
  runtime->Close();
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void IndependentStartDuringSubmit() {
  Control control;
  current = &control;
  auto runtime = RuntimeAccess::Make({2, 1, 1 << 20}, MakeCpu);
  Session first(runtime, 4096), second(runtime, 4096);
  auto query = RuntimeAccess::Start(first, [](QueryState&, std::size_t) { return InvokeResult::Waiting; });
  control.delegate->Drain();
  control.armed = true;
  std::thread wake([&] { query->Wake(); });
  control.entered.wait();
  std::packaged_task<std::shared_ptr<QueryState>()> start([&] {
    return RuntimeAccess::Start(second, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  });
  auto started = start.get_future();
  std::thread caller(std::move(start));
  const bool start_progressed = started.wait_for(2s) == std::future_status::ready;
  std::promise<void> cancelled;
  auto stopped = cancelled.get_future();
  std::thread cancel([&] { first.Cancel(); second.Cancel(); cancelled.set_value(); });
  const bool cancel_progressed = stopped.wait_for(2s) == std::future_status::ready;
  control.release.count_down();
  wake.join(); caller.join(); cancel.join();
  for (auto& state : {query, started.get()}) {
    bool failed = false;
    try { state->Wait(); }
    catch (const EngineError& error) { failed = error.code() == ErrorCode::Cancelled; }
    CHECK(failed);
  }
  auto retry = RuntimeAccess::Start(second, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  retry->Wait();
  runtime->Close();
  CHECK(start_progressed && cancel_progressed);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void ReadyWorkerProgressDuringExternalSubmit() {
  Control control;
  current = &control;
  control.mode = Mode::AfterAccept;
  auto runtime = RuntimeAccess::Make({2, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 4096);
  std::atomic<unsigned> calls{0};
  std::promise<void> resumed;
  auto progress = resumed.get_future();
  control.armed = true;
  std::packaged_task<std::shared_ptr<QueryState>()> start([&] {
    return RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      if (++calls == 1) return InvokeResult::Ready;
      resumed.set_value();
      return InvokeResult::Finished;
    });
  });
  auto started = start.get_future();
  std::thread caller(std::move(start));
  control.entered.wait();
  const bool worker_progressed = progress.wait_for(2s) == std::future_status::ready;
  control.release.count_down();
  caller.join();
  started.get()->Wait();
  runtime->Close();
  CHECK(worker_progressed && calls == 2);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void FinishOutputDoesNotDispatchDuringDrain() {
  Control control;
  current = &control;
  auto runtime = RuntimeAccess::Make({3, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 16384);
  std::latch io_entered(1), io_release(1), worker_entered(1), finish(1);
  auto output = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    state.StartIO(index, [&] { io_entered.count_down(); io_release.wait(); });
    return InvokeResult::Waiting;
  });
  io_entered.wait();
  control.delegate->Drain();
  std::promise<void> finished;
  auto completion = finished.get_future();
  auto worker = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    worker_entered.count_down();
    finish.wait();
    output->FinishOutput();
    finished.set_value();
    return InvokeResult::Finished;
  });
  worker_entered.wait();
  control.armed = true;
  std::packaged_task<std::shared_ptr<QueryState>()> start([&] {
    return RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  });
  auto started = start.get_future();
  std::thread caller(std::move(start));
  control.entered.wait();
  auto ready = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  finish.count_down();
  const bool finish_progressed = completion.wait_for(2s) == std::future_status::ready;
  const bool drained_early = output->WaitFor(0ms);
  control.release.count_down();
  caller.join();
  io_release.count_down();
  output->Wait();
  worker->Wait();
  ready->Wait();
  started.get()->Wait();
  runtime->Close();
  CHECK(finish_progressed && !drained_early);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void CompletedQueryDoesNotWaitForForeignSubmit() {
  Control control;
  current = &control;
  auto runtime = RuntimeAccess::Make({2, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 16384);
  std::latch first_entered(1), finish_first(1), second_entered(1), finish_second(1);
  std::atomic<bool> released{false};
  auto owner = std::shared_ptr<int>(new int(42), [&](int* value) { delete value; released = true; });
  auto first = RuntimeAccess::Start(session, [&, owner](QueryState&, std::size_t) {
    CHECK(*owner == 42);
    first_entered.count_down();
    finish_first.wait();
    return InvokeResult::Finished;
  });
  owner.reset();
  first_entered.wait();
  auto second = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    second_entered.count_down();
    finish_second.wait();
    return InvokeResult::Finished;
  });
  second_entered.wait();
  auto queued = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  control.armed = true;
  finish_first.count_down();
  control.entered.wait();
  const bool completed = first->WaitFor(2s);
  const bool owner_released = released;
  control.release.count_down();
  finish_second.count_down();
  first->Wait();
  second->Wait();
  queued->Wait();
  runtime->Close();
  CHECK(completed && owner_released);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Stops a caller while it submits a task. And when a worker submits one, it calls `cancel` first, and keeps the task that
// this starts on the same thread.
struct InterruptedSubmission final : Executor {
  explicit InterruptedSubmission(std::size_t count) : pool(MakeTestExecutor(count)) {}
  bool Submit(std::function<void()> body) override {
    if (!IsWorker() && external.exchange(false)) {
      submitting.count_down();
      submitted.wait();
    } else if (std::exchange(cancels, false)) {
      held = std::move(body);
      return true;
    } else if (IsWorker() && worker.exchange(false)) {
      cancels = true;
      cancel();
      cancels = false;
    }
    return pool->Submit(std::move(body));
  }
  std::size_t capacity() const noexcept override { return pool->capacity(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + pool->metadata_bytes(); }
  bool CanContinueInPlace(std::size_t) const noexcept override { return true; }
  bool IsWorker() const noexcept override { return pool->IsWorker(); }
  void Drain() override { pool->Drain(); }
  void Close() override { pool->Close(); }
  static inline thread_local bool cancels = false;
  std::unique_ptr<Executor> pool;
  std::latch submitting{1}, submitted{1};
  std::atomic<bool> external = false, worker = false;
  std::function<void()> cancel, held;
};

// A worker ends a step, claims the next context, and starts a task for another one. Right then a query is cancelled, so the
// worker runs its hook first. It has to give back what it has claimed: the hook waits for a release function, which waits
// for its context, and that one gets free only if no worker is active.
void AHookComesBeforeAClaimedContext() {
  static InterruptedSubmission* executor;
  // One worker releases, one runs the hook, and the task of the caller takes the place of a third.
  auto runtime = RuntimeAccess::Make({5, 1, 1 << 20}, [](std::size_t count) -> std::unique_ptr<Executor> {
    auto made = std::make_unique<InterruptedSubmission>(count);
    executor = made.get();
    return made;
  });
  Session session(runtime, 4096);
  std::latch hooking{1}, called_again{1}, busy{1}, releasing{1}, go_on{1};
  const auto cancelled = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Waiting; }, {},
                                              [&] { hooking.count_down(); called_again.wait(); });
  executor->Drain();  // Or the worker that ends this step could run the hook.
  // The other two contexts sleep from the start.
  const auto work = RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState&, std::size_t index) {
    if (!index) {
      busy.count_down();
      go_on.wait();
    }
    return InvokeResult::Finished;
  }, {}, {}, 3, {}, true);
  busy.wait();
  const auto release = RuntimeAccess::Start(session, [&, started = false](QueryState&, std::size_t) mutable {
    if (std::exchange(started, true)) {
      called_again.count_down();
      return InvokeResult::Finished;
    }
    const std::shared_ptr<std::byte> memory(new std::byte{}, [&](std::byte* data) {
      releasing.count_down();
      called_again.wait();
      delete data;
    });
    const auto held = Buffer::Import(std::make_shared<MemoryLedger>(), memory, {memory.get(), 1});
    return InvokeResult::Ready;
  });
  releasing.wait();
  // While a caller submits a task, other callers start none. So both contexts are ready when the worker ends its step.
  executor->external = true;
  std::shared_ptr<QueryState> another;
  std::jthread caller([&] { another = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; }); });
  executor->submitting.wait();
  work->Wake();
  executor->cancel = [&] { cancelled->Cancel(); };
  executor->worker = true;
  go_on.count_down();
  hooking.wait();
  executor->submitted.count_down();
  caller.join();
  CHECK(executor->held != nullptr && executor->pool->Submit(std::move(executor->held)));
  release->Wait();  // Hangs if nobody gets its context.
  work->Wait();
  another->Wait();
  try { cancelled->Wait(); CHECK(false); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
}

void SerialStartReleasesContextsOnWake() {
  Control control;
  current = &control;
  auto runtime = RuntimeAccess::Make({1, 1, 1 << 20}, MakeCpu);
  Session session(runtime, 4096);
  std::array<std::atomic<unsigned>, 4> calls{};
  std::atomic<bool> initialized{false};
  auto query = RuntimeAccess::Start(RuntimeAccess::Bind(session), [&](QueryState&, std::size_t index) {
    ++calls[index];
    return initialized ? InvokeResult::Finished : InvokeResult::Waiting;
  }, {}, {}, 4, {}, true);
  control.delegate->Drain();
  const bool started_once = calls[0] == 1 && calls[1] == 0 && calls[2] == 0 && calls[3] == 0;
  auto other = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  other->Wait();
  initialized = true;
  query->Wake();
  query->Wait();
  runtime->Close();
  CHECK(started_once);
  CHECK(calls[0] == 2 && calls[1] == 1 && calls[2] == 1 && calls[3] == 1);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}
}  // namespace

int main() {
  try {
    for (auto mode : {Mode::BeforeAccept, Mode::Reject, Mode::Throw, Mode::ForeignThrow}) RUN(Cancellation(mode));
    RUN(EarlyCompletion());
    RUN(HandoverLeavesTheHookToOthers());
    for (auto mode : {Mode::Reject, Mode::Throw})
      for (const bool io_busy : {false, true}) RUN(CleanupThatCannotBeHandedOverIsNotLost(mode, io_busy));
    RUN(IndependentStartDuringSubmit());
    RUN(ReadyWorkerProgressDuringExternalSubmit());
    RUN(FinishOutputDoesNotDispatchDuringDrain());
    RUN(CompletedQueryDoesNotWaitForForeignSubmit());
    RUN(AHookComesBeforeAClaimedContext());
    RUN(SerialStartReleasesContextsOnWake());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
