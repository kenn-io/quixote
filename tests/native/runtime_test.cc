// SPDX-License-Identifier: MIT
#include <atomic>
#include <array>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <latch>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include "check.h"
#include "give_way.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "controlled_source.h"
#include "host_defaults.h"
#include "memory.h"
#include "runtime.h"
#include "profile.h"
#include "quixote/error.h"
#ifdef QUIXOTE_TEST_TBB
#include <oneapi/tbb/global_control.h>
#include <oneapi/tbb/task_arena.h>
#endif

using namespace quixote;
using namespace quixote::detail;
constexpr uint64_t MiB = 1024 * 1024;
using namespace std::chrono_literals;

bool Failed(const std::shared_ptr<QueryState>& query, ErrorCode code) {
  try { query->Wait(); }
  catch (const EngineError& error) { return error.code() == code; }
  return false;
}

// Work that a caller shares with the runtime is done by whoever is free, and by the caller
// alone if nobody is.
void SharedWork() {
  {
    // One thread has nobody to share with, and starts nothing.
    auto single = MakeTestRuntime({1, 1, MiB});
    Session session(single, MiB / 2);
    const auto before = single->stats().metadata_logical_bytes;
    int calls = 0;
    RuntimeAccess::Share(RuntimeAccess::Bind(session), 8, [&] {
      ++calls;
      CHECK(single->stats().metadata_logical_bytes == before);
    });
    CHECK(calls == 1);
  }
  auto runtime = MakeTestRuntime({2, 1, MiB});
  Session session(runtime, MiB / 2);
  const auto binding = RuntimeAccess::Bind(session);
  std::atomic<int> tasks{0}, inside{0}, helped{0};
  const auto alone = [&] {
    const auto caller = std::this_thread::get_id();
    tasks = 100;
    helped = 0;
    RuntimeAccess::Share(binding, 8, [&] {
      ++inside;
      while (tasks.fetch_sub(1) > 0) helped += std::this_thread::get_id() != caller;
      --inside;
    });
    return tasks < 0 && !inside && !helped;
  };
  // The caller cannot leave before a second thread has come in. Share returns only when that
  // one is out, also if the caller fails: the helper goes on until long after the caller's part.
  for (const bool fail : {false, true}) {
    std::latch both(2);
    std::atomic<bool> caller_done{false}, out{false};
    const auto caller = std::this_thread::get_id();
    bool thrown = false;
    try {
      RuntimeAccess::Share(binding, 1, [&] {
        both.arrive_and_wait();
        if (std::this_thread::get_id() == caller) {
          caller_done = true;
          if (fail) throw EngineError(ErrorCode::Invalid, "caller");
          return;
        }
        while (!caller_done) std::this_thread::yield();
        for (int i = 0; i < 2000; ++i) std::this_thread::yield();
        out = true;
      });
    } catch (const EngineError& error) { thrown = std::string_view(error.what()) == "caller"; }
    CHECK(out && thrown == fail);
  }
  {
    // Every CPU thread is held until Share has returned.
    std::latch started(2), release(1);
    auto busy = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      started.count_down();
      release.wait();
      return InvokeResult::Finished;
    }, MiB / 4, {}, 2);
    started.wait();
    CHECK(alone());
    release.count_down();
    busy->Wait();
  }
  {
    // So is all of the runtime's memory.
    std::latch started(1), release(1);
    Session large(runtime, MiB);
    auto holder = RuntimeAccess::Start(large, [&](QueryState&, std::size_t) {
      started.count_down();
      release.wait();
      return InvokeResult::Finished;
    });
    started.wait();
    CHECK(alone());
    release.count_down();
    holder->Wait();
  }
  // CPU and I/O threads may share their own work.
  const auto all_done = [&] {
    std::atomic<int> left{100}, done{0};
    RuntimeAccess::Share(binding, 8, [&] { while (left.fetch_sub(1) > 0) ++done; });
    return done == 100;
  };
  std::atomic<int> good{0};
  std::atomic<bool> io_started{false};
  RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    if (io_started.exchange(true)) return InvokeResult::Finished;
    good += all_done();
    query.StartIO(index, [&] { good += all_done(); });
    return InvokeResult::Waiting;
  })->Wait();
  CHECK(good == 2);
  runtime->Close();
  CHECK(alone());
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// The caller can hold a lock that the cancel hook of another query needs. So Share leaves a hook
// that is due to a worker, even if all of them are busy.
void SharedWorkRunsNoCancelHook() {
  auto runtime = MakeTestRuntime({2, 1, 8 * MiB});
  Session session(runtime, MiB);
  std::latch waiting(1), held(3), release(1);
  std::atomic<bool> called{false};
  std::thread::id hook;
  auto other = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    waiting.count_down();
    return InvokeResult::Waiting;
  }, {}, [&] {
    hook = std::this_thread::get_id();
    called = true;
  });
  waiting.wait();
  auto reader = RuntimeAccess::Start(session, [&, started = false](QueryState& state, std::size_t index) mutable {
    if (std::exchange(started, true)) return InvokeResult::Finished;
    state.StartIO(index, [&] {
      held.count_down();
      release.wait();
    });
    return InvokeResult::Waiting;
  });
  auto busy = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    held.count_down();
    release.wait();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  held.wait();
  RuntimeAccess::Share(RuntimeAccess::Bind(session), 1, [&] { other->Drop(); });
  const bool early = called;
  release.count_down();
  CHECK(Failed(other, ErrorCode::Cancelled));
  reader->Wait();
  busy->Wait();
  CHECK(!early && called && hook != std::this_thread::get_id());
}

#ifdef QUIXOTE_TEST_TBB
// The executor takes a helper but has no thread for it. The caller must not wait, and the
// helper must not touch the caller's work when it comes at last.
void SharedWorkWithoutAWorker() {
  auto runtime = MakeTestRuntime({4, 1, MiB});
  oneapi::tbb::global_control limit(oneapi::tbb::global_control::max_allowed_parallelism, 1);
  Session session(runtime, MiB / 2);
  std::latch started(1), release(1);
  auto busy = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    started.count_down();
    release.wait();
    return InvokeResult::Finished;
  });
  started.wait();
  std::atomic<int> calls{0};
  RuntimeAccess::Share(RuntimeAccess::Bind(session), 3, [&] { ++calls; });
  CHECK(calls == 1);
  release.count_down();
  busy->Wait();
  runtime->Close();
  CHECK(calls == 1);
}
#endif

void InitialGrantSafety() {
  auto runtime = MakeTestRuntime({1, 1, 64 * 1024});
  Session session(runtime, 32 * 1024);
  auto binding = RuntimeAccess::Bind(session);
  for (bool above_budget : {false, true}) {
    bool entered = false;
    auto query = RuntimeAccess::Start(binding, [&, above_budget](QueryState& state, std::size_t) {
      entered = true;
      BudgetResource resource(state.budget());
      std::pmr::vector<std::byte> data(&resource);
      data.resize(above_budget ? 64 * 1024 : 8 * 1024);
      return InvokeResult::Finished;
    }, {}, {}, 1, 4 * 1024);
    CHECK(Failed(query, above_budget ? ErrorCode::ResourceLimit : ErrorCode::Internal) && entered);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  bool ran = false;
  auto too_large = RuntimeAccess::Start(binding, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, 128 * 1024, {}, 1, 4 * 1024);
  CHECK(Failed(too_large, ErrorCode::ResourceLimit) && !ran);

  Buffer held;
  auto owner = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    held = MutableBuffer::Allocate(state.budget(), 24 * 1024).Freeze();
    state.Export(held);
    return InvokeResult::Finished;
  });
  owner->Wait();
  auto blocked = RuntimeAccess::Start(binding, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, 48 * 1024, {}, 1, 4 * 1024);
  CHECK(Failed(blocked, ErrorCode::ResourceLimit) && !ran);
  held = {};
  auto retry = RuntimeAccess::Start(binding, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, 48 * 1024, {}, 1, 4 * 1024);
  retry->Wait();
  CHECK(ran && runtime->stats().held_bytes == 0);
}

void HeldResultsAndRetry() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 384 * MiB);
  Buffer output;
  auto first = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    auto data = MutableBuffer::Allocate(query.budget(), 256 * MiB);
    data.data()[0] = std::byte{73};
    output = std::move(data).Freeze();
    query.Export(output);
    return InvokeResult::Finished;
  });
  first->Wait();
  CHECK(runtime->stats().held_bytes == 256 * MiB);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  bool ran = false;
  auto blocked = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  });
  CHECK(Failed(blocked, ErrorCode::ResourceLimit) && !ran);
  CHECK(output.data()[0] == std::byte{73});
  std::thread consumer([owned = std::move(output)]() mutable { owned = {}; });
  consumer.join();
  auto retry = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  });
  retry->Wait();
  CHECK(ran && runtime->stats().held_bytes == 0);
}

void OldestFittingAdmission() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 384 * MiB);
  std::latch active(1);
  auto long_query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    active.count_down();
    return InvokeResult::Waiting;
  });
  active.wait();
  std::vector<int> order;
  auto large = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    order.push_back(2);
    return InvokeResult::Finished;
  }, 256 * MiB);
  auto small = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    order.push_back(1);
    return InvokeResult::Finished;
  }, 64 * MiB);
  small->Wait();
  CHECK(!large->WaitFor(0ms));
  CHECK(order == std::vector<int>{1});
  long_query->Cancel();
  CHECK(Failed(long_query, ErrorCode::Cancelled));
  large->Wait();
  CHECK(order == (std::vector<int>{1, 2}));
}

void QueuedAdmissionSurvivesFailuresAndCancellation() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, MiB);
  std::latch entered(1);
  auto blocker = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    entered.count_down();
    return InvokeResult::Waiting;
  });
  entered.wait();
  std::vector<int> order;
  std::atomic<int> cancelled{0}, rejected{0};
  std::vector<std::shared_ptr<QueryState>> queued;
  for (int i = 0; i < 5; ++i) {
    queued.push_back(RuntimeAccess::Start(session, [&, i](QueryState&, std::size_t) {
      order.push_back(i);
      return InvokeResult::Finished;
    }, MiB / 4, [&] { ++cancelled; }));
  }
  auto invalid = RuntimeAccess::Start(session, [](QueryState&, std::size_t) -> InvokeResult {
    throw std::runtime_error("infeasible query executed");
  }, 2 * MiB, [&] { ++rejected; });
  CHECK(Failed(invalid, ErrorCode::ResourceLimit));
  for (int i : {0, 2, 4}) { queued[i]->Cancel(); queued[i]->Cancel(); }
  invalid->Cancel();
  blocker->Cancel();
  CHECK(Failed(blocker, ErrorCode::Cancelled));
  for (int i = 0; i < 5; ++i) {
    if (i % 2 == 0) CHECK(Failed(queued[i], ErrorCode::Cancelled));
    else queued[i]->Wait();
  }
  CHECK(order == (std::vector<int>{1, 3}));
  CHECK(cancelled == 3 && rejected == 1);
  auto retry = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
    return InvokeResult::Finished;
  });
  retry->Wait();
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void CancellationHookAllowsUnrelatedCompletion() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session first(runtime, 4096), other(runtime, 4096);
  std::latch started(1);
  ControlledCall hook;
  auto waiting = RuntimeAccess::Start(first, [&](QueryState&, std::size_t) {
    started.count_down();
    return InvokeResult::Waiting;
  }, {}, [&] { hook(); });
  started.wait();
  std::jthread cancel([&] { waiting->Cancel(); });
  hook.entered.wait();
  // Hangs if this query waits for the hook.
  RuntimeAccess::Start(other, [](QueryState&, std::size_t) { return InvokeResult::Finished; })->Wait();
  hook.release.count_down();
  cancel.join();
  CHECK(Failed(waiting, ErrorCode::Cancelled));
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

// Another thread cancels two queries, and the hook of the first one keeps it busy. So the hook of
// the second one is due, and runs in the first other thread that cleans up. This keeps the I/O worker
// busy. The CPU worker must be in the body of a task, because the end of a task cleans up.
class DueHook {
 public:
  explicit DueHook(const std::shared_ptr<Runtime>& runtime) : session_(runtime, 4096), reading_(runtime, 4096) {
    reader_ = RuntimeAccess::Start(reading_, [&, started = false](QueryState& state, std::size_t index) mutable {
      if (std::exchange(started, true)) return InvokeResult::Finished;
      state.StartIO(index, [&] { read_(); });
      return InvokeResult::Waiting;
    });
    read_.entered.wait();
  }
  void Cancel() {
    const auto idle = [](QueryState&, std::size_t) { return InvokeResult::Waiting; };
    first_ = RuntimeAccess::Start(session_, idle, {}, [&] { busy_(); });
    second_ = RuntimeAccess::Start(session_, idle, {}, [&] { thread_ = std::this_thread::get_id(); });
    canceller_ = std::thread([&] { session_.Cancel(); });
    busy_.entered.wait();
  }
  ~DueHook() {
    busy_.release.count_down();
    canceller_.join();
    read_.release.count_down();
    reader_->Wait();
    for (const auto& query : {first_, second_}) (void)Failed(query, ErrorCode::Cancelled);
  }
  bool Ran() const { return thread_.load() != std::thread::id(); }
  bool RanHere() const { return thread_.load() == std::this_thread::get_id(); }
  // Returns once another thread than the busy one has run the hook and finished the query.
  void Wait() { CHECK(Failed(second_, ErrorCode::Cancelled) && Ran()); }

 private:
  Session session_, reading_;
  ControlledCall busy_, read_;
  std::atomic<std::thread::id> thread_{};
  std::shared_ptr<QueryState> first_, second_, reader_;
  std::thread canceller_;
};

// The body of a task can hold locks that a hook needs. So whatever it calls, a hook that is due
// waits for the end of the task.
void TaskBodyRunsNoHook() {
  enum class Call { Wake, StartIO, Free, Start, Cancel };
  for (const auto call : {Call::Wake, Call::StartIO, Call::Free, Call::Start, Call::Cancel}) {
    auto runtime = MakeTestRuntime({1, 1, 4 * MiB});
    Session session(runtime, 64 * 1024), stopped(runtime, 4096);
    Buffer held;
    RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
      held = MutableBuffer::Allocate(state.budget(), 4096).Freeze();
      state.Export(held);
      return InvokeResult::Finished;
    })->Wait();
    auto idle = RuntimeAccess::Start(stopped, [](QueryState&, std::size_t) { return InvokeResult::Waiting; });
    std::optional<DueHook> hook(std::in_place, runtime);
    ControlledCall body;
    bool ran_inside = true, ran_after = false;
    std::shared_ptr<QueryState> started;
    unsigned turns = 0;
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
      // The first context waits, so that a wake has something to start.
      if (!index) return turns ? InvokeResult::Finished : InvokeResult::Waiting;
      if (turns++) {
        ran_after = hook->Ran();
        state.Wake();
        return InvokeResult::Finished;
      }
      body();
      switch (call) {
        case Call::Wake: state.Wake(); break;
        case Call::StartIO: state.StartIO(index, [] {}); break;
        case Call::Free: held = {}; break;
        case Call::Start:
          started = RuntimeAccess::Start(stopped, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
          break;
        case Call::Cancel: stopped.Cancel(); break;
      }
      ran_inside = hook->RanHere();
      if (call == Call::Cancel) return InvokeResult::Ready;  // The hook runs before the next turn.
      state.Wake();
      return InvokeResult::Finished;
    }, {}, {}, 2);
    body.entered.wait();
    hook->Cancel();
    body.release.count_down();
    query->Wait();
    hook->Wait();
    if (started) started->Wait();
    CHECK(!ran_inside && ran_after == (call == Call::Cancel));
    hook.reset();
    if (call == Call::Cancel) CHECK(Failed(idle, ErrorCode::Cancelled));
    else CHECK(!idle->WaitFor(0ms));
  }
}

// So can a caller that frees a result.
void OutsideFreeRunsNoHook() {
  auto runtime = MakeTestRuntime({1, 1, 4 * MiB});
  Session session(runtime, 64 * 1024);
  Buffer held;
  RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    held = MutableBuffer::Allocate(state.budget(), 4096).Freeze();
    state.Export(held);
    return InvokeResult::Finished;
  })->Wait();
  ControlledCall body;
  {
    DueHook hook(runtime);
    auto busy = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      body();
      return InvokeResult::Finished;
    });
    body.entered.wait();
    hook.Cancel();
    held = {};
    const bool ran = hook.RanHere();
    body.release.count_down();
    hook.Wait();
    CHECK(!ran);
    busy->Wait();
  }
}

// A call that hands out memory or frees it can also find that a waiting query no longer fits. No task of that
// query ever runs. The call can come under a lock, so it gives the cleanup to a worker that is free.
void RefusedQueryIsCleanedUpByAFreeWorker() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 400 * MiB);
  Buffer held;
  ControlledCall body;
  auto active = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    held = MutableBuffer::Allocate(state.budget(), 128 * MiB).Freeze();
    body();
    return InvokeResult::Finished;
  }, 256 * MiB);
  body.entered.wait();
  bool ran = false;
  std::thread::id cleaned;
  auto queued = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, {}, [&] { cleaned = std::this_thread::get_id(); });
  CHECK(!queued->WaitFor(0ms));
  active->Export(held);
  const bool refused = Failed(queued, ErrorCode::ResourceLimit);  // Hangs if it waits for the task that is busy.
  body.release.count_down();
  CHECK(refused && !ran && cleaned != std::thread::id() && cleaned != std::this_thread::get_id());
  active->Wait();
}

// If no worker is free, a CPU task that would go on for long makes room for it.
void RefusedQueryDoesNotWaitForALongTask() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 400 * MiB);
  ControlledCall read;
  auto reader = RuntimeAccess::Start(session, [&, started = false](QueryState& state, std::size_t index) mutable {
    if (std::exchange(started, true)) return InvokeResult::Finished;
    state.StartIO(index, [&] { read(); });
    return InvokeResult::Waiting;
  }, MiB);
  read.entered.wait();
  Buffer held;
  std::latch looping{1};
  std::atomic<bool> over{false};
  auto active = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    if (!held.size()) {
      held = MutableBuffer::Allocate(state.budget(), 128 * MiB).Freeze();
      looping.count_down();
    }
    return over ? InvokeResult::Finished : InvokeResult::Ready;
  }, 200 * MiB);
  looping.wait();
  auto queued = RuntimeAccess::Start(session, [](QueryState&, std::size_t) { return InvokeResult::Finished; });
  CHECK(!queued->WaitFor(0ms));
  active->Export(held);
  CHECK(Failed(queued, ErrorCode::ResourceLimit));  // Hangs if nobody interrupts the loop.
  over = true;
  read.release.count_down();
  active->Wait();
  reader->Wait();
}

// Two queries are refused at once while all workers are busy. A caller claims the first one, and its hook takes
// long. The long task must still make room for the second one.
void ASlowHookDoesNotHideTheNextOne() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 400 * MiB), other(runtime, MiB);
  ControlledCall read, body;
  auto reader = RuntimeAccess::Start(session, [&, started = false](QueryState& state, std::size_t index) mutable {
    if (std::exchange(started, true)) return InvokeResult::Finished;
    state.StartIO(index, [&] { read(); });
    return InvokeResult::Waiting;
  }, MiB);
  read.entered.wait();
  Buffer held;
  std::atomic<bool> over{false};
  auto active = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    if (!held.size()) {
      held = MutableBuffer::Allocate(state.budget(), 128 * MiB).Freeze();
      body();
    }
    return over ? InvokeResult::Finished : InvokeResult::Ready;
  }, 200 * MiB);
  body.entered.wait();
  const auto nothing = [](QueryState&, std::size_t) { return InvokeResult::Finished; };
  std::latch hooking{1}, second{1};
  auto first_refused = RuntimeAccess::Start(session, nothing, {}, [&] { hooking.count_down(); second.wait(); });
  auto second_refused = RuntimeAccess::Start(session, nothing, {}, [&] { second.count_down(); });
  active->Export(held);
  std::thread caller([&] { other.Cancel(); });
  hooking.wait();
  body.release.count_down();
  CHECK(Failed(second_refused, ErrorCode::ResourceLimit));  // Hangs if the task does not hear of it.
  caller.join();
  CHECK(Failed(first_refused, ErrorCode::ResourceLimit));
  over = true;
  read.release.count_down();
  active->Wait();
  reader->Wait();
}

// The same with free workers. One task is on its way for both queries, and the first hook waits for the second.
void ASlowHookDoesNotKeepTheHandOver() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 400 * MiB);
  Buffer held;
  std::latch parked{1}, second{1};
  auto active = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    if (held.size()) return InvokeResult::Finished;
    held = MutableBuffer::Allocate(state.budget(), 128 * MiB).Freeze();
    parked.count_down();
    return InvokeResult::Waiting;
  }, 200 * MiB);
  parked.wait();
  const auto nothing = [](QueryState&, std::size_t) { return InvokeResult::Finished; };
  auto first_refused = RuntimeAccess::Start(session, nothing, {}, [&] { second.wait(); });
  auto second_refused = RuntimeAccess::Start(session, nothing, {}, [&] { second.count_down(); });
  active->Export(held);
  CHECK(Failed(second_refused, ErrorCode::ResourceLimit));  // Hangs if nobody hears of it.
  CHECK(Failed(first_refused, ErrorCode::ResourceLimit));
  active->Wake();
  active->Wait();
}

void HandoffRechecksQueuedAdmission() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 384 * MiB);
  std::latch started(1);
  std::atomic<bool> handoff{false};
  Buffer output;
  auto producer = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    if (!handoff) {
      output = MutableBuffer::Allocate(query.budget(), 320 * MiB).Freeze();
      started.count_down();
      return InvokeResult::Waiting;
    }
    query.Export(output);
    return InvokeResult::Finished;
  });
  started.wait();
  bool ran = false;
  auto queued = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, 256 * MiB);
  CHECK(!queued->WaitFor(0ms));
  handoff = true;
  producer->Wake();
  producer->Wait();
  CHECK(Failed(queued, ErrorCode::ResourceLimit) && !ran);
  CHECK(runtime->stats().held_bytes == 320 * MiB);
  output = {};
}

void HeldReleaseWakesAdmission() {
  auto runtime = MakeTestRuntime({1, 1, 512 * MiB});
  Session session(runtime, 256 * MiB);
  Buffer held;
  auto producer = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    held = MutableBuffer::Allocate(query.budget(), 128 * MiB).Freeze();
    query.Export(held);
    return InvokeResult::Finished;
  });
  producer->Wait();
  std::latch entered(1);
  auto active = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    entered.count_down();
    return InvokeResult::Waiting;
  });
  entered.wait();
  bool ran = false;
  auto queued = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  });
  CHECK(!queued->WaitFor(0ms));
  std::thread consumer([owned = std::move(held)]() mutable { owned = {}; });
  consumer.join();
  queued->Wait();
  CHECK(ran && !active->WaitFor(0ms));
  active->Cancel();
  CHECK(Failed(active, ErrorCode::Cancelled));
}

void IdleWorkerStealsOldestLocalTask() {
  auto pool = MakeThreadPool(3);
  std::latch occupied(3), produce(1), steal(1), submitted(1), release(1);
  std::promise<int> first;
  std::atomic<int> sequence{0};
  auto child = [&](int id) {
    if (sequence.fetch_add(1) == 0) first.set_value(id);
  };
  CHECK(pool->Submit([&] {
    occupied.count_down();
    produce.wait();
    CHECK(pool->Submit([&] { child(1); }));
    CHECK(pool->Submit([&] { child(2); }));
    submitted.count_down();
    release.wait();
  }));
  CHECK(pool->Submit([&] { occupied.count_down(); steal.wait(); }));
  CHECK(pool->Submit([&] { occupied.count_down(); release.wait(); }));
  occupied.wait();
  produce.count_down();
  submitted.wait();
  steal.count_down();
  auto result = first.get_future();
  const bool stolen = result.wait_for(2s) == std::future_status::ready;
  release.count_down();
  pool->Drain();
  CHECK(stolen && result.get() == 1 && sequence == 2);
}

void YieldingQueryCannotStarveAnOlderLocalQuery() {
  auto runtime = Runtime::Make({2, 1, 4 * MiB});
  Session session(runtime, 4 * MiB);
  std::latch cancel(1);
  ControlledCall hook, hold_grant;
  auto cancelled = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    cancel.wait();
    return InvokeResult::Cancelled;
  }, MiB, [&] { hook(); });
  cancel.count_down();
  hook.entered.wait();

  // Only the worker releasing this grant can admit and run the two queued queries.
  auto holder = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    hold_grant();
    return InvokeResult::Finished;
  }, 3 * MiB);
  hold_grant.entered.wait();
  constexpr int last_turn = 64;
  int turns = 0, turns_before_older = -1;
  auto older = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    turns_before_older = turns;
    return InvokeResult::Finished;
  }, MiB);
  auto yielding = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    return ++turns == last_turn ? InvokeResult::Finished : InvokeResult::Ready;
  }, MiB);
  hold_grant.release.count_down();
  older->Wait();
  yielding->Wait();
  hook.release.count_down();
  holder->Wait();
  CHECK(Failed(cancelled, ErrorCode::Cancelled));
  CHECK(turns == last_turn);
  CHECK(turns_before_older >= 0 && turns_before_older <= 1);
}

void ThiefRotatesAcrossBackloggedPeers(bool keep_busy) {
  auto pool = MakeThreadPool(5);
  std::latch occupied(5), produce(1), filled(2), steal(1), release(1), done(4);
  std::vector<int> order;
  int local_turns = 0, before_last_steal = -1;
  std::function<void()> chain = [&] {
    if (++local_turns < 160) CHECK(pool->Submit(chain));
  };
  for (int owner : {0, 1}) {
    CHECK(pool->Submit([&, owner] {
      occupied.count_down();
      produce.wait();
      for (int task : {owner, owner + 2}) {
        CHECK(pool->Submit([&, task] {
          order.push_back(task);
          before_last_steal = local_turns;
          done.count_down();
        }));
      }
      filled.count_down();
      release.wait();
    }));
  }
  CHECK(pool->Submit([&] { occupied.count_down(); release.wait(); }));
  CHECK(pool->Submit([&] { occupied.count_down(); release.wait(); }));
  CHECK(pool->Submit([&] {
    occupied.count_down();
    steal.wait();
    if (keep_busy) CHECK(pool->Submit(chain));
  }));
  occupied.wait();
  produce.count_down();
  filled.wait();
  steal.count_down();
  done.wait();
  release.count_down();
  pool->Drain();
  CHECK(order == (std::vector<int>{0, 1, 2, 3}) || order == (std::vector<int>{1, 0, 3, 2}));
  CHECK(before_last_steal <= 128);
}

void BlockedPeerGetsService(int local_turns, int external_turns) {
  auto runtime = Runtime::Make({3, 1, 8 * MiB});
  Session session(runtime, MiB);
  ControlledCall hook;
  std::latch cancel(1);
  auto blocked = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    cancel.wait();
    return InvokeResult::Cancelled;
  }, {}, [&] { hook(); });
  cancel.count_down();
  hook.entered.wait();

  // Occupy the remaining two workers before queueing work on the owner's deque.
  ControlledCall owner_hook, seed;
  std::latch queue_peer(1);
  std::vector<char> order;
  int before_peer = -1, local = 0;
  std::shared_ptr<QueryState> peer, sibling, external;
  auto owner = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    queue_peer.wait();
    peer = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      before_peer = static_cast<int>(order.size());
      return InvokeResult::Finished;
    });
    return InvokeResult::Cancelled;
  }, {}, [&] { owner_hook(); });

  std::vector<ControlledCall> refill(external_turns + 1);
  for (int i = 0; i <= external_turns; ++i) {
    external = RuntimeAccess::Start(session, [&, i](QueryState&, std::size_t) {
      if (i == 0) {
        seed();
        if (local_turns) {
          sibling = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
            order.push_back('L');
            return ++local == local_turns ? InvokeResult::Finished : InvokeResult::Ready;
          });
        }
      } else {
        order.push_back('E');
      }
      return InvokeResult::Cancelled;
    }, {}, [&, i] { refill[i](); });
    // The previous hook holds the worker until its next external task is queued.
    if (i == 0) {
      seed.entered.wait();
      queue_peer.count_down();
      owner_hook.entered.wait();
      seed.release.count_down();
    } else {
      refill[i - 1].release.count_down();
    }
    refill[i].entered.wait();
  }
  refill.back().release.count_down();
  if (sibling) sibling->Wait();
  peer->Wait();
  owner_hook.release.count_down();
  hook.release.count_down();
  CHECK(Failed(external, ErrorCode::Cancelled) && Failed(owner, ErrorCode::Cancelled) &&
        Failed(blocked, ErrorCode::Cancelled));
  CHECK(static_cast<int>(order.size()) == local_turns + external_turns);
  CHECK(before_peer >= 0 && before_peer <= 32);
  if (local_turns && external_turns) {
    for (std::size_t i = 1; i < order.size(); ++i) CHECK(order[i] != order[i - 1]);
  }
}

void ReadyContinuationYieldsToExecutorWork(bool on_peer) {
  static Executor* cpu;
  auto runtime = RuntimeAccess::Make({2, 1, MiB}, [](std::size_t count) {
    auto pool = MakeThreadPool(count);
    cpu = pool.get();
    return pool;
  });
  Session session(runtime, MiB);
  int turns = 0, before_task = -1;
  auto task = [&] { before_task = turns; };
  ControlledCall owner, second_turn;
  std::latch queued(1), release_owner(1);
  CHECK(cpu->Submit([&] {
    owner();
    if (on_peer) CHECK(cpu->Submit(task));
    queued.count_down();
    release_owner.wait();
  }));
  owner.entered.wait();
  auto query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    if (++turns == 2) second_turn();
    return turns == 64 ? InvokeResult::Finished : InvokeResult::Ready;
  });
  second_turn.entered.wait();
  if (!on_peer) CHECK(cpu->Submit(task));
  owner.release.count_down();
  queued.wait();
  second_turn.release.count_down();
  query->Wait();
  release_owner.count_down();
  cpu->Drain();
  CHECK(before_task >= 2 && before_task <= 25);
}

void UncontendedReadyTurnsShareOneDispatch() {
  static std::atomic<int> submissions;
  class CountingExecutor final : public Executor {
   public:
    bool Submit(std::function<void()> task) override {
      ++submissions;
      return pool_->Submit(std::move(task));
    }
    std::size_t capacity() const noexcept override { return pool_->capacity(); }
    std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + pool_->metadata_bytes(); }
    bool CanContinueInPlace(std::size_t runtime_queued = 0) const noexcept override {
      return pool_->CanContinueInPlace(runtime_queued);
    }
    bool IsWorker() const noexcept override { return pool_->IsWorker(); }
    void Drain() override { pool_->Drain(); }
    void Close() override { pool_->Close(); }
   private:
    std::unique_ptr<Executor> pool_ = MakeThreadPool(1);
  };
  auto runtime = RuntimeAccess::Make({1, 1, MiB}, [](std::size_t) -> std::unique_ptr<Executor> {
    return std::make_unique<CountingExecutor>();
  });
  Session session(runtime, 4096);
  int turns = 0;
  // If the query ends before its start is over, the start hands the cleanup over in a second task.
  std::latch started{1};
  auto query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    if (!turns) started.wait();
    return ++turns == 100 ? InvokeResult::Finished : InvokeResult::Ready;
  });
  started.count_down();
  query->Wait();
  CHECK(turns == 100);
  CHECK(submissions == 1);
}

void WakeBeforeSuspensionAndRotation() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, 4096);
  ControlledCall first_call;
  int invocations = 0;
  auto waiting = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    if (++invocations == 1) {
      first_call();
      return InvokeResult::Waiting;
    }
    return InvokeResult::Finished;
  });
  first_call.entered.wait();
  waiting->Wake();
  waiting->Wake();
  first_call.release.count_down();
  waiting->Wait();
  CHECK(invocations == 2);

  ControlledCall first_quantum;
  int a = 0, b = 0;
  std::vector<int> order;
  auto left = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    if (a == 0) first_quantum();
    order.push_back(1);
    return ++a == 3 ? InvokeResult::Finished : InvokeResult::Ready;
  });
  first_quantum.entered.wait();
  auto right = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    order.push_back(2);
    return ++b == 3 ? InvokeResult::Finished : InvokeResult::Ready;
  });
  first_quantum.release.count_down();
  left->Wait();
  right->Wait();
  CHECK(order == (std::vector<int>{1, 2, 1, 2, 1, 2}));
}

void OutstandingIOAcrossWordBoundary() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, MiB);
  ControlledCall io;
  bool started = false;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    if (index == 64 && !started) {
      started = true;
      state.StartIO(index, [&] { io(); });
      return InvokeResult::Waiting;
    }
    return InvokeResult::Finished;
  }, {}, {}, 65);
  io.entered.wait();
  const bool pending = query->HasOutstandingIO(64);
  const bool aliased = query->HasOutstandingIO(0);
  io.release.count_down();
  query->Wait();
  CHECK(pending && !aliased && !query->HasOutstandingIO(64));
}

void BlockedIOAndFirstFailure() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, 4096);
  ControlledCall io;
  std::atomic<int> invocations{0}, cancellations{0};
  auto blocked = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    ++invocations;
    query.StartIO(index, [&] { io(); });
    return InvokeResult::Waiting;
  }, {}, [&] { ++cancellations; });
  io.entered.wait();
  bool short_ran = false;
  auto short_query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    short_ran = true;
    return InvokeResult::Finished;
  });
  short_query->Wait();
  CHECK(short_ran);
  try { throw EngineError(ErrorCode::IO, "first failure"); }
  catch (...) { blocked->Fail(std::current_exception()); }
  blocked->Cancel();
  try { throw EngineError(ErrorCode::Internal, "later failure"); }
  catch (...) { blocked->Fail(std::current_exception()); }
  const bool completed_early = blocked->WaitFor(0ms);
  io.release.count_down();
  std::string message;
  try { blocked->Wait(); }
  catch (const EngineError& error) { message = error.what(); }
  CHECK(!completed_early && message == "first failure");
  CHECK(invocations == 1 && cancellations == 1);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

// The only context goes on while its query calls the host. Here the call even waits for that.
void HostCallLeavesItsContextFree() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, 4096);
  std::latch called_again{1};
  std::atomic<bool> read{false};
  int calls = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) {
    if (++calls == 1) {
      state.StartHostCall([&] {
        called_again.wait();
        read = true;
        state.Wake();
      });
      return InvokeResult::Ready;
    }
    if (calls == 2) called_again.count_down();
    return read ? InvokeResult::Finished : InvokeResult::Waiting;
  });
  query->Wait();
  CHECK(read && calls >= 2);

  // The query does not end while a call runs. When it ends, the call and what it holds are gone.
  ControlledCall call;
  auto held = std::make_shared<int>(0);
  auto cancelled = RuntimeAccess::Start(session, [&, held](QueryState& state, std::size_t) {
    state.StartHostCall([&, held] { call(); });
    return InvokeResult::Waiting;
  });
  call.entered.wait();
  cancelled->Cancel();
  CHECK(!cancelled->WaitFor(0ms));
  call.release.count_down();
  CHECK(Failed(cancelled, ErrorCode::Cancelled));
  CHECK(held.use_count() == 1);

  auto failed = RuntimeAccess::Start(session, [](QueryState& state, std::size_t) {
    state.StartHostCall([] { throw EngineError(ErrorCode::IO, "the stream broke"); });
    return InvokeResult::Waiting;
  });
  CHECK(Failed(failed, ErrorCode::IO));
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// Memory of the application, one byte of it.
Buffer Foreign(std::function<void()> release) {
  const std::shared_ptr<std::byte> memory(new std::byte{}, [release = std::move(release)](std::byte* data) {
    release();
    delete data;
  });
  return Buffer::Import(std::make_shared<MemoryLedger>(), memory, {memory.get(), 1});
}

// A step can be the last one that holds memory of the application. The release function may then wait for whatever the
// query does next, even in the same context. The query ends after it.
void ReleaseLeavesTheContextFree() {
  // The release function takes one worker, and the context goes on with the other.
  auto runtime = MakeTestRuntime({2, 1, MiB});
  Session session(runtime, 4096);
  const auto fail = [] { throw EngineError(ErrorCode::IO, "the disk is full"); };
  enum class Step { Turn, IO, HostCall };
  for (const auto step : {Step::Turn, Step::IO, Step::HostCall}) {
    // Does this in a step that lets go of the memory.
    const auto run = [step](QueryState& state, std::size_t index, Buffer memory, std::function<void()> work) {
      if (step == Step::IO) state.StartIO(index, [memory = std::move(memory), work] { work(); });
      if (step == Step::HostCall) state.StartHostCall([memory = std::move(memory), work] { work(); });
      if (step == Step::Turn) {
        const auto held = std::move(memory);
        work();
      }
    };
    std::latch called_again{1};
    std::atomic<bool> released = false;
    int calls = 0;
    RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
      if (++calls == 1) {
        run(state, index, Foreign([&] { called_again.wait(); released = true; }), [] {});
        return InvokeResult::Ready;
      }
      called_again.count_down();
      return InvokeResult::Finished;
    })->Wait();
    CHECK(released && calls == 2);

    ControlledCall release;
    bool started = false;
    auto finished = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
      if (std::exchange(started, true)) return InvokeResult::Finished;
      run(state, index, Foreign([&] { release(); }), [] {});
      return InvokeResult::Ready;
    });
    release.entered.wait();
    CHECK(!finished->WaitFor(0ms));
    release.release.count_down();
    finished->Wait();

    // After an error, the sources are cancelled first.
    std::latch cancelled{1};
    auto failed = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
      run(state, index, Foreign([&] { cancelled.wait(); }), fail);
      return InvokeResult::Waiting;
    }, {}, [&] { cancelled.count_down(); });
    CHECK(Failed(failed, ErrorCode::IO));
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

// While a release function runs, its thread keeps the context if another worker is busy. That one has to go on with the
// context when it is done, or before it runs a cancel hook.
void ABusyWorkerTakesTheContextOfARelease() {
  auto runtime = MakeTestRuntime({3, 1, MiB});
  Session session(runtime, 4096);
  for (const bool fails : {false, true}) {
    std::latch busy{1}, releasing{1}, called_again{1};
    auto other = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      busy.count_down();
      releasing.wait();
      if (fails) throw EngineError(ErrorCode::IO, "the disk is full");
      return InvokeResult::Finished;
    }, {}, [&] { called_again.wait(); });
    busy.wait();
    bool started = false;
    RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      if (std::exchange(started, true)) {
        called_again.count_down();
        return InvokeResult::Finished;
      }
      const auto memory = Foreign([&] { releasing.count_down(); called_again.wait(); });
      return InvokeResult::Ready;
    })->Wait();
    if (fails) CHECK(Failed(other, ErrorCode::IO));
    else other->Wait();
  }
}

void PendingIOCancellationAndSessionClose() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session first(runtime, 4096), second(runtime, 4096);
  ControlledCall io;
  int invocations = 0;
  auto busy = RuntimeAccess::Start(first, [&](QueryState& query, std::size_t index) {
    if (++invocations == 1) {
      query.StartIO(index, [&] { io(); });
      return InvokeResult::Waiting;
    }
    return InvokeResult::Finished;
  });
  io.entered.wait();
  std::latch pending(1);
  bool pending_ran = false;
  auto cancelled = RuntimeAccess::Start(second, [&](QueryState& query, std::size_t index) {
    query.StartIO(index, [&] { pending_ran = true; });
    pending.count_down();
    return InvokeResult::Waiting;
  });
  pending.wait();
  second.Close();
  CHECK(Failed(cancelled, ErrorCode::Cancelled));
  CHECK(!busy->WaitFor(0ms));
  io.release.count_down();
  busy->Wait();
  CHECK(!pending_ran && invocations == 2);
  runtime->Close();
  bool rejected = false;
  try { RuntimeAccess::Start(first, [](QueryState&, std::size_t) { return InvokeResult::Finished; }); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
  CHECK(rejected);
}

void ContextFailureAndRuntimeDestruction() {
  auto runtime = MakeTestRuntime({2, 1, MiB});
  Session session(runtime, 4096);
  int invocations = 0;
  auto failed = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) -> InvokeResult {
    ++invocations;
    throw EngineError(ErrorCode::Type, "invalid kernel input");
  });
  CHECK(Failed(failed, ErrorCode::Type));
  failed->Wake();
  CHECK(invocations == 1);
  // Public owners disappear while the private completed handle remains usable.
  session.Close();
  runtime->Close();
  CHECK(Failed(failed, ErrorCode::Type));
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void AcceptedQueuedTaskStillSettles() {
  // Two admitted slots on one worker make the successor accepted before cleanup,
  // independently of whether the scheduler dispatches or cleans up first.
  class QueuedExecutor final : public Executor {
   public:
    bool Submit(std::function<void()> task) override { return inner_->Submit(std::move(task)); }
    std::size_t capacity() const noexcept override { return 2; }
    std::size_t metadata_bytes() const noexcept override { return sizeof(*this) + inner_->metadata_bytes(); }
    bool IsWorker() const noexcept override { return inner_->IsWorker(); }
    void Drain() override { inner_->Drain(); }
    void Close() override { inner_->Close(); }
   private:
    std::unique_ptr<Executor> inner_ = MakeTestExecutor(1);
  };
  auto runtime = RuntimeAccess::Make({2, 1, MiB}, [](std::size_t) -> std::unique_ptr<Executor> {
    return std::make_unique<QueuedExecutor>();
  });
  Session session(runtime, 4096);
  ControlledCall body, cleanup;
  // Cleanup of a prior task holds the worker after its successor is accepted.
  // Reentering Cancel also proves captured host objects die outside admission locks.
  auto owner = std::shared_ptr<int>(new int(17), [&](int* value) {
    session.Cancel();
    cleanup();
    delete value;
  });
  auto first = RuntimeAccess::Start(session, [owner, &body](QueryState&, std::size_t) {
    body();
    return InvokeResult::Finished;
  });
  owner.reset();
  body.entered.wait();
  bool ran = false;
  auto queued = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  });
  queued->Cancel();
  CHECK(!queued->WaitFor(0ms));
  body.release.count_down();
  cleanup.entered.wait();
  const bool completed_early = queued->WaitFor(0ms);
  cleanup.release.count_down();
  first->Wait();
  CHECK(Failed(queued, ErrorCode::Cancelled));
  CHECK(!ran);
  CHECK(!completed_early);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void LastPublicOwnersDrainExternally() {
  std::shared_ptr<QueryState> query;
  Buffer output;
  {
    auto runtime = MakeTestRuntime({1, 1, MiB});
    Session session(runtime, 4096);
    std::latch entered(1);
    query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
      auto data = MutableBuffer::Allocate(state.budget(), 64);
      data.data()[0] = std::byte{29};
      output = std::move(data).Freeze();
      state.Export(output);
      entered.count_down();
      return InvokeResult::Waiting;
    });
    entered.wait();
    runtime.reset();  // The session is now the last public runtime owner.
  }  // Cancel and drain while the private query and exported bytes remain alive.
  CHECK(Failed(query, ErrorCode::Cancelled));
  CHECK(output.data()[0] == std::byte{29});
  query.reset();
  CHECK(output.data()[0] == std::byte{29});
  output = {};
}

void InvalidLimitsAndContextBudget() {
  bool rejected = false;
  try { MakeTestRuntime({0, 1, MiB}); }
  catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
  CHECK(rejected);
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, 4096);
  bool ran = false;
  auto tiny = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, 1);
  CHECK(Failed(tiny, ErrorCode::ResourceLimit) && !ran);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  auto too_large = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran = true;
    return InvokeResult::Finished;
  }, 2 * MiB);
  CHECK(Failed(too_large, ErrorCode::ResourceLimit) && !ran);
}

void AdmittedOutputCanExceedRuntimeLimit() {
  auto runtime = MakeTestRuntime({1, 1, 4096});
  Session session(runtime, 4096);
  std::array<Buffer, 3> output;
  std::size_t batch = 0;
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    auto data = MutableBuffer::Allocate(state.budget(), 2048);
    data.data()[0] = std::byte{static_cast<unsigned char>(31 + batch)};
    output[batch] = std::move(data).Freeze();
    state.Export(output[batch]);
    return ++batch == 3 ? InvokeResult::Finished : InvokeResult::Ready;
  });
  query->Wait();
  CHECK(runtime->stats().held_bytes == 6144);
  auto rejected = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
    return InvokeResult::Finished;
  }, 1024);
  CHECK(Failed(rejected, ErrorCode::ResourceLimit));
  runtime->Close();
  CHECK(output[0].data()[0] == std::byte{31});
  CHECK(output[2].data()[0] == std::byte{33});
}

void IOFailureAndRuntimeClose() {
  auto runtime = MakeTestRuntime({2, 1, MiB});
  Session first(runtime, 4096), second(runtime, 4096);
  int invocations = 0;
  auto failure = RuntimeAccess::Start(first, [&](QueryState& query, std::size_t index) {
    ++invocations;
    query.StartIO(index, [] { throw EngineError(ErrorCode::IO, "source failed"); });
    return InvokeResult::Waiting;
  });
  CHECK(Failed(failure, ErrorCode::IO) && invocations == 1);

  ControlledCall io;
  std::latch waiting(1);
  auto blocked = RuntimeAccess::Start(first, [&](QueryState& query, std::size_t index) {
    query.StartIO(index, [&] { io(); });
    return InvokeResult::Waiting;
  }, {}, [&] { io.release.count_down(); });
  io.entered.wait();
  auto other = RuntimeAccess::Start(second, [&](QueryState&, std::size_t) {
    waiting.count_down();
    return InvokeResult::Waiting;
  });
  waiting.wait();
  runtime->Close();
  CHECK(Failed(blocked, ErrorCode::Cancelled));
  CHECK(Failed(other, ErrorCode::Cancelled));
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void ParallelQueriesNeverOverlapTheirOwnContext() {
  auto runtime = MakeTestRuntime({2, 1, MiB});
  Session session(runtime, 4096);
  ControlledCall gates[2];
  std::atomic<int> calls[2]{}, active[2]{};
  std::atomic<bool> overlapped{false};
  auto body = [&](int index, QueryState&) {
    if (active[index].fetch_add(1) != 0) overlapped = true;
    const auto call = calls[index].fetch_add(1);
    if (call == 0) gates[index]();
    --active[index];
    return call == 0 ? InvokeResult::Waiting : InvokeResult::Finished;
  };
  auto first = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) { return body(0, state); });
  auto second = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) { return body(1, state); });
  gates[0].entered.wait();
  gates[1].entered.wait();  // Two different queries really execute at once.
  first->Wake();
  first->Wake();
  second->Wake();
  second->Wake();
  gates[0].release.count_down();
  first->Wait();  // Leave one worker free while the second invocation is blocked.
  gates[1].release.count_down();
  second->Wait();
  CHECK(!overlapped && calls[0] == 2 && calls[1] == 2);
}

void CompletedOutputDrainsAndPreservesFailure() {
  auto runtime = MakeTestRuntime({1, 1, 4 * MiB});
  Session session(runtime, MiB);
  for (int mode = 0; mode < 4; ++mode) {
    ControlledCall io;
    std::atomic<int> cancelled{0};
    auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
      auto storage = MutableBuffer::Allocate(state.budget(), 4096);
      storage.data()[0] = std::byte{42};
      state.StartIO(index, [&, storage = std::move(storage).Freeze()] {
        io();
        CHECK(storage.data()[0] == std::byte{42});
        if (mode & 1) throw EngineError(ErrorCode::IO, "late accepted I/O failure");
      });
      return InvokeResult::Waiting;
    }, {}, [&] { ++cancelled; });
    io.entered.wait();
    query->FinishOutput();
    CHECK(!query->WaitFor(0ms) && cancelled == 0);
    CHECK(runtime->stats().active_reserved_bytes == MiB && runtime->stats().working_live_bytes > 0);
    if (mode & 2) query->Cancel();
    io.release.count_down();
    if (mode) CHECK(Failed(query, mode & 2 ? ErrorCode::Cancelled : ErrorCode::IO));
    else query->Wait();
    CHECK(cancelled == (mode ? 1 : 0));
    CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
  }
}

// A limit completes a query while other workers are still busy. One of them can notice and
// give up with a cancellation, which is no failure. Any other error is.
void WorkerGivesUpOnACompletedQuery() {
  auto runtime = MakeTestRuntime({1, 1, 4 * MiB});
  Session session(runtime, MiB);
  for (const auto code : {ErrorCode::Cancelled, ErrorCode::Invalid, ErrorCode::ResourceLimit}) {
    for (const bool cancel : {false, true}) {
      ControlledCall worker;
      bool over = false;
      auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t) -> InvokeResult {
        worker();
        over = state.IsTerminal();
        throw EngineError(code, "stopped early");
      });
      worker.entered.wait();
      if (cancel) query->Cancel();
      else query->FinishOutput();
      worker.release.count_down();
      if (cancel) CHECK(Failed(query, ErrorCode::Cancelled));
      else if (code != ErrorCode::Cancelled) CHECK(Failed(query, code));
      else query->Wait();
      CHECK(over);
      CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
    }
  }
}

void CompetingCPUReadiness() {
  auto runtime = MakeTestRuntime({1, 1, 8 * MiB});
  Session session(runtime, 3 * MiB);
  ControlledCall io;
  auto blocked_io = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    query.StartIO(index, [&] { io(); });
    return InvokeResult::Waiting;
  });
  io.entered.wait();
  std::array<ControlledCall, 3> checks;
  std::vector<bool> observations;
  auto probe = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    for (auto& check : checks) {
      check();
      observations.push_back(query.ShouldYield());
    }
    return InvokeResult::Finished;
  });
  checks[0].entered.wait();
  auto queued = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
    return InvokeResult::Finished;
  });  // Its 3 MiB reservation cannot fit while I/O and the probe are active.
  CHECK(!queued->WaitFor(0ms));
  checks[0].release.count_down();
  checks[1].entered.wait();
  auto ready = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
    return InvokeResult::Finished;
  }, MiB);
  checks[1].release.count_down();
  checks[2].entered.wait();
  ready->Cancel();
  CHECK(Failed(ready, ErrorCode::Cancelled));
  checks[2].release.count_down();
  probe->Wait();
  CHECK(observations == (std::vector<bool>{false, true, false}));
  queued->Wait();
  blocked_io->Cancel();
  io.release.count_down();
  CHECK(Failed(blocked_io, ErrorCode::Cancelled));
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void OwnReadyContextsDoNotCompete() {
  auto runtime = MakeTestRuntime({1, 1, 8 * MiB});
  Session session(runtime, MiB);
  std::array<bool, 2> observations{true, true};
  auto query = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    observations[index] = query.ShouldYield();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  query->Wait();
  CHECK(!observations[0] && !observations[1]);
}

void AnotherQueryWorksWhileItHoldsAThread() {
  auto runtime = MakeTestRuntime({3, 1, 8 * MiB});
  Session session(runtime, MiB);
  const auto others = [&] {
    bool observed = false;
    RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
      observed = query.OthersWork();
      return InvokeResult::Finished;
    })->Wait();
    return observed;
  };
  ControlledCall held;
  const bool before = others();
  auto other = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    held();
    return InvokeResult::Finished;
  });
  held.entered.wait();
  const bool beside = others();
  held.release.count_down();
  other->Wait();
  CHECK(!before && beside && !others());
}

// The thread of a host call has no CPU task, and neither has its query here: the other query holds the only worker.
void AHostCallSeesOneOtherQuery() {
  auto runtime = MakeTestRuntime({1, 1, 8 * MiB});
  Session session(runtime, MiB);
  ControlledCall held;
  std::latch asked{1};
  bool alone = true, beside = false;
  auto query = RuntimeAccess::Start(session, [&, first = true](QueryState& state, std::size_t) mutable {
    if (!std::exchange(first, false)) return InvokeResult::Finished;
    state.StartHostCall([&] {
      alone = !state.OthersWork();
      asked.count_down();
      held.entered.wait();
      beside = state.OthersWork();
      held.release.count_down();
      state.Wake();
    });
    return InvokeResult::Waiting;
  });
  asked.wait();
  auto other = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    held();
    return InvokeResult::Finished;
  });
  query->Wait();
  other->Wait();
  CHECK(alone && beside);
}

// The contexts of one query begin and end all the time. None may take another one for a different query.
void AQueryAloneSeesNoOthers() {
  auto runtime = MakeTestRuntime({4, 1, 8 * MiB});
  Session session(runtime, MiB);
  std::array<int, 16> turns{};
  std::atomic<int> mistakes{0};
  RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    mistakes += query.OthersWork();
    return ++turns[index] == 500 ? InvokeResult::Finished : InvokeResult::Ready;
  }, {}, {}, turns.size())->Wait();
  CHECK(mistakes == 0);
}

void AssignedQueryWithReadyContextCompetes() {
  auto runtime = MakeTestRuntime({2, 1, 8 * MiB});
  Session session(runtime, MiB);
  ControlledCall probe_turn, owner_turn;
  bool observed = false;
  auto probe = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    probe_turn();
    observed = query.ShouldYield();
    return InvokeResult::Finished;
  });
  probe_turn.entered.wait();
  auto owner = RuntimeAccess::Start(session, [&](QueryState&, std::size_t index) {
    if (index == 0) owner_turn();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  owner_turn.entered.wait();
  probe_turn.release.count_down();
  probe->Wait();
  owner_turn.release.count_down();
  owner->Wait();
  CHECK(observed);
}

#ifdef QUIXOTE_TEST_TBB
void ReadyQueryReturnsTheSharedTbbWorker() {
  auto runtime = MakeTestRuntime({1, 1, MiB});
  Session session(runtime, 4096);
  std::atomic<bool> finish{false};
  std::promise<void> ran;
  auto foreign = ran.get_future();
  bool first = true;
  auto query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    if (first) {
      first = false;
      oneapi::tbb::this_task_arena::enqueue([&] { ran.set_value(); });
    }
    return finish.load() ? InvokeResult::Finished : InvokeResult::Ready;
  });
  const bool progressed = foreign.wait_for(2s) == std::future_status::ready;
  finish = true;
  query->Wait();
  foreign.wait();
  CHECK(progressed);
}

void ExternalWorkerLimitPreservesQueryFairness() {
  for (std::size_t parallelism : {1U, 2U}) {
    ControlledCall first_turn;
    std::vector<int> order;
    unsigned calls = 0;
    bool yielded = false;
    auto runtime = MakeTestRuntime({5, 1, 8 * MiB});
    oneapi::tbb::global_control limit(
        oneapi::tbb::global_control::max_allowed_parallelism, parallelism);
    Session session(runtime, MiB);
    auto first = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
      if (++calls == 1) {
        first_turn();
      }
      if (query.ShouldYield()) {
        yielded = true;
        return InvokeResult::Ready;
      }
      order.push_back(2);
      return InvokeResult::Finished;
    });
    first_turn.entered.wait();
    std::shared_ptr<QueryState> second;
    try {
      second = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
        order.push_back(1);
        return InvokeResult::Finished;
      });
    } catch (...) {
      first->Cancel();
      first_turn.release.count_down();
      try { first->Wait(); } catch (...) {}
      throw;
    }
    first_turn.release.count_down();
    first->Wait();
    second->Wait();
    runtime->Close();
    CHECK(yielded);
    CHECK(calls >= 2);
    CHECK(order == (std::vector<int>{1, 2}));
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
}

void ReleasedWorkerLimitAllowsIndependentProgress() {
  oneapi::tbb::global_control outer_limit(
      oneapi::tbb::global_control::max_allowed_parallelism, 3);
  std::optional<oneapi::tbb::global_control> limit(std::in_place,
      oneapi::tbb::global_control::max_allowed_parallelism, 1);
  ControlledCall first_turn;
  auto runtime = MakeTestRuntime({2, 1, 8 * MiB});
  Session session(runtime, MiB);
  auto first = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    first_turn();
    return InvokeResult::Finished;
  });
  first_turn.entered.wait();
  std::shared_ptr<QueryState> second;
  bool waited_under_limit = false, finished_after_release = false;
  try {
    second = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
      return InvokeResult::Finished;
    });
    waited_under_limit = !second->WaitFor(0ms);
    limit.reset();
    first->Wake();  // Exercise a wake while the first invocation stays held.
    finished_after_release = second->WaitFor(2s);
  } catch (...) {
    first->Cancel();
    first_turn.release.count_down();
    try { first->Wait(); } catch (...) {}
    throw;
  }
  first_turn.release.count_down();
  first->Wait();
  second->Wait();
  runtime->Close();
  CHECK(waited_under_limit && finished_after_release);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

void SubmittedOwnContextsAndCancellationDoNotStarve() {
  oneapi::tbb::global_control limit(
      oneapi::tbb::global_control::max_allowed_parallelism, 1);
  ControlledCall first_turn;
  bool child_invoked = false;
  unsigned calls = 0;
  auto runtime = MakeTestRuntime({5, 1, 8 * MiB});
  Session session(runtime, MiB);
  std::array<bool, 2> own_yielded{true, true};
  auto own = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t index) {
    own_yielded[index] = query.ShouldYield();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  own->Wait();
  auto first = RuntimeAccess::Start(session, [&](QueryState& query, std::size_t) {
    if (++calls == 1) first_turn();
    return query.ShouldYield() ? InvokeResult::Ready : InvokeResult::Finished;
  });
  first_turn.entered.wait();
  std::shared_ptr<QueryState> cancelled;
  try {
    cancelled = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      child_invoked = true;
      return InvokeResult::Finished;
    });
    cancelled->Cancel();
  } catch (...) {
    first->Cancel();
    first_turn.release.count_down();
    try { first->Wait(); } catch (...) {}
    throw;
  }
  first_turn.release.count_down();
  const bool completed = first->WaitFor(2s);
  if (!completed) first->Cancel();
  const bool first_failed = Failed(first, ErrorCode::Cancelled);
  const bool child_cancelled = Failed(cancelled, ErrorCode::Cancelled);
  runtime->Close();
  CHECK(completed && !first_failed);
  CHECK(child_cancelled && !child_invoked);
  CHECK(!own_yielded[0] && !own_yielded[1]);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}
#endif

void ConcurrentWakeAndDirectHandoffStress() {
  auto runtime = MakeTestRuntime({8, 1, 16 * MiB});
  Session session(runtime, 8 * MiB);
  constexpr std::size_t contexts = 16;
  constexpr int rounds = 200;
  std::atomic<int> released{0};
  std::vector<int> progress(contexts, 0);
  auto query = RuntimeAccess::Start(session, [&](QueryState& state, std::size_t index) {
    if (index == 0) {
      const int cur = released.load(std::memory_order_acquire);
      if (cur >= rounds) return InvokeResult::Finished;
      released.store(cur + 1, std::memory_order_release);
      state.Wake();
      return InvokeResult::Ready;
    }
    const int target = released.load(std::memory_order_acquire);
    if (progress[index] < target) {
      progress[index] = target;
      return progress[index] >= rounds ? InvokeResult::Finished : InvokeResult::Ready;
    }
    return progress[index] >= rounds ? InvokeResult::Finished : InvokeResult::Waiting;
  }, {}, {}, contexts);
  CHECK(query->WaitFor(5s));
  query->Wait();
  for (std::size_t i = 1; i < contexts; ++i) CHECK(progress[i] == rounds);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void CompletedQueryReleasesMetadataBeforeWaitReturns() {
  auto runtime = MakeTestRuntime({1, 1, 2 * MiB});
  const auto runtime_baseline = runtime->stats().metadata_logical_bytes;
  {
    Session session(runtime, MiB);
    const auto session_baseline = runtime->stats().metadata_logical_bytes;
    CHECK(session_baseline > runtime_baseline);

    // Active query accounts for its QueryState metadata, and releases it before Wait returns.
    std::latch entered(1), release(1);
    auto active = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
      entered.count_down();
      release.wait();
      return InvokeResult::Finished;
    });
    entered.wait();
    CHECK(runtime->stats().metadata_logical_bytes > session_baseline);
    release.count_down();
    active->Wait();
    CHECK(runtime->stats().metadata_logical_bytes == session_baseline);
    active.reset();
    CHECK(runtime->stats().metadata_logical_bytes == session_baseline);

    // Queries spanning extra_io_words_ (> 64 contexts) also release resized metadata before Wait returns
    // while keeping HasOutstandingIO safe across concurrent cleanup.
    for (int i = 0; i < 16; ++i) {
      std::atomic<bool> done{false};
      auto wide = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
        return InvokeResult::Finished;
      }, {}, {}, 65);
      std::jthread reader([&] {
        while (!done.load(std::memory_order_acquire)) (void)wide->HasOutstandingIO(64);
      });
      wide->Wait();
      done.store(true, std::memory_order_release);
      reader.join();
      CHECK(!wide->HasOutstandingIO(64));
      CHECK(runtime->stats().metadata_logical_bytes == session_baseline);
    }

    // Admission failures finalize and release query metadata before Wait throws.
    auto rejected = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
      return InvokeResult::Finished;
    }, 4 * MiB);
    CHECK(Failed(rejected, ErrorCode::ResourceLimit));
    CHECK(runtime->stats().metadata_logical_bytes == session_baseline);

    // Profiled queries release the runtime's profiler reference before Wait returns.
    auto binding = RuntimeAccess::Bind(session);
    {
      auto profiler = std::make_shared<QueryProfiler>(RuntimeAccess::Ledger(binding), 1, 1, 1, std::nullopt);
      auto profiled = RuntimeAccess::Start(binding, [](QueryState&, std::size_t) {
        return InvokeResult::Finished;
      }, {}, {}, 1, {}, false, profiler);
      profiled->Wait();
      auto snapshot = profiler->TakeSnapshot();
      profiler.reset();
      snapshot.reset();
      CHECK(runtime->stats().metadata_logical_bytes == session_baseline);
    }

    // Repeat tight completions to exercise immediate post-Wait stats checks against worker unwind.
    for (int i = 0; i < 64; ++i) {
      auto quick = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
        return InvokeResult::Finished;
      });
      quick->Wait();
      CHECK(runtime->stats().metadata_logical_bytes == session_baseline);
    }
  }
  CHECK(runtime->stats().metadata_logical_bytes == runtime_baseline);
}

void HostDefaultsAndCgroupParsing() {
  // Explicit C++ RuntimeOptions{} defaults stay unchanged for existing SDK callers.
  const RuntimeOptions legacy{};
  CHECK(legacy.cpu_threads == 1);
  CHECK(legacy.io_threads == 1);
  CHECK(legacy.memory_limit == 512 * MiB);

  CHECK(RuntimeOptions::DefaultIoThreads(0) == 1);
  CHECK(RuntimeOptions::DefaultIoThreads(1) == 1);
  CHECK(RuntimeOptions::DefaultIoThreads(2) == 2);
  CHECK(RuntimeOptions::DefaultIoThreads(8) == 8);
  CHECK(RuntimeOptions::DefaultIoThreads(64) == 8);

  CHECK(RuntimeOptions::DefaultQueryMemoryLimit(0) == 1);
  CHECK(RuntimeOptions::DefaultQueryMemoryLimit(3) == 1);
  CHECK(RuntimeOptions::DefaultQueryMemoryLimit(4) == 1);
  CHECK(RuntimeOptions::DefaultQueryMemoryLimit(512 * MiB) == 120 * MiB);

  const auto host = RuntimeOptions::HostDefaults();
  CHECK(host.cpu_threads >= 1);
  CHECK(host.io_threads == RuntimeOptions::DefaultIoThreads(host.cpu_threads));
  CHECK(host.memory_limit > 0);
  auto runtime = MakeTestRuntime(host);
  CHECK(runtime->cpu_threads() == host.cpu_threads);
  CHECK(runtime->io_threads() == host.io_threads);
  CHECK(runtime->memory_limit() == host.memory_limit);
  const auto q_limit = RuntimeOptions::DefaultQueryMemoryLimit(runtime->memory_limit());
  Session session(runtime, q_limit);
  CHECK(session.query_memory_limit() == q_limit);

  const auto v2_paths = ParseProcSelfCgroup("0::/kubepods.slice/pod123\n");
  CHECK(v2_paths.v2.has_value() && *v2_paths.v2 == "/kubepods.slice/pod123");
  CHECK(!v2_paths.v1_cpu.has_value() && !v2_paths.v1_memory.has_value());

  const auto v1_paths = ParseProcSelfCgroup(
      "8:cpu,cpuacct:/docker/container1\n"
      "5:memory:/docker/container1\n"
      "0::/\n");
  CHECK(v1_paths.v2.has_value() && *v1_paths.v2 == "/");
  CHECK(v1_paths.v1_cpu.has_value() && *v1_paths.v1_cpu == "/docker/container1");
  CHECK(v1_paths.v1_memory.has_value() && *v1_paths.v1_memory == "/docker/container1");

  CHECK(!ParseCgroupV2CpuMax("max 100000\n").has_value());
  CHECK(ParseCgroupV2CpuMax("200000 100000\n") == std::optional<std::size_t>{2});
  CHECK(ParseCgroupV2CpuMax("50000 100000\n") == std::optional<std::size_t>{1});
  CHECK(ParseCgroupV2CpuMax("250000 100000\n") == std::optional<std::size_t>{3});
  CHECK(!ParseCgroupV2CpuMax("bad input").has_value());

  CHECK(!ParseCgroupV1CpuQuota("-1\n", "100000\n").has_value());
  CHECK(!ParseCgroupV1CpuQuota("0\n", "100000\n").has_value());
  CHECK(ParseCgroupV1CpuQuota("400000\n", "100000\n") == std::optional<std::size_t>{4});
  CHECK(ParseCgroupV1CpuQuota("150000\n", "100000\n") == std::optional<std::size_t>{2});

  constexpr uint64_t host_16g = 16ULL * 1024 * 1024 * 1024;
  CHECK(!ParseCgroupMemoryMax("max\n", host_16g).has_value());
  CHECK(!ParseCgroupMemoryMax("0\n", host_16g).has_value());
  CHECK(!ParseCgroupMemoryMax("9223372036854771712\n", host_16g).has_value());
  CHECK(ParseCgroupMemoryMax("1073741824\n", host_16g) == std::optional<uint64_t>{1024ULL * MiB});
  // What is left. An answer that makes no sense is none, and then no query takes more on account of it.
  CHECK(ParseMemAvailable("MemTotal:  16000 kB\nMemFree:    100 kB\nMemAvailable:    2048 kB\nBuffers: 1 kB\n") == std::optional<uint64_t>{2 * MiB});
  for (const auto* wrong : {"", "MemTotal: 16000 kB\n", "MemAvailable:\n", "MemAvailable: many kB\n", "MemAvailable: 2048\n", "NotMemAvailable: 2048 kB\n", "MemAvailable: 99999999999999999999 kB\n"})
    CHECK(!ParseMemAvailable(wrong));
  const std::string stat = "anon 7\nfile 3145728\ninactive_file 1048576\nactive_file 2097152\n";
  CHECK(LeftInContainer(8 * MiB, "5242880\n", stat, {"inactive_file"}) == std::optional<uint64_t>{4 * MiB});
  CHECK(LeftInContainer(8 * MiB, "5242880\n", "", {"inactive_file"}) == std::optional<uint64_t>{3 * MiB});  // Nothing can go.
  CHECK(LeftInContainer(4 * MiB, "9242880\n", stat, {"inactive_file"}) == std::optional<uint64_t>{0});
  CHECK(!LeftInContainer(8 * MiB, "", stat, {"inactive_file"}) && !LeftInContainer(8 * MiB, "much", stat, {"inactive_file"}));
  CHECK(LeftInContainer(8 * MiB, "5242880\n", stat, {"inactive_file", "active_file"}) == std::optional<uint64_t>{6 * MiB});
  const auto now = AvailableMemory();
  CHECK(now && *now > 0 && *now < uint64_t{1} << 50);  // Each system that the tests run on answers.
  // 80% from 480 MiB on. Below, 96 MiB stay free, but at least half is for queries.
  for (const auto& [container, limit] : {std::pair{4000, 3200}, {1000, 800}, {500, 400}, {480, 384}, {384, 288}, {256, 160}, {192, 96}, {128, 64}, {10, 5}})
    CHECK(DefaultLimitInContainer(container * MiB) == limit * MiB);

  const auto mounts = ParseProcSelfMountinfo(
      "29 24 0:26 / /sys/fs/cgroup rw,nosuid - cgroup2 cgroup2 rw\n"
      "35 24 0:31 / /sys/fs/cgroup/cpu,cpuacct rw,nosuid shared:10 - cgroup cgroup rw,cpu,cpuacct\n"
      "36 24 0:32 /docker/container1 /mnt/cpu\\040bound rw,nosuid - cgroup cgroup rw,cpu,cpuacct\n"
      "37 24 0:33 /docker/other /mnt/other rw,nosuid - cgroup cgroup rw,cpu\n"
      "38 24 0:34 /docker/container1 /sys/fs/cgroup/memory rw,nosuid - cgroup cgroup rw,memory\n");
  CHECK(mounts.v2.size() == 1 && mounts.v2[0].mount_point == "/sys/fs/cgroup");
  CHECK(mounts.v1_cpu.size() == 3);
  CHECK(mounts.v1_cpu[0].mount_point == "/sys/fs/cgroup/cpu,cpuacct");
  CHECK(mounts.v1_cpu[1].mount_point == "/mnt/cpu bound");
  CHECK(mounts.v1_memory.size() == 1 && mounts.v1_memory[0].root == "/docker/container1");

  CHECK(TranslateCgroupPath("/", "/kubepods/pod1") == std::optional<std::string>{"/kubepods/pod1"});
  CHECK(TranslateCgroupPath("/docker/container1", "/docker/container1") == std::optional<std::string>{"/"});
  CHECK(TranslateCgroupPath("/docker/container1", "/docker/container1/sub") == std::optional<std::string>{"/sub"});
  CHECK(!TranslateCgroupPath("/docker/other", "/docker/container1").has_value());

  // Overlapping mounts return every matching mount (and exclude unrelated mounts).
  const auto cpu_targets = ResolveCgroupMounts(mounts.v1_cpu, "/docker/container1/worker");
  CHECK(cpu_targets.size() == 2);
  CHECK(cpu_targets[0].mount_point == "/sys/fs/cgroup/cpu,cpuacct");
  CHECK(cpu_targets[0].relative_path == "/docker/container1/worker");
  CHECK(cpu_targets[1].mount_point == "/mnt/cpu bound");
  CHECK(cpu_targets[1].relative_path == "/worker");

  // Combined cpu,cpuacct mount without a /sys/fs/cgroup/cpu alias resolves cleanly.
  const std::vector<CgroupMount> combined_only = {{"/", "/sys/fs/cgroup/cpu,cpuacct"}};
  const auto combined_targets = ResolveCgroupMounts(combined_only, "/docker/abc");
  CHECK(combined_targets.size() == 1);
  CHECK(combined_targets[0].mount_point == "/sys/fs/cgroup/cpu,cpuacct");
  CHECK(combined_targets[0].relative_path == "/docker/abc");

  // Virtualized cgroup namespace reporting "/" still resolves to the container mount.
  const auto ns_targets = ResolveCgroupMounts(mounts.v1_memory, "/");
  CHECK(ns_targets.size() == 1);
  CHECK(ns_targets[0].mount_point == "/sys/fs/cgroup/memory");
  CHECK(ns_targets[0].relative_path == "/");

  // Overlapping mounts: parent limit visible via full root mount must apply even
  // when a deeper bind mount has no limit at the leaf.
  const auto tmp_root = std::filesystem::temp_directory_path() /
      ("quixote_cgroup_test_" + std::to_string(std::hash<std::thread::id>{}(std::this_thread::get_id())));
  std::error_code ec;
  std::filesystem::remove_all(tmp_root, ec);
  auto write_text = [](const std::filesystem::path& path, std::string_view body) {
    std::filesystem::create_directories(path.parent_path());
    std::ofstream out(path);
    out << body;
  };
  const auto full_cpu = tmp_root / "full_cpu";
  const auto bind_cpu = tmp_root / "bind_cpu";
  const auto full_mem = tmp_root / "full_mem";
  const auto bind_mem = tmp_root / "bind_mem";
  write_text(full_cpu / "docker/cpu.cfs_quota_us", "200000\n");
  write_text(full_cpu / "docker/cpu.cfs_period_us", "100000\n");
  write_text(full_cpu / "docker/c1/worker/cpu.cfs_quota_us", "-1\n");
  write_text(full_cpu / "docker/c1/worker/cpu.cfs_period_us", "100000\n");
  write_text(bind_cpu / "worker/cpu.cfs_quota_us", "-1\n");
  write_text(bind_cpu / "worker/cpu.cfs_period_us", "100000\n");
  write_text(full_mem / "docker/memory.limit_in_bytes", "1073741824\n");
  write_text(bind_mem / "worker/memory.limit_in_bytes", "9223372036854771712\n");

  CgroupPaths test_paths;
  test_paths.v1_cpu = "/docker/c1/worker";
  test_paths.v1_memory = "/docker/c1/worker";
  CgroupMounts test_mounts;
  test_mounts.v1_cpu = {{"/docker/c1", bind_cpu.string()}, {"/", full_cpu.string()}};
  test_mounts.v1_memory = {{"/docker/c1", bind_mem.string()}, {"/", full_mem.string()}};
  CHECK(ReadCgroupCpuLimit(test_paths, test_mounts, true) == std::optional<std::size_t>{2});
  CHECK(ReadCgroupMemoryLimit(test_paths, test_mounts, true, host_16g) == std::optional<uint64_t>{1024ULL * MiB});

  // Container-relative subgroup "/worker" when mountinfo retains host-side mount
  // roots: recover limits from mounts containing "/worker" and ignore unrelated mounts.
  const auto ns_cpu = tmp_root / "ns_cpu";
  const auto other_cpu = tmp_root / "other_cpu";
  const auto ns_mem = tmp_root / "ns_mem";
  const auto other_mem = tmp_root / "other_mem";
  write_text(ns_cpu / "cpu.cfs_quota_us", "300000\n");
  write_text(ns_cpu / "cpu.cfs_period_us", "100000\n");
  write_text(ns_cpu / "worker/cpu.cfs_quota_us", "-1\n");
  write_text(ns_cpu / "worker/cpu.cfs_period_us", "100000\n");
  write_text(other_cpu / "cpu.cfs_quota_us", "100000\n");
  write_text(other_cpu / "cpu.cfs_period_us", "100000\n");
  write_text(ns_mem / "memory.limit_in_bytes", "2147483648\n");
  write_text(ns_mem / "worker/memory.limit_in_bytes", "9223372036854771712\n");
  write_text(other_mem / "memory.limit_in_bytes", "536870912\n");

  CgroupPaths ns_paths;
  ns_paths.v1_cpu = "/worker";
  ns_paths.v1_memory = "/worker";
  CgroupMounts ns_mounts;
  ns_mounts.v1_cpu = {{"/docker/other", other_cpu.string()}, {"/docker/c1", ns_cpu.string()}};
  ns_mounts.v1_memory = {{"/docker/other", other_mem.string()}, {"/docker/c1", ns_mem.string()}};
  CHECK(ReadCgroupCpuLimit(ns_paths, ns_mounts, true) == std::optional<std::size_t>{3});
  CHECK(ReadCgroupMemoryLimit(ns_paths, ns_mounts, true, host_16g) == std::optional<uint64_t>{2048ULL * MiB});

  std::filesystem::remove_all(tmp_root, ec);
}

int main() {
  try {
    RUN(HostDefaultsAndCgroupParsing());
    RUN(InitialGrantSafety());
    RUN(SharedWork());
    RUN(SharedWorkRunsNoCancelHook());
#ifdef QUIXOTE_TEST_TBB
    RUN(SharedWorkWithoutAWorker());
    RUN(ReadyQueryReturnsTheSharedTbbWorker());
    RUN(ExternalWorkerLimitPreservesQueryFairness());
    RUN(ReleasedWorkerLimitAllowsIndependentProgress());
    RUN(SubmittedOwnContextsAndCancellationDoNotStarve());
#endif
    // From here on with the own pool too, where time_slice_test looks at when a context gives way.
    const GiveWayAtOnce at_once;
    RUN(CompetingCPUReadiness());
    RUN(OwnReadyContextsDoNotCompete());
    RUN(AnotherQueryWorksWhileItHoldsAThread());
    RUN(AHostCallSeesOneOtherQuery());
    RUN(AQueryAloneSeesNoOthers());
    RUN(AssignedQueryWithReadyContextCompetes());
    RUN(HeldResultsAndRetry());
    RUN(OldestFittingAdmission());
    RUN(QueuedAdmissionSurvivesFailuresAndCancellation());
    RUN(CancellationHookAllowsUnrelatedCompletion());
    RUN(TaskBodyRunsNoHook());
    RUN(OutsideFreeRunsNoHook());
    RUN(RefusedQueryIsCleanedUpByAFreeWorker());
    RUN(RefusedQueryDoesNotWaitForALongTask());
    RUN(ASlowHookDoesNotHideTheNextOne());
    RUN(ASlowHookDoesNotKeepTheHandOver());
    RUN(HandoffRechecksQueuedAdmission());
    RUN(HeldReleaseWakesAdmission());
    RUN(IdleWorkerStealsOldestLocalTask());
    RUN(YieldingQueryCannotStarveAnOlderLocalQuery());
    RUN(BlockedPeerGetsService(64, 0));
    RUN(BlockedPeerGetsService(0, 64));
    RUN(BlockedPeerGetsService(64, 64));
    RUN(ThiefRotatesAcrossBackloggedPeers(false));
    RUN(ThiefRotatesAcrossBackloggedPeers(true));
    RUN(ReadyContinuationYieldsToExecutorWork(false));
    RUN(ReadyContinuationYieldsToExecutorWork(true));
    RUN(UncontendedReadyTurnsShareOneDispatch());
    RUN(WakeBeforeSuspensionAndRotation());
    RUN(ConcurrentWakeAndDirectHandoffStress());
    RUN(OutstandingIOAcrossWordBoundary());
    RUN(BlockedIOAndFirstFailure());
    RUN(HostCallLeavesItsContextFree());
    RUN(ReleaseLeavesTheContextFree());
    RUN(ABusyWorkerTakesTheContextOfARelease());
    RUN(PendingIOCancellationAndSessionClose());
    RUN(ContextFailureAndRuntimeDestruction());
    RUN(AcceptedQueuedTaskStillSettles());
    RUN(LastPublicOwnersDrainExternally());
    RUN(InvalidLimitsAndContextBudget());
    RUN(AdmittedOutputCanExceedRuntimeLimit());
    RUN(IOFailureAndRuntimeClose());
    RUN(ParallelQueriesNeverOverlapTheirOwnContext());
    RUN(CompletedOutputDrainsAndPreservesFailure());
    RUN(WorkerGivesUpOnACompletedQuery());
    RUN(CompletedQueryReleasesMetadataBeforeWaitReturns());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
