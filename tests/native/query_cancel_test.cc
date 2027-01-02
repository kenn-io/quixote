// SPDX-License-Identifier: MIT
// Per-execution cancellation through CancelSource and ExecutionOptions::cancel.
#include <atomic>
#include <condition_variable>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "end_if_stuck.h"
#include "quixote/cancel_token.h"
#include "quixote/error.h"
#include "quixote/file.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#if defined(QUIXOTE_TEST_PARQUET)
#include "quixote/parquet.h"
#endif

using namespace quixote;

namespace {
const Schema kNumbers{{{"n", Type::Int64, false, {}}}, {}};

struct BlockingSource final : BatchSource {
  explicit BlockingSource(int64_t value, int batches = 1) : value_(value), remaining_(batches) {}
  const Schema& schema() const override { return kNumbers; }
  std::optional<Batch> Next() override {
    if (remaining_ <= 0) return std::nullopt;
    if (entered_on_batch_ == delivered_) {
      {
        std::lock_guard lock(mutex_);
        entered_ = true;
      }
      cv_.notify_all();
      std::unique_lock lock(mutex_);
      cv_.wait(lock, [&] { return released_ || cancelled_; });
      if (cancelled_) throw EngineError(ErrorCode::Cancelled, "source cancelled");
    }
    ++delivered_;
    --remaining_;
    return FixtureBatch(kNumbers, {{value_}});
  }
  void RequestCancel() noexcept override {
    {
      std::lock_guard lock(mutex_);
      cancelled_ = true;
      ++cancel_calls_;
    }
    cv_.notify_all();
  }
  void WaitEntered() {
    std::unique_lock lock(mutex_);
    cv_.wait(lock, [&] { return entered_; });
  }
  void Release() {
    {
      std::lock_guard lock(mutex_);
      released_ = true;
    }
    cv_.notify_all();
  }
  void BlockOnBatch(int batch_index) { entered_on_batch_ = batch_index; }
  bool cancelled() const {
    std::lock_guard lock(mutex_);
    return cancelled_;
  }
  int cancel_calls() const {
    std::lock_guard lock(mutex_);
    return cancel_calls_;
  }

 private:
  int64_t value_;
  int remaining_;
  int delivered_ = 0;
  int entered_on_batch_ = 0;
  mutable std::mutex mutex_;
  std::condition_variable cv_;
  bool entered_ = false;
  bool released_ = false;
  bool cancelled_ = false;
  int cancel_calls_ = 0;
};

struct CallbackSource final : BatchSource {
  explicit CallbackSource(std::function<std::optional<Batch>()> next, std::function<void()> on_cancel = {})
      : next_(std::move(next)), on_cancel_(std::move(on_cancel)) {}
  const Schema& schema() const override { return kNumbers; }
  std::optional<Batch> Next() override { return next_(); }
  void RequestCancel() noexcept override {
    ++cancel_calls;
    if (on_cancel_) on_cancel_();
  }
  std::atomic<int> cancel_calls{0};

 private:
  std::function<std::optional<Batch>()> next_;
  std::function<void()> on_cancel_;
};

template <class F>
ErrorCode ExpectError(F run) {
  try {
    run();
  } catch (const EngineError& error) {
    return error.code();
  }
  throw std::runtime_error("expected EngineError");
}

int64_t OnlyInt64(const Table& table) {
  const auto values = Values(table, 0);
  CHECK(values.size() == 1 && values[0].has_value());
  return *values[0];
}

void CancelSourceBasics() {
  CancelSource source;
  CancelSource copy = source;
  const CancelToken token = source.token();
  CHECK(!source.cancelled() && !copy.cancelled() && !token.cancelled());
  int calls = 0;
  const auto cb = token.OnCancel([&] { ++calls; });

  // Destroying a copy does not cancel the shared state.
  { CancelSource temporary = source; }
  CHECK(!source.cancelled() && !token.cancelled() && calls == 0);

  copy.Cancel();
  CHECK(source.cancelled() && copy.cancelled() && token.cancelled() && calls == 1);
  source.Cancel();
  CHECK(calls == 1);

  // Moved-from source is harmless and yields a never-cancelled token.
  CancelSource moved = std::move(source);
  CHECK(!source.cancelled());
  source.Cancel();
  CHECK(!source.cancelled());
  const CancelToken empty = source.token();
  CHECK(!empty.cancelled());
  int empty_calls = 0;
  const auto empty_cb = empty.OnCancel([&] { ++empty_calls; });
  source.Cancel();
  CHECK(empty_calls == 0);
  CHECK(moved.cancelled());
}

void CancelOneOfTwoConcurrentExecutionsInSameSession() {
  auto runtime = MakeTestRuntime({4, 4, 256 << 20});
  Session session(runtime, 32 << 20);
  auto src1 = std::make_shared<BlockingSource>(11);
  auto src2 = std::make_shared<BlockingSource>(22);
  std::atomic<int> open1_cancelled{0}, open2_cancelled{0};

  Query q1 = session.FromSource(kNumbers, [&](const ScanRequest& req) {
    if (req.cancel.cancelled()) ++open1_cancelled;
    return src1;
  });
  Query q2 = session.FromSource(kNumbers, [&](const ScanRequest& req) {
    if (req.cancel.cancelled()) ++open2_cancelled;
    return src2;
  });

  CancelSource cancel1, cancel2;
  std::optional<ErrorCode> code1;
  std::optional<int64_t> result2;
  std::thread t1([&] { code1 = ExpectError([&] { (void)q1.Collect({.cancel = cancel1.token()}); }); });
  std::thread t2([&] { result2 = OnlyInt64(q2.Collect({.cancel = cancel2.token()})); });

  src1->WaitEntered();
  src2->WaitEntered();

  cancel1.Cancel();
  t1.join();
  CHECK(code1 == ErrorCode::Cancelled);
  CHECK(src1->cancelled() && src1->cancel_calls() == 1);
  CHECK(!src2->cancelled() && src2->cancel_calls() == 0);
  CHECK(!cancel2.cancelled());

  src2->Release();
  t2.join();
  CHECK(result2.has_value() && *result2 == 22);
  CHECK(open1_cancelled.load() == 0 && open2_cancelled.load() == 0);

  // Session stays open and usable after per-execution cancellation.
  CHECK(OnlyInt64(session.Sql("SELECT 7").Collect()) == 7);

  // Reusing a cancelled token rejects immediately without opening or claiming a one-shot source.
  std::atomic<int> open_calls{0};
  Query lazy = session.FromSource(kNumbers, [&](const ScanRequest&) -> std::shared_ptr<BatchSource> {
    ++open_calls;
    return std::make_shared<BlockingSource>(99);
  });
  CHECK(ExpectError([&] { (void)lazy.Collect({.cancel = cancel1.token()}); }) == ErrorCode::Cancelled);
  CHECK(open_calls.load() == 0);

  auto one_shot = std::make_shared<BlockingSource>(33);
  one_shot->Release();
  Query direct = session.FromSource(one_shot);
  CHECK(ExpectError([&] { (void)direct.Collect({.cancel = cancel1.token()}); }) == ErrorCode::Cancelled);
  // One-shot source was not claimed and still works for a subsequent execution.
  CHECK(OnlyInt64(direct.Collect()) == 33);
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void CancelQueuedInAdmission() {
  constexpr uint64_t kLimit = 8 << 20;
  auto runtime = MakeTestRuntime({4, 4, kLimit});
  Session session(runtime, kLimit);
  auto holder = std::make_shared<BlockingSource>(1);
  Query q1 = session.FromSource(holder);
  Query q2 = session.Sql("SELECT 2");

  std::optional<int64_t> r1;
  std::thread t1([&] { r1 = OnlyInt64(q1.Collect({.memory_limit = kLimit})); });
  holder->WaitEntered();

  // q2 requests the full runtime limit, so it must stay queued in Admission until q1 finishes or q2 is cancelled.
  CancelSource cancel2;
  std::optional<ErrorCode> code2;
  std::thread t2([&] {
    code2 = ExpectError([&] { (void)q2.Collect({.memory_limit = kLimit, .cancel = cancel2.token()}); });
  });
  const auto ledger = detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(session));
  while (ledger->waiting.load(std::memory_order_acquire) == 0) std::this_thread::yield();

  // Cancel q2 while q1 still holds the entire runtime budget; q2 must fail without waiting for q1.
  cancel2.Cancel();
  t2.join();
  CHECK(code2 == ErrorCode::Cancelled);

  holder->Release();
  t1.join();
  CHECK(r1.has_value() && *r1 == 1);
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);

  // Even when every CPU and I/O worker is occupied, cancelling a queued query must complete
  // immediately without running cleanup/destructors on the cancelling thread.
  {
    auto tight_rt = MakeTestRuntime({1, 1, kLimit});
    Session tight_session(tight_rt, kLimit);
    std::latch cpu_entered(1), io_entered(1);
    std::mutex gate_mu;
    std::condition_variable gate_cv;
    bool release_workers = false;
    auto wait_release = [&] {
      std::unique_lock lock(gate_mu);
      gate_cv.wait(lock, [&] { return release_workers; });
    };
    auto blocker = detail::RuntimeAccess::Start(
        tight_session,
        [&](detail::QueryState& qs, std::size_t ctx) {
          qs.StartIO(ctx, [&] {
            io_entered.count_down();
            wait_release();
          });
          cpu_entered.count_down();
          wait_release();
          return detail::InvokeResult::Finished;
        },
        kLimit, {}, 1);
    io_entered.wait();
    cpu_entered.wait();

    // Queue spy_query FIRST so cleanup claims it first; its destructor waits for q_busy to finish.
    // Cancelling both while CPU and I/O pools are full must hand off q_busy to another waiting thread
    // from GoAwayLocked() rather than deadlocking behind spy_query's blocking destructor.
    for (int iter = 0; iter < 5; ++iter) {
      std::latch busy_done(1);
      std::atomic<bool> dtor_entered{false};
      std::thread::id dtor_tid{};
      struct WaitingDestroySpy {
        std::latch* busy_done;
        std::atomic<bool>* dtor_entered;
        std::thread::id* dtor_tid;
        ~WaitingDestroySpy() {
          *dtor_tid = std::this_thread::get_id();
          dtor_entered->store(true, std::memory_order_release);
          busy_done->wait();
        }
      };

      CancelSource cancel_spy;
      auto spy_query = detail::RuntimeAccess::Start(
          detail::RuntimeAccess::Bind(tight_session),
          [spy = std::make_shared<WaitingDestroySpy>(&busy_done, &dtor_entered, &dtor_tid)](
              detail::QueryState&, std::size_t) {
            (void)spy;
            return detail::InvokeResult::Finished;
          },
          kLimit, {}, 1, {}, false, {}, SIZE_MAX, nullptr, 0, false, {}, true, cancel_spy.token());
      const auto tight_ledger = detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(tight_session));
      while (tight_ledger->waiting.load(std::memory_order_acquire) == 0) std::this_thread::yield();

      CancelSource cancel_busy;
      std::optional<ErrorCode> busy_code;
      std::thread t_busy([&] {
        Query q_busy = tight_session.Sql("SELECT 2");
        busy_code = ExpectError([&] { (void)q_busy.Collect({.memory_limit = kLimit, .cancel = cancel_busy.token()}); });
        busy_done.count_down();
      });
      while (tight_ledger->waiting.load(std::memory_order_acquire) < 2) std::this_thread::yield();

      // Both Cancel() calls return without blocking on the occupied pools or on WaitingDestroySpy's destructor.
      const auto cancel_tid = std::this_thread::get_id();
      cancel_spy.Cancel();
      cancel_busy.Cancel();
      t_busy.join();
      CHECK(busy_code == ErrorCode::Cancelled);
      CHECK(ExpectError([&] { spy_query->Wait(); }) == ErrorCode::Cancelled);
      CHECK(dtor_entered.load(std::memory_order_acquire));
      CHECK(dtor_tid != cancel_tid);
    }

    {
      std::lock_guard lock(gate_mu);
      release_workers = true;
    }
    gate_cv.notify_all();
    blocker->Wait();
    CHECK(tight_rt->stats().active_reserved_bytes == 0 && tight_rt->stats().working_live_bytes == 0);
  }
}

void CancelDuringStreamNext() {
  auto runtime = MakeTestRuntime({4, 4, 256 << 20});
  Session session(runtime, 32 << 20);
  auto source = std::make_shared<BlockingSource>(42, 2);
  source->BlockOnBatch(1);
  Query query = session.FromSource(source);

  CancelSource cancel;
  ResultStream stream = query.Stream({.cancel = cancel.token()});
  auto first = stream.Next();
  CHECK(first.has_value() && first->num_rows() == 1);

  std::thread canceller([&] {
    source->WaitEntered();
    cancel.Cancel();
  });
  CHECK(ExpectError([&] { (void)stream.Next(); }) == ErrorCode::Cancelled);
  canceller.join();
  CHECK(source->cancelled());

  // Pre-cancelled Stream() fails immediately without claiming the one-shot source.
  auto unused = std::make_shared<BlockingSource>(55);
  unused->Release();
  Query q2 = session.FromSource(unused);
  CHECK(ExpectError([&] { (void)q2.Stream({.cancel = cancel.token()}); }) == ErrorCode::Cancelled);
  CHECK(OnlyInt64(q2.Collect()) == 55);
}

void CancelFromQueryCallbackReturnsWithoutDeadlock() {
  auto runtime = MakeTestRuntime({2, 2, 128 << 20});
  Session session(runtime, 32 << 20);
  CancelSource cancel;
  std::atomic<bool> cancel_returned{false};

  auto source = std::make_shared<CallbackSource>([&]() -> std::optional<Batch> {
    cancel.Cancel();
    cancel_returned.store(true, std::memory_order_release);
    return FixtureBatch(kNumbers, {{1}});
  });
  Query query = session.FromSource(source);
  CHECK(ExpectError([&] { (void)query.Collect({.cancel = cancel.token()}); }) == ErrorCode::Cancelled);
  CHECK(cancel_returned.load(std::memory_order_acquire));
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

struct BlockingCatalog final : Catalog {
  std::function<std::optional<Query>(const BindContext&, const TableName&)> resolve;
  std::atomic<int> begin_calls{0};
  std::shared_ptr<CatalogTransaction> BeginStatement(const BindContext&) override {
    ++begin_calls;
    return std::make_shared<Tx>(*this);
  }
  struct Tx final : CatalogTransaction {
    explicit Tx(BlockingCatalog& owner) : owner(owner) {}
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override {
      return owner.resolve(context, name);
    }
    BlockingCatalog& owner;
  };
};

void SessionExecuteCancellationAndPlanning() {
  auto runtime = MakeTestRuntime({4, 4, 256 << 20});
  Session session(runtime, 32 << 20);
  auto catalog = std::make_shared<BlockingCatalog>();
  std::latch in_resolve{1};
  std::atomic<int> callback_ran{0};
  std::atomic<bool> saw_cancelled{false};
  catalog->resolve = [&](const BindContext& context, const TableName&) -> std::optional<Query> {
    std::latch stopped{1};
    const auto cb = context.cancel().OnCancel([&] {
      ++callback_ran;
      stopped.count_down();
    });
    in_resolve.count_down();
    stopped.wait();
    saw_cancelled.store(context.cancel().cancelled(), std::memory_order_release);
    return std::nullopt;
  };
  session.RegisterCatalog("ext", catalog);

  // Concurrent statement on the same session keeps running when the other is cancelled.
  auto sibling_source = std::make_shared<BlockingSource>(88);
  session.RegisterQuery("sibling", session.FromSource(sibling_source));

  CancelSource cancel_ext;
  std::optional<ErrorCode> ext_code;
  std::optional<int64_t> sibling_val;
  std::thread t_ext([&] {
    ext_code = ExpectError([&] {
      (void)session.Execute("SELECT * FROM ext.s.t", {}, {.cancel = cancel_ext.token()});
    });
  });
  std::thread t_sib([&] {
    auto res = session.Execute("SELECT n FROM sibling");
    CHECK(res.table.has_value());
    sibling_val = OnlyInt64(*res.table);
  });

  in_resolve.wait();
  sibling_source->WaitEntered();
  cancel_ext.Cancel();
  t_ext.join();
  CHECK(ext_code == ErrorCode::Cancelled);
  CHECK(saw_cancelled.load(std::memory_order_acquire));
  CHECK(callback_ran.load() == 1);
  CHECK(!sibling_source->cancelled());

  sibling_source->Release();
  t_sib.join();
  CHECK(sibling_val.has_value() && *sibling_val == 88);

  // Pre-cancelled Execute does not even enter BeginStatement.
  const int before = catalog->begin_calls.load();
  CHECK(ExpectError([&] {
    (void)session.Execute("SELECT * FROM ext.s.t", {}, {.cancel = cancel_ext.token()});
  }) == ErrorCode::Cancelled);
  CHECK(catalog->begin_calls.load() == before);

  // Multi-statement script stops between statements when cancelled during an earlier one.
  CancelSource script_cancel;
  auto step_source = std::make_shared<CallbackSource>([&]() -> std::optional<Batch> {
    script_cancel.Cancel();
    return FixtureBatch(kNumbers, {{5}});
  });
  session.RegisterQuery("step_src", session.FromSource(step_source));
  CHECK(ExpectError([&] {
    (void)session.Execute("CREATE TEMP TABLE seen AS SELECT 1 AS v; SELECT n FROM step_src; CREATE TEMP TABLE never_made AS SELECT 2 AS v",
                          {}, {.cancel = script_cancel.token()});
  }) == ErrorCode::Cancelled);
  CHECK(OnlyInt64(session.Sql("SELECT v FROM seen").Collect()) == 1);
  CHECK(ExpectError([&] { (void)session.Sql("SELECT v FROM never_made").Collect(); }) == ErrorCode::Invalid);
}

void NestedExecutePreservesBothParents() {
  auto runtime = MakeTestRuntime({4, 4, 256 << 20});
  Session session(runtime, 32 << 20);
  auto outer_cat = std::make_shared<BlockingCatalog>();
  auto inner_cat = std::make_shared<BlockingCatalog>();
  session.RegisterCatalog("outer_c", outer_cat);
  session.RegisterCatalog("inner_c", inner_cat);

  // Case A: outer token cancels nested Execute even when nested Execute has its own uncancelled inner token.
  {
    CancelSource outer_cancel, inner_cancel;
    std::latch in_inner{1};
    std::atomic<bool> saw_cancelled{false};
    inner_cat->resolve = [&](const BindContext& ctx, const TableName&) -> std::optional<Query> {
      std::latch stopped{1};
      const auto cb = ctx.cancel().OnCancel([&] { stopped.count_down(); });
      in_inner.count_down();
      stopped.wait();
      saw_cancelled.store(ctx.cancel().cancelled(), std::memory_order_release);
      return std::nullopt;
    };
    outer_cat->resolve = [&](const BindContext&, const TableName&) -> std::optional<Query> {
      (void)session.Execute("SELECT * FROM inner_c.s.t", {}, {.cancel = inner_cancel.token()});
      return std::nullopt;
    };
    std::optional<ErrorCode> code;
    std::thread t([&] {
      code = ExpectError([&] {
        (void)session.Execute("SELECT * FROM outer_c.s.t", {}, {.cancel = outer_cancel.token()});
      });
    });
    in_inner.wait();
    outer_cancel.Cancel();
    t.join();
    CHECK(code == ErrorCode::Cancelled);
    CHECK(saw_cancelled.load(std::memory_order_acquire));
    CHECK(!inner_cancel.cancelled());
  }

  // Case B: inner token cancels nested Execute while outer token stays uncancelled and outer statement recovers.
  {
    CancelSource outer_cancel, inner_cancel;
    std::latch in_inner{1};
    std::atomic<bool> saw_cancelled{false};
    inner_cat->resolve = [&](const BindContext& ctx, const TableName&) -> std::optional<Query> {
      std::latch stopped{1};
      const auto cb = ctx.cancel().OnCancel([&] { stopped.count_down(); });
      in_inner.count_down();
      stopped.wait();
      saw_cancelled.store(ctx.cancel().cancelled(), std::memory_order_release);
      return std::nullopt;
    };
    outer_cat->resolve = [&](const BindContext& ctx, const TableName&) -> std::optional<Query> {
      const auto inner_code = ExpectError([&] {
        (void)session.Execute("SELECT * FROM inner_c.s.t", {}, {.cancel = inner_cancel.token()});
      });
      CHECK(inner_code == ErrorCode::Cancelled);
      CHECK(saw_cancelled.load(std::memory_order_acquire));
      CHECK(!ctx.cancel().cancelled());
      return session.FromTable(Table::FromBatches(kNumbers, {FixtureBatch(kNumbers, {{77}})}));
    };
    std::optional<int64_t> out;
    std::thread t([&] {
      auto res = session.Execute("SELECT n FROM outer_c.s.t", {}, {.cancel = outer_cancel.token()});
      CHECK(res.table.has_value());
      out = OnlyInt64(*res.table);
    });
    in_inner.wait();
    inner_cancel.Cancel();
    t.join();
    CHECK(out.has_value() && *out == 77);
    CHECK(!outer_cancel.cancelled());
  }
}

void FirstErrorPrecedesCancel() {
  auto runtime = MakeTestRuntime({2, 2, 128 << 20});
  Session session(runtime, 32 << 20);
  CancelSource cancel;
  auto source = std::make_shared<CallbackSource>(
      [&]() -> std::optional<Batch> { throw EngineError(ErrorCode::IO, "disk read failed"); },
      [&] { cancel.Cancel(); });
  Query query = session.FromSource(source);
  CHECK(ExpectError([&] { (void)query.Collect({.cancel = cancel.token()}); }) == ErrorCode::IO);
  CHECK(source->cancel_calls.load() == 1);
  CHECK(cancel.cancelled());
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

void ClosedSessionPrecedesPreCancelledToken() {
  // Closed session beats pre-cancelled token for both Query::Collect and Session::Execute.
  {
    auto runtime = MakeTestRuntime({2, 2, 64 << 20});
    Session session(runtime, 16 << 20);
    Query query = session.Sql("SELECT 1");
    session.Close();
    CancelSource cancel;
    cancel.Cancel();
    CHECK(ExpectError([&] { (void)query.Collect({.cancel = cancel.token()}); }) == ErrorCode::Invalid);
    CHECK(ExpectError([&] { (void)session.Execute("SELECT 1", {}, {.cancel = cancel.token()}); }) == ErrorCode::Invalid);
  }
  // Closed runtime beats pre-cancelled token for Session::Execute.
  {
    auto runtime = MakeTestRuntime({2, 2, 64 << 20});
    Session session(runtime, 16 << 20);
    runtime->Close();
    CancelSource cancel;
    cancel.Cancel();
    CHECK(ExpectError([&] { (void)session.Execute("SELECT 1", {}, {.cancel = cancel.token()}); }) == ErrorCode::Invalid);
  }
  // A script interrupted by session.Close() during statement 1 still reports Cancelled on statement 2.
  {
    auto runtime = MakeTestRuntime({2, 2, 64 << 20});
    Session session(runtime, 16 << 20);
    auto cat = std::make_shared<BlockingCatalog>();
    std::latch in_lookup{1}, closed{1};
    cat->resolve = [&](const BindContext&, const TableName&) -> std::optional<Query> {
      in_lookup.count_down();
      closed.wait();
      return session.FromTable(Table::FromBatches(kNumbers, {FixtureBatch(kNumbers, {{1}})}));
    };
    session.RegisterCatalog("c", cat);
    std::optional<ErrorCode> code;
    std::thread t([&] {
      code = ExpectError([&] { (void)session.Execute("SELECT n FROM c.s.t; SELECT 2"); });
    });
    in_lookup.wait();
    session.Close();
    closed.count_down();
    t.join();
    CHECK(code == ErrorCode::Cancelled);
  }
}

void TightBudgetWithoutToken() {
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 15 << 10);
  CHECK(OnlyInt64(session.Sql("SELECT 1").Collect({.max_contexts = 1})) == 1);
  auto res = session.Execute("SELECT 1", {}, {.max_contexts = 1});
  CHECK(res.table.has_value() && OnlyInt64(*res.table) == 1);
}

// Even when Cancel()'s callback delivery is blocked by an earlier callback on the same source,
// workers notice cancellation directly between steps and before reporting completion, while
// preserving earlier errors and already-published writes.
void DelayedCancelCallbackStopsBetweenStepsAndPreservesErrorsAndPublish() {
  auto runtime = MakeTestRuntime({2, 2, 128 << 20});
  Session session(runtime, 32 << 20);
  const auto binding = detail::RuntimeAccess::Bind(session);

  enum class Mode {
    ReadyMoreSteps,
    FinishStep,
    FailIO,
    PublishAndFinish,
    FinishOutputStep,
    FailThenFinishOutput,
    PublishThenFinishOutput,
  };
  for (const Mode mode : {Mode::ReadyMoreSteps, Mode::FinishStep, Mode::FailIO, Mode::PublishAndFinish,
                          Mode::FinishOutputStep, Mode::FailThenFinishOutput, Mode::PublishThenFinishOutput}) {
    CancelSource cancel;
    std::latch in_step1{1}, release_step1{1};
    std::latch in_blocker{1}, release_blocker{1};
    std::atomic<int> steps{0};
    std::atomic<int> hook_calls{0};

    auto query = detail::RuntimeAccess::Start(
        binding,
        [&](detail::QueryState& state, std::size_t) -> detail::InvokeResult {
          const int step = ++steps;
          if (step == 1) {
            in_step1.count_down();
            release_step1.wait();
            if (mode == Mode::ReadyMoreSteps) return detail::InvokeResult::Ready;
            if (mode == Mode::FinishStep) return detail::InvokeResult::Finished;
            if (mode == Mode::FailIO) throw EngineError(ErrorCode::IO, "disk read failed");
            if (mode == Mode::PublishAndFinish) {
              state.MarkPublished();
              return detail::InvokeResult::Finished;
            }
            if (mode == Mode::FailThenFinishOutput) {
              state.Fail(std::make_exception_ptr(EngineError(ErrorCode::IO, "disk read failed")));
            } else if (mode == Mode::PublishThenFinishOutput) {
              state.MarkPublished();
            }
            state.FinishOutput();
            return detail::InvokeResult::Finished;
          }
          return detail::InvokeResult::Finished;
        },
        std::nullopt,
        [&] { ++hook_calls; },
        /*contexts=*/1, std::nullopt, false, {}, SIZE_MAX, nullptr, 0, false, {}, true, cancel.token());

    in_step1.wait();
    // Registered after Start(), so CancelledTokens::Tell() runs this blocker before query's CancelAsync callback.
    const auto blocker = cancel.token().OnCancel([&] {
      in_blocker.count_down();
      release_blocker.wait();
    });
    std::thread canceller([&] { cancel.Cancel(); });
    in_blocker.wait();
    CHECK(cancel.token().cancelled());

    release_step1.count_down();
    if (mode == Mode::PublishAndFinish || mode == Mode::PublishThenFinishOutput) {
      query->Wait();
      CHECK(hook_calls.load() == 0);
    } else if (mode == Mode::FailIO || mode == Mode::FailThenFinishOutput) {
      CHECK(ExpectError([&] { query->Wait(); }) == ErrorCode::IO);
      CHECK(hook_calls.load() == 1);
    } else {
      CHECK(ExpectError([&] { query->Wait(); }) == ErrorCode::Cancelled);
      CHECK(hook_calls.load() == 1);
    }
    CHECK(steps.load() == 1);

    release_blocker.count_down();
    canceller.join();
  }

  // Cancel AFTER FinishOutput() has transitioned the query to Stopping while another accepted task
  // is still pending and callback delivery is blocked: NextCleanupLocked() must record cancellation
  // before Finalizing while preserving earlier errors and published writes.
  enum class PostFinishMode { Plain, EarlierError, Published };
  for (const PostFinishMode mode : {PostFinishMode::Plain, PostFinishMode::EarlierError, PostFinishMode::Published}) {
    CancelSource cancel;
    std::latch io_started{1}, finish_done{1}, release_io{1};
    std::latch in_blocker{1}, release_blocker{1};
    std::atomic<int> hook_calls{0};

    auto query = detail::RuntimeAccess::Start(
        binding,
        [&](detail::QueryState& state, std::size_t ctx) -> detail::InvokeResult {
          state.StartIO(ctx, [&] {
            io_started.count_down();
            release_io.wait();
          });
          io_started.wait();
          if (mode == PostFinishMode::EarlierError) {
            state.Fail(std::make_exception_ptr(EngineError(ErrorCode::IO, "disk read failed")));
          } else if (mode == PostFinishMode::Published) {
            state.MarkPublished();
          }
          state.FinishOutput();
          finish_done.count_down();
          return detail::InvokeResult::Finished;
        },
        std::nullopt,
        [&] { ++hook_calls; },
        /*contexts=*/1, std::nullopt, false, {}, SIZE_MAX, nullptr, 0, false, {}, true, cancel.token());

    finish_done.wait();
    const auto blocker = cancel.token().OnCancel([&] {
      in_blocker.count_down();
      release_blocker.wait();
    });
    std::thread canceller([&] { cancel.Cancel(); });
    in_blocker.wait();
    CHECK(cancel.token().cancelled());

    release_io.count_down();
    if (mode == PostFinishMode::Published) {
      query->Wait();
      CHECK(hook_calls.load() == 0);
    } else if (mode == PostFinishMode::EarlierError) {
      CHECK(ExpectError([&] { query->Wait(); }) == ErrorCode::IO);
      CHECK(hook_calls.load() == 1);
    } else {
      CHECK(ExpectError([&] { query->Wait(); }) == ErrorCode::Cancelled);
      CHECK(hook_calls.load() == 1);
    }

    release_blocker.count_down();
    canceller.join();
  }

  // Real Collection::Finish() handoff (plain and filtered) when results precede worker completion
  // and callback delivery is still blocked.
  struct PauseOnEofSource final : BatchSource {
    const Schema& schema() const override { return kNumbers; }
    std::optional<Batch> Next() override {
      if (!sent_) {
        sent_ = true;
        return FixtureBatch(kNumbers, {{7}});
      }
      in_eof.count_down();
      release_eof.wait();
      return std::nullopt;
    }
    void RequestCancel() noexcept override {}
    std::latch in_eof{1}, release_eof{1};
    bool sent_ = false;
  };
  for (const bool filtered : {false, true}) {
    CancelSource cancel;
    auto source = std::make_shared<PauseOnEofSource>();
    std::latch in_blocker{1}, release_blocker{1};
    std::optional<ErrorCode> code;
    std::thread runner([&] {
      Query q = session.FromSource(source);
      if (filtered) q = q.Filter(Col("n").Greater(Lit(int64_t{0})));
      code = ExpectError([&] { (void)q.Collect({.max_contexts = 1, .cancel = cancel.token()}); });
    });

    source->in_eof.wait();
    const auto blocker = cancel.token().OnCancel([&] {
      in_blocker.count_down();
      release_blocker.wait();
    });
    std::thread canceller([&] { cancel.Cancel(); });
    in_blocker.wait();
    CHECK(cancel.token().cancelled());

    source->release_eof.count_down();
    runner.join();
    CHECK(code == ErrorCode::Cancelled);

    release_blocker.count_down();
    canceller.join();
  }
  CHECK(runtime->stats().active_reserved_bytes == 0 && runtime->stats().working_live_bytes == 0);
}

#if defined(QUIXOTE_TEST_PARQUET)
struct RecordingOutputFile final : OutputFile {
  void Write(std::span<const std::byte>, const CancelToken& cancel) override {
    ++write_calls;
    if (on_write) on_write(cancel);
  }
  void Finish(const CancelToken& cancel) override {
    ++finish_calls;
    if (on_finish) on_finish(cancel);
  }
  void Abandon() noexcept override { ++abandon_calls; }

  std::function<void(const CancelToken&)> on_write;
  std::function<void(const CancelToken&)> on_finish;
  std::atomic<int> write_calls{0}, finish_calls{0}, abandon_calls{0};
};

void WriteParquetOutputFileAndPathCancellation() {
  auto runtime = MakeTestRuntime({4, 4, 256 << 20});
  Session session(runtime, 32 << 20);
  Query query = session.Sql("SELECT 1 AS n");

  // Pre-cancelled WriteParquet(OutputFile) still owes Abandon() and never calls Write() or Finish().
  {
    CancelSource pre;
    pre.Cancel();
    auto file = std::make_shared<RecordingOutputFile>();
    CHECK(ExpectError([&] { (void)WriteParquet(query, file, {}, {.cancel = pre.token()}); }) == ErrorCode::Cancelled);
    CHECK(file->write_calls.load() == 0 && file->finish_calls.load() == 0 && file->abandon_calls.load() == 1);
  }

  // Mid-write cancellation cancels OutputFile::Write's CancelToken and calls Abandon().
  {
    CancelSource live;
    std::latch in_write{1};
    auto file = std::make_shared<RecordingOutputFile>();
    file->on_write = [&](const CancelToken& cancel) {
      std::latch stopped{1};
      const auto cb = cancel.OnCancel([&] { stopped.count_down(); });
      in_write.count_down();
      stopped.wait();
      throw EngineError(ErrorCode::Cancelled, "write aborted");
    };
    std::optional<ErrorCode> code;
    std::thread t([&] {
      code = ExpectError([&] { (void)WriteParquet(query, file, {}, {.cancel = live.token()}); });
    });
    in_write.wait();
    live.Cancel();
    t.join();
    CHECK(code == ErrorCode::Cancelled);
    CHECK(file->finish_calls.load() == 0 && file->abandon_calls.load() == 1);
  }

  // Once Finish() succeeds, a cancellation triggered during Finish() does not undo the finished file,
  // and the file's CancelToken stays cancelled with any retained callback notified.
  {
    CancelSource live;
    auto file = std::make_shared<RecordingOutputFile>();
    CancelToken observed;
    CancelCallback retained;
    std::atomic<int> cb_fired{0};
    file->on_finish = [&](const CancelToken& cancel) {
      observed = cancel;
      retained = cancel.OnCancel([&] { ++cb_fired; });
      live.Cancel();
    };
    const ParquetFileInfo info = WriteParquet(query, file, {}, {.cancel = live.token()});
    CHECK(info.rows == 1);
    CHECK(file->finish_calls.load() == 1 && file->abandon_calls.load() == 0);
    CHECK(observed.cancelled());
    CHECK(cb_fired.load() == 1);
  }

  // Pre-cancelled path WriteParquet creates no file.
  {
    CancelSource pre;
    pre.Cancel();
    std::filesystem::path dir;
    const auto base = std::filesystem::temp_directory_path();
    const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
    for (int attempt = 0; attempt < 100; ++attempt) {
      auto candidate = base / ("quixote_precancelled_test_" + std::to_string(stamp) + "_" + std::to_string(attempt));
      std::error_code ec;
      if (std::filesystem::create_directory(candidate, ec)) {
        dir = std::move(candidate);
        break;
      }
    }
    CHECK(!dir.empty());
    struct CleanupDir {
      std::filesystem::path path;
      ~CleanupDir() {
        std::error_code ec;
        std::filesystem::remove_all(path, ec);
      }
    } cleanup{dir};
    const auto path = dir / "out.parquet";
    CHECK(!std::filesystem::exists(path));
    CHECK(ExpectError([&] { WriteParquet(query, path.string(), {}, {.cancel = pre.token()}); }) == ErrorCode::Cancelled);
    CHECK(!std::filesystem::exists(path));
  }
}
#endif
}  // namespace

int main() {
  const EndIfStuck watch(std::chrono::seconds(60));
  try {
    RUN(CancelSourceBasics());
    RUN(CancelOneOfTwoConcurrentExecutionsInSameSession());
    RUN(CancelQueuedInAdmission());
    RUN(CancelDuringStreamNext());
    RUN(CancelFromQueryCallbackReturnsWithoutDeadlock());
    RUN(SessionExecuteCancellationAndPlanning());
    RUN(NestedExecutePreservesBothParents());
    RUN(FirstErrorPrecedesCancel());
    RUN(ClosedSessionPrecedesPreCancelledToken());
    RUN(TightBudgetWithoutToken());
    RUN(DelayedCancelCallbackStopsBetweenStepsAndPreservesErrorsAndPublish());
#if defined(QUIXOTE_TEST_PARQUET)
    RUN(WriteParquetOutputFileAndPathCancellation());
#endif
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
