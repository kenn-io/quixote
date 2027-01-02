// SPDX-License-Identifier: MIT
// Read-only execution snapshots and stable session/execution identifiers (#1628).
#include <atomic>
#include <chrono>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "check.h"
#include "end_if_stuck.h"
#include "nobody_asks.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {

// A BatchSource whose first Next() signals `entered`, optionally runs `on_enter` on the
// host-call thread, and blocks until `release` is counted down (or RequestCancel fires if
// `unblock_on_cancel` is true).
class GatedSource final : public BatchSource {
 public:
  GatedSource(Batch batch, std::latch& entered, std::latch& release,
              bool unblock_on_cancel = false, std::function<void()> on_enter = {})
      : batch_(std::move(batch)), entered_(entered), release_(release),
        unblock_on_cancel_(unblock_on_cancel), on_enter_(std::move(on_enter)) {}

  const Schema& schema() const override { return batch_.schema(); }

  std::optional<Batch> Next() override {
    if (done_) return std::nullopt;
    done_ = true;
    if (on_enter_) on_enter_();
    entered_.count_down();
    if (unblock_on_cancel_) {
      while (!release_.try_wait() && !cancelled_.load(std::memory_order_acquire))
        std::this_thread::yield();
    } else {
      release_.wait();
    }
    if (cancelled_.load(std::memory_order_acquire)) return std::nullopt;
    return batch_;
  }

  void RequestCancel() noexcept override {
    cancelled_.store(true, std::memory_order_release);
  }

 private:
  Batch batch_;
  std::latch& entered_;
  std::latch& release_;
  bool unblock_on_cancel_;
  std::function<void()> on_enter_;
  std::atomic<bool> cancelled_{false};
  bool done_ = false;
};

Batch SampleBatch(Session& session) {
  const auto table = session.Sql("SELECT i AS v FROM range(3) AS r(i)").Collect();
  return table.batches()[0];
}

const ExecutionInfo* FindById(const std::vector<ExecutionInfo>& list, uint64_t id) {
  for (const auto& item : list)
    if (item.execution_id == id) return &item;
  return nullptr;
}

void SessionAndExecutionIdsAreUniqueAndPersistent() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = 32 << 20});
  auto db = Database::Make(runtime);
  Session s1(runtime, 8 << 20);
  Session s2(runtime, 8 << 20);
  auto s3 = db->Connect(8 << 20);
  CHECK(s1.id() == 1);
  CHECK(s2.id() == 2);
  CHECK(s3->id() == 3);

  auto stream1 = s1.Sql("SELECT 1 AS a").Stream();
  auto stream2 = s2.Sql("SELECT 2 AS a").Stream();
  const uint64_t id1 = stream1.execution_id();
  const uint64_t id2 = stream2.execution_id();
  CHECK(id1 == 1);
  CHECK(id2 == 2);

  ResultStream moved = std::move(stream1);
  CHECK(stream1.execution_id() == 0);
  CHECK(moved.execution_id() == id1);

  while (moved.Next()) {}
  CHECK(moved.execution_id() == id1);
  moved.Close();
  CHECK(moved.execution_id() == id1);

  stream2.Close();
  CHECK(stream2.execution_id() == id2);

  CHECK(runtime->Executions().empty());
  CHECK(s1.Executions().empty());
  CHECK(s2.Executions().empty());

  s1.Close();
  CHECK(s1.id() == 1);
  CHECK(s1.Executions().empty());
  s2.Close();
  s3->Close();
  runtime->Close();
  CHECK(runtime->Executions().empty());
}

void AdmittedQueuedStoppingAndSessionFiltering() {
  constexpr uint64_t kRuntimeLimit = 2 << 20;
  constexpr uint64_t kQueryLimit = (3 << 19);  // 1.5 MiB: only one query fits at once.
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = kRuntimeLimit});
  Session s1(runtime, kQueryLimit);
  Session s2(runtime, kQueryLimit);
  const Batch sample = SampleBatch(s1);

  std::latch entered1{1}, release1{1};
  std::atomic<bool> callback_saw_self{false};
  auto src1 = std::make_shared<GatedSource>(sample, entered1, release1, /*unblock_on_cancel=*/false, [&] {
    // Calling Executions() from a host callback thread must not deadlock.
    const auto mine = s1.Executions();
    if (mine.size() == 1 && mine[0].tag == "alpha" && mine[0].state == ExecutionState::Admitted)
      callback_saw_self.store(true, std::memory_order_release);
  });

  auto stream1 = s1.FromSource(src1).Stream({.memory_limit = kQueryLimit, .tag = "alpha"});
  const uint64_t id1 = stream1.execution_id();
  CHECK(id1 > 0);
  // Trigger execution by starting a pull on a background thread.
  std::atomic<bool> stream1_failed{false};
  std::thread reader1([&] {
    try {
      while (stream1.Next()) {}
    } catch (const EngineError& e) {
      if (e.code() == ErrorCode::Cancelled) stream1_failed.store(true, std::memory_order_release);
    }
  });
  entered1.wait();
  CHECK(callback_saw_self.load(std::memory_order_acquire));

  {
    const auto all = runtime->Executions();
    const auto only1 = s1.Executions();
    const auto only2 = s2.Executions();
    CHECK(all.size() == 1);
    CHECK(only1.size() == 1);
    CHECK(only2.empty());
    const auto& info = only1[0];
    CHECK(info.execution_id == id1);
    CHECK(info.session_id == s1.id());
    CHECK(info.state == ExecutionState::Admitted);
    CHECK(info.tag == "alpha");
    CHECK(info.memory_limit == kQueryLimit);
    CHECK(info.reserved_bytes == kQueryLimit);
    CHECK(info.admission_wait_ns <= info.elapsed_ns);

    // Admission wait must remain fixed once admitted, even as elapsed_ns advances.
    ExecutionInfo later;
    do {
      const auto again = s1.Executions();
      CHECK(again.size() == 1);
      later = again[0];
      if (later.elapsed_ns <= info.elapsed_ns) std::this_thread::yield();
    } while (later.elapsed_ns <= info.elapsed_ns);
    CHECK(later.state == ExecutionState::Admitted);
    CHECK(later.admission_wait_ns == info.admission_wait_ns);
    CHECK(later.admission_wait_ns < later.elapsed_ns);
  }

  // Start a second query on s2 that must queue behind query 1 for admission.
  std::latch entered2{1}, release2{1};
  auto src2 = std::make_shared<GatedSource>(sample, entered2, release2, /*unblock_on_cancel=*/true);
  auto stream2 = s2.FromSource(src2).Stream({.memory_limit = kQueryLimit, .tag = "beta"});
  const uint64_t id2 = stream2.execution_id();
  CHECK(id2 == id1 + 1);

  {
    const auto all = runtime->Executions();
    const auto only2 = s2.Executions();
    CHECK(all.size() == 2);
    CHECK(only2.size() == 1);
    const auto* info2 = FindById(all, id2);
    CHECK(info2 != nullptr);
    CHECK(info2->session_id == s2.id());
    CHECK(info2->state == ExecutionState::Queued);
    CHECK(info2->tag == "beta");
    CHECK(info2->memory_limit == kQueryLimit);
    CHECK(info2->reserved_bytes == 0);
    CHECK(info2->admission_wait_ns == info2->elapsed_ns);
    CHECK(only2[0].execution_id == id2);
    CHECK(only2[0].state == ExecutionState::Queued);
  }

  // Cancel s1 while src1 is still blocked on release1: query 1 enters Stopping.
  s1.Cancel();
  for (;;) {
    const auto only1 = s1.Executions();
    if (only1.size() == 1 && only1[0].state == ExecutionState::Stopping) {
      CHECK(only1[0].execution_id == id1);
      CHECK(only1[0].admission_wait_ns <= only1[0].elapsed_ns);
      break;
    }
    std::this_thread::yield();
  }

  // Record a positive queued wait while query 2 is still blocked behind query 1 so we
  // can verify admission preserves it instead of resetting to zero.
  uint64_t queued_wait_ns = 0;
  for (;;) {
    const auto only2 = s2.Executions();
    CHECK(only2.size() == 1);
    CHECK(only2[0].state == ExecutionState::Queued);
    if (only2[0].admission_wait_ns > 0) {
      queued_wait_ns = only2[0].admission_wait_ns;
      break;
    }
    std::this_thread::yield();
  }

  // Unblock query 1; once it drains, query 2 admits and completes.
  release1.count_down();
  reader1.join();
  CHECK(stream1_failed.load(std::memory_order_acquire));

  std::thread reader2([&] {
    while (stream2.Next()) {}
  });
  entered2.wait();
  {
    const auto only2 = s2.Executions();
    CHECK(only2.size() == 1);
    CHECK(only2[0].execution_id == id2);
    CHECK(only2[0].state == ExecutionState::Admitted);
    CHECK(only2[0].reserved_bytes == kQueryLimit);
    CHECK(only2[0].admission_wait_ns >= queued_wait_ns);
    CHECK(only2[0].admission_wait_ns <= only2[0].elapsed_ns);
  }
  release2.count_down();
  reader2.join();

  CHECK(runtime->Executions().empty());
}

void ExecuteCollectAndInternalShareVisibility() {
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = 32 << 20});
  Session session(runtime, 8 << 20);
  const Batch sample = SampleBatch(session);

  // Internal RuntimeAccess::Share helpers must not appear in Executions() or consume IDs.
  const uint64_t before_share = [&] {
    auto s = session.Sql("SELECT 1").Stream();
    const uint64_t id = s.execution_id();
    s.Close();
    return id;
  }();
  std::atomic<bool> saw_during_share{false};
  detail::RuntimeAccess::Share(detail::RuntimeAccess::Bind(session), 1, [&] {
    if (!runtime->Executions().empty()) saw_during_share.store(true, std::memory_order_release);
  });
  CHECK(!saw_during_share.load(std::memory_order_acquire));
  {
    auto s = session.Sql("SELECT 2").Stream();
    CHECK(s.execution_id() == before_share + 1);
    s.Close();
  }

  // Session::Execute propagates ExecutionOptions::tag.
  std::latch exec_entered{1}, exec_release{1};
  session.RegisterQuery(
      "gated", session.FromSource(std::make_shared<GatedSource>(sample, exec_entered, exec_release)));
  std::thread exec_thread([&] {
    auto res = session.Execute("SELECT SUM(v) FROM gated", {}, {.tag = "sql-exec"});
    CHECK(res.table.has_value());
    CHECK(res.table->num_rows() == 1);
  });
  exec_entered.wait();
  {
    const auto list = session.Executions();
    CHECK(list.size() == 1);
    CHECK(list[0].tag == "sql-exec");
    CHECK(list[0].session_id == session.id());
    CHECK(list[0].state == ExecutionState::Admitted);
  }
  exec_release.count_down();
  exec_thread.join();

  // Query::Collect propagates ExecutionOptions::tag.
  std::latch col_entered{1}, col_release{1};
  auto col_query = session.FromSource(std::make_shared<GatedSource>(sample, col_entered, col_release));
  std::thread col_thread([&] {
    auto tbl = col_query.Collect({.tag = "collect-tag"});
    CHECK(tbl.num_rows() == 3);
  });
  col_entered.wait();
  {
    const auto list = runtime->Executions();
    CHECK(list.size() == 1);
    CHECK(list[0].tag == "collect-tag");
  }
  col_release.count_down();
  col_thread.join();
  CHECK(runtime->Executions().empty());
}

void QueuedExecutionCancelledBeforeAdmission() {
  constexpr uint64_t kRuntimeLimit = 2 << 20;
  constexpr uint64_t kQueryLimit = (3 << 19);
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = kRuntimeLimit});
  Session s1(runtime, kQueryLimit);
  Session s2(runtime, kQueryLimit);
  const Batch sample = SampleBatch(s1);

  std::latch entered{1}, release{1};
  auto stream1 = s1.FromSource(std::make_shared<GatedSource>(sample, entered, release))
                     .Stream({.memory_limit = kQueryLimit, .tag = "holder"});
  std::thread reader1([&] { while (stream1.Next()) {} });
  entered.wait();

  auto stream2 = s2.Sql("SELECT 42").Stream({.memory_limit = kQueryLimit, .tag = "waiter"});
  CHECK(s2.Executions().size() == 1);
  CHECK(s2.Executions()[0].state == ExecutionState::Queued);

  s2.Cancel();
  bool cancelled = false;
  try {
    while (stream2.Next()) {}
  } catch (const EngineError& e) {
    cancelled = (e.code() == ErrorCode::Cancelled);
  }
  CHECK(cancelled);
  CHECK(s2.Executions().empty());

  release.count_down();
  reader1.join();
  CHECK(runtime->Executions().empty());
}

void ConcurrentBudgetGrowthReportsConsistentPair() {
  const NobodyAsksTheSystem quiet;
  constexpr uint64_t kRuntimeLimit = 64 << 20;
  constexpr uint64_t kInitialLimit = 16 << 20;
  constexpr uint64_t kMaxLimit = 32 << 20;
  auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = kRuntimeLimit});
  Session session(runtime, kInitialLimit);
  const auto binding = detail::RuntimeAccess::Bind(session);

  std::atomic<bool> stop{false};
  std::atomic<bool> mismatch{false};
  std::atomic<bool> signaled_grown{false};
  std::atomic<uint64_t> max_limit_seen{0};
  std::latch grown_seen{1};
  std::thread observer([&] {
    while (!stop.load(std::memory_order_acquire)) {
      for (const auto& info : runtime->Executions()) {
        if (info.state == ExecutionState::Admitted) {
          if (info.reserved_bytes != info.memory_limit) {
            mismatch.store(true, std::memory_order_release);
          }
          uint64_t prev = max_limit_seen.load(std::memory_order_relaxed);
          while (info.memory_limit > prev &&
                 !max_limit_seen.compare_exchange_weak(prev, info.memory_limit, std::memory_order_relaxed)) {}
          if (info.memory_limit > kInitialLimit &&
              !signaled_grown.exchange(true, std::memory_order_acq_rel)) {
            grown_seen.count_down();
          }
        }
      }
    }
  });

  // Grow a query's working-memory budget repeatedly via AskForMore while snapshots are polled.
  // Hold the first grown query until the observer sees the higher limit, then keep growing
  // across additional runs concurrently.
  for (int run = 0; run < 20; ++run) {
    const bool hold_until_seen = (run == 0);
    auto query = detail::RuntimeAccess::Start(
        binding,
        [hold_until_seen, &grown_seen](detail::QueryState& state, std::size_t) -> detail::InvokeResult {
          auto budget = state.budget();
          auto& bstate = *budget->state();
          while (true) {
            const uint64_t seen = bstate.limit.load(std::memory_order_acquire);
            if (!bstate.AskForMore(seen, /*or_fail=*/true)) break;
          }
          if (hold_until_seen && bstate.limit.load(std::memory_order_acquire) > kInitialLimit) {
            grown_seen.wait();
          }
          return detail::InvokeResult::Finished;
        },
        kInitialLimit, {}, /*contexts=*/1, /*reservation=*/std::nullopt, /*serial_start=*/false,
        /*profiler=*/{}, /*usual_contexts=*/1, /*complete=*/nullptr, /*most=*/kMaxLimit,
        /*has_reader=*/false, "grow");
    query->Wait();
  }
  stop.store(true, std::memory_order_release);
  observer.join();

  CHECK(!mismatch.load(std::memory_order_acquire));
  CHECK(max_limit_seen.load(std::memory_order_acquire) > kInitialLimit);
  CHECK(runtime->Executions().empty());
}

void IdleStreamGiveBackUpdatesReservedBytesAndStaysAdmitted() {
  constexpr uint64_t kRuntimeMemory = 8ULL << 20;
  constexpr uint64_t kQueryMemory = 6ULL << 20;
  auto runtime = Runtime::Make({1, 1, kRuntimeMemory});
  Session session(runtime, kQueryMemory);

  ExecutionOptions opts;
  opts.memory_limit = kQueryMemory;
  opts.max_contexts = 1;
  opts.tag = "open-stream";

  // Open a multi-batch stream and read one batch so it sits idle with an open reservation.
  auto stream = session.Sql("SELECT i FROM range(200000) AS t(i)").Stream(opts);
  const auto first = stream.Next();
  CHECK(first.has_value());

  const auto find_stream = [&]() -> ExecutionInfo {
    const auto list = runtime->Executions();
    for (const auto& info : list) {
      if (info.execution_id == stream.execution_id()) return info;
    }
    throw std::runtime_error("open stream missing from Executions()");
  };

  const auto before = find_stream();
  CHECK(before.state == ExecutionState::Admitted);
  CHECK(before.reserved_bytes == kQueryMemory);

  // Starting another query on the same thread that needs memory forces the unread stream to give
  // unused memory back immediately. With a profile it needs all of it. Otherwise it could begin with a
  // small part beside the stream if that one is just ending a step, and then nothing is given back.
  ExecutionOptions other_opts;
  other_opts.memory_limit = kQueryMemory;
  other_opts.max_contexts = 1;
  other_opts.profile = true;
  CHECK(session.Sql("SELECT 1").Collect(other_opts).num_rows() == 1);

  const auto after_give_back = find_stream();
  CHECK(after_give_back.state == ExecutionState::Admitted);
  CHECK(after_give_back.reserved_bytes < before.reserved_bytes);
  CHECK(after_give_back.admission_wait_ns == before.admission_wait_ns);

  // Resuming the stream takes its reservation back before running contexts again.
  uint64_t max_after_resume = after_give_back.reserved_bytes;
  while (auto batch = stream.Next()) {
    for (const auto& info : runtime->Executions()) {
      if (info.execution_id == stream.execution_id()) {
        max_after_resume = std::max(max_after_resume, info.reserved_bytes);
      }
    }
  }
  CHECK(max_after_resume > after_give_back.reserved_bytes);
  stream.Close();
  CHECK(runtime->Executions().empty());
}

}  // namespace

int main() {
  const EndIfStuck watch(std::chrono::seconds(60));
  RUN(SessionAndExecutionIdsAreUniqueAndPersistent());
  RUN(AdmittedQueuedStoppingAndSessionFiltering());
  RUN(ExecuteCollectAndInternalShareVisibility());
  RUN(QueuedExecutionCancelledBeforeAdmission());
  RUN(ConcurrentBudgetGrowthReportsConsistentPair());
  RUN(IdleStreamGiveBackUpdatesReservedBytesAndStaysAdmitted());
  return 0;
}
