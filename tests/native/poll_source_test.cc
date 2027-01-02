// SPDX-License-Identifier: MIT
// Trial tests for PollBatchSource (#1626):
// - issue sum example (2, 3, pause, 7 -> 12) via C++ API and SQL
// - 1,000 idle waiting queries take zero extra threads
// - cancel while idle, LIMIT stopping a parked source, abandoned SourceWake failing on engine thread
// - deterministic ChosenOrder state-machine sweep (all transitions + QueuePublishLocked + SourceReplay)
// - concurrent wake/cancel/abandon stress for TSan
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <fstream>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "batch.h"
#include "chosen_order.h"
#include "quixote/batch.h"
#include "quixote/error.h"
#include "quixote/expression.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {

std::atomic<int> g_failures{0};

void Check(bool ok, const char* expr, int line, const std::string& detail = {}) {
  if (ok) return;
  ++g_failures;
  std::cerr << "FAIL line " << line << ": " << expr;
  if (!detail.empty()) std::cerr << " (" << detail << ")";
  std::cerr << "\n";
}

// An error that nobody catches ends the process without a word on Windows.
template<class Body>
void SayWhyItFails(Body&& body) {
  try {
    body();
  } catch (const std::exception& error) {
    ++g_failures;
    std::cerr << "FAIL: " << error.what() << std::endl;
  }
}

class Thread {
 public:
  template<class Body>
  explicit Thread(Body body) : thread_([body = std::move(body)]() mutable { SayWhyItFails(body); }) {}
  Thread(Thread&&) = default;
  ~Thread() { if (thread_.joinable()) thread_.join(); }  // Also if the test ends with an error.
  void join() { thread_.join(); }

 private:
  std::thread thread_;
};

#define CHECK(expr) Check(static_cast<bool>(expr), #expr, __LINE__)
#define CHECK_MSG(expr, msg) Check(static_cast<bool>(expr), #expr, __LINE__, (msg))

Schema Int64Schema(std::string name = "x") {
  return Schema{{{std::move(name), Type::Int64, false, {}}}, {}};
}

Batch MakeInt64Batch(const Session& session, const std::vector<int64_t>& values, std::string col = "x") {
  if (values.empty()) {
    const auto tbl = session.Sql("SELECT CAST(1 AS BIGINT) AS " + col + " WHERE false").Collect();
    return detail::MakeBatch(detail::RuntimeAccess::Bind(session).runtime ? nullptr : nullptr,
                             Int64Schema(col), 0, {});
  }
  std::string sql = "SELECT CAST(v AS BIGINT) AS " + col + " FROM (VALUES ";
  for (size_t i = 0; i < values.size(); ++i) {
    if (i) sql += ", ";
    sql += "(" + std::to_string(values[i]) + ")";
  }
  sql += ") AS t(v)";
  const auto tbl = session.Sql(sql).Collect();
  return tbl.batches().front();
}

Batch MakeEmptyInt64Batch(const Session& session, std::string col = "x") {
  auto b = MakeInt64Batch(session, {1}, col);
  auto cols = detail::Columns(b);
  auto rt = detail::RuntimeAccess::Bind(session);
  auto budget = std::make_shared<detail::QueryBudget>(detail::RuntimeAccess::Ledger(rt), 64 * 1024);
  return detail::MakeBatch(budget, Int64Schema(std::move(col)), 0, cols);
}

int64_t SingleInt64(const Table& table) {
  if (table.num_rows() != 1 || table.batches().empty()) throw std::runtime_error("expected 1 row");
  const auto cols = detail::Columns(table.batches().front());
  return reinterpret_cast<const int64_t*>(cols[0].values.data())[cols[0].offset];
}

int64_t SingleInt64FromStream(ResultStream& stream) {
  int64_t total = 0;
  uint64_t rows = 0;
  while (auto batch = stream.Next()) {
    const auto cols = detail::Columns(*batch);
    const auto* data = reinterpret_cast<const int64_t*>(cols[0].values.data()) + cols[0].offset;
    for (uint64_t i = 0; i < batch->num_rows(); ++i) total += data[i];
    rows += batch->num_rows();
  }
  CHECK(rows == 1);
  return total;
}

int ReadProcessThreadCount() {
#if defined(__linux__)
  std::ifstream in("/proc/self/status");
  std::string line;
  while (std::getline(in, line)) {
    if (line.rfind("Threads:", 0) == 0) {
      return std::stoi(line.substr(8));
    }
  }
#endif
  return -1;
}

// Scripted PollBatchSource whose steps are pushed by the test and paused whenever the queue is empty.
class ScriptedPollSource final : public PollBatchSource {
 public:
  explicit ScriptedPollSource(Schema schema) : schema_(std::move(schema)) {}

  const Schema& schema() const override { return schema_; }

  void PushBatch(Batch batch) {
    SourceWake wake;
    {
      std::lock_guard lock(mu_);
      queue_.push_back(std::move(batch));
      wake = std::move(wake_);
    }
    wake.Wake();
  }

  void PushEnd() {
    SourceWake wake;
    {
      std::lock_guard lock(mu_);
      ended_ = true;
      wake = std::move(wake_);
    }
    wake.Wake();
  }

  void PushError(std::string msg) {
    SourceWake wake;
    {
      std::lock_guard lock(mu_);
      error_msg_ = std::move(msg);
      wake = std::move(wake_);
    }
    wake.Wake();
  }

  // Waits until PollNext has parked and stored a SourceWake.
  void WaitUntilParked() {
    std::unique_lock lock(mu_);
    cv_.wait(lock, [&] { return static_cast<bool>(wake_) || cancelled_; });
  }

  SourceWake TakeWake() {
    std::lock_guard lock(mu_);
    return std::move(wake_);
  }

  bool HasWake() {
    std::lock_guard lock(mu_);
    return static_cast<bool>(wake_);
  }

  bool Cancelled() const { return cancelled_.load(std::memory_order_acquire); }
  int CancelCount() const { return cancel_count_.load(std::memory_order_acquire); }
  bool WakeDroppedOnCancel() const { return wake_dropped_on_cancel_.load(std::memory_order_acquire); }
  std::thread::id CancelThread() const {
    std::lock_guard lock(mu_);
    return cancel_thread_;
  }
  int PollCount() const { return polls_.load(std::memory_order_relaxed); }

  // Optional behavior overrides for state-machine tests.
  bool wake_synchronously_on_first_pending = false;
  bool drop_wake_synchronously_on_pending = false;
  bool drop_wake_on_cancel = false, call_wake_on_cancel = false;
  bool save_wake_on_batch = false;

  BatchPoll PollNext(SourceWake wake) override {
    polls_.fetch_add(1, std::memory_order_relaxed);
    std::lock_guard lock(mu_);
    if (error_msg_) {
      auto msg = *error_msg_;
      error_msg_.reset();
      throw EngineError(ErrorCode::IO, msg);
    }
    if (!queue_.empty()) {
      auto batch = std::move(queue_.front());
      queue_.pop_front();
      if (save_wake_on_batch) saved_done_wakes_.push_back(std::move(wake));
      return batch;
    }
    if (ended_) {
      if (save_wake_on_batch) saved_done_wakes_.push_back(std::move(wake));
      return BatchEnd{};
    }
    if (drop_wake_synchronously_on_pending) {
      SourceWake dropped(std::move(wake));
      return BatchPending{};
    }
    if (wake_synchronously_on_first_pending) {
      wake_synchronously_on_first_pending = false;
      wake.Wake();
      return BatchPending{};
    }
    wake_ = std::move(wake);
    cv_.notify_all();
    return BatchPending{};
  }

  void RequestCancel() noexcept override {
    SourceWake dropped;
    {
      std::lock_guard lock(mu_);
      cancel_thread_ = std::this_thread::get_id();
      cancel_count_.fetch_add(1, std::memory_order_acq_rel);
      cancelled_.store(true, std::memory_order_release);
      if (drop_wake_on_cancel || call_wake_on_cancel) {
        if (static_cast<bool>(wake_)) wake_dropped_on_cancel_.store(true, std::memory_order_release);
        dropped = std::move(wake_);
      }
      cv_.notify_all();
    }
    if (call_wake_on_cancel) dropped.Wake();
    // dropped runs ~SourceWake() outside mu_.
  }

  void FireSavedDoneWakes() {
    std::vector<SourceWake> wakes;
    {
      std::lock_guard lock(mu_);
      wakes.swap(saved_done_wakes_);
    }
    for (auto& w : wakes) w.Wake();
  }

 private:
  Schema schema_;
  mutable std::mutex mu_;
  std::condition_variable cv_;
  std::deque<Batch> queue_;
  std::optional<std::string> error_msg_;
  bool ended_ = false;
  SourceWake wake_;
  std::vector<SourceWake> saved_done_wakes_;
  std::atomic<bool> cancelled_{false};
  std::atomic<int> cancel_count_{0};
  std::atomic<bool> wake_dropped_on_cancel_{false};
  std::atomic<int> polls_{0};
  std::thread::id cancel_thread_{};
};

// 1. Issue #1626 sum example: yields [2, 3], pauses (BatchPending), resumes with [7], EOF -> sum = 12.
void TestIssueSumExample() {
  auto rt = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(rt, 16ULL << 20);
  {
    const auto b1 = MakeInt64Batch(session, {2, 3});
    const auto b_empty = MakeEmptyInt64Batch(session);
    const auto b2 = MakeInt64Batch(session, {7});

    // C++ Query API path (with an empty batch in the middle too).
    {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      src->PushBatch(b1);
      src->PushBatch(b_empty);
      auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
      src->WaitUntilParked();
      CHECK(!stream.WaitFor(std::chrono::milliseconds(0)));
      src->PushBatch(b2);
      src->PushEnd();
      CHECK(SingleInt64FromStream(stream) == 12);
    }

    // SQL path: RegisterQuery + SELECT sum(x) FROM s.
    {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      src->PushBatch(b1);
      session.RegisterQuery("poll_nums", session.FromSource(src));
      auto stream = session.Sql("SELECT sum(x) FROM poll_nums").Stream();
      src->WaitUntilParked();
      src->PushBatch(b2);
      src->PushEnd();
      CHECK(SingleInt64FromStream(stream) == 12);
      CHECK(session.Unregister("poll_nums"));
    }
  }

  // One-shot reuse check.
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->PushEnd();
    auto q = session.FromSource(src);
    CHECK(q.Collect().num_rows() == 0);
    bool rejected = false;
    try {
      (void)q.Collect();
    } catch (const EngineError& e) {
      rejected = e.code() == ErrorCode::Invalid;
    }
    CHECK(rejected);
  }

  // Schema mismatch & PollNext exception propagation.
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema("x"));
    src->PushBatch(MakeInt64Batch(session, {1}, "wrong_name"));
    bool type_err = false;
    try {
      (void)session.FromSource(src).Collect();
    } catch (const EngineError& e) {
      type_err = e.code() == ErrorCode::Type;
    }
    CHECK(type_err);
  }
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->PushError("upstream socket reset");
    bool io_err = false;
    try {
      (void)session.FromSource(src).Collect();
    } catch (const EngineError& e) {
      io_err = e.code() == ErrorCode::IO && std::string(e.what()).find("upstream socket reset") != std::string::npos;
    }
    CHECK(io_err);
  }
  CHECK(rt->stats().held_bytes == 0);
}

// 2. 1,000 queries waiting concurrently on idle PollBatchSources take zero extra threads.
void TestThousandIdleWaitingQueries() {
  constexpr size_t kQueries = 1000;
  auto rt = Runtime::Make({4, 1, 512ULL << 20});
  Session session(rt, 128 * 1024);

  // Warm up thread pools first.
  CHECK(session.Sql("SELECT 1").Collect().num_rows() == 1);
  const int threads_before = ReadProcessThreadCount();

  std::mutex parked_mu;
  std::condition_variable parked_cv;
  size_t parked_count = 0;

  struct CountingIdleSource final : public PollBatchSource {
    Schema schema_;
    int64_t value_;
    std::mutex* parked_mu_;
    std::condition_variable* parked_cv_;
    size_t* parked_count_;
    std::mutex mu_;
    SourceWake wake_;
    std::optional<Batch> batch_;
    bool sent_ = false;
    bool counted_ = false;

    CountingIdleSource(Schema s, int64_t v, std::mutex* pm, std::condition_variable* pcv, size_t* pc)
        : schema_(std::move(s)), value_(v), parked_mu_(pm), parked_cv_(pcv), parked_count_(pc) {}

    const Schema& schema() const override { return schema_; }

    void Deliver(Batch b) {
      SourceWake w;
      {
        std::lock_guard lock(mu_);
        batch_ = std::move(b);
        w = std::move(wake_);
      }
      w.Wake();
    }

    BatchPoll PollNext(SourceWake wake) override {
      std::lock_guard lock(mu_);
      if (batch_) {
        auto out = std::move(*batch_);
        batch_.reset();
        sent_ = true;
        return out;
      }
      if (sent_) return BatchEnd{};
      wake_ = std::move(wake);
      if (!counted_) {
        counted_ = true;
        std::lock_guard plock(*parked_mu_);
        if (++(*parked_count_) == kQueries) parked_cv_->notify_all();
      }
      return BatchPending{};
    }

    void RequestCancel() noexcept override {}
  };

  const Schema schema = Int64Schema();
  std::vector<std::shared_ptr<CountingIdleSource>> sources;
  std::vector<ResultStream> streams;
  sources.reserve(kQueries);
  streams.reserve(kQueries);

  ExecutionOptions opts;
  opts.memory_limit = 128 * 1024;
  opts.max_contexts = 1;

  for (size_t i = 0; i < kQueries; ++i) {
    auto src = std::make_shared<CountingIdleSource>(schema, static_cast<int64_t>(i + 1),
                                                    &parked_mu, &parked_cv, &parked_count);
    sources.push_back(src);
    streams.push_back(session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream(opts));
  }

  {
    std::unique_lock lock(parked_mu);
    parked_cv.wait(lock, [&] { return parked_count == kQueries; });
  }
  const int threads_while_parked = ReadProcessThreadCount();
  std::cout << "1,000 idle PollBatchSource queries: threads_before=" << threads_before
            << " threads_while_parked=" << threads_while_parked << "\n";
  if (threads_before > 0 && threads_while_parked > 0) {
    // No thread-per-query growth: thread count stays at the fixed pool size.
    CHECK_MSG(threads_while_parked <= threads_before + 2,
              "before=" + std::to_string(threads_before) + " parked=" + std::to_string(threads_while_parked));
  }

  // Wake all 1,000 in reverse order and check every single result.
  for (size_t i = kQueries; i-- > 0;) {
    sources[i]->Deliver(MakeInt64Batch(session, {static_cast<int64_t>(i + 1)}));
  }
  for (size_t i = 0; i < kQueries; ++i) {
    CHECK(SingleInt64FromStream(streams[i]) == static_cast<int64_t>(i + 1));
  }
  streams.clear();
  CHECK(rt->stats().held_bytes == 0);
}

// 3. Cancel while idle, LIMIT stopping a parked source, and abandoned SourceWake failing on an engine thread.
void TestCancelLimitAndAbandon() {
  auto rt = MakeTestRuntime({4, 1, 64ULL << 20});
  Session session(rt, 16ULL << 20);

  // 3a: Session::Cancel() while idle (host never calls Wake(), then calls Wake() after cancel).
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
    src->WaitUntilParked();
    session.Cancel();
    bool cancelled = false;
    try {
      (void)stream.Next();
    } catch (const EngineError& e) {
      cancelled = e.code() == ErrorCode::Cancelled;
    }
    CHECK(cancelled);
    CHECK(src->Cancelled());
    // Waking or dropping SourceWake after cancellation must be a safe no-op.
    auto stale = src->TakeWake();
    stale.Wake();
  }

  // 3b: Dropping ResultStream while parked in BatchPending{}.
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    {
      auto stream = session.FromSource(src).Stream();
      src->WaitUntilParked();
    }
    CHECK(src->Cancelled());
  }

  // 3c: LIMIT 1 stops a PollBatchSource whose RequestCancel drops SourceWake without Wake().
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->drop_wake_on_cancel = true;
    src->PushBatch(MakeInt64Batch(session, {42}));
    auto tbl = session.FromSource(src).Limit(1).Collect();
    CHECK(tbl.num_rows() == 1);
    CHECK(SingleInt64(tbl) == 42);
    CHECK(src->Cancelled());
  }
  {
    // Stage 0 reads parked_src ({42}, then immediately polls again and parks on BatchPending{}).
    // Stage 2 runs wait_parked_3c(x) on a waiting thread, blocking until parked_src holds a live
    // SourceWake, then satisfies LIMIT 1. Stopping stage 0 must retire its PollLease before
    // RequestCancel drops that live SourceWake without Wake().
    struct WaitUntilParkedEval final : public FunctionEvaluator {
      WaitUntilParkedEval(std::shared_ptr<ScriptedPollSource> target, Batch result)
          : target_(std::move(target)), result_(std::move(result)) {}
      Batch Evaluate(const Batch&) override {
        target_->WaitUntilParked();
        return result_;
      }
      void RequestCancel() noexcept override {}
      std::shared_ptr<ScriptedPollSource> target_;
      Batch result_;
    };
    Session sub_session(rt, 16ULL << 20);
    auto parked_src = std::make_shared<ScriptedPollSource>(Int64Schema());
    parked_src->drop_wake_on_cancel = true;
    const auto batch42 = MakeInt64Batch(sub_session, {42});
    parked_src->PushBatch(batch42);
    auto empty_tbl = sub_session.Sql("SELECT CAST(1 AS BIGINT) AS x WHERE false").Collect();
    sub_session.RegisterFunction("wait_parked_3c",
                                 ScalarFunction{{Type::Int64}, Type::Int64, [parked_src, batch42](const CallRequest&) {
                                   return std::make_shared<WaitUntilParkedEval>(parked_src, batch42);
                                 }});
    auto tbl = sub_session
                   .Sql("SELECT x FROM (SELECT x, wait_parked_3c(x) AS gate FROM parked_limit_src) t WHERE gate > 0 LIMIT 1",
                        {{"parked_limit_src", sub_session.FromSource(parked_src).UnionAll(sub_session.FromTable(empty_tbl))}})
                   .Collect();
    CHECK(tbl.num_rows() == 1);
    CHECK(SingleInt64(tbl) == 42);
    CHECK(parked_src->Cancelled());
    CHECK(parked_src->WakeDroppedOnCancel());
    sub_session.Close();
  }

  // 3d: Abandoned SourceWake while parked fails on an engine worker thread, NEVER on the host thread!
  {
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
    src->WaitUntilParked();
    std::thread::id host_drop_thread{};
    Thread host_dropper([&] {
      host_drop_thread = std::this_thread::get_id();
      auto abandoned = src->TakeWake();
      // Destroy `abandoned` here on the host thread without calling Wake().
    });
    host_dropper.join();
    bool invalid = false;
    try {
      (void)stream.Next();
    } catch (const EngineError& e) {
      invalid = e.code() == ErrorCode::Invalid &&
                std::string(e.what()).find("SourceWake") != std::string::npos;
    }
    CHECK(invalid);
    CHECK(src->Cancelled());
    CHECK_MSG(src->CancelThread() != host_drop_thread,
              "RequestCancel ran on the host thread that dropped SourceWake");
  }

  // 3e. Dropping SourceWake then cancelling another session on the same runtime before workers step
  // must NOT invoke RequestCancel on the external cancelling thread.
  {
    auto [co_rt, co_order] = ChosenOrder::Make({2, 1, 64ULL << 20}, ChosenOrder::Calls::AreSteps);
    Session s1(co_rt, 16ULL << 20);
    Session s2(co_rt, 16ULL << 20);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    auto stream = s1.FromSource(src).Stream();
    co_order->RunAll();
    CHECK(src->HasWake());
    {
      auto abandoned = src->TakeWake();
      // Destroy abandoned token without waking.
    }
    // Cancel an unrelated session before any worker steps: source must stay untouched.
    s2.Cancel();
    CHECK_MSG(!src->Cancelled(),
              "RequestCancel ran inline during unrelated session.Cancel() before workers stepped");
    co_order->RunAll();
    CHECK(src->Cancelled());
    bool invalid = false;
    try {
      (void)stream.Next();
    } catch (const EngineError& e) {
      invalid = e.code() == ErrorCode::Invalid &&
                std::string(e.what()).find("SourceWake") != std::string::npos;
    }
    CHECK(invalid);
  }
  CHECK(rt->stats().held_bytes == 0);
}

int64_t SingleInt64FromChosenStream(ChosenOrder& order, ResultStream& stream) {
  std::optional<int64_t> answer;
  for (;;) {
    order.RunAll();
    if (!stream.WaitFor(std::chrono::milliseconds(0))) {
      CHECK_MSG(false, "ChosenOrder stream neither produced a batch nor finished after RunAll()");
      return -1;
    }
    auto batch = stream.Next();
    if (!batch) break;
    if (batch->num_rows() == 0) continue;
    CHECK(!answer.has_value());
    CHECK(batch->num_rows() == 1);
    const auto cols = detail::Columns(*batch);
    const auto* data = reinterpret_cast<const int64_t*>(cols[0].values.data()) + cols[0].offset;
    answer = data[0];
  }
  CHECK(answer.has_value());
  return answer.value_or(-1);
}

// 4. Deterministic ChosenOrder state-machine sweep covering every transition, QueuePublishLocked, and SourceReplay.
void TestChosenOrderStateMachine() {
  auto [rt, order] = ChosenOrder::Make({4, 1, 256ULL << 20}, ChosenOrder::Calls::AreSteps);
  Session session(rt, 64ULL << 20);

  auto make_batch = [&](const std::vector<int64_t>& vals) {
    order->RunByItself(*rt);
    auto b = MakeInt64Batch(session, vals);
    order->Rest();
    return b;
  };
  // Build test batches on a normal runtime so ChosenOrder stays purely manual.
  auto helper_rt = MakeTestRuntime({1, 1, 32ULL << 20});
  Session helper(helper_rt, 16ULL << 20);
  const auto b1 = MakeInt64Batch(helper, {2, 3});
  const auto b2 = MakeInt64Batch(helper, {7});
  (void)make_batch;

  // Point A: kInPoll -> kWokenEarly (Wake() called synchronously before PollNext returns BatchPending).
  for (uint64_t seed = 0; seed < 10; ++seed) {
    order->Seed(seed);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->wake_synchronously_on_first_pending = true;
    auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
    // Run a few steps so the first PollNext fires (waking early) and re-polls to park on the second Pending.
    order->RunAll();
    CHECK(!stream.WaitFor(std::chrono::milliseconds(0)));
    CHECK(src->PollCount() >= 2);
    CHECK(src->HasWake());
    src->PushBatch(b1);
    order->RunAll();
    CHECK(!stream.WaitFor(std::chrono::milliseconds(0)));
    src->PushBatch(b2);
    src->PushEnd();
    CHECK(SingleInt64FromChosenStream(*order, stream) == 12);
    order->RunAll();
  }

  // Point B: kInPoll -> kAbandonedEarly (SourceWake dropped before PollNext returns BatchPending).
  {
    order->Seed(42);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->drop_wake_synchronously_on_pending = true;
    auto stream = session.FromSource(src).Stream();
    order->RunAll();
    bool invalid = false;
    try {
      (void)stream.Next();
    } catch (const EngineError& e) {
      invalid = e.code() == ErrorCode::Invalid;
    }
    CHECK(invalid);
    order->RunAll();
  }

  // Point C: kDone no-op (host keeps SourceWake after returning Batch / BatchEnd, then wakes/drops it).
  {
    order->Seed(7);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->save_wake_on_batch = true;
    src->PushBatch(b1);
    src->PushBatch(b2);
    src->PushEnd();
    auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
    CHECK(SingleInt64FromChosenStream(*order, stream) == 12);
    order->RunAll();
    src->FireSavedDoneWakes();
    order->RunAll();
  }

  // Point D: Parked kWaiting -> OneMoreWake -> kWoken (exercises QueuePublishLocked too via Collect/GroupBy).
  for (uint64_t seed = 0; seed < 10; ++seed) {
    order->Seed(100 + seed);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->PushBatch(b1);
    auto q = session.FromSource(src).GroupBy({}, {Col("x").Sum()});
    const auto output = std::make_shared<detail::OutputState>();
    auto plan = detail::PrepareQuery(detail::QueryAccess::Data(q), output, true, 4, 64ULL << 20);
    const auto state = detail::RuntimeAccess::Start(
        session,
        [output, invoke = std::move(plan.invoke)](detail::QueryState& qs, size_t idx) mutable {
          const auto result = output->complete.load(std::memory_order_acquire) ? detail::InvokeResult::Finished : invoke(qs, idx);
          const bool done = output->complete.load(std::memory_order_acquire);
          if (done) qs.Wake();
          return done ? detail::InvokeResult::Finished : result;
        },
        64ULL << 20,
        [output, cancel = std::move(plan.cancel_sources)] {
          if (cancel) cancel();
          output->Fail();
        },
        4);
    order->RunAll();
    CHECK(!output->table.has_value());
    CHECK(!state->WaitFor(std::chrono::milliseconds(0)));
    CHECK(src->HasWake());
    // Spurious wake while parked must find nothing to do and not publish prematurely.
    order->OneMoreWake(*state);
    CHECK(!output->table.has_value());
    CHECK(!state->WaitFor(std::chrono::milliseconds(0)));
    src->PushBatch(b2);
    order->RunAll();
    CHECK(!output->table.has_value());
    CHECK(!state->WaitFor(std::chrono::milliseconds(0)));
    order->OneMoreWake(*state);
    src->PushEnd();
    order->RunToEnd(*state);
    CHECK(output->table.has_value());
    if (output->table) CHECK(SingleInt64(*output->table) == 12);
  }

  // Point D2: StartPublish must stay pending while BeginExternalWait() is active and run once after release.
  {
    order->Seed(150);
    std::atomic<bool> started{false};
    std::atomic<bool> release_wait{false};
    std::atomic<int> published{0};
    const auto state = detail::RuntimeAccess::Start(
        session,
        [&](detail::QueryState& qs, size_t idx) -> detail::InvokeResult {
          if (idx == 0 && !started.exchange(true)) {
            CHECK(qs.BeginExternalWait());
            qs.StartPublish(0, [&] { published.fetch_add(1, std::memory_order_relaxed); });
            return detail::InvokeResult::Waiting;
          }
          if (release_wait.load(std::memory_order_acquire)) return detail::InvokeResult::Finished;
          return detail::InvokeResult::Waiting;
        },
        64ULL << 20, {}, 2);
    order->RunAll();
    CHECK(started.load());
    CHECK(published.load() == 0);
    CHECK(!state->WaitFor(std::chrono::milliseconds(0)));
    order->OneMoreWake(*state);
    CHECK(published.load() == 0);
    release_wait.store(true, std::memory_order_release);
    state->EndExternalWaitAndWake();
    order->RunToEnd(*state);
    CHECK(published.load() == 1);
  }

  // Point E: Step-by-step interleaved wake right when PollNext parks (before all sibling contexts sleep).
  for (uint64_t seed = 0; seed < 20; ++seed) {
    order->Seed(200 + seed);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
    int stage = 0;
    while (!stream.WaitFor(std::chrono::milliseconds(0))) {
      if (order->RunSteps(1) == 0) {
        CHECK_MSG(src->HasWake(), "stalled without a live SourceWake on seed " + std::to_string(seed));
      }
      if (src->HasWake()) {
        if (stage == 0) {
          src->PushBatch(b1);
          stage = 1;
        } else if (stage == 1) {
          src->PushBatch(b2);
          stage = 2;
        } else if (stage == 2) {
          src->PushEnd();
          stage = 3;
        }
      }
    }
    CHECK(SingleInt64FromChosenStream(*order, stream) == 12);
    order->RunAll();
  }

  // Point F: SourceReplay (shared PollBatchSource across 2 UNION ALL branches) with pauses.
  for (uint64_t seed = 0; seed < 10; ++seed) {
    order->Seed(300 + seed);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    auto q = session.FromSource(src);
    auto u = q.UnionAll(q).GroupBy({}, {Col("x").Sum()});
    auto stream = u.Stream();
    order->RunAll();
    CHECK(!stream.WaitFor(std::chrono::milliseconds(0)));
    CHECK(src->HasWake());
    src->PushBatch(b1);
    order->RunAll();
    CHECK(!stream.WaitFor(std::chrono::milliseconds(0)));
    src->PushBatch(b2);
    src->PushEnd();
    CHECK(SingleInt64FromChosenStream(*order, stream) == 24);
    order->RunAll();
  }

  // Point G: kWaiting -> kAbandoned under ChosenOrder proves cleanup is deferred to an engine task, not run in ~SourceWake().
  {
    order->Seed(400);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    auto stream = session.FromSource(src).Stream();
    order->RunAll();
    CHECK(src->HasWake());
    {
      auto dropped = src->TakeWake();
    }
    // ~SourceWake() must NOT have synchronously invoked RequestCancel() on this thread!
    CHECK(!src->Cancelled());
    // Running the queued engine cleanup task now invokes RequestCancel() and fails the query.
    order->RunAll();
    CHECK(src->Cancelled());
    bool invalid = false;
    try {
      (void)stream.Next();
    } catch (const EngineError& e) {
      invalid = e.code() == ErrorCode::Invalid;
    }
    CHECK(invalid);
  }
}

// 5. Concurrent multi-threaded wake / cancel / abandon / SourceReplay stress for TSan.
void TestConcurrentStress() {
  auto rt = MakeTestRuntime({4, 1, 128ULL << 20});
  Session session(rt, 16ULL << 20);
  {
    const auto b1 = MakeInt64Batch(session, {2, 3});
    const auto b2 = MakeInt64Batch(session, {7});

    // 5a: Concurrent Wake() racing with PollNext returning BatchPending{}.
    for (int iter = 0; iter < 32; ++iter) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
      Thread feeder([&] {
        src->PushBatch(b1);
        src->PushBatch(b2);
        src->PushEnd();
      });
      const int64_t ans = SingleInt64FromStream(stream);
      feeder.join();
      CHECK(ans == 12);
    }

    // 5b: Concurrent Cancel() racing with Wake() and PollNext.
    for (int iter = 0; iter < 32; ++iter) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
      Thread waker([&] {
        src->PushBatch(b1);
        src->PushBatch(b2);
        src->PushEnd();
      });
      Thread canceller([&] {
        detail::QueryAccess::CancelHandle(stream)();
      });
      try {
        while (stream.Next()) {}
      } catch (const EngineError& e) {
        CHECK(e.code() == ErrorCode::Cancelled);
      }
      waker.join();
      canceller.join();
    }

    // 5c: Concurrent abandon (~SourceWake) racing with Cancel().
    for (int iter = 0; iter < 32; ++iter) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      auto stream = session.FromSource(src).Stream();
      src->WaitUntilParked();
      Thread abandoner([&] { auto w = src->TakeWake(); });
      Thread canceller([&] { detail::QueryAccess::CancelHandle(stream)(); });
      try {
        while (stream.Next()) {}
      } catch (const EngineError& e) {
        CHECK(e.code() == ErrorCode::Cancelled || e.code() == ErrorCode::Invalid);
      }
      abandoner.join();
      canceller.join();
    }

    // 5d: Concurrent SourceReplay (2 UNION ALL readers over 1 PollBatchSource).
    for (int iter = 0; iter < 16; ++iter) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      auto q = session.FromSource(src);
      auto stream = q.UnionAll(q).GroupBy({}, {Col("x").Sum()}).Stream();
      Thread feeder([&] {
        src->WaitUntilParked();
        src->PushBatch(b1);
        src->PushBatch(b2);
        src->PushEnd();
      });
      CHECK(SingleInt64FromStream(stream) == 24);
      feeder.join();
    }
  }
  CHECK(rt->stats().held_bytes == 0);
}

// 6. SourceWake post-Wake/drop contracts and default vs low memory_limit reservation behavior.
void TestReservationAndWakeContracts() {
  // 6a: Wake() empties the token, a second Wake() is a no-op, and dropping wake after Batch/BatchEnd/Cancel is safe.
  {
    auto rt = MakeTestRuntime({2, 1, 64 * 1024 * 1024});
    Session session(rt, 16 * 1024 * 1024);

    struct ContractSource final : public PollBatchSource {
      Schema schema_;
      Batch b_;
      int step_ = 0;
      bool saw_live_wake_ = false;
      bool wake_emptied_ = false;
      ContractSource(Schema s, Batch b) : schema_(std::move(s)), b_(std::move(b)) {}
      const Schema& schema() const override { return schema_; }
      BatchPoll PollNext(SourceWake wake) override {
        if (step_ == 0) {
          ++step_;
          // Drop `wake` without calling Wake() when returning a Batch directly.
          return b_;
        }
        if (step_ == 1) {
          ++step_;
          saw_live_wake_ = static_cast<bool>(wake);
          wake.Wake();
          wake_emptied_ = !static_cast<bool>(wake);
          wake.Wake();  // Second Wake() must be a safe no-op.
          return BatchPending{};
        }
        // Drop `wake` without calling Wake() when returning BatchEnd{}.
        return BatchEnd{};
      }
      void RequestCancel() noexcept override {}
    };

    auto src = std::make_shared<ContractSource>(Int64Schema(), MakeInt64Batch(session, {7, 8}));
    auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
    CHECK(SingleInt64FromStream(stream) == 15);
    CHECK(src->saw_live_wake_);
    CHECK(src->wake_emptied_);

    // Dropping `wake` after RequestCancel() must yield Cancelled, not abandoned-wake Invalid.
    struct CancelDropSource final : public PollBatchSource {
      Schema schema_;
      std::mutex mu_;
      std::condition_variable cv_;
      SourceWake wake_;
      bool parked_ = false;
      bool cancelled_ = false;
      explicit CancelDropSource(Schema s) : schema_(std::move(s)) {}
      const Schema& schema() const override { return schema_; }
      BatchPoll PollNext(SourceWake wake) override {
        std::lock_guard lock(mu_);
        wake_ = std::move(wake);
        parked_ = true;
        cv_.notify_all();
        return BatchPending{};
      }
      void RequestCancel() noexcept override {
        SourceWake dropped;
        {
          std::lock_guard lock(mu_);
          cancelled_ = true;
          dropped = std::move(wake_);
        }
        // Drop without calling Wake().
      }
      void WaitUntilParked() {
        std::unique_lock lock(mu_);
        cv_.wait(lock, [&] { return parked_; });
      }
    };
    auto csrc = std::make_shared<CancelDropSource>(Int64Schema());
    auto cstream = session.FromSource(csrc).Stream();
    csrc->WaitUntilParked();
    detail::QueryAccess::CancelHandle(cstream)();
    bool saw_cancelled = false;
    try {
      while (cstream.Next()) {}
    } catch (const EngineError& e) {
      saw_cancelled = e.code() == ErrorCode::Cancelled;
    }
    CHECK(saw_cancelled);
  }

  // 6b: Default 1/4-runtime reservation: 5 waiting poll queries block SELECT 1 until one finishes;
  // with low ExecutionOptions::memory_limit, 5 waiting poll queries let SELECT 1 finish immediately.
  {
    constexpr uint64_t kRuntimeMem = 64 * 1024 * 1024;
    constexpr uint64_t kQuarterMem = kRuntimeMem / 4;
    auto rt = MakeTestRuntime({2, 1, kRuntimeMem});
    Session session(rt, kQuarterMem);

    std::vector<std::shared_ptr<ScriptedPollSource>> sources;
    std::vector<ResultStream> streams;
    for (int i = 0; i < 5; ++i) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      sources.push_back(src);
      streams.push_back(session.FromSource(src).Stream());
    }
    // First four queries reserve 4 * 16 MiB = 64 MiB and park; the 5th waits at admission.
    for (int i = 0; i < 4; ++i) sources[i]->WaitUntilParked();

    auto probe = session.Sql("SELECT 1").Stream();
    CHECK(!probe.WaitFor(std::chrono::milliseconds(20)));

    // Closing the waiting poll queries frees reservations and lets SELECT 1 complete.
    for (auto& s : streams) s.Close();
    streams.clear();
    CHECK(probe.Next().has_value());
    CHECK(!probe.Next().has_value());
    CHECK(rt->stats().held_bytes == 0);

    // Now set ExecutionOptions::memory_limit low: all 5 park and SELECT 1 runs immediately.
    ExecutionOptions low;
    low.memory_limit = 128 * 1024;
    low.max_contexts = 1;
    sources.clear();
    for (int i = 0; i < 5; ++i) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      sources.push_back(src);
      streams.push_back(session.FromSource(src).Stream(low));
    }
    for (int i = 0; i < 5; ++i) sources[i]->WaitUntilParked();
    CHECK(session.Sql("SELECT 1").Collect(low).num_rows() == 1);
    for (auto& s : streams) s.Close();
    streams.clear();
    CHECK(rt->stats().held_bytes == 0);
  }
}

void TestConcurrentWakeAndNoRepollAfterFailure() {
  auto rt = MakeTestRuntime({4, 1, 64ULL << 20});
  {
    Session session(rt, 16ULL << 20);
    const auto good_batch = MakeInt64Batch(session, {10});
    const auto wrong_schema_batch = MakeInt64Batch(session, {10}, "y");

    // 1. Concurrent Wake() and operator bool() calls on the same SourceWake from multiple threads.
    for (int iter = 0; iter < 10; ++iter) {
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      auto stream = session.FromSource(src).GroupBy({}, {Col("x").Sum()}).Stream();
      src->WaitUntilParked();
      auto wake = src->TakeWake();
      CHECK(static_cast<bool>(wake));
      src->PushBatch(good_batch);
      src->PushEnd();

      constexpr int kThreads = 8;
      std::latch ready(kThreads);
      std::vector<Thread> threads;
      threads.reserve(kThreads);
      for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
          ready.arrive_and_wait();
          (void)static_cast<bool>(wake);
          wake.Wake();
          (void)static_cast<bool>(wake);
        });
      }
      for (auto& th : threads) th.join();
      CHECK(!static_cast<bool>(wake));
      CHECK(SingleInt64FromStream(stream) == 10);
    }

    // 2. Multi-context direct Pipeline and shared SourceReplay must never re-poll after a failure.
    ExecutionOptions multi;
    multi.max_contexts = 4;
    for (int mode = 0; mode < 3; ++mode) {
      for (bool shared : {false, true}) {
        auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
        if (mode == 0) {
          src->PushError("boom");
          src->PushBatch(good_batch);
        } else if (mode == 1) {
          src->PushBatch(wrong_schema_batch);
          src->PushBatch(good_batch);
        } else {
          src->drop_wake_synchronously_on_pending = true;
        }
        auto base = session.FromSource(src);
        auto q = shared ? base.UnionAll(base) : base.Filter(Col("x").Greater(Lit(int64_t{0})));
        bool failed = false;
        try {
          (void)q.Collect(multi);
        } catch (const EngineError& e) {
          if (mode == 0) failed = e.code() == ErrorCode::IO;
          else if (mode == 1) failed = e.code() == ErrorCode::Type;
          else failed = e.code() == ErrorCode::Invalid;
        }
        CHECK(failed);
        CHECK_MSG(src->PollCount() == 1,
                  "PollNext called more than once after failure (mode=" + std::to_string(mode) +
                      ", shared=" + std::to_string(shared) + ", polls=" + std::to_string(src->PollCount()) + ")");
      }
    }
  }
  CHECK(rt->stats().held_bytes == 0);
}

void TestPollSourceContextReduction() {
  auto rt = MakeTestRuntime({8, 1, 256ULL << 20});
  const uint64_t saved_rows = detail::RowsPerContext().exchange(detail::kRowsPerContext);
  struct Restore {
    uint64_t saved;
    ~Restore() { detail::RowsPerContext().store(saved); }
  } restore{saved_rows};
  Session session(rt, 64ULL << 20);
  const auto contexts = [&](const Query& q, bool collect = true) {
    return detail::InputContexts(detail::QueryAccess::Data(q), {}, collect);
  };

  auto fixed_src = std::make_shared<ScriptedPollSource>(Int64Schema());
  auto fixed = session.FromSource(fixed_src);
  CHECK(contexts(fixed, true) == 1);
  CHECK(contexts(fixed, false) == 2);
  CHECK(contexts(fixed.Select({Col("x").Alias("y")}), true) == 1);
  CHECK(contexts(fixed.Select({Col("x").Alias("y")}), false) == 2);
  CHECK(contexts(fixed.Filter(Col("x").Greater(Lit(int64_t{0}))), true) == 8);

  const Schema with_text{{{"x", Type::Int64, false, {}}, {"s", Type::Utf8, true, {}}}, {}};
  auto text_src = std::make_shared<ScriptedPollSource>(with_text);
  auto text = session.FromSource(text_src);
  CHECK(contexts(text, true) == 8);
  CHECK(contexts(text, false) == 8);
  CHECK(contexts(text.Select({Col("x")}), true) == 8);
}

// The ends of a query while its source waits. Whoever ends the wait stands still once just then, as on a busy machine, and the others work
// meanwhile. They can tell the source to stop, which may then drop its wake.
void TestEndsWhileASourceWaits() {
  static ChosenOrder* stands = nullptr;
  static int stood = 0;
  struct StandsStill {
    StandsStill() {
      detail::before_retire = []() noexcept {
        if (auto* order = std::exchange(stands, nullptr)) ++stood, order->RunOthers();
      };
    }
    ~StandsStill() { detail::before_retire = nullptr; }
  } stands_still;
  auto [rt, order] = ChosenOrder::Make({4, 1, 256ULL << 20}, ChosenOrder::Calls::AreSteps);
  Session session(rt, 64ULL << 20);
  auto helper_rt = MakeTestRuntime({1, 1, 32ULL << 20});
  Session helper(helper_rt, 16ULL << 20);
  const auto batch = MakeInt64Batch(helper, {1, 2});
  const auto result = [&](detail::Collection& query) {
    stands = order;
    order->RunAll();
    stands = nullptr;
    std::string is = "stands still";
    if (!query.WaitFor(std::chrono::milliseconds(0))) query.Cancel();
    else is.clear();
    order->RunAll();
    try {
      const auto rows = query.Finish().num_rows();
      if (is.empty()) is = std::to_string(rows) + " rows";
    } catch (const EngineError& error) {
      if (is.empty()) is = error.what();
    }
    order->RunAll();
    return is;
  };

  // The source has given the two rows that its own LIMIT wants, and waits. Somebody ends that wait. The others reach the LIMIT above.
  for (const bool shared : {false, true}) {
    stood = 0;
    for (uint64_t seed = 0; seed < 50; ++seed) {
      order->Seed(seed);
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      src->drop_wake_on_cancel = true;
      src->PushBatch(batch);
      const auto rows = session.FromSource(src);
      const auto two = [&] { return rows.Limit(2).Select({Col("x").Add(Lit(int64_t{1})).Alias("y")}); };
      auto query = detail::QueryAccess::StartCollect(shared ? two().UnionAll(two()).Limit(3) : two().GroupBy({Col("y")}, {}).Limit(1));
      const auto is = result(query);
      CHECK_MSG(is == (shared ? "3 rows" : "1 rows"), is + ", shared=" + std::to_string(shared) + ", seed " + std::to_string(seed));
      CHECK(src->WakeDroppedOnCancel());
      CHECK_MSG(src->CancelCount() <= 1, "cancel_count=" + std::to_string(src->CancelCount()) + ", shared=" + std::to_string(shared));
    }
    CHECK(stood == 50);
  }

  // By itself, or from outside after so many steps. When the source has to stop, it drops its wake or calls it, or a thread of the host
  // still has it and calls or drops it once the query is over.
  enum class End { Limit, Error, Cancel, Close };
  enum class Wake { Dropped, Called, CalledLater, DroppedLater };
  for (const auto end : {End::Limit, End::Error, End::Cancel, End::Close}) {
    for (const auto wake_is : {Wake::Dropped, Wake::Called, Wake::CalledLater, Wake::DroppedLater}) {
      int waited = 0;
      for (uint64_t steps = 0; steps < 20; ++steps) {
        order->Seed(steps);
        auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
        src->drop_wake_on_cancel = wake_is == Wake::Dropped;
        src->call_wake_on_cancel = wake_is == Wake::Called;
        src->PushBatch(batch);
        const auto rows = session.FromSource(src);
        const auto add = [&](int64_t value) { return rows.Limit(5).Select({Col("x").Add(Lit(value)).Alias("y")}); };
        auto query = detail::QueryAccess::StartCollect(end == End::Limit ? add(1).Limit(1) : end == End::Error ? add(INT64_MAX) : rows);
        if (end == End::Cancel || end == End::Close) order->RunSteps(steps);
        if (end == End::Cancel) query.Cancel();
        std::string is;
        if (end == End::Close) {
          std::atomic<bool> closed{false};
          Thread closes([&] { query.Close(), closed = true; });  // It waits for the steps.
          while (!closed) order->RunAll(), std::this_thread::yield();
          closes.join();
        } else {
          is = result(query);
          query.Close();
        }
        waited += src->WakeDroppedOnCancel() || src->HasWake();
        auto wake = src->TakeWake();
        if (wake_is == Wake::CalledLater) wake.Wake();
        wake = {};
        order->RunAll();
        const bool right = end == End::Limit ? is == "1 rows" : end == End::Error ? is.find("overflow") != std::string::npos : is == (end == End::Cancel ? "query cancelled" : "");
        CHECK_MSG(right, is + ", end " + std::to_string(static_cast<int>(end)) + ", wake " + std::to_string(static_cast<int>(wake_is)) + ", steps " + std::to_string(steps));
        CHECK(src->Cancelled() || !src->PollCount());
        CHECK_MSG(src->CancelCount() <= 1, "cancel_count=" + std::to_string(src->CancelCount()) + ", end " + std::to_string(static_cast<int>(end)));
        CHECK(rt->stats().held_bytes == 0 && rt->stats().active_reserved_bytes == 0);
      }
      CHECK(waited > 10);
    }
  }
}

void TestRequestCancelAtMostOnce() {
  static ChosenOrder* stands = nullptr;
  static int stood = 0;
  static bool cancel_while_paused = false;
  static detail::Collection* active_query = nullptr;
  struct Reset {
    Reset() {
      detail::before_retire = []() noexcept {
        if (auto* const order = std::exchange(stands, nullptr)) {
          ++stood;
          if (cancel_while_paused && active_query) active_query->Cancel();
          order->RunOthers();
        }
      };
    }
    ~Reset() {
      detail::before_retire = nullptr;
      stands = nullptr;
      active_query = nullptr;
      cancel_while_paused = false;
    }
  } hook;

  auto [rt, order] = ChosenOrder::Make({4, 1, 256ULL << 20}, ChosenOrder::Calls::AreSteps);
  Session session(rt, 64ULL << 20);
  auto helper_rt = MakeTestRuntime({1, 1, 32ULL << 20});
  Session helper(helper_rt, 16ULL << 20);
  const auto batch = MakeInt64Batch(helper, {1, 2, 3});
  const auto up = [](const Query& q) { return q.Select({Col("x").Add(Lit(int64_t{1})).Alias("x")}); };

  // 1. Multiple downstream LIMIT stages stopping the same upstream PollBatchSource stage.
  // Also pauses the first RetirePollLease so the second caller must still retire the lease
  // before anyone invokes RequestCancel(), and RequestCancel() must still run at most once.
  cancel_while_paused = false;
  for (int form = 0; form < 3; ++form) {
    stood = 0;
    for (uint64_t seed = 0; seed < 20; ++seed) {
      order->Seed(700 + form * 100 + seed);
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      src->drop_wake_on_cancel = true;
      src->PushBatch(batch);
      const auto rows = session.FromSource(src);
      auto q = form == 0 ? up(rows.Limit(3)).Limit(1)
             : form == 1 ? up(up(rows.Limit(3)).Limit(2)).Limit(1)
                         : rows.Limit(10).GroupBy({Col("x")}, {}).Limit(2).GroupBy({Col("x")}, {}).Limit(1);
      auto query = detail::QueryAccess::StartCollect(q);
      stands = order;
      order->RunAll();
      stands = nullptr;
      const auto rows_out = query.Finish().num_rows();
      query.Close();
      order->RunAll();
      CHECK(rows_out == 1);
      CHECK_MSG(src->CancelCount() == 1,
                "form=" + std::to_string(form) + " cancel_count=" + std::to_string(src->CancelCount()) +
                    ", seed " + std::to_string(seed));
      CHECK(rt->stats().held_bytes == 0 && rt->stats().active_reserved_bytes == 0);
    }
    CHECK(stood == 20);
  }

  // 2. Downstream LIMIT racing with external Cancel() while the first thread is paused inside RetirePollLease.
  // Both callers retire the lease before RequestCancel(), and RequestCancel() runs at most once.
  stood = 0;
  cancel_while_paused = true;
  for (uint64_t seed = 0; seed < 20; ++seed) {
    order->Seed(1000 + seed);
    auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
    src->drop_wake_on_cancel = true;
    src->PushBatch(batch);
    auto q = session.FromSource(src).Limit(10).GroupBy({Col("x")}, {}).Limit(1);
    auto query = detail::QueryAccess::StartCollect(q);
    active_query = &query;
    stands = order;
    order->RunAll();
    stands = nullptr;
    active_query = nullptr;
    if (!query.WaitFor(std::chrono::milliseconds(0))) query.Cancel();
    order->RunAll();
    std::string outcome;
    try {
      outcome = std::to_string(query.Finish().num_rows()) + " rows";
    } catch (const EngineError& error) {
      outcome = error.what();
    }
    order->RunAll();
    const bool ok = outcome == "1 rows" || outcome == "query cancelled";
    CHECK_MSG(ok, "limit+cancel outcome=" + outcome + ", seed " + std::to_string(seed));
    CHECK_MSG(src->CancelCount() == 1, "limit+cancel: cancel_count=" + std::to_string(src->CancelCount()) + ", seed " + std::to_string(seed));
    CHECK(rt->stats().held_bytes == 0 && rt->stats().active_reserved_bytes == 0);
  }
  CHECK(stood == 20);
}

void TestGroupedLimitStopsParkedPollWait() {
  // 1. Grouped poll-source + LIMIT 1 with StartPublish must retire any parked sibling poll wait
  // without needing another wake (both direct GroupBy+Limit and multi-stage GroupBy -> downstream Limit).
  {
    auto [rt, order] = ChosenOrder::Make({4, 1, 256ULL << 20}, ChosenOrder::Calls::AreSteps);
    Session session(rt, 64ULL << 20);
    // From a runtime of its own, so that only this thread takes steps here, and a seed always gives the same order.
    auto helper_rt = MakeTestRuntime({1, 1, 32ULL << 20});
    Session helper(helper_rt, 16ULL << 20);
    const auto b1 = MakeInt64Batch(helper, {1, 2});

    for (bool two_stage : {false, true}) {
      for (uint64_t seed = 0; seed < 8; ++seed) {
        order->Seed(300 + seed + (two_stage ? 50 : 0));
        auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
        src->PushBatch(b1);  // No BatchEnd: sibling poll context parks on BatchPending{} forever.
        auto grouped = session.FromSource(src).GroupBy({Col("x")}, {});
        auto q = two_stage ? grouped.Select({Col("x").Add(Lit(int64_t{1})).Alias("y")}).Limit(1)
                           : grouped.Limit(1);
        const auto output = std::make_shared<detail::OutputState>();
        auto plan = detail::PrepareQuery(detail::QueryAccess::Data(q), output, true, 4, 64ULL << 20);
        std::atomic<bool> publish_started{false};
        std::atomic<int> published{0};
        const auto state = detail::RuntimeAccess::Start(
            session,
            [output, invoke = std::move(plan.invoke), &publish_started, &published](
                detail::QueryState& qs, size_t idx) mutable {
              if (published.load(std::memory_order_acquire) > 0) return detail::InvokeResult::Finished;
              const auto result = output->complete.load(std::memory_order_acquire)
                                      ? detail::InvokeResult::Waiting
                                      : invoke(qs, idx);
              if (output->complete.load(std::memory_order_acquire)) {
                if (!publish_started.exchange(true, std::memory_order_acq_rel)) {
                  qs.StartPublish(idx, [&] {  // Each context only for itself.
                    published.fetch_add(1, std::memory_order_release);
                    qs.Wake();
                  });
                }
                return published.load(std::memory_order_acquire) > 0
                           ? detail::InvokeResult::Finished
                           : detail::InvokeResult::Waiting;
              }
              return result;
            },
            64ULL << 20,
            [output, cancel = std::move(plan.cancel_sources)] {
              if (cancel) cancel();
              output->Fail();
            },
            4);
        // Must reach completion and run the publish callback without ever waking src's parked SourceWake.
        order->RunToEnd(*state);
        CHECK(output->table.has_value());
        if (output->table) CHECK(output->table->num_rows() == 1);
        CHECK(published.load() == 1);
        // Dropping any retained wake after completion must be a safe no-op.
        (void)src->TakeWake();
      }
    }
  }

  // 2. Shared SourceReplay: one reader stopping input on grouped LIMIT 1 must keep the shared
  // poll wait alive for another reader that still needs rows.
  {
    auto rt = MakeTestRuntime({4, 1, 256ULL << 20});
    {
      Session session(rt, 64ULL << 20);
      auto b1 = MakeInt64Batch(session, {10, 20});
      auto b2 = MakeInt64Batch(session, {30});
      auto src = std::make_shared<ScriptedPollSource>(Int64Schema());
      src->PushBatch(b1);
      auto base = session.FromSource(src);
      auto q = base.GroupBy({Col("x")}, {}).Limit(1).UnionAll(base);
      ExecutionOptions exec;
      exec.max_contexts = 4;

      std::optional<Table> result;
      Thread runner([&] { result = q.Collect(exec); });
      src->WaitUntilParked();
      CHECK(src->HasWake());
      src->PushBatch(b2);
      src->PushEnd();
      runner.join();
      CHECK(result.has_value());
      if (result) {
        CHECK(result->num_rows() == 4);
      }
    }
    CHECK(rt->stats().held_bytes == 0);
  }
}

void Run(const char* name, void (*test)()) {
  std::cout << name << std::endl;  // If the process ends within it, one sees where.
  SayWhyItFails(test);
}
#define RUN(test) Run(#test, &test)

}  // namespace

int main() {
  RUN(TestIssueSumExample);
  RUN(TestThousandIdleWaitingQueries);
  RUN(TestCancelLimitAndAbandon);
  RUN(TestChosenOrderStateMachine);
  RUN(TestConcurrentStress);
  RUN(TestReservationAndWakeContracts);
  RUN(TestConcurrentWakeAndNoRepollAfterFailure);
  RUN(TestPollSourceContextReduction);
  RUN(TestEndsWhileASourceWaits);
  RUN(TestRequestCancelAtMostOnce);
  RUN(TestGroupedLimitStopsParkedPollWait);
  if (g_failures) {
    std::cerr << g_failures << " failure(s)\n";
    return 1;
  }
  std::cout << "poll_source_test: all checks passed\n";
  return 0;
}
