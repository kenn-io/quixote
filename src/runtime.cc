// SPDX-License-Identifier: MIT
#include "runtime.h"
#include "made_once.h"
#include "profile.h"
#include "active_statement.h"
#include "query.h"
#include "spill.h"
#include "sql/catalog.h"
#include "sql/functions_catalog.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "table_function.h"
#include "shared_subplan.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <condition_variable>
#include <list>
#include <string>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>

#include "batch.h"
#include "executor.h"
#include "quixote/error.h"
#include "task_trace.h"
#include "temporal.h"
#include "utf8_check.h"

namespace quixote::detail {

struct SessionState {
  SessionState(uint64_t id, const std::shared_ptr<MemoryLedger>& ledger, uint64_t limit,
               std::shared_ptr<DatabaseCatalog> shared_db = {})
      : id(id), limit(limit), metadata(ledger, sizeof(SessionState)),
        catalog(std::make_shared<SessionCatalog>(std::move(shared_db), ledger)) {}
  uint64_t id;
  uint64_t limit;
  bool default_limit = false;  // Nobody has set it. See BudgetState::most.
  bool closed = false;
  std::atomic<bool> runtime_diagnostics{false};
  MetadataCharge metadata;
  std::shared_ptr<SessionCatalog> catalog;
};

namespace {
bool IsCancellation(const std::exception_ptr& error) noexcept {
  try {
    std::rethrow_exception(error);
  } catch (const EngineError& e) {
    return e.code() == ErrorCode::Cancelled;
  } catch (...) {
    return false;
  }
}

// Copies share the text, so a query can fail with one when no memory is left. Never destroyed: a thread can
// cancel until the end.
const EngineError& QueryCancelled() {
  return MadeOnce([] { return EngineError(ErrorCode::Cancelled, "query cancelled"); });
}
}  // namespace

TimeSlices::TimeSlices()
    : now([] { return int64_t(std::chrono::nanoseconds(std::chrono::steady_clock::now().time_since_epoch()).count()); }) {}
TimeSlices& TimeSliceSettings() {
  static TimeSlices settings;
  return settings;
}
std::atomic<int64_t>& LookTime() {
  static std::atomic<int64_t> time{20'000};
  return time;
}
IdleTimes::IdleTimes()
    : now([] { return int64_t(std::chrono::nanoseconds(std::chrono::steady_clock::now().time_since_epoch()).count()); }) {}
IdleTimes& IdleTimeSettings() {
  static IdleTimes settings;
  return settings;
}
namespace {
// When the context that runs on this thread first found somebody waiting.
thread_local std::optional<int64_t> slice_began;
}  // namespace

struct RuntimeState : MemoryObserver {
  struct ReadyQueue {
    using Link = QueryQueueLink QueryState::*;
    QueryState* first = nullptr;
    QueryState* last = nullptr;
    void Append(QueryState& query, Link member) noexcept {
      auto& link = query.*member;
      link.previous = last;
      link.next = nullptr;
      if (last) (last->*member).next = &query;
      else first = &query;
      last = &query;
    }
    void Prepend(QueryState& query, Link member) noexcept {
      query.*member = {nullptr, first};
      if (first) (first->*member).previous = &query;
      else last = &query;
      first = &query;
    }
    void Remove(QueryState& query, Link member) noexcept {
      auto& link = query.*member;
      if (link.previous) (link.previous->*member).next = link.next;
      else first = link.next;
      if (link.next) (link.next->*member).previous = link.previous;
      else last = link.previous;
      link = {};
    }
  };

  RuntimeState(RuntimeOptions options, std::unique_ptr<Executor> cpu_executor, std::unique_ptr<Executor> io_executor,
               std::unique_ptr<Executor> waiting_threads)
      : options(options), ledger(std::make_shared<MemoryLedger>()),
        cpu(std::move(cpu_executor)), io(std::move(io_executor)), waiting(std::move(waiting_threads)),
        metadata(ledger, sizeof(RuntimeState) + cpu->metadata_bytes() + io->metadata_bytes() + waiting->metadata_bytes()) {
    (void)QueryCancelled();  // before it is needed
  }

  // Asked about twenty times for each query, so it must not call the system.
  bool IsForkedChild() const noexcept {
    return owner_fork_epoch != CurrentForkEpoch();
  }

  bool OnWorker() const noexcept {
    return (cpu && cpu->IsWorker()) || (io && io->IsWorker()) || (waiting && waiting->IsWorker());
  }

  // This thread runs the body of a task, a cancel hook or the cleanup of a query, or code of the host that takes the
  // rows of a query (`takes_rows`). The runtime pumps when that is over. Code of the host can run in there, on a worker
  // or on a thread that called the runtime. A TBB worker can run one task inside another.
  class Frame {
   public:
    explicit Frame(const RuntimeState& runtime, bool cpu_task = false, bool takes_rows = false) noexcept
        : runtime_(&runtime), outer_(std::exchange(current_, this)), cpu_task_(cpu_task), takes_rows_(takes_rows) {}
    ~Frame() { current_ = outer_; }
    Frame(const Frame&) = delete;
    Frame& operator=(const Frame&) = delete;
    static bool Active(const RuntimeState& runtime) noexcept {
      for (auto* frame = current_; frame; frame = frame->outer_)
        if (frame->runtime_ == &runtime) return true;
      return false;
    }
    static bool InCpuTask(const RuntimeState& runtime) noexcept {
      for (auto* frame = current_; frame; frame = frame->outer_)
        if (frame->runtime_ == &runtime && frame->cpu_task_) return true;
      return false;
    }
    static bool TakesRows(const RuntimeState& runtime) noexcept {
      for (auto* frame = current_; frame; frame = frame->outer_)
        if (frame->runtime_ == &runtime) return frame->takes_rows_;
      return false;
    }

   private:
    static thread_local const Frame* current_;
    const RuntimeState* runtime_;
    const Frame* outer_;
    bool cpu_task_, takes_rows_;
  };

  // Whether this thread may wait for queries. In a frame, or on a worker, they can wait for this very thread.
  bool MayWait() const noexcept { return IsForkedChild() || (!OnWorker() && !Frame::Active(*this)); }
  // For the destructor of a stream, session or runtime that may not wait.
  void DropLocked(QueryState& query) noexcept {
    // One whose contexts have all finished needs no cancel, only its cleanup.
    if (query.phase_ != QueryState::Phase::Stopping) CancelLocked(query);
  }
  // Lets another worker run the cancel hooks and cleanups that are due. This thread may hold a lock that they
  // need, or run code of the host that goes on for long and even waits for what a cancel ends. If no worker is
  // free, the next CPU task that ends a turn does it, or the next I/O task that ends.
  void HandOverLocked() noexcept {
    if (handed_over) return;  // Whoever takes that task finds this query too.
    const auto submit = [this](Executor& pool, std::size_t& slots) {
      if (slots >= pool.capacity()) return false;
      // std::function holds this without memory of its own, and the plain pool needs none either.
      const auto task = [this, taken = &slots] {
        std::unique_lock lock(mutex);
        --*taken;
        handed_over = false;
        Pump(lock, taken);
      };
      static_assert(sizeof(task) <= 2 * sizeof(void*) && std::is_trivially_copyable_v<decltype(task)>);
      ++slots;
      try {
        if (pool.Submit(task)) return true;
      } catch (...) {}  // TBB can run out of memory. The I/O pool is always the plain one.
      --slots;
      return false;
    };
    handed_over = submit(*cpu, cpu_inflight) || submit(*io, io_inflight);
    if (!handed_over) cleanup_due.store(true, std::memory_order_relaxed);
  }

  void CheckExternal() const {
    if (IsForkedChild()) {
      throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
    }
    if (Frame::TakesRows(*this)) {
      throw EngineError(ErrorCode::Invalid, "code that takes the rows of a query, such as TableWriter::Insert(), cannot wait for "
                                            "another query of the same runtime or close it");
    }
    if (!MayWait()) {
      throw EngineError(ErrorCode::Invalid, "blocking waits and close require an external thread, and this one runs a query of "
                                                "the same runtime; collect what that query reads before it starts");
    }
  }

  void RegisterLocked(const std::shared_ptr<QueryState>& query) {
    if (query->visible_) {
      query->execution_id_ = next_execution_id++;
      query->registered_at_ = std::chrono::steady_clock::now();
    }
    query->registry_position_ = queries.insert(queries.end(), query);
    ++queued, ++unseen;
    WantsLocked(*query);
    if (query->small_bytes_) ++may_try, small_part = query->small_bytes_;
    if (ledger->pages) ledger->pages->QueryBegins();
  }

  static bool CpuReady(const ExecutionContext& context) noexcept {
    return context.phase == ExecutionContext::Phase::Ready &&
           !context.io_pending && !context.io_running;
  }

  // For a context that finds others waiting. The first look starts its slice.
  bool SliceIsOver() const {
    if (!has_slices) return true;
    const auto& slices = TimeSliceSettings();
    const auto now = slices.now.load(std::memory_order_relaxed)();
    if (!slice_began) slice_began = now;
    const auto& length = without_thread.load(std::memory_order_relaxed) ? slices.length_for_new : slices.length;
    return now - *slice_began >= length.load(std::memory_order_relaxed);
  }

  static uint64_t NewsOf(ExecutionContext& context) noexcept { return std::atomic_ref(context.news).load(std::memory_order_seq_cst); }

  // Whether the query gets a wake after `generation`, or the context news after `news`, within the time to look, while nobody
  // else could use this thread.
  bool WakeComes(const QueryState& query, uint64_t generation, ExecutionContext& context, uint64_t news) const {
    // When the result of the only context is complete, just the caller can go on. It ends the query itself if the context
    // does not run any more, and else it has to sleep once more. If there are others, one can still wake the rest. Who
    // had stopped looking would then need a new task, for nothing.
    if (query.context_count_ == 1 && query.complete_ && query.complete_->load(std::memory_order_acquire)) return false;
    const auto time = std::chrono::nanoseconds(LookTime().load(std::memory_order_relaxed));
    if (time <= time.zero()) return false;
    // Whoever looks goes for the next batch at once. If many do, they are in each other's way.
    struct Place {
      explicit Place(std::atomic<int>* looking) : looking(looking), before(looking ? looking->fetch_add(1, std::memory_order_relaxed) : 0) {}
      ~Place() { if (looking) looking->fetch_sub(1, std::memory_order_relaxed); }
      std::atomic<int>* const looking;
      const int before;
    } const place(few_look ? &looking : nullptr);
    if (place.before >= kMostLook) return false;
    const auto self = reinterpret_cast<uintptr_t>(&query);
    for (const auto end = std::chrono::steady_clock::now() + time;;) {
      const auto owner = runnable.load(std::memory_order_acquire);
      if (query.IsTerminal() || cleanup_due.load(std::memory_order_relaxed) || (owner && owner != self) ||
          query.has_cpu_ready_.load(std::memory_order_acquire) ||
          !cpu->CanContinueInPlace(cpu_queued_total.load(std::memory_order_acquire))) return false;
      if ((query.wake_state_.load(std::memory_order_acquire) >> 1) != generation || NewsOf(context) != news) return true;
      if (std::chrono::steady_clock::now() >= end) return false;
      std::this_thread::yield();
    }
  }

  void RemoveCpu(QueryState& query) noexcept {
    if (query.cpu_queue_ == QueryState::CpuQueue::None) return;
    CpuQueueOf(query.cpu_queue_).Remove(query, &QueryState::cpu_link_);
    query.cpu_queue_ = QueryState::CpuQueue::None;
    PublishWithoutThread();
  }
  ReadyQueue& CpuQueueOf(QueryState::CpuQueue queue) noexcept {
    return queue == QueryState::CpuQueue::Unassigned ? cpu_unassigned : queue == QueryState::CpuQueue::Trying ? cpu_trying : cpu_assigned;
  }

  // For which query a free thread works next. First for those without a thread, so that none waits for long.
  //
  // Those that try with a small part of their memory, see SmallStart, come before these, but only for a quarter of the threads. Beyond that
  // they take what nobody else wants. Many of them can run beside a few large queries. If each had the same turns, the large ones would
  // get only a small share of the threads, and take several times as long.
  QueryState* NextWithWork() const noexcept {
    if (TryingComesFirst()) return cpu_trying.first;
    if (cpu_unassigned.first) return cpu_unassigned.first;
    return cpu_assigned.first ? cpu_assigned.first : cpu_trying.first;
  }
  bool TryingComesFirst() const noexcept { return cpu_trying.first && trying_running < std::max<std::size_t>(1, cpu->capacity() / kTryingShare); }
  void PublishWithoutThread() noexcept { without_thread.store(cpu_unassigned.first || TryingComesFirst(), std::memory_order_relaxed); }

  // Publish a single snapshot for readers. XOR recovers the sole query when
  // the number of runnable queries drops from two to one.
  // One that has given memory back can be ready, but has to get it first. See ReturnMemoryLocked().
  static bool MayRun(const QueryState& query) noexcept { return query.phase_ == QueryState::Phase::Active && !query.gave_back_; }

  void PublishRunnable(QueryState& query) noexcept {
    const bool has_work = MayRun(query) && query.cpu_ready_;
    if (has_work == query.has_runnable_cpu_) return;
    query.has_runnable_cpu_ = has_work;
    if (has_work) ++runnable_count;
    else --runnable_count;
    runnable_xor ^= reinterpret_cast<uintptr_t>(&query);
    runnable.store(runnable_count > 1 ? 1 : runnable_xor, std::memory_order_release);
  }

  void RefreshCpu(QueryState& query) noexcept {
    PublishRunnable(query);
    query.has_cpu_ready_.store(MayRun(query) && query.cpu_ready_ > 0, std::memory_order_release);
    auto desired = QueryState::CpuQueue::None;
    if (MayRun(query) && query.cpu_ready_)
      desired = query.begun_small_ ? QueryState::CpuQueue::Trying
          : query.cpu_running_ ? QueryState::CpuQueue::Assigned : QueryState::CpuQueue::Unassigned;
    if (query.cpu_queue_ == desired) return;
    RemoveCpu(query);
    if (desired != QueryState::CpuQueue::None) {
      CpuQueueOf(desired).Append(query, &QueryState::cpu_link_);
      query.cpu_queue_ = desired;
      PublishWithoutThread();
    }
  }

  void RemoveIo(QueryState& query) noexcept {
    if (!query.io_queued_) return;
    io_ready.Remove(query, &QueryState::io_link_);
    query.io_queued_ = false;
  }

  void RefreshIo(QueryState& query) noexcept {
    const bool desired = MayRun(query) && query.io_ready_;
    if (query.io_queued_ == desired) return;
    RemoveIo(query);
    if (desired) {
      io_ready.Append(query, &QueryState::io_link_);
      query.io_queued_ = true;
    }
  }

  // Queues the last step of a query once nothing else of it runs or is ready to. Contexts that wait stay so, since
  // only a task of the query or an external PollBatchSource wake could wake them.
  void QueuePublishLocked(QueryState& query) noexcept {
    if (query.publisher_ == SIZE_MAX || query.phase_ != QueryState::Phase::Active || query.pending_ ||
        query.external_waiting_ || query.cpu_ready_ || query.io_ready_) return;
    if (query.IsCancelPending()) {
      CancelLocked(query);
      return;
    }
    query.publisher_ = SIZE_MAX;
    ++query.io_ready_;
    RefreshIo(query);
  }

  static void UpdateReadyCount(QueryState& query, bool before, bool after) noexcept {
    if (before == after) return;
    if (after) ++query.cpu_ready_;
    else --query.cpu_ready_;
  }

  void WaitsNoMore(QueryState& query) noexcept {
    if (query.waits_.exchange(false, std::memory_order_acq_rel)) ledger->waiting.fetch_sub(1, std::memory_order_relaxed);
  }
  void WaitsLocked(QueryState& query, int64_t now) noexcept {
    if (query.waits_.load(std::memory_order_relaxed)) return;
    query.waits_.store(true, std::memory_order_release);
    query.waits_since_ = now;
    ledger->waiting.fetch_add(1, std::memory_order_relaxed);
  }

  void OpenLocked(QueryState& query) noexcept {
    query.is_open_ = true;
    open_results.Append(query, &QueryState::open_link_);
    open_count.fetch_add(1, std::memory_order_release);
  }

  void CloseLocked(QueryState& query) noexcept {
    if (!std::exchange(query.is_open_, false)) return;
    open_results.Remove(query, &QueryState::open_link_);
    open_count.fetch_sub(1, std::memory_order_relaxed);
  }

  // For Executions().
  static void EndAdmissionLocked(QueryState& query) noexcept {
    if (!query.visible_ || std::exchange(query.admission_ended_, true)) return;
    query.admission_ended_at_ = std::chrono::steady_clock::now();
  }

  // The query has let go of all that it had, and waits like one that has not begun. It must not keep anything: another one that waits
  // can want all that there is.
  void BeginAgainLocked(QueryState& query) noexcept {
    query.budget_->BeginAgain();
    EndSmallLocked(query);
    query.begins_again_ = true;
    query.admission_ended_ = false;
    CloseLocked(query);
    ++queued;
    WantsLocked(query);
    query.gave_back_ = true;
    WaitsLocked(query, query.waits_since_);
    RefreshCpu(query);
  }
  // For CanSomebodyBegin(): what those want that wait.
  void WantsLocked(const QueryState& query) noexcept {
    auto& least = IsUsual(query) ? usual_wants_least : wants_least;
    least = std::min(least, query.reservation_);
    limit_most = std::max(limit_most, query.limit_);
  }
  void EndAgainLocked(QueryState& query) noexcept {
    if (!std::exchange(query.begins_again_, false)) return;
    --queued;
  }
  // The query has the whole of its memory now, or has given the small part back.
  void EndSmallLocked(QueryState& query) noexcept {
    if (!query.begun_small_) return;
    RemoveCpu(query);
    query.begun_small_ = false;
    trying_running -= query.cpu_running_;
    RefreshCpu(query);  // In the queue of the others from now on.
    query.has_to_stop_ = false;
    ledger->trying.store(--small_starts, std::memory_order_relaxed);
    small_bytes -= query.small_bytes_;
  }

  void StopLocked(QueryState& query) noexcept {
    WaitsNoMore(query);
    if (query.phase_ == QueryState::Phase::Admission || query.begins_again_) EndAdmissionLocked(query);
    queued -= query.phase_ == QueryState::Phase::Admission;
    may_try -= query.phase_ == QueryState::Phase::Admission && query.small_bytes_;
    EndAgainLocked(query);
    EndSmallLocked(query);
    CloseLocked(query);
    query.gave_back_ = false;  // What is left to do needs no more memory.
    givers -= std::exchange(query.counts_as_giver_, false);
    if (query.phase_ != QueryState::Phase::Stopping) stopping.Append(query, &QueryState::stop_link_);
    query.phase_ = QueryState::Phase::Stopping;
    query.terminal_.store(true, std::memory_order_release);
    RemoveCpu(query);
    RemoveIo(query);
    PublishRunnable(query);
    query.has_cpu_ready_.store(false, std::memory_order_release);
  }

  // Keeps the first error. A later one stays with the caller, who frees it without the lock: an exception of
  // the host can own a stream, whose destructor takes the lock.
  void FailLocked(QueryState& query, std::exception_ptr&& error) noexcept {
    if (query.phase_ == QueryState::Phase::Done || query.phase_ == QueryState::Phase::Finalizing) return;
    if (!query.error_) query.error_ = std::move(error);
    StopLocked(query);
    query.hook_needed_ = true;
  }

  void CancelLocked(QueryState& query) noexcept {
    if (query.published_.load(std::memory_order_acquire)) return;
    try { throw EngineError(QueryCancelled()); }
    catch (...) { FailLocked(query, std::current_exception()); }
  }

  std::shared_ptr<QueryBudget> TryReserve(uint64_t bytes) override {
    std::lock_guard lock(mutex);
    if (closed || queued || small_starts) return {};
    const auto [held, reserved] = ledger->commitments();
    if (held >= options.memory_limit || reserved >= options.memory_limit - held || bytes > options.memory_limit - held - reserved) return {};
    auto budget = std::make_shared<QueryBudget>(ledger, bytes, std::nullopt, nullptr, 0, true);
    return budget->state()->active ? budget : nullptr;
  }

  // Who does nothing keeps only what it uses. A stream reserves its whole limit, but while its reader does not come, its output is
  // full and none of its contexts has anything to do. If another query needs memory then, the stream gives back what it does not use,
  // and takes it back before its contexts run again. A finished batch goes to the reader without that. One that tries with a small part
  // has no rows yet, and stops if somebody needs that.
  static bool Rests(const QueryState& query) noexcept {
    return query.has_reader_ && !query.begun_small_ && query.phase_ == QueryState::Phase::Active && !query.pending_ && !query.external_waiting_ &&
           !query.cpu_ready_ && !query.io_ready_ && !query.reading_.load(std::memory_order_seq_cst);
  }
  // For a query that waits: whether nobody will read the other result before it goes on. Its own reader cannot do both at the same time.
  static bool IsLeft(const QueryState& query, const QueryState& waiting, int64_t now) noexcept {
    return query.reader_.load(std::memory_order_acquire) == waiting.waiter_.load(std::memory_order_acquire) ||
           now - query.last_read_.load(std::memory_order_acquire) >= IdleTimeSettings().until_idle.load(std::memory_order_relaxed);
  }
  static bool IsIdle(const QueryState& query, const QueryState& waiting, int64_t now) noexcept { return Rests(query) && IsLeft(query, waiting, now); }
  static uintptr_t ThisThread() noexcept {
    static thread_local constinit char place = 0;
    return reinterpret_cast<uintptr_t>(&place);
  }
  static uint64_t Plus(uint64_t a, uint64_t b) noexcept { return a > UINT64_MAX - b ? UINT64_MAX : a + b; }
  static int64_t Now() noexcept { return IdleTimeSettings().now.load(std::memory_order_relaxed)(); }

  // What one pass over the queries finds out about the open results once it has to know. Many queries can wait for the same memory, and
  // each of them only needs two numbers from here nearly always.
  struct OpenLook {
    std::optional<int64_t> now;
    std::optional<uint64_t> unused;  // By all that rest, whoever reads them.
    // What all streams can keep, and the most that one of them lacks for its whole memory. See FindSmallPartLocked().
    std::optional<std::pair<uint64_t, uint64_t>> streams;
    int64_t Time() { return now ? *now : now.emplace(Now()); }
  };
  template <class Work> void EachOpen(Work&& work) const {
    for (auto* query = open_results.first; query; query = query->open_link_.next)
      if (!work(*query)) return;
  }

  // What a stream that rests can give back. A profile still needs some. It can have given before: each batch that its reader takes frees
  // more, and the contexts need not wake for that.
  static uint64_t Unused(const QueryState& query) noexcept {
    const auto free = query.budget_->state()->Available();
    return free - std::min(free, KeptForProfile(query));
  }
  static uint64_t KeptForProfile(const QueryState& query) noexcept { return query.profiler ? query.profiler->Reservation(0, query.limit_) : 0; }
  // Returns false if its reader has come in this moment. The reader says that it reads, and then looks whether memory was given back.
  // This does both the other way round, so one of the two sees the other.
  bool GiveBackLocked(QueryState& query, OpenLook& look) noexcept {
    if (!query.gave_back_.exchange(true, std::memory_order_seq_cst) && query.reading_.load(std::memory_order_seq_cst)) {
      query.gave_back_ = false;
      return false;
    }
    query.budget_->GiveBack(KeptForProfile(query));
    if (!std::exchange(query.counts_as_giver_, true)) ++givers;
    look.unused.reset();
    return true;
  }
  // Whether `bytes` fit beside the `taken` ones, or do so once streams that nobody reads have given back what they do not use. Then
  // these give it back, no more of them than it takes. If even all of them are not enough, none does. With `leaves_room`, there
  // has to be enough left for any one of the streams to go on.
  bool FindMemoryLocked(const QueryState& query, uint64_t bytes, uint64_t taken, bool leaves_room, OpenLook& look) noexcept {
    const auto all = options.memory_limit, own = query.reservation_;
    // What a stream would have to get back. Two that could never have all of their memory at the same time take turns.
    const auto missing_to = [&](const QueryState& other, uint64_t unused) -> uint64_t {
      const auto& state = *other.budget_->state();
      const auto given = state.given_back.load(std::memory_order_relaxed), whole = state.reservation.load(std::memory_order_relaxed) + given;
      return leaves_room && whole <= all - std::min(all, own) ? given + unused : 0;
    };
    uint64_t missing = 0;
    if (leaves_room && givers) EachOpen([&](const QueryState& other) {
      if (other.counts_as_giver_) missing = std::max(missing, missing_to(other, 0));
      return true;
    });
    const auto fits = [&](uint64_t taken, uint64_t missing) {
      const auto free = all - std::min(all, taken);
      return bytes <= free && missing <= free - bytes;
    };
    if (fits(taken, missing)) return true;
    if (!open_results.first) return false;
    if (!look.unused) {
      look.unused = 0;
      EachOpen([&](const QueryState& other) {
        if (Rests(other)) *look.unused += Unused(other);
        return true;
      });
    }
    if (!fits(taken - std::min(taken, *look.unused), 0)) return false;
    // First it only adds up what there would be, and then they give. A reader can come in between, so this adds up again.
    bool enough = false;
    for (const bool give : {false, true}) {
      auto left = taken, room = missing;
      enough = false;
      EachOpen([&](QueryState& other) {
        if (&other == &query || !IsIdle(other, query, look.Time())) return true;
        const auto unused = Unused(other), needs = missing_to(other, unused);
        if (!unused || (give && !GiveBackLocked(other, look))) return true;
        left -= std::min(left, unused);
        room = std::max(room, needs);
        enough = fits(left, room);
        return !enough;
      });
      if (!enough) return false;
    }
    return true;
  }
  // Whether nobody but the reader of an open result can free memory for this query: no other one runs or is about to end, and all
  // open results that could still give something back are too small. Those that try with a small part count as if they waited.
  bool OnlyReadersFreeLocked(const QueryState& query, OpenLook& look) const noexcept {
    auto known = small_bytes;
    std::size_t rest = queued + small_starts;
    bool all_rest = true;
    EachOpen([&](const QueryState& other) {
      if (other.begun_small_) return true;
      ++rest;
      known += other.budget_->state()->reservation.load(std::memory_order_relaxed);
      return all_rest = &other == &query || ((other.gave_back_ || Rests(other)) && IsLeft(other, query, look.Time()));
    });
    if (rest != queries.size()) return false;
    return all_rest && known >= ledger->commitments().reserved;  // Work outside of a query can have some too, and ends.
  }

  void GoOnLocked(QueryState& query) noexcept {
    query.gave_back_ = false;
    if (!query.budget_->state()->given_back.load(std::memory_order_relaxed)) query.counts_as_giver_ = false, --givers;
    WaitsNoMore(query);
    RefreshCpu(query);
    RefreshIo(query);
  }
  // A query that tries has to look again whether it goes on. Its contexts can be about to sleep.
  void TellSmallLocked(QueryState& query) noexcept {
    query.wake_state_.fetch_add(2);
    WakeLocked(query);
  }
  // One that tries gives its small part back, and begins again at its place in the queue.
  void HasToStopLocked(QueryState& query) noexcept {
    query.has_to_stop_ = true;
    query.budget_->StopSmall();
    TellSmallLocked(query);
  }
  // A query whose limit nobody has set wants a quarter of the memory. Four of these would take all that there is, and the small ones would
  // wait again. So they leave room for a few of those: three run side by side, and the fourth waits, or tries with a small part. It has to
  // wait for that only while one of them runs that ends by itself, which is no stream. And none of them calls code of the application, see
  // MostMemory(). So nobody waits here for somebody who waits for him. If a limit has been set, as many run as fit.
  bool IsUsual(const QueryState& query) const noexcept { return query.most_ > query.limit_ && query.reservation_ > options.memory_limit / kSmallShare; }
  uint64_t LeavesLocked(const QueryState& query) const noexcept { return usual_running && IsUsual(query) ? Room() : 0; }
  // No more, since three quarters have to fit beside what callers hold too. If these hold nothing, nearly a whole quarter stays free.
  uint64_t Room() const noexcept { return options.memory_limit / 64; }
  void HasAllLocked(QueryState& query) noexcept {
    if (IsUsual(query) && !query.has_reader_ && !std::exchange(query.counts_as_usual_, true)) ++usual_running;
  }
  // Whether a query may have all of its memory now, `bytes` more beside the `taken` ones, as far as it has to leave some. What small parts
  // take of that room does not count, so this does not depend on them. Streams can lend some of theirs for it, and then less is taken.
  bool LeavesEnoughLocked(const QueryState& query, uint64_t bytes, uint64_t& taken, OpenLook& look) noexcept {
    const auto leaves = LeavesLocked(query), others = small_bytes - (query.begun_small_ ? query.small_bytes_ : 0);
    if (!leaves) return true;
    const auto before = ledger->commitments().reserved;
    if (!FindMemoryLocked(query, Plus(bytes, leaves), taken - std::min(taken, others), query.has_reader_, look)) return false;
    taken -= before - std::min(before, ledger->commitments().reserved);
    return true;
  }

  // A small part is never the only thing in the way of anybody: a query that waits for `bytes` beside the `taken` ones, one that tries
  // itself and wants the rest, or a stream that wants back what it has lent. If it would be, those that try stop and begin again at their
  // place in the queue, the youngest first and no more of them than it takes. So nobody waits for longer than if they had waited themselves.
  // Otherwise a long query with a small part could keep an older one waiting for all of its time, or even get the free memory, since it
  // lacks less. Returns whether this is so. Then nobody behind this query may get any memory before they have stopped, which takes them one
  // step. Many queries can wait, so it looks at the others only if it is so.
  bool StopSmallLocked(const QueryState& query, uint64_t bytes, uint64_t taken, bool leaves_room, OpenLook& look) noexcept {
    const auto free = options.memory_limit - std::min(options.memory_limit, taken);
    const auto others = small_bytes - (query.begun_small_ ? query.small_bytes_ : 0);
    if (!others || bytes > Plus(Plus(free, others), look.unused.value_or(0)) ||
        !FindMemoryLocked(query, bytes, taken - std::min(taken, others), leaves_room, look)) return false;
    for (auto other = queries.rbegin(); other != queries.rend(); ++other) {
      if (!(*other)->begun_small_ || other->get() == &query) continue;
      HasToStopLocked(**other);
      taken -= std::min(taken, (*other)->small_bytes_);
      if (FindMemoryLocked(query, bytes, taken, leaves_room, look)) break;
    }
    return true;
  }
  // Gives streams that want to go on what they gave back, before any new query gets memory. Returns what is still missing for that, or
  // nothing if small parts stop for one of them. One that fits does not wait for one before it that does not: that one can wait for just
  // this stream to end.
  [[gnu::noinline]] std::optional<uint64_t> ReturnMemoryLocked(OpenLook& look) noexcept {
    uint64_t missing = 0;
    bool others_stop = false;
    QueryState* first = nullptr;  // that cannot have all of its memory
    EachOpen([&](QueryState& query) {
      if (!query.counts_as_giver_) return true;
      auto& budget = *query.budget_;
      const auto needed = budget.state()->given_back.load(std::memory_order_relaxed);
      if (!query.gave_back_) {  // It goes on with less than it was promised.
        // It asks for the rest when it is read again, and waits for it if somebody who runs can free some.
        if (Rests(query)) return GiveBackLocked(query, look), true;
        if (needed && !missing) (void)budget.TakeBack(true);
        const auto still = budget.state()->given_back.load(std::memory_order_relaxed);
        missing += still;
        if (!still) query.counts_as_giver_ = false, --givers;
        return true;
      }
      if (!query.cpu_ready_ && !query.io_ready_) return true;
      // What callers hold does not count for a query that has begun.
      const auto taken = ledger->commitments().reserved;
      if (FindMemoryLocked(query, needed, taken, false, look) && budget.TakeBack(false)) {
        GoOnLocked(query);
        return true;
      }
      WaitsLocked(query, look.Time());
      if (StopSmallLocked(query, needed, taken, false, look)) return others_stop = true, false;
      missing += needed;
      if (!first) first = &query;
      return true;
    });
    if (others_stop) return {};
    // If nobody will free any, it goes on with what there is, and that can be enough. But first those that try give back what they have.
    if (first && OnlyReadersFreeLocked(*first, look)) {
      if (small_starts) {
        for (const auto& other : queries) if (other->begun_small_) HasToStopLocked(*other);
        return {};
      }
      missing -= first->budget_->state()->given_back.load(std::memory_order_relaxed);
      EachOpen([&](QueryState& other) {
        if (&other != first && IsIdle(other, *first, look.Time()) && Unused(other)) (void)GiveBackLocked(other, look);
        return true;
      });
      (void)first->budget_->TakeBack(true);
      missing += first->budget_->state()->given_back.load(std::memory_order_relaxed);
      GoOnLocked(*first);
    }
    return missing;
  }

  // A query that waits for its memory. If only the readers of open results can free some and none of them comes, it fails.
  void KeepWaitingLocked(QueryState& query, OpenLook& look) noexcept {
    WaitsLocked(query, look.Time());
    if (!open_results.first || !OnlyReadersFreeLocked(query, look)) return;
    auto since = query.waits_since_;
    uint64_t bytes = 0, missing = 0;
    EachOpen([&](const QueryState& other) {
      since = std::max(since, other.last_read_.load(std::memory_order_acquire));
      auto& state = *other.budget_->state();
      const auto used = state.Used();
      bytes += used;
      missing = std::max(missing, state.reservation.load(std::memory_order_relaxed) + state.given_back.load(std::memory_order_relaxed) - used);
      return true;
    });
    const auto patience = IdleTimeSettings().patience.load(std::memory_order_relaxed);
    if (look.Time() - since < patience) return;
    try {
      // A stream leaves room for the others, see FindMemoryLocked().
      const auto more = query.has_reader_ ? " and may need up to " + SizeText(missing) + " more to go on" : std::string();
      const auto held = ledger->commitments().held;
      const auto kept = held >= options.memory_limit / 64 ? ", the program keeps " + SizeText(held) + " of rows and tables that it has got" : std::string();
      throw EngineError(ErrorCode::ResourceLimit, OpenResults(open_count.load(std::memory_order_relaxed), bytes) + " of memory" + more + kept +
          ", and nobody has read any of them for " + std::to_string(patience / 1'000'000'000) + " seconds; this query may use " + SizeText(query.limit_) +
          " and does not fit beside them into the " + SizeText(options.memory_limit) +
          " of the runtime; read one to its end or close it" + (kept.empty() ? "" : ", let go of rows that you no longer need") +
          ", or give queries a lower memory limit");
    } catch (...) { FailLocked(query, std::current_exception()); }
  }

  // For a thread that waits for a query without memory. Only what open results do can depend on the time. One look is for all queries, so
  // if somebody has just done that, this does nothing.
  void Look(std::unique_lock<std::mutex>* lock = nullptr) noexcept {
    if (!open_count.load(std::memory_order_acquire)) return;
    const auto now = std::chrono::steady_clock::now().time_since_epoch() / std::chrono::nanoseconds(1);
    auto last = last_look.load(std::memory_order_relaxed);
    if (now - last < IdleTimeSettings().look.load(std::memory_order_relaxed) / 4 ||
        !last_look.compare_exchange_strong(last, now, std::memory_order_relaxed)) return;
    time_passes = true;
    lock ? PumpTasksLocked(*lock) : PumpTasks();
  }

  // All small parts together are a little less than a sixteenth of the memory. So the next large query nearly always fits beside them, and
  // beside what the program holds. Otherwise a small one would have to stop each time a large one begins, and wait behind all of those.
  bool IsSmallPartLeft(uint64_t bytes) const noexcept {
    const auto most = options.memory_limit / kSmallShare;
    return begin_small_with || Plus(small_bytes, bytes) <= std::max(bytes, most - std::min(most, bytes));
  }
  // A small part of the memory for a query that does not find the whole. All of these together are less than a sixteenth. And the older query with the largest limit, `wants_most`, whether it waits or may have to begin again, still fits
  // beside them and what callers hold, once all others have ended. So however many small ones come, it gets its turn.
  //
  // The rows of a small stream can stay for ever. So it begins only if there is room for that one, or for a stream that has to get back what
  // it has lent or never had, beside all that it and the other streams can keep. Queries that run and end by themselves are not in the way of
  // these, who have to wait for them anyway.
  bool FindSmallPartLocked(const QueryState& query, MemoryLedger::Commitments promised, uint64_t wants_most, OpenLook& look) noexcept {
    const auto bytes = query.small_bytes_, all = options.memory_limit, small = Plus(small_bytes, bytes);
    if (!bytes || !IsSmallPartLeft(bytes)) return false;
    if (query.has_reader_) {
      if (!look.streams) {
        look.streams.emplace(0, 0);
        EachOpen([&](const QueryState& other) {
          const auto& state = *other.budget_->state();
          const auto has = state.reservation.load(std::memory_order_relaxed), whole = has + state.given_back.load(std::memory_order_relaxed);
          // One that rests can lend all but what it uses.
          const auto keeps = Rests(other) ? std::min(has, state.Used()) : has;
          look.streams->first += keeps;
          look.streams->second = std::max(look.streams->second, whole - keeps);
          return true;
        });
      }
      const auto [keep, lacks] = *look.streams;
      if (Plus(Plus(promised.held, keep), Plus(std::max(lacks, wants_most), bytes)) > all) return false;
    }
    return Plus(Plus(promised.held, wants_most), small) <= all && FindMemoryLocked(query, bytes, Plus(promised.held, promised.reserved), false, look);
  }

  // Whether anybody who waits for memory can begin now, or has to fail. This runs after nearly every step of every query, and hundreds can
  // wait, so it does not look at each of them.
  //
  // Nobody can if what is free is too little even for the one that wants the least, also with all that open results could lend and with all
  // small parts, and if no small part is left for one that may try. And nobody has to fail if the results that callers hold leave room for
  // the largest limit. These numbers are always those of now. So whoever frees memory, for whatever reason, need not say so, and none of
  // these reasons can be forgotten.
  bool CanSomebodyBegin(MemoryLedger::Commitments promised, uint64_t missing) const noexcept {
    const auto all = options.memory_limit;
    auto free = all - std::min(all, Plus(Plus(promised.held, promised.reserved), missing));
    const bool may_begin_small = may_try && IsSmallPartLeft(small_part);
    const auto least = std::min(wants_least, Plus(usual_wants_least, usual_running ? Room() : 0));
    const auto enough = [&] { return least <= Plus(free, small_bytes) || (may_begin_small && small_part <= free); };
    if (limit_most > all - std::min(all, promised.held) || enough()) return true;
    EachOpen([&](const QueryState& open) { return free = Plus(free, Unused(open)), !enough(); });
    return enough();
  }
  // The new ones that cannot begin wait from now on. They are the last in the list.
  void NewOnesWait(OpenLook& look) noexcept {
    for (auto query = queries.rbegin(); unseen && query != queries.rend(); ++query, --unseen)
      if ((*query)->phase_ == QueryState::Phase::Admission) WaitsLocked(**query, look.Time());
    unseen = 0;
  }

  // Who gets memory, the oldest first, and each that fits.
  //
  // Some have only a small part of theirs and try whether that is enough, see SmallStart. The rule for them: at any time, exactly those
  // queries have all of their memory that would have it if there were no small parts, apart from the step that it takes to stop. Two
  // things make it hold:
  //  1. Whoever would fit if the small parts were not there makes them stop: StopSmallLocked().
  //  2. Until they have stopped, nobody behind that one gets any memory. So this ends there, and comes back when they have.
  // Who may begin with a small part, FindSmallPartLocked(), only decides how long somebody waits to try. Check each change here against
  // this rule. SmallPartsDelayNobody() in small_start_test.cc does it with random histories.
  void AdmitLocked() noexcept {
    OpenLook look;
    // What streams want back. As soon as small parts stop for somebody, this ends. It comes back when they have done that.
    const auto lacks = givers ? ReturnMemoryLocked(look) : 0;
    if (!lacks || (!queued && !small_starts)) return;
    const auto missing = *lacks;
    // Once for all that wait, and again after each change. If a query that runs has got more meanwhile, its budget says so.
    auto promised = ledger->commitments();
    // The largest limit of a query before this one that waits, and the same with those that try with a small part and may have to begin again.
    // Not what it reserves: results that callers hold count against the limit.
    uint64_t wants_most = 0;
    const bool all = time_passes.exchange(false, std::memory_order_relaxed);
    if (!all && !CanSomebodyBegin(promised, missing)) return NewOnesWait(look);
    // The same as in WantsLocked(), anew.
    uint64_t least = UINT64_MAX, usual_least = UINT64_MAX, most = 0;
    const auto wants = [&](const QueryState& query) {
      auto& of_these = IsUsual(query) ? usual_least : least;
      of_these = std::min(of_these, query.reservation_), most = std::max(most, query.limit_);
    };
    bool has_begun = false;
    for (const auto& query : queries) {
      if (query->phase_ != QueryState::Phase::Admission && !query->begins_again_ && !query->begun_small_) continue;
      // Once one has begun, there is nearly always nothing left for those behind it. They have been looked at before, or are new.
      if (std::exchange(has_begun, false) && !all && !CanSomebodyBegin(promised, missing)) return NewOnesWait(look);
      ++looks;
      if (query->cancel_token_.cancelled()) {
        CancelLocked(*query);
        continue;
      }
      try {
        const auto [held, reserved] = promised;
        const auto held_free = held >= options.memory_limit ? 0 : options.memory_limit - held;
        if (query->begun_small_) {
          // When its turn comes, it gets the whole, at the same moment as if it had waited. Then it begins again or, if all its contexts
          // run already, goes on. It can be a large one, and a few threads are slow. Nothing is lost that it would have had otherwise.
          const auto rest = query->small_state_->given_back.load(std::memory_order_relaxed);
          auto taken = Plus(Plus(held, reserved), missing);
          const bool may = query->limit_ <= held_free && LeavesEnoughLocked(*query, rest, taken, look);
          if (may && !begin_small_with && FindMemoryLocked(*query, rest, taken, query->has_reader_, look) && query->budget_->TakeRest()) {
            EndSmallLocked(*query);
            HasAllLocked(*query);
            // Streams get back what they have lent in the order in which they got their memory. This one has it from now on.
            if (query->is_open_) CloseLocked(*query), OpenLocked(*query);
            TellSmallLocked(*query);
            promised = ledger->commitments();
            look.streams.reset();
            has_begun = true;
          } else {
            wants_most = std::max(wants_most, query->limit_);
            wants(*query);
            if (may && StopSmallLocked(*query, rest, taken, query->has_reader_, look)) return NewOnesWait(look);
          }
          continue;
        }
        if (query->limit_ > options.memory_limit) {
          throw EngineError(ErrorCode::ResourceLimit, "query budget exceeds runtime admission limit");
        }
        if (query->limit_ > held_free) {
          throw EngineError(ErrorCode::ResourceLimit,
              "caller-held results block admission: Q=" + std::to_string(query->limit_) +
              ", H=" + std::to_string(held) + ", R=" +
              std::to_string(options.memory_limit) + "; release results and retry");
        }
        // A stream can stay for ever, so those that have begun before it must be able to go on beside it. Every other query ends.
        const auto needed = query->begins_again_ ? query->budget_->state()->given_back.load(std::memory_order_relaxed) : query->reservation_;
        auto taken = Plus(Plus(held, reserved), missing);
        const bool may = (!query->small_bytes_ || query->begins_again_ || !begin_small_with) && LeavesEnoughLocked(*query, needed, taken, look);
        const bool fits = may && FindMemoryLocked(*query, needed, taken, query->has_reader_, look);
        if (query->begins_again_ && fits && query->budget_->TakeRest()) {
          EndAgainLocked(*query);
          HasAllLocked(*query);
          EndAdmissionLocked(*query);
          if (query->has_reader_) OpenLocked(*query);
          query->gave_back_ = false;
          WaitsNoMore(*query);
          RefreshCpu(*query);
          RefreshIo(*query);
          promised = ledger->commitments();
          look.streams.reset();
          has_begun = true;
          continue;
        }
        if (may && !fits && (query->begins_again_ || !begin_small_with) && StopSmallLocked(*query, needed, taken, query->has_reader_, look)) {
          WaitsLocked(*query, look.Time());
          return NewOnesWait(look);
        }
        const bool small = !fits && !query->begins_again_ && FindSmallPartLocked(*query, promised, wants_most, look);
        if (query->begins_again_ || (!fits && !small)) {
          wants_most = std::max(wants_most, query->limit_);
          wants(*query);
          KeepWaitingLocked(*query, look);
          continue;
        }
        if (CheckedSize(query->context_count_, sizeof(ExecutionContext)) > query->limit_) {
          throw EngineError(ErrorCode::ResourceLimit, "context storage exceeds query budget");
        }
        query->budget_ = std::make_shared<QueryBudget>(ledger, query->limit_, small ? query->small_bytes_ : query->reservation_, query->profiler.get(), query->most_, true);
        promised = ledger->commitments();
        if (!query->budget_->state()->active) {  // Meanwhile a query that runs has got more.
          query->budget_.reset();
          wants(*query);
          WaitsLocked(*query, look.Time());
          continue;
        }
        query->budget_->state()->may_stay_open = query->has_reader_;
        Invocation wrapped;
        if (small) {
          query->budget_->BeginSmall(query->reservation_ - query->small_bytes_);
          query->small_state_ = query->budget_->state();
          query->begun_small_ = query->tried_small_ = true;
          if (!query->waits_) query->waits_since_ = look.Time();  // If it has to begin again, it has waited from here on.
          ledger->trying.store(++small_starts, std::memory_order_relaxed);
          small_bytes += query->small_bytes_;
          wants_most = std::max(wants_most, query->limit_);
          wants(*query);
          wrapped = query->small_start_->Begin(query->prepared_, query->small_bytes_);
        }
        if (!small) HasAllLocked(*query);
        const auto& invoke = small ? wrapped : query->prepared_;
        const bool serial = small || query->serial_start_;  // The first context makes the small pipeline.
        if (query->profiler) query->profiler->Admit(query->budget_);
        query->context_resource_ = std::make_shared<BudgetResource>(query->budget_);
        // The contexts of a small start live on while it waits to begin again. So they are not part of its memory.
        uint64_t metadata = sizeof(QueryState) + (small ? query->context_count_ * sizeof(ExecutionContext) : 0);
        query->contexts_.emplace(small ? std::pmr::new_delete_resource() : query->context_resource_.get());
        query->contexts_->reserve(query->context_count_);
        for (std::size_t i = 0; i < query->context_count_; ++i) {
          auto& context = query->contexts_->emplace_back(invoke);
          if (serial && i) context.phase = ExecutionContext::Phase::Waiting;
        }
        if (query->context_count_ > 64) {
          const auto words = (query->context_count_ - 1) / 64;
          query->extra_io_words_ = std::make_unique<std::atomic<uint64_t>[]>(words);
          metadata += words * sizeof(query->first_io_word_);
          query->extra_io_ready_.store(true, std::memory_order_release);
        }
        if (metadata > sizeof(QueryState)) query->metadata_.Resize(metadata);
        if (serial && query->context_count_ > 1) {
          query->first_parked_ = 1;
          query->wake_state_.fetch_or(1);
        }
        query->phase_ = QueryState::Phase::Active;
        EndAdmissionLocked(*query);
        --queued;
        may_try -= query->small_bytes_ != 0;
        if (query->has_reader_) OpenLocked(*query), look.streams.reset();
        WaitsNoMore(*query);
        query->cpu_ready_ = serial ? 1 : query->context_count_;
        RefreshCpu(*query);
        QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::query_admit, query.get());
          for (std::size_t i = 0; i < query->cpu_ready_; ++i)
            task_trace::Record(task_trace::Kind::context_ready, query.get(), 0, (i << 1) | 1);)
        has_begun = true;
      } catch (...) {
        FailLocked(*query, std::current_exception());
      }
    }
    wants_least = least, usual_wants_least = usual_least, limit_most = most, unseen = 0;
  }

  struct NextCpuTask {
    std::shared_ptr<QueryState> query;
    std::size_t index = 0;
    QUIXOTE_TRACE(uint64_t trace_task = 0;)
  };

  struct Completion {
    std::shared_ptr<QueryState> query;
    std::size_t context;
    bool cpu_task;
    uint64_t wake_generation;
    uint64_t news = 0;
    InvokeResult result = InvokeResult::Cancelled;
    std::exception_ptr error;
    // Memory of the application that the step has let go of.
    std::vector<std::shared_ptr<void>> released;
    bool lost = false;  // Another worker has the context now. See ReleaseBetweenTurns().
    uint64_t cpu_start = query->profiler ? QueryProfiler::ThreadCpu() : 0;
    NextCpuTask Finish(bool can_handoff) noexcept {
      if (query->profiler) {
        query->profiler->task_cpu.fetch_add(QueryProfiler::ThreadCpu() - cpu_start, std::memory_order_relaxed);
      }
      return query->runtime_->Complete(query, context, cpu_task, wake_generation, news, result, error, can_handoff, released, lost);
    }
  };

  // When the last reference to memory of the application goes, a release function runs. It can wait for whatever the
  // query does next, or for its sources to be cancelled. So a step first completes: its context can run again, and the
  // query knows of an error. Then the memory goes, without the lock. The step still counts, so the query cannot end before.
  [[gnu::noinline]] void Release(std::unique_lock<std::mutex>& lock, std::vector<std::shared_ptr<void>>& released,
                                 bool cpu_task) noexcept {
    cpu_away += cpu_task;
    // Nearly always this takes no time. If not, a worker that does something else looks for contexts after that. Only if
    // there is none, or if sources are to be cancelled, others start now.
    if (cpu_inflight > cpu_away && !stopping.first) lock.unlock();
    else Pump(lock, nullptr);
    {
      const Frame frame(*this, cpu_task);
      released.clear();
    }
    lock.lock();
    cpu_away -= cpu_task;
  }

  // A context whose worker releases memory between two turns.
  struct KeptContext {
    QueryState* query;
    std::size_t index;
    bool free = false;  // Others may take it.
    KeptContext* next = nullptr;
  };
  // The worker goes on with the context after that, and nobody sees that it is ready, unless no other worker does anything
  // any more. Returns whether it still has the context.
  [[gnu::noinline]] bool ReleaseBetweenTurns(QueryState& query, std::size_t index,
                                             std::vector<std::shared_ptr<void>>& released) noexcept {
    KeptContext kept{&query, index};
    std::unique_lock lock(mutex);
    kept.next = std::exchange(kept_contexts, &kept);
    Release(lock, released, true);
    auto** link = &kept_contexts;
    while (*link && *link != &kept) link = &(*link)->next;
    if (*link) *link = kept.next;
    if (!kept.free) return true;
    auto& context = (*query.contexts_)[index];
    if (query.phase_ != QueryState::Phase::Active || !CpuReady(context)) return false;
    TakeLocked(query, context);
    return true;
  }
  void FreeKeptContexts() noexcept {
    for (auto* kept = std::exchange(kept_contexts, nullptr); kept; kept = kept->next) {
      auto& query = *kept->query;
      if (query.phase_ != QueryState::Phase::Active) continue;
      kept->free = true;
      (*query.contexts_)[kept->index].phase = ExecutionContext::Phase::Ready;
      ++query.cpu_ready_;
      RefreshCpu(query);
    }
  }
  void TakeLocked(QueryState& query, ExecutionContext& context) noexcept {
    --query.cpu_ready_;
    context.phase = ExecutionContext::Phase::Running;
    context.io_wake = false;
    RefreshCpu(query);
  }

  void RunCpuLoop(std::shared_ptr<QueryState> query, std::size_t index
                  QUIXOTE_TRACE(, uint64_t trace_task)) noexcept {
    auto& executor = *cpu;
    constexpr unsigned executor_check_interval = 8;
    constexpr unsigned max_handoffs = 8;
    for (unsigned handoffs = 0;; ++handoffs) {
      NextCpuTask next;
      {
        QUIXOTE_TRACE(task_trace::RuntimeScope trace_scope(query.get(), trace_task, (index << 1) | 1);)
        if (handoffs == 0) {
          query->cpu_queued_.fetch_sub(1, std::memory_order_release);
          cpu_queued_total.fetch_sub(1, std::memory_order_release);
        }
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::entry_ready);)
        Completion completion{query, index, true, 0};
        try {
          const Frame frame(*this, true);
          if (!query->IsTerminal()) {
            QUIXOTE_TRACE(task_trace::InvokeScope trace_invoke;)
            auto& context = (*query->contexts_)[index];
            slice_began.reset();
            for (unsigned turn = 0;; ++turn) {
              if (turn && query->IsTerminal()) break;
              const auto gen = query->wake_state_.load(std::memory_order_acquire) >> 1;
              const auto news = NewsOf(context);
              completion.wake_generation = gen;
              completion.news = news;
              {
                const ReleaseScope scope(completion.released);
                completion.result = context.invoke(*query, index);
              }
              if (query->IsTerminal() || cleanup_due.load(std::memory_order_relaxed) || (query->tried_small_ && query->WaitsToBeginAgain())) break;
              if (completion.result == InvokeResult::Waiting || completion.result == InvokeResult::Resting ||
                  completion.result == InvokeResult::OutputBlocked) {
                if (completion.released.empty() && !query->HasOutstandingIO(index) &&
                    ((query->wake_state_.load(std::memory_order_acquire) >> 1) != gen || NewsOf(context) != news) &&
                    !query->ShouldYield() &&
                    !query->has_cpu_ready_.load(std::memory_order_acquire) &&
                    turn < 4) {
                  continue;
                }
                // The end of its own read is no wake, but Complete() lets it go on at once. And Complete() releases memory of
                // the application, which can be waited for.
                if (completion.result != InvokeResult::Resting && completion.released.empty() && !query->HasOutstandingIO(index) &&
                    !std::atomic_ref(context.io_wake).load(std::memory_order_acquire) && WakeComes(*query, gen, context, news)) continue;
                break;
              }
              if (completion.result != InvokeResult::Ready ||
                  query->ShouldYield() ||
                  (query->has_cpu_ready_.load(std::memory_order_acquire) && SliceIsOver()) ||
                  query->HasOutstandingIO(index) ||
                  std::atomic_ref(context.io_wake).load(std::memory_order_acquire)) break;
              // Query work is visible on every turn. Also check the executor
              // on entry and periodically for work submitted outside the runtime.
              if (turn % executor_check_interval == 0 &&
                  !executor.CanContinueInPlace(cpu_queued_total.load(std::memory_order_acquire))) break;
              if (!completion.released.empty()) {
                completion.lost = !ReleaseBetweenTurns(*query, index, completion.released);
                if (completion.lost || query->IsTerminal() || cleanup_due.load(std::memory_order_relaxed)) break;
              }
            }
          }
        } catch (...) {
          completion.error = std::current_exception();
        }
        const bool can_handoff = handoffs < max_handoffs &&
            executor.CanContinueInPlace(cpu_queued_total.load(std::memory_order_acquire));
        next = completion.Finish(can_handoff);
      }
      if (!next.query) return;
      QUIXOTE_TRACE(task_trace::FinishHandoff();)
      query = std::move(next.query);
      index = next.index;
      QUIXOTE_TRACE(trace_task = next.trace_task;)
    }
  }

  void AddRunning(QueryState& query) noexcept {
    if (query.begun_small_) ++trying_running, PublishWithoutThread();
    if (query.cpu_running_++) return;
    query.works_.store(true, std::memory_order_relaxed);
    cpu_queries.fetch_add(1, std::memory_order_release);
  }
  void DropRunning(QueryState& query) noexcept {
    if (query.begun_small_) --trying_running, PublishWithoutThread();
    if (--query.cpu_running_) return;
    cpu_queries.fetch_sub(1, std::memory_order_relaxed);
    query.works_.store(false, std::memory_order_release);
  }

  void LaunchLocked(const std::shared_ptr<QueryState>& query, std::size_t index, bool cpu_task,
                    std::unique_lock<std::mutex>& lock) noexcept {
    auto& context = (*query->contexts_)[index];
    auto& inflight = cpu_task ? cpu_inflight : io_inflight;
    auto& executor = cpu_task ? cpu : io;
    ++query->pending_;
    ++inflight;
    if (cpu_task) {
      --query->cpu_ready_;
      AddRunning(*query);
      query->cpu_queued_.fetch_add(1, std::memory_order_release);
      cpu_queued_total.fetch_add(1, std::memory_order_release);
      context.phase = ExecutionContext::Phase::Running;
      context.io_wake = false;
      RefreshCpu(*query);
    } else {
      --query->io_ready_;
      context.io_pending = false;
      context.io_running = true;
    }
    try {
      QUIXOTE_TRACE(const auto trace_task = task_trace::NextID();
        task_trace::Record(task_trace::Kind::task_submit, query.get(), trace_task, (index << 1) | cpu_task);)
      std::function<void()> task;
      if (cpu_task) {
        task = [query, index QUIXOTE_TRACE_CAPTURE(trace_task)] {
          query->runtime_->RunCpuLoop(query, index QUIXOTE_TRACE(, trace_task));
        };
      } else {
        task = [query, index QUIXOTE_TRACE_CAPTURE(trace_task)] {
          QUIXOTE_TRACE(task_trace::RuntimeScope trace_scope(query.get(), trace_task, index << 1);)
          query->runtime_->RunIo(query, index);
        };
      }
      if (cpu_task) {
        // The callback may finish before Submit returns; retain its context until settlement.
        ++query->pending_;
        bool accepted = false;
        std::exception_ptr error;
        // Keep external callers out of the same submission lock, while existing
        // CPU workers can continue dispatching ready work as this call settles.
        const bool external = !cpu->IsWorker();
        if (external) external_cpu_submitting = true;
        lock.unlock();
        try {
          accepted = executor->Submit(std::move(task));
          if (!accepted) throw EngineError(ErrorCode::Internal, "executor rejected a reserved task slot");
        } catch (...) { error = std::current_exception(); }
        task = {};
        lock.lock();
        if (external) external_cpu_submitting = false;
        if (error) {
          --query->pending_;
          --cpu_inflight;
          DropRunning(*query);
          query->cpu_queued_.fetch_sub(1, std::memory_order_release);
          cpu_queued_total.fetch_sub(1, std::memory_order_release);
          FailLocked(*query, std::move(error));
          // Even a discarded later exception can release foreign state.
          lock.unlock();
          error = {};
          lock.lock();
        }
        --query->pending_;
        QueuePublishLocked(*query);
        return;
      }
      const bool accepted = executor->Submit(std::move(task));
      if (accepted) {
        RefreshIo(*query);
        return;
      }
      throw EngineError(ErrorCode::Internal, "executor rejected a reserved task slot");
    } catch (...) {
      --query->pending_;
      --inflight;
      if (cpu_task) {
        DropRunning(*query);
        query->cpu_queued_.fetch_sub(1, std::memory_order_release);
        cpu_queued_total.fetch_sub(1, std::memory_order_release);
      }
      else {
        const bool before = CpuReady(context);
        context.io_running = false;
        query->IoWord(index).fetch_and(~(uint64_t{1} << (index % 64)), std::memory_order_release);
        UpdateReadyCount(*query, before, CpuReady(context));
      }
      FailLocked(*query, std::current_exception());
    }
  }

  // An I/O step of a context.
  void RunIo(const std::shared_ptr<QueryState>& query, std::size_t index) noexcept {
    Completion completion{query, index, false, 0};
    try {
      const Frame frame(*this);
      std::function<void()> io_body;
      {
        std::lock_guard lock(mutex);
        QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::entry_locked);)
        if (query->phase_ == QueryState::Phase::Active && !query->IsCancelPending())
          io_body = std::move((*query->contexts_)[index].io);
      }
      if (io_body) {
        QUIXOTE_TRACE(task_trace::InvokeScope trace_invoke;)
        ProfileScope io((*query->contexts_)[index].io_profile);
        const ReleaseScope scope(completion.released);
        std::function<void()> body;  // What it holds goes with the step.
        body.swap(io_body);
        body();
      }
    } catch (...) {
      completion.error = std::current_exception();
    }
    (void)completion.Finish(false);
  }

  // On a waiting thread. See StartHostCall.
  void RunHostCall(const std::shared_ptr<QueryState>& query, std::function<void()>& call, ProfileSlot* profile) noexcept {
    const auto cpu_start = query->profiler ? QueryProfiler::ThreadCpu() : 0;
    std::exception_ptr error;
    std::vector<std::shared_ptr<void>> released;
    try {
      const Frame frame(*this);
      const ReleaseScope scope(released);
      // It ends before the query can: it holds rows, and what they belong to.
      std::function<void()> body;
      body.swap(call);
      if (!query->IsTerminal()) {
        ProfileScope io(profile);
        body();
      }
    } catch (...) {
      error = std::current_exception();
    }
    if (query->profiler)
      query->profiler->task_cpu.fetch_add(QueryProfiler::ThreadCpu() - cpu_start, std::memory_order_relaxed);
    std::unique_lock lock(mutex);
    if (error && !(query->phase_ == QueryState::Phase::Stopping && IsCancellation(error)))
      FailLocked(*query, std::move(error));
    if (query->phase_ == QueryState::Phase::Active && query->IsCancelPending())
      CancelLocked(*query);
    if (!released.empty()) Release(lock, released, false);
    --query->pending_;
    QueuePublishLocked(*query);
    // If the query waited only for this call, the cleanup runs here. It destroys sources and functions of the host. That
    // can wait too, and only this kind of thread may. So it comes before the queries that others could clean up.
    if (IsDue(*query)) {
      stopping.Remove(*query, &QueryState::stop_link_);
      stopping.Prepend(*query, &QueryState::stop_link_);
    }
    Pump(lock, nullptr);
  }

  // Of the first `team` contexts, those that sleep.
  void WakeLocked(QueryState& query, std::size_t team = SIZE_MAX, QueryState::Whom whom = QueryState::Whom::All, std::size_t more = 0) noexcept {
    if (query.phase_ != QueryState::Phase::Active || !query.contexts_) return;
    std::size_t index = 0, first_parked = SIZE_MAX;
    const auto waits = [](const ExecutionContext& context) { return context.phase == ExecutionContext::Phase::Waiting; };
    // One that waits for its own read does not get up before that is over.
    const auto could_run = [&](const ExecutionContext& context) { return waits(context) && !context.io_pending && !context.io_running; };
    if (whom == QueryState::Whom::BusyOrOne && std::ranges::none_of(*query.contexts_, [&](const auto& context) { return could_run(context) && !context.rests; }))
      if (const auto one = std::ranges::find_if(*query.contexts_, could_run); one != query.contexts_->end()) one->rests = false;
    for (auto& context : *query.contexts_) {
      const auto place = index++;
      if (!waits(context)) continue;
      if (place >= team) {
        first_parked = std::min(first_parked, place);
        break;
      }
      if (whom != QueryState::Whom::All && context.rests && more && could_run(context)) --more, context.rests = false;
      if (whom != QueryState::Whom::All && context.rests) {
        first_parked = std::min(first_parked, place);
        continue;
      }
      context.phase = ExecutionContext::Phase::Ready;
      UpdateReadyCount(query, false, CpuReady(context));
      QUIXOTE_TRACE(if (CpuReady(context))
        task_trace::Record(task_trace::Kind::context_ready, &query, 0, ((&context - query.contexts_->data()) << 1) | 1);)
    }
    query.first_parked_.store(first_parked, std::memory_order_seq_cst);
    if (first_parked == SIZE_MAX) query.wake_state_.fetch_and(~uint64_t{1});
    RefreshCpu(query);
  }

  NextCpuTask ClaimCpuDirectLocked() noexcept {
    if (stopping.first || cpu_inflight >= cpu->capacity()) return {};
    auto* ready = NextWithWork();
    if (!ready) return {};
    auto& query = *ready;
    RemoveCpu(query);
    std::size_t offset = 0, index = 0;
    for (; offset < query.context_count_; ++offset) {
      index = (query.next_context_ + offset) % query.context_count_;
      if (CpuReady((*query.contexts_)[index])) break;
    }
    if (offset == query.context_count_) {
      try { throw EngineError(ErrorCode::Internal, "runnable CPU query has no ready context"); }
      catch (...) { FailLocked(query, std::current_exception()); }
      return {};
    }
    query.next_context_ = (index + 1) % query.context_count_;
    auto& context = (*query.contexts_)[index];
    ++query.pending_;
    ++cpu_inflight;
    AddRunning(query);
    TakeLocked(query, context);
    QUIXOTE_TRACE(const auto trace_task = task_trace::NextID();
      task_trace::Record(task_trace::Kind::task_submit, &query, trace_task, (index << 1) | 1);)
    return {*query.registry_position_, index QUIXOTE_TRACE(, trace_task)};
  }

  NextCpuTask Complete(const std::shared_ptr<QueryState>& query, std::size_t index, bool cpu_task,
                       uint64_t wake_generation, uint64_t news, InvokeResult result, std::exception_ptr error,
                       bool can_handoff, std::vector<std::shared_ptr<void>>& released, bool lost) noexcept {
    QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::complete_begin);)
    NextCpuTask next;
    std::unique_lock lock(mutex);
    QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::complete_locked);)
    auto& context = (*query->contexts_)[index];
    const bool before = CpuReady(context);
    if (!cpu_task) context.io_running = false;
    // A worker can give up because the query is over. If the query was cancelled, its error is
    // already there, and if its output is complete, as after a limit, nothing has failed.
    // And a read or a write can have met the end of the small part of its memory that the query has begun with. Then the context
    // comes back, and the query begins again.
    if (error && !(query->phase_ == QueryState::Phase::Stopping && IsCancellation(error)) &&
        !(!cpu_task && query->small_state_ && query->MustBeginAgain()))
      FailLocked(*query, std::move(error));
    if (query->phase_ == QueryState::Phase::Active && query->IsCancelPending())
      CancelLocked(*query);
    if (lost) {
      // Its new worker says what becomes of it.
    } else if (cpu_task) {
      if (query->phase_ == QueryState::Phase::Active) {
        switch (result) {
          case InvokeResult::Ready: context.phase = ExecutionContext::Phase::Ready; break;
          case InvokeResult::Waiting:
          case InvokeResult::Resting:
          case InvokeResult::OutputBlocked:
            context.rests = result == InvokeResult::Resting;
            // Only mark the parked bit if no wake has arrived since invoke began.
            if (context.io_wake ||
                (query->wake_state_.load(std::memory_order_acquire) >> 1) != wake_generation ||
                (query->wake_state_.fetch_or(1) >> 1) != wake_generation) {
              context.phase = ExecutionContext::Phase::Ready;
              break;
            }
            // First it says that it sleeps, and then it looks for news of its team. WakeTeam does both the other way round.
            if (index < query->first_parked_.load(std::memory_order_relaxed)) query->first_parked_.store(index, std::memory_order_seq_cst);
            context.phase = NewsOf(context) != news ? ExecutionContext::Phase::Ready : ExecutionContext::Phase::Waiting;
            break;
          case InvokeResult::Finished:
            context.phase = ExecutionContext::Phase::Finished;
            if (++query->finished_contexts_ == query->context_count_)
              StopLocked(*query);
            break;
          case InvokeResult::Cancelled: CancelLocked(*query); break;
        }
      }
    } else {
      if (query->phase_ == QueryState::Phase::Active) {
        if (context.phase == ExecutionContext::Phase::Running)
          std::atomic_ref(context.io_wake).store(true, std::memory_order_release);
        else if (context.phase == ExecutionContext::Phase::Waiting)
          context.phase = ExecutionContext::Phase::Ready;
      }
      query->IoWord(index).fetch_and(~(uint64_t{1} << (index % 64)), std::memory_order_release);
    }
    if (!lost) UpdateReadyCount(*query, before, CpuReady(context));
    if (!released.empty()) {
      RefreshCpu(*query);
      RefreshIo(*query);
      Release(lock, released, cpu_task);
    }
    --query->pending_;
    if (cpu_task) { --cpu_inflight; DropRunning(*query); }
    else --io_inflight;
    RefreshCpu(*query);
    RefreshIo(*query);
    QUIXOTE_TRACE(if (!lost && query->phase_ == QueryState::Phase::Active && context.phase == ExecutionContext::Phase::Ready &&
                     !context.io_pending && !context.io_running)
      task_trace::Record(task_trace::Kind::context_ready, query.get(), 0, (index << 1) | 1);)
    if (can_handoff) next = ClaimCpuDirectLocked();
    QueuePublishLocked(*query);
    Pump(lock, cpu_task ? &cpu_inflight : &io_inflight, &next);
    return next;
  }

  void MemoryChanged() noexcept override { PumpTasks(); }

  static bool IsDue(const QueryState& query, bool on_worker = true) noexcept {
    if (query.phase_ != QueryState::Phase::Stopping || query.hook_running_) return false;
    if (query.hook_needed_ && !query.hook_called_) return on_worker || !query.hook_on_worker_only_;
    return query.pending_ == 0;
  }
  // The first one that is due. Few queries end at a time, and hundreds can wait, so those that end have a list of their own.
  QueryState* DueLocked(bool on_worker = true) const noexcept {
    auto* query = stopping.first;
    while (query && !IsDue(*query, on_worker)) query = query->stop_link_.next;
    return query;
  }
  bool CleanupDueLocked() const noexcept { return DueLocked(); }

  // The rule for whoever pumps and then releases the lock: if a query is due and nobody has claimed it, a task
  // for it is on its way, or one that runs now looks for it before it ends.
  bool EachDueIsToldLocked() const noexcept {
    return !CleanupDueLocked() || handed_over || waiting_handover ||
           (cleanup_due.load(std::memory_order_relaxed) && (cpu_inflight || io_inflight));
  }

  void HandOverWaitingLocked(std::unique_lock<std::mutex>& lock) noexcept {
    if (handed_over || waiting_handover || !CleanupDueLocked()) return;
    waiting_handover = true;
    ++waiting_handovers;
    lock.unlock();
    bool submitted = false;
    try {
      submitted = waiting->Submit([this] {
        std::unique_lock l(mutex);
        waiting_handover = false;
        Pump(l, nullptr, nullptr, /*allow_waiting_handover=*/true);
        l.lock();
        if (--waiting_handovers == 0) changed.notify_all();
      });
    } catch (...) {}
    lock.lock();
    if (!submitted) {
      waiting_handover = false;
      if (--waiting_handovers == 0) changed.notify_all();
      if (CleanupDueLocked()) HandOverLocked();
    }
  }

  // Claims the next query whose cancel hook or cleanup is due.
  std::shared_ptr<QueryState> NextCleanupLocked(bool& call_hook, bool on_worker) noexcept {
    // Whoever claims one passes on the rest. All CPU workers read this in each turn, so it changes only if it
    // has to.
    if (cleanup_due.load(std::memory_order_relaxed)) cleanup_due.store(false, std::memory_order_relaxed);
    std::shared_ptr<QueryState> next;
    if (const auto* due = DueLocked(on_worker)) {
      next = *due->registry_position_;
      if (next->IsCancelPending()) CancelLocked(*next);
      call_hook = next->hook_needed_ && !next->hook_called_;
      if (call_hook) {
        next->hook_called_ = true;
        next->hook_running_ = true;
        next->hook_on_worker_only_ = false;
      } else {
        next->phase_ = QueryState::Phase::Finalizing;
        stopping.Remove(*next, &QueryState::stop_link_);
        RemoveCpu(*next);
        RemoveIo(*next);
      }
    }
    return next;
  }

  // Admits queries and starts tasks. With `clean`, it returns the next query whose hook or cleanup is due.
  std::shared_ptr<QueryState> PumpLocked(std::unique_lock<std::mutex>& lock, bool clean, bool& call_hook) noexcept {
    const bool on_worker = OnWorker();
    auto cleanup = clean ? NextCleanupLocked(call_hook, on_worker) : nullptr;
    if (cleanup) return cleanup;
    AdmitLocked();
    for (;;) {
      if (kept_contexts && cpu_inflight <= cpu_away) FreeKeptContexts();
      // Admission or the preceding submission may have failed a query.
      if (clean) cleanup = NextCleanupLocked(call_hook, on_worker);
      if (cleanup) return cleanup;
      bool launched = false;
      if (io_ready.first && io_inflight < io->capacity()) {
        auto& query = *io_ready.first;
        RemoveIo(query);
        std::size_t index = 0;
        while (index < query.context_count_ && (!(*query.contexts_)[index].io_pending || index == query.publisher_)) ++index;
        if (index == query.context_count_) {
          try { throw EngineError(ErrorCode::Internal, "runnable I/O query has no pending context"); }
          catch (...) { FailLocked(query, std::current_exception()); }
        } else LaunchLocked(*query.registry_position_, index, false, lock);
        launched = true;
        if (clean) cleanup = NextCleanupLocked(call_hook, on_worker);
        if (cleanup) return cleanup;
      }
      auto* ready = NextWithWork();
      if (ready && (!external_cpu_submitting || cpu->IsWorker()) && cpu_inflight < cpu->capacity()) {
        auto& query = *ready;
        RemoveCpu(query);
        std::size_t offset = 0, index = 0;
        for (; offset < query.context_count_; ++offset) {
          index = (query.next_context_ + offset) % query.context_count_;
          if (CpuReady((*query.contexts_)[index])) break;
        }
        if (offset == query.context_count_) {
          try { throw EngineError(ErrorCode::Internal, "runnable CPU query has no ready context"); }
          catch (...) { FailLocked(query, std::current_exception()); }
        } else {
          query.next_context_ = (index + 1) % query.context_count_;
          LaunchLocked(*query.registry_position_, index, true, lock);
        }
        launched = true;
      }
      if (!launched) return {};
    }
  }

  // Takes `pump_lock` at the end, and after a hook not later than others can see that the hook is over. So this thread
  // can go on with the cleanup of that query. A CPU worker could have to wait there. See RunHostCall.
  void RunCleanup(std::shared_ptr<QueryState> cleanup, bool call_hook, std::unique_lock<std::mutex>& pump_lock) noexcept {
    const Frame frame(*this);
    if (call_hook) {
      try { if (cleanup->cancel_hook_) cleanup->cancel_hook_(); }
      catch (...) {
        std::lock_guard lock(mutex);
        FailLocked(*cleanup, std::current_exception());
      }
      pump_lock.lock();
      cleanup->hook_running_ = false;
      // `queries` still holds the query, so nothing is destroyed under the lock.
    } else {
      // Captures may release foreign arrays or call host code; keep locks free.
      if (cleanup->has_cancel_callback_) cleanup->cancel_callback_ = {};
      cleanup->cancel_token_ = {};
      cleanup->contexts_.reset();
      cleanup->regexes_.Clear();
      cleanup->context_resource_.reset();
      cleanup->prepared_ = {};
      cleanup->small_start_.reset();
      cleanup->small_state_.reset();
      cleanup->cancel_hook_ = {};
      if (cleanup->profiler) {
        try { cleanup->profiler->Seal(); }
        catch (...) {
          std::lock_guard lock(mutex);
          if (!cleanup->error_) cleanup->error_ = std::current_exception();
        }
      }
      {
        std::lock_guard lock(mutex);
        if (cleanup->budget_) cleanup->budget_->Close();
        usual_running -= std::exchange(cleanup->counts_as_usual_, false);  // Not before its memory is free, or a younger one could slip in.
        cleanup->budget_.reset();
      }
      // Drop query-owned metadata and references before waking waiters so
      // Runtime::stats() after Wait() does not race with worker task unwind.
      // Keep extra_io_words_ alive until ~QueryState() because HasOutstandingIO
      // reads it lock-free after checking extra_io_ready_.
      cleanup->profiler.reset();
      cleanup->session_.reset();
      cleanup->metadata_.Release();
      if (ledger->pages) ledger->pages->QueryEnds();
      {
        std::lock_guard lock(mutex);
        cleanup->phase_ = QueryState::Phase::Done;
        queries.erase(cleanup->registry_position_);
        changed.notify_all();
        QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::query_done, cleanup.get());)
      }
      // Its error can be an exception of the host that owns a stream.
      cleanup.reset();
      pump_lock.lock();
    }
  }

  // Before this thread runs a hook or a cleanup. Threads in Release() can have counted on it to look for contexts. If it
  // has claimed one already, it gives that back.
  [[gnu::noinline]] void GoAwayLocked(std::unique_lock<std::mutex>& lock, bool cpu_task, NextCpuTask* claimed,
                                      bool allow_waiting_handover) noexcept {
    cpu_away += cpu_task;
    if (claimed && claimed->query) {
      auto& query = *claimed->query;
      if (query.phase_ == QueryState::Phase::Active) {
        (*query.contexts_)[claimed->index].phase = ExecutionContext::Phase::Ready;
        ++query.cpu_ready_;
      }
      --query.pending_;
      --cpu_inflight;
      DropRunning(query);
      RefreshCpu(query);
      *claimed = {};
    }
    bool call_hook = false;
    (void)PumpLocked(lock, false, call_hook);
    if (CleanupDueLocked()) {
      HandOverLocked();
      if (allow_waiting_handover && !handed_over) HandOverWaitingLocked(lock);
    }
  }

  // For a thread of the host that stops a query. No lock of the engine is held there.
  void Pump() noexcept {
    if (IsForkedChild()) return;
    std::unique_lock lock(mutex);
    Pump(lock, nullptr);
  }
  // Also for the end of a task. Then `slots` counts the tasks of its pool, and this worker stays counted while
  // it runs a hook or a cleanup, so that nobody queues work behind it. `claimed` is what it would do next. Releases the
  // lock.
  // Each task ends in here with the lock held. As a function of its own, it cost queries of 0.1 ms with 8 users
  // 2 to 3 % more time, and GCC decides that by the size of the rare parts.
  [[gnu::always_inline]]
  void Pump(std::unique_lock<std::mutex>& lock, std::size_t* slots, NextCpuTask* claimed = nullptr,
            bool allow_waiting_handover = false) noexcept {
    for (;;) {
      bool call_hook = false;
      auto cleanup = PumpLocked(lock, true, call_hook);
      if (cleanup && slots) ++*slots;
      // A hook or a destructor of the host can go on for long, and a hook can even wait for another query.
      if (cleanup) GoAwayLocked(lock, slots == &cpu_inflight, claimed, allow_waiting_handover);
      else if (CleanupDueLocked()) {
        HandOverLocked();
        if (allow_waiting_handover && !handed_over) HandOverWaitingLocked(lock);
      }
      assert(EachDueIsToldLocked());
      lock.unlock();
      QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::complete_unlocked);)
      if (!cleanup) return;
      RunCleanup(std::move(cleanup), call_hook, lock);
      if (slots) --*slots;
      cpu_away -= slots == &cpu_inflight;
    }
  }

  // Cancels what a session does, or all sessions without one, in one step for statements and queries. Execute()
  // looks at its statement after it has started its query, so nothing slips through on the way from one to the
  // other. `also` runs in that step.
  template <class F>
  void DecideCancel(const SessionState* session, CancelledTokens& to_tell, F also) noexcept {
    // Both locks come first. Whoever sees a token cancelled and then starts something waits until all is decided.
    const auto listed = statements.Lock();
    std::lock_guard lock(mutex);
    also();
    statements.CancelLocked(session, to_tell);
    for (const auto& query : queries)
      if (!session || query->session_id_ == session->id) CancelLocked(*query);
  }

  // For all other calls: a wake, an I/O start, a new query, memory that is freed, a destructor that may not
  // wait. The caller can hold a lock of the engine or of the host, and a cancel hook or the destructor of a
  // source can need that lock. So these are left to the end of a CPU task, or to another worker.
  void PumpTasks() noexcept {
    if (IsForkedChild()) return;
    std::unique_lock lock(mutex);
    PumpTasksLocked(lock);
  }
  void PumpTasksLocked(std::unique_lock<std::mutex>& lock) noexcept {
    bool call_hook = false;
    (void)PumpLocked(lock, false, call_hook);
    if (!CleanupDueLocked()) return;
    if (Frame::InCpuTask(*this)) cleanup_due.store(true, std::memory_order_relaxed);
    else HandOverLocked();
    assert(EachDueIsToldLocked());
  }

  // For calls that stop a query. Inside a task or a cancel hook, even these can come under a lock.
  void PumpAfterStop() noexcept { MayWait() ? Pump() : PumpTasks(); }
  // In the same step as the stop. Otherwise a worker that sees the stop first can take the hook, and nothing else
  // runs on it while the host's code does.
  void PumpAfterStop(std::unique_lock<std::mutex>& lock) noexcept {
    MayWait() ? Pump(lock, nullptr) : PumpTasksLocked(lock);
  }

  void CancelSession(const std::shared_ptr<SessionState>& session, bool close) noexcept {
    CancelledTokens to_tell;
    DecideCancel(session.get(), to_tell, [&] { if (close) session->closed = true; });
    to_tell.Tell();
    PumpAfterStop();
  }

  void DropSession(const std::shared_ptr<SessionState>& session) noexcept {
    std::lock_guard lock(mutex);
    session->closed = true;
    for (const auto& query : queries) {
      if (query->session_id_ == session->id) DropLocked(*query);
    }
  }

  void CloseSession(const std::shared_ptr<SessionState>& session) {
    if (IsForkedChild()) {
      if (session) session->closed = true;
      return;
    }
    CheckExternal();
    CancelSession(session, true);
    // Only now, so that a statement that was cancelled does not miss the catalogs and say so. Queries that are
    // registered with the session hold its state alive.
    session->catalog->Close();
    std::unique_lock lock(mutex);
    changed.wait(lock, [&] {
      for (const auto& query : queries) if (query->session_id_ == session->id) return false;
      return true;
    });
  }

  std::size_t CancelQueries(std::chrono::milliseconds wait) {
    if (IsForkedChild()) return 0;
    CheckExternal();
    CancelledTokens to_tell;
    DecideCancel(nullptr, to_tell, [] {});
    to_tell.Tell();
    Pump();
    std::unique_lock lock(mutex);
    changed.wait_for(lock, wait, [&] { return queries.empty(); });
    std::size_t tasks = 0;
    for (const auto& query : queries) tasks += std::max<std::size_t>(1, query->pending_ + query->hook_running_);
    return tasks;
  }

  // For the last owner in a thread that must not wait. A worker cannot wait for its own end.
  static void CloseElsewhere(std::shared_ptr<RuntimeState> state) noexcept {
    {
      std::lock_guard lock(state->mutex);
      state->closed = true;
      for (const auto& query : state->queries) state->DropLocked(*query);
    }
    try {
      std::thread([state] { try { state->Close(); } catch (...) {} }).detach();
    } catch (...) {
      // Without a thread for that, the workers stay, and so must what they use.
      state->PumpTasks();
      state->kept_by_itself = state;
    }
  }

  void Close() {
    if (IsForkedChild()) {
      closed = true;
      if (ledger) ledger->observer.reset();
      // Inherited executors can hold condition variables with parked parent
      // waiters whose destruction blocks in pthread_cond_destroy after fork.
      (void)cpu.release();
      (void)io.release();
      (void)waiting.release();
      return;
    }
    CheckExternal();
    CancelledTokens to_tell;
    DecideCancel(nullptr, to_tell, [&] { closed = true; });
    to_tell.Tell();
    Pump();
    {
      std::unique_lock lock(mutex);
      changed.wait(lock, [&] { return queries.empty() && !asking_helpers && !waiting_handovers; });
    }
    cpu->Close();
    io->Close();
    waiting->Close();
    if (ledger->pages) ledger->pages->Close();
  }

  RuntimeOptions options;
  // Its lock comes before `mutex`. `closed` here and in the sessions changes under both, or, when the last owner
  // is gone, under `mutex` alone. No statement can be there then, because it needs its session.
  ActiveStatements statements;
  const uint64_t owner_fork_epoch = CurrentForkEpoch();
  std::shared_ptr<MemoryLedger> ledger;
  // `io` is for work that ends: files and spilling. `waiting` is for code of the host.
  std::unique_ptr<Executor> cpu, io, waiting;
  std::size_t asking_helpers = 0;  // Calls of ShareWaiting() that can still submit to `waiting`.
  // An arena that the host shares gets its thread back after each step, so no context goes on there.
  const bool has_slices = cpu->CanContinueInPlace();
  MetadataCharge metadata;
  alignas(64) std::atomic<uintptr_t> runnable{0};
  // Whether a query is ready to run and none of its contexts has a thread. Changes under the mutex.
  std::atomic<bool> without_thread{false};
  std::atomic<bool> cleanup_due{false};  // A hook or a cleanup waits for a CPU task to end. Changes under the mutex.
  // Queries with a CPU task that is queued or runs. Changes under the mutex.
  std::atomic<std::size_t> cpu_queries{0};
  alignas(64) std::atomic<std::size_t> cpu_queued_total{0};
  // How many threads may look for a wake at the same time, see WakeComes(). Chosen by measurement: for a source that
  // answers at once, a limit of 4 cost part of the gain with 16 threads, but without one the query was slower than
  // without any look with 32 and 64. Nothing between 16 and 32 was measured.
  static constexpr int kMostLook = 4;
  const bool few_look = cpu->capacity() > 16;
  alignas(64) mutable std::atomic<int> looking{0};
  alignas(64) mutable std::mutex mutex;
  std::size_t runnable_count = 0;
  uintptr_t runnable_xor = 0;
  std::condition_variable changed;
  std::list<std::shared_ptr<QueryState>> queries;
  ReadyQueue cpu_unassigned, cpu_assigned, cpu_trying, io_ready;
  std::size_t trying_running = 0;  // CPU tasks of queries that try.
  static constexpr std::size_t kTryingShare = 4;
  std::size_t cpu_inflight = 0, io_inflight = 0;
  // How many of the CPU tasks run code of the application now: a release function, a cancel hook or the cleanup of a
  // query. That can take any time, so nobody may count on them to look for ready contexts soon.
  std::size_t cpu_away = 0;
  KeptContext* kept_contexts = nullptr;  // See ReleaseBetweenTurns().
  std::vector<ExecutionInfo> Executions(std::optional<uint64_t> session_id) {
    if (IsForkedChild()) {
      throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
    }
    struct Snapshot {
      uint64_t execution_id;
      uint64_t session_id;
      QueryState::Phase phase;
      uint64_t memory_limit;
      uint64_t reserved_bytes;
      bool admission_ended;
      std::chrono::steady_clock::time_point registered_at;
      std::chrono::steady_clock::time_point admission_ended_at;
      std::shared_ptr<const std::string> tag;
    };
    std::vector<Snapshot> captured;
    std::chrono::steady_clock::time_point now;
    {
      std::lock_guard lock(mutex);
      std::lock_guard ledger_lock(ledger->mutex);
      now = std::chrono::steady_clock::now();
      captured.reserve(queries.size());
      for (const auto& query : queries) {
        if (!query->visible_ || query->execution_id_ == 0) continue;
        if (query->phase_ == QueryState::Phase::Done) continue;
        if (session_id && query->session_id_ != *session_id) continue;
        uint64_t mem_limit = query->limit_;
        uint64_t reserved = 0;
        if (query->budget_) {
          const auto& budget_state = *query->budget_->state();
          mem_limit = budget_state.limit.load(std::memory_order_acquire);
          if (budget_state.active.load(std::memory_order_acquire)) {
            reserved = budget_state.reservation.load(std::memory_order_acquire);
          }
        }
        // One that waits to begin again waits like one that has not begun.
        const auto phase = query->begins_again_ ? QueryState::Phase::Admission : query->phase_;
        captured.push_back({query->execution_id_, query->session_id_, phase, mem_limit,
                            reserved, query->admission_ended_, query->registered_at_,
                            query->admission_ended_at_, query->tag_});
      }
    }
    std::vector<ExecutionInfo> result;
    result.reserve(captured.size());
    for (const auto& item : captured) {
      ExecutionInfo info;
      info.execution_id = item.execution_id;
      info.session_id = item.session_id;
      switch (item.phase) {
        case QueryState::Phase::Admission:
          info.state = ExecutionState::Queued;
          break;
        case QueryState::Phase::Active:
          info.state = ExecutionState::Admitted;
          break;
        case QueryState::Phase::Stopping:
        case QueryState::Phase::Finalizing:
          info.state = ExecutionState::Stopping;
          break;
        case QueryState::Phase::Done:
          continue;
      }
      const auto reg = item.registered_at;
      info.elapsed_ns = now > reg
          ? static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(now - reg).count())
          : 0;
      if (item.admission_ended) {
        const auto wait = item.admission_ended_at > reg
            ? static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                  item.admission_ended_at - reg).count())
            : 0;
        info.admission_wait_ns = std::min(wait, info.elapsed_ns);
      } else {
        info.admission_wait_ns = info.elapsed_ns;
      }
      info.memory_limit = item.memory_limit;
      info.reserved_bytes = item.reserved_bytes;
      if (item.tag) info.tag = *item.tag;
      result.push_back(std::move(info));
    }
    return result;
  }

  void SnapshotExecutions(std::optional<uint64_t> session_id,
                          std::pmr::vector<ExecutionSnapshotRow>& out,
                          bool include_tag) const {
    out.clear();
    if (IsForkedChild()) return;
    const auto matches = [&](const std::shared_ptr<QueryState>& query) {
      return query->visible_ && query->execution_id_ != 0 &&
             query->phase_ != QueryState::Phase::Done &&
             (!session_id || query->session_id_ == *session_id);
    };
    // Grow budgeted snapshot storage strictly outside scheduler and ledger locks.
    std::size_t capacity = 16;
    for (;;) {
      out.reserve(capacity);
      {
        std::lock_guard lock(mutex);
        std::lock_guard ledger_lock(ledger->mutex);
        std::size_t needed = 0;
        for (const auto& query : queries) {
          if (matches(query)) ++needed;
        }
        if (needed > out.capacity()) {
          capacity = std::max(needed, capacity * 2);
          continue;
        }
        const auto now = std::chrono::steady_clock::now();
        for (const auto& query : queries) {
          if (!matches(query)) continue;
          ExecutionSnapshotRow row;
          row.execution_id = query->execution_id_;
          row.session_id = query->session_id_;
          // As in Executions(): one that waits to begin again waits like one that has not begun.
          switch (query->begins_again_ ? QueryState::Phase::Admission : query->phase_) {
            case QueryState::Phase::Admission: row.state = ExecutionState::Queued; break;
            case QueryState::Phase::Active: row.state = ExecutionState::Admitted; break;
            case QueryState::Phase::Stopping:
            case QueryState::Phase::Finalizing: row.state = ExecutionState::Stopping; break;
            case QueryState::Phase::Done: continue;
          }
          const auto reg = query->registered_at_;
          row.elapsed_ns = now > reg
              ? static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(now - reg).count())
              : 0;
          if (query->admission_ended_) {
            const auto wait = query->admission_ended_at_ > reg
                ? static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                      query->admission_ended_at_ - reg).count())
                : 0;
            row.admission_wait_ns = std::min(wait, row.elapsed_ns);
          } else {
            row.admission_wait_ns = row.elapsed_ns;
          }
          row.memory_limit = query->limit_;
          if (query->budget_) {
            const auto& budget_state = *query->budget_->state();
            row.memory_limit = budget_state.limit.load(std::memory_order_acquire);
            if (budget_state.active.load(std::memory_order_acquire)) {
              row.reserved_bytes = budget_state.reservation.load(std::memory_order_acquire);
            }
          }
          if (include_tag) row.tag = query->tag_;
          out.push_back(std::move(row));
        }
      }
      return;
    }
  }

  ReadyQueue stopping;  // Queries in Phase::Stopping.
  // Streams that have begun, and how many there are. Changes under the mutex.
  ReadyQueue open_results;
  std::atomic<std::size_t> open_count{0};
  std::size_t givers = 0;  // Those of them that do not have all the memory that they were promised.
  std::size_t queued = 0;  // Queries that have not begun, or that wait to begin again.
  // Queries that run with a small part of their memory, and what these parts are together. See SmallStart.
  uint32_t small_starts = 0;  // The same as MemoryLedger::trying.
  uint64_t small_bytes = 0;
  static constexpr uint64_t kSmallShare = 16;
  std::atomic<uint64_t> begin_small_with{0};  // See RuntimeAccess::BeginSmallWith().
  // The least memory that one of them wants, and the largest limit. The one that it was can have gone since. Then the next look at all of
  // them comes sooner than it has to, and finds out the new numbers. See CanSomebodyBegin().
  uint64_t wants_least = UINT64_MAX, usual_wants_least = UINT64_MAX, limit_most = 0;
  std::size_t usual_running = 0;  // See HasAllLocked().
  std::size_t may_try = 0;  // How many of those that have not begun may do so with a small part,
  uint64_t small_part = 0;  // and how much that is.
  std::size_t unseen = 0;  // How many have come since AdmitLocked() was here.
  // Set by Look(): what idle results give back, and how long somebody waits for them, depends on the time.
  std::atomic<bool> time_passes{false};
  uint64_t looks = 0;  // How many times a query that waits was looked at. For tests.
  std::atomic<int64_t> last_look{0};
  std::atomic<uint64_t> next_session_id{1};
  uint64_t next_execution_id = 1;
  bool closed = false, external_cpu_submitting = false;
  bool handed_over = false;  // A task of HandOverLocked is on its way and has not started.
  bool waiting_handover = false;  // A waiting thread was asked to run due cleanups while CPU and I/O were full.
  std::size_t waiting_handovers = 0;
  std::shared_ptr<RuntimeState> kept_by_itself;  // see CloseElsewhere
};
thread_local const RuntimeState::Frame* RuntimeState::Frame::current_ = nullptr;

QueryState::QueryState(std::shared_ptr<RuntimeState> runtime, std::shared_ptr<SessionState> session,
    uint64_t limit, uint64_t reservation, Invocation invoke,
    std::function<void()> cancel_hook, std::size_t contexts, bool serial_start)
    : runtime_(std::move(runtime)), session_(std::move(session)), session_id_(session_->id),
      limit_(limit), reservation_(reservation),
      metadata_(runtime_->ledger, sizeof(QueryState)), prepared_(std::move(invoke)),
      cancel_hook_(std::move(cancel_hook)), context_count_(contexts), serial_start_(serial_start) {
  QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::query_create, this, task_trace::CallerID());)
}

std::shared_ptr<QueryBudget> QueryState::budget() const {
  std::lock_guard lock(runtime_->mutex);
  if (!budget_) throw EngineError(ErrorCode::Invalid, "query has no active budget");
  return budget_;
}

bool QueryState::IsCancelPending() const noexcept {
  return CancelSource::HasSource(cancel_token_) &&
         !published_.load(std::memory_order_acquire) &&
         cancel_token_.cancelled();
}

bool QueryState::IsTerminal() const noexcept {
  // This only stops new work; the mutex still protects errors and finalization.
  return terminal_.load(std::memory_order_acquire) || IsCancelPending();
}

void QueryState::RestrictWorkingMemory(uint64_t additional_bytes) {
  if (additional_bytes >= limit_) return;
  bool changed = false;
  {
    std::lock_guard lock(runtime_->mutex);
    // What a small pipeline knows about its needs says nothing about the real one, which can come next. See SmallStart.
    if (phase_ == Phase::Active && budget_ && !small_state_)
      changed = budget_->RestrictRemaining(profiler ? profiler->Reservation(additional_bytes, limit_) : additional_bytes);
  }
  if (changed) runtime_->PumpTasks();
}

bool QueryState::MustBeginAgain() const noexcept {
  return small_state_->too_small.load(std::memory_order_acquire) || (!goes_on_ && !small_state_->begins_small.load(std::memory_order_acquire));
}

void QueryState::BeginAgain() noexcept {
  regexes_.Clear();  // No context runs, and nobody else uses them.
  std::lock_guard lock(runtime_->mutex);
  if (phase_ != Phase::Active) return;
  small_state_.reset();
  if (begun_small_) runtime_->BeginAgainLocked(*this);  // Else it has the whole already.
}

bool QueryState::EndSmallStart() noexcept {
  {
    std::lock_guard lock(runtime_->mutex);
    if (phase_ != Phase::Active) return true;
    if (has_reader_ && has_to_stop_) return false;
    small_state_.reset();
    runtime_->EndSmallLocked(*this);
    budget_->EndSmall(64 << 10);
  }
  if (runtime_->ledger->waiting.load(std::memory_order_relaxed)) runtime_->PumpTasks();
  return true;
}

bool QueryState::OthersWork() const noexcept {
  const auto owner = runtime_->runnable.load(std::memory_order_acquire);
  if (owner && owner != reinterpret_cast<uintptr_t>(this)) return true;
  // This query can start or end a task meanwhile. The count includes it only while `works_` is set.
  const bool before = works_.load(std::memory_order_acquire);
  const auto queries = runtime_->cpu_queries.load(std::memory_order_acquire);
  return queries > (before || works_.load(std::memory_order_relaxed) ? 1 : 0);
}

bool QueryState::ShouldYield() const {
  const auto owner = runtime_->runnable.load(std::memory_order_acquire);
  const bool others = (owner && owner != reinterpret_cast<uintptr_t>(this)) ||
      runtime_->cpu_queued_total.load(std::memory_order_acquire) > cpu_queued_.load(std::memory_order_acquire);
  return others && runtime_->SliceIsOver();
}

static thread_local const QueryState::Team* team_here = nullptr;

QueryState::Team::Team(QueryState& query, std::size_t size) noexcept
    : query_(&query), size_(size), before_(team_here) {
  if ((!team_here || team_here->query_ != &query) && size < query.context_count_) team_here = this;
}
QueryState::Team::~Team() { team_here = before_; }

void QueryState::WakeTeam(std::size_t size) noexcept {
  for (std::size_t i = 0; i < size; ++i) std::atomic_ref((*contexts_)[i].news).fetch_add(1, std::memory_order_seq_cst);
  if (first_parked_.load(std::memory_order_seq_cst) < size) {
    std::unique_lock lock(runtime_->mutex);
    runtime_->WakeLocked(*this, size);
    runtime_->PumpTasksLocked(lock);
    return;
  }
  // As in Wake().
  const auto active = runtime_->runnable.load(std::memory_order_acquire);
  if (has_cpu_ready_.load(std::memory_order_acquire) || (active && active != reinterpret_cast<uintptr_t>(this))) runtime_->PumpTasks();
}

void QueryState::WakeWaiting(Whom whom, std::size_t more) noexcept {
  if (team_here && team_here->query_ == this) WakeTeam(team_here->size_);
  else WakeAll(whom, more);
  // The query can have ended by now.
  if (after_wake) after_wake();
}

void QueryState::WakeAll(Whom whom, std::size_t more) noexcept {
  auto state = wake_state_.load();
  while (!(state & 1)) {
    if (!wake_state_.compare_exchange_weak(state, state + 2)) continue;
    // A wake can also expose executor capacity for an already-ready context.
    const auto active = runtime_->runnable.load(std::memory_order_acquire);
    if (has_cpu_ready_.load(std::memory_order_acquire) ||
        (active && active != reinterpret_cast<uintptr_t>(this)))
      runtime_->PumpTasks();
    return;
  }
  std::unique_lock lock(runtime_->mutex);
  wake_state_.fetch_add(2);
  runtime_->WakeLocked(*this, SIZE_MAX, whom, more);
  runtime_->PumpTasksLocked(lock);
}

void QueryState::StartIO(std::size_t index, std::function<void()> body) {
  if (auto* const failed = failed_reads_; failed && body)
    body = [failed, read = std::move(body)] {
      try { read(); } catch (...) { failed->store(true, std::memory_order_release); }
    };
  QueueIO(index, std::move(body), false);
}
void QueryState::StartPublish(std::size_t index, std::function<void()> body) { QueueIO(index, std::move(body), true); }

void QueryState::QueueIO(std::size_t index, std::function<void()> body, bool publish) {
  std::unique_lock lock(runtime_->mutex);
  if (phase_ == Phase::Stopping || phase_ == Phase::Finalizing || phase_ == Phase::Done) return;
  if (!contexts_ || index >= contexts_->size()) throw EngineError(ErrorCode::Invalid, "invalid context");
  auto& context = (*contexts_)[index];
  if (!body || context.phase != ExecutionContext::Phase::Running || context.io_pending || context.io_running) {
    throw EngineError(ErrorCode::Invalid, "query cannot start another I/O operation");
  }
  if (profiler) context.io_profile = ProfileScope::Current();
  context.io = std::move(body);
  context.io_pending = true;
  ++context.begun_io;
  IoWord(index).fetch_or(uint64_t{1} << (index % 64), std::memory_order_release);
  if (publish) {
    // This context still runs. When its task ends, and with each one after it, QueuePublishLocked looks again.
    if (publisher_ != SIZE_MAX) throw EngineError(ErrorCode::Internal, "query publishes twice");
    publisher_ = index;
    return;
  }
  ++io_ready_;
  runtime_->RefreshIo(*this);
  QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::context_ready, this, 0, index << 1);)
  runtime_->PumpTasksLocked(lock);
}

void QueryState::StartHostCall(std::function<void()> body) {
  std::shared_ptr<QueryState> query;
  {
    std::lock_guard lock(runtime_->mutex);
    if (phase_ != Phase::Active) return;
    assert(cpu_running_);
    ++pending_;
    query = *registry_position_;
  }
  // The context that calls this keeps the query from ending, so nobody has to look for a cleanup here.
  const auto give_back = [&] {
    std::lock_guard lock(runtime_->mutex);
    --pending_;
  };
  try {
    auto* const profile = profiler ? ProfileScope::Current() : nullptr;
    if (!runtime_->waiting->Submit([query, body = std::move(body), profile]() mutable {
          query->runtime_->RunHostCall(query, body, profile);
        })) throw EngineError(ErrorCode::Internal, "a call of the application was rejected");
  } catch (const std::system_error& error) {
    give_back();
    throw EngineError(ErrorCode::ResourceLimit,
                      "cannot start a thread for a source or a function of the application: " + error.code().message());
  } catch (...) {
    give_back();
    throw;
  }
}

std::atomic<uint64_t>& QueryState::IoWord(std::size_t index) noexcept {
  return index < 64 ? first_io_word_ : extra_io_words_[index / 64 - 1];
}

void QueryState::CallerAsks(const std::atomic<bool>& waits) noexcept {
  caller_waits_.store(&waits, std::memory_order_seq_cst);
  Wake();
}
void QueryState::CallerGotRows() noexcept {
  if (!HasExtraContexts()) return;
  begun_parts_.store(0, std::memory_order_seq_cst);
  Wake();
}
void QueryState::WantMore() noexcept {
  const auto now = WantedContexts();
  if (now >= context_count_) return;
  wanted_contexts_.store(now * 2, std::memory_order_release);
  Wake();
}
bool QueryState::IsLastTask() const noexcept {
  std::lock_guard lock(runtime_->mutex);
  return phase_ == Phase::Active && pending_ == 1 && !external_waiting_ && !cpu_ready_ && !io_ready_;
}

bool QueryState::BeginExternalWait() noexcept {
  if (IsForkedChild()) return false;
  std::lock_guard lock(runtime_->mutex);
  if (phase_ != Phase::Active) return false;
  ++external_waiting_;
  return true;
}

void QueryState::EndExternalWait() noexcept {
  if (IsForkedChild()) return;
  std::unique_lock lock(runtime_->mutex);
  if (external_waiting_) --external_waiting_;
  runtime_->QueuePublishLocked(*this);
  runtime_->PumpTasksLocked(lock);
}

void QueryState::EndExternalWaitAndWake() noexcept {
  if (IsForkedChild()) return;
  {
    std::unique_lock lock(runtime_->mutex);
    if (external_waiting_) --external_waiting_;
    wake_state_.fetch_add(2);
    runtime_->WakeLocked(*this, SIZE_MAX, Whom::All);
    runtime_->QueuePublishLocked(*this);
    runtime_->PumpTasksLocked(lock);
  }
  if (after_wake) after_wake();
}

// RuntimeState::queries holds a shared_ptr<QueryState> until RunCleanup has cleared all
// query teardown state (contexts, prepared pipeline, cancel hook, session) on an engine worker
// thread, so even if a caller's temporary lock() outlives Phase::Done, no teardown runs here.
void QueryState::FailFromExternalWait(std::exception_ptr error) noexcept {
  if (IsForkedChild()) return;
  {
    std::unique_lock lock(runtime_->mutex);
    if (external_waiting_) --external_waiting_;
    if (error) {
      runtime_->FailLocked(*this, std::move(error));
      if (hook_needed_ && !hook_called_) hook_on_worker_only_ = true;
    }
    runtime_->PumpTasksLocked(lock);
  }
  error = nullptr;  // Destroy after releasing runtime_->mutex.
}

SourceWake PollLease::MakeWake(std::shared_ptr<PollLease> lease) noexcept {
  return SourceWake(std::move(lease));
}

void RetirePollLease(const std::shared_ptr<PollLease>& lease) noexcept {
  if (!lease) return;
  if (before_retire) before_retire();
  uint8_t s = lease->state.load(std::memory_order_acquire);
  while (s != PollLease::kDone && s != PollLease::kWoken && s != PollLease::kAbandoned) {
    if (lease->state.compare_exchange_weak(s, PollLease::kDone, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
      if (s == PollLease::kWaiting) {
        if (auto q = lease->query.lock()) q->EndExternalWait();
      }
      return;
    }
  }
}
uint32_t QueryState::BegunIO(std::size_t index) const { return (*contexts_)[index].begun_io; }

bool QueryState::HasOutstandingIO(std::size_t index) const {
  if (index >= context_count_ || (index >= 64 && !extra_io_ready_.load(std::memory_order_acquire))) return false;
  const auto& word = index < 64 ? first_io_word_ : extra_io_words_[index / 64 - 1];
  return word.load(std::memory_order_acquire) & (uint64_t{1} << (index % 64));
}

std::size_t QueryState::io_threads() const noexcept { return runtime_->options.io_threads; }

bool QueryState::IsForkedChild() const noexcept { return runtime_->IsForkedChild(); }

void QueryState::Cancel() noexcept {
  if (IsForkedChild()) return;
  std::unique_lock lock(runtime_->mutex);
  runtime_->CancelLocked(*this);
  runtime_->PumpAfterStop(lock);
}

void QueryState::CancelAsync() noexcept {
  if (IsForkedChild()) return;
  auto* const rt = runtime_.get();
  std::unique_lock lock(rt->mutex);
  if (!registered_) return;
  rt->CancelLocked(*this);
  rt->PumpTasksLocked(lock);
  rt->HandOverWaitingLocked(lock);
}

bool QueryState::MayWait() const noexcept { return runtime_->MayWait(); }

void QueryState::Drop() noexcept {
  {
    std::lock_guard lock(runtime_->mutex);
    runtime_->DropLocked(*this);
  }
  runtime_->PumpTasks();
}

void QueryState::Fail(std::exception_ptr error) noexcept {
  if (IsForkedChild()) return;
  {
    std::lock_guard lock(runtime_->mutex);
    if (error) runtime_->FailLocked(*this, std::move(error));
  }
  error = nullptr;  // In libc++ and on Windows, a move only copies it. See the end of RunCleanup.
  runtime_->PumpAfterStop();
}

void QueryState::MarkPublished() noexcept {
  if (IsForkedChild()) return;
  std::exception_ptr unused;  // It goes after the lock, see FailLocked.
  std::lock_guard lock(runtime_->mutex);
  published_.store(true, std::memory_order_release);
  if (error_ && IsCancellation(error_)) unused = std::exchange(error_, nullptr);
}

void QueryState::FinishOutput() noexcept {
  if (IsForkedChild()) return;
  {
    std::lock_guard lock(runtime_->mutex);
    if (phase_ == Phase::Active) {
      if (IsCancelPending()) runtime_->CancelLocked(*this);
      if (phase_ == Phase::Active) runtime_->StopLocked(*this);
    }
    // Accepted callbacks and outstanding Submit calls already own the drain.
    // Let them pump completion instead of dispatching other queries here.
    if (pending_) return;
  }
  runtime_->PumpAfterStop();
}

void QueryState::SetReader() noexcept {
  has_reader_ = true;
  last_read_.store(RuntimeState::Now(), std::memory_order_relaxed);
}
void QueryState::BeginRead() noexcept {
  waiter_.store(RuntimeState::ThisThread(), std::memory_order_release);
  reading_.store(true, std::memory_order_seq_cst);
}
void QueryState::EndRead(bool took) noexcept {
  if (took) {
    last_read_.store(RuntimeState::Now(), std::memory_order_release);
    reader_.store(RuntimeState::ThisThread(), std::memory_order_release);
  }
  reading_.store(false, std::memory_order_seq_cst);
}
void QueryState::LookForMemory() const noexcept {
  waiter_.store(RuntimeState::ThisThread(), std::memory_order_release);
  runtime_->Look();
}
std::chrono::nanoseconds QueryState::LookTime() const noexcept {
  const auto waiting = std::clamp<int64_t>(runtime_->ledger->waiting.load(std::memory_order_relaxed), 1, 20);
  return std::chrono::nanoseconds(waiting * IdleTimeSettings().look.load(std::memory_order_relaxed));
}

// Until the query is done, or `end`. If it waits for memory, somebody has to look again now and then.
bool QueryState::WaitUntil(std::unique_lock<std::mutex>& lock, std::optional<std::chrono::steady_clock::time_point> end) const {
  const auto done = [&] { return phase_ == Phase::Done; };
  const auto waits_or_done = [&] { return done() || WaitsForMemory(); };
  for (;;) {
    if (!end) runtime_->changed.wait(lock, waits_or_done);
    else if (!runtime_->changed.wait_until(lock, *end, waits_or_done)) return false;
    if (done()) return true;
    // Before it waits, since a caller can come for a few milliseconds at a time.
    waiter_.store(RuntimeState::ThisThread(), std::memory_order_release);
    runtime_->Look(&lock);
    const auto look = std::chrono::steady_clock::now() + LookTime();
    if (runtime_->changed.wait_until(lock, end ? std::min(look, *end) : look, done)) return true;
    if (end && std::chrono::steady_clock::now() >= *end) return false;
  }
}

bool QueryState::WaitFor(std::chrono::milliseconds duration) const {
  runtime_->CheckExternal();
  std::unique_lock lock(runtime_->mutex);
  if (duration <= std::chrono::milliseconds::zero()) return phase_ == Phase::Done;
  return WaitUntil(lock, std::chrono::steady_clock::now() + duration);
}

void QueryState::Wait() const {
  runtime_->CheckExternal();
  QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::wait_begin, this);)
  std::exception_ptr error;
  {
    std::unique_lock lock(runtime_->mutex);
    WaitUntil(lock, {});
    QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::wait_ready, this);)
    error = error_;
  }
  QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::wait_return, this);)
  if (error) std::rethrow_exception(error);
}

void QueryState::Export(const Buffer& buffer) {
  {
    std::lock_guard lock(runtime_->mutex);
    buffer.Export();
  }
  runtime_->PumpTasks();
}

void QueryState::Export(const Batch& batch) {
  TransferOutput(batch);
  runtime_->PumpTasks();
}

uint64_t QueryState::TransferOutput(const Batch& batch) {
  std::lock_guard lock(runtime_->mutex);
  if (error_) std::rethrow_exception(error_);
  return ExportBatch(batch);
}

uint64_t QueryState::TransferOutput(const Table& table) {
  QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::output_export_begin, this);)
  std::lock_guard lock(runtime_->mutex);
  QUIXOTE_TRACE(
    task_trace::Record(task_trace::Kind::output_export_locked, this);
    struct ExportEnd {
      const void* query;
      ~ExportEnd() { task_trace::Record(task_trace::Kind::output_export_end, query); }
    } export_end{this};
  )
  if (error_) std::rethrow_exception(error_);
  return ExportTableBuffers(table);
}

std::size_t RuntimeAccess::IoCapacity(const SessionBinding& binding) {
  return binding.runtime->state_->options.io_threads;
}

std::size_t RuntimeAccess::CpuCapacity(const SessionBinding& binding) {
  return binding.runtime->state_->options.cpu_threads;
}

uint64_t RuntimeAccess::LooksAtWaiting(const SessionBinding& binding) {
  auto& state = *binding.runtime->state_;
  std::lock_guard lock(state.mutex);
  return state.looks;
}

std::size_t RuntimeAccess::Queries(const SessionBinding& binding) {
  auto& state = *binding.runtime->state_;
  std::lock_guard lock(state.mutex);
  return state.queries.size();
}

bool RuntimeAccess::HandsOverSteps(const SessionBinding& binding) {
  auto& state = *binding.runtime->state_;
  std::lock_guard lock(state.mutex);
  return state.external_cpu_submitting;  // Each step goes without the lock, but this stays set until the last one has gone.
}

uint64_t RuntimeAccess::MemoryLimit(const SessionBinding& binding, std::optional<uint64_t> override) {
  return override.value_or(binding.session->limit);
}

void RuntimeAccess::CheckProcess(const SessionBinding& binding) {
  if (binding.runtime->state_->IsForkedChild()) {
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  }
}

void RuntimeAccess::CheckExternal(const SessionBinding& binding) {
  binding.runtime->state_->CheckExternal();
}

void RuntimeAccess::CheckOpen(const SessionBinding& binding) {
  CheckProcess(binding);
  std::lock_guard lock(binding.runtime->state_->mutex);
  if (binding.runtime->state_->closed || binding.session->closed)
    throw EngineError(ErrorCode::Invalid, "runtime or session is closed");
}

void RuntimeAccess::GiveRows(const Session& session, const std::function<void()>& call) {
  const RuntimeState::Frame frame(*Bind(session).runtime->state_, false, true);
  call();
}

std::shared_ptr<MemoryLedger> RuntimeAccess::Ledger(const SessionBinding& binding) {
  return binding.runtime->state_->ledger;
}

std::size_t RuntimeAccess::CancelQueries(Runtime& runtime, std::chrono::milliseconds wait) {
  return runtime.state_->CancelQueries(wait);
}
SessionBinding RuntimeAccess::Bind(const Session& session) {
  return {session.runtime_, session.state_};
}

std::shared_ptr<QueryState> RuntimeAccess::Start(Session& session, Invocation invoke,
    std::optional<uint64_t> memory_limit, std::function<void()> cancel_hook, std::size_t contexts) {
  return Start(Bind(session), std::move(invoke), memory_limit, std::move(cancel_hook), contexts);
}

std::shared_ptr<QueryState> RuntimeAccess::Start(const SessionBinding& binding, Invocation invoke,
    std::optional<uint64_t> memory_limit, std::function<void()> cancel_hook, std::size_t contexts,
    std::optional<uint64_t> reservation, bool serial_start, std::shared_ptr<QueryProfiler> profiler,
    std::size_t usual_contexts, const std::atomic<bool>* complete, uint64_t most, bool has_reader,
    std::string tag, bool visible, const CancelToken& cancel, std::shared_ptr<SmallBeginning> small_start) {
  const auto limit = MemoryLimit(binding, memory_limit);
  auto grant = reservation.value_or(limit);
  if (!invoke || limit == 0 || contexts == 0 || grant == 0 || grant > limit)
    throw EngineError(ErrorCode::Invalid, "query requires a body and positive working grant within its budget");
  if (profiler) grant = profiler->Reservation(grant, limit);
  auto runtime = binding.runtime->state_;
  if (runtime->IsForkedChild()) {
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  }
  auto query = std::make_shared<QueryState>(runtime, binding.session, limit, grant,
                                           std::move(invoke), std::move(cancel_hook), contexts, serial_start);
  query->profiler = std::move(profiler);
  query->SetExtra(usual_contexts);
  query->SetMostMemory(most);
  query->SetComplete(complete);
  if (const auto part = SmallPart(binding); small_start && part < grant) {
    query->small_bytes_ = part;
    query->small_start_ = std::move(small_start);
  }
  query->SetSnapshotMeta(std::move(tag), visible);
  for (auto* const thread : {&query->reader_, &query->waiter_}) thread->store(RuntimeState::ThisThread(), std::memory_order_relaxed);
  if (has_reader) query->SetReader();
  const bool has_cancel = CancelSource::HasSource(cancel);
  if (has_cancel) {
    query->cancel_token_ = cancel;
    if (!cancel.cancelled()) {
      query->cancel_callback_ = cancel.OnCancel([weak = std::weak_ptr<QueryState>(query)] {
        if (const auto live = weak.lock()) live->CancelAsync();
      });
      query->has_cancel_callback_ = true;
    }
  }
  bool closed = false;
  bool cancelled = false;
  {
    std::lock_guard lock(runtime->mutex);
    if (runtime->closed || binding.session->closed) {
      closed = true;
    } else if (has_cancel && cancel.cancelled()) {
      cancelled = true;
    } else {
      runtime->RegisterLocked(query);
      query->registered_ = true;
      QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::query_queue, query.get());)
    }
  }
  if (closed || cancelled) {
    if (query->has_cancel_callback_) query->cancel_callback_ = {};
    if (closed) throw EngineError(ErrorCode::Invalid, "runtime or session is closed");
    throw EngineError(QueryCancelled());
  }
  runtime->PumpTasks();
  return query;
}

void RuntimeAccess::BeginSmallWith(Runtime& runtime, uint64_t bytes) { runtime.state_->begin_small_with = bytes; }

uint64_t RuntimeAccess::SmallPart(const SessionBinding& binding) noexcept {
  if (const uint64_t bytes = binding.runtime->state_->begin_small_with) return bytes;
  constexpr uint64_t kParts = 256, kLeast = 1 << 20;
  return std::max(kLeast, binding.runtime->memory_limit() / kParts);
}

namespace {
// Lets helpers in until the caller has done its part. The executor can start a helper at any
// later time. It then finds the gate closed and touches nothing of the caller.
class HelperGate {
 public:
  explicit HelperGate(const std::function<void()>& work) : work_(&work) {}
  void Help() noexcept {
    const std::function<void()>* work;
    {
      std::lock_guard lock(mutex_);
      if (!(work = work_)) return;
      ++inside_;
    }
    (*work)();
    std::lock_guard lock(mutex_);
    if (!--inside_) empty_.notify_one();
  }
  void Close() {
    std::unique_lock lock(mutex_);
    work_ = nullptr;
    empty_.wait(lock, [&] { return !inside_; });
  }

 private:
  std::mutex mutex_;
  std::condition_variable empty_;
  const std::function<void()>* work_;
  std::size_t inside_ = 0;
};
}  // namespace

void RuntimeAccess::Share(const SessionBinding& binding, std::size_t helpers, const std::function<void()>& work) {
  // A child process that closed the runtime after a fork has no executor.
  const auto* cpu = binding.runtime->state_->cpu.get();
  helpers = cpu ? std::min(helpers, cpu->capacity() - 1) : 0;
  if (!helpers) return work();
  const auto gate = std::make_shared<HelperGate>(work);
  struct Leave {
    HelperGate& gate;
    std::shared_ptr<QueryState> query;
    ~Leave() {
      gate.Close();
      // Ends the helpers that have not started. The caller can hold a lock of the host, so a worker runs the
      // cancel hooks and cleanups that are due.
      if (query) query->Drop();
    }
  } leave{*gate, {}};
  // Only the contexts need memory.
  const auto grant = CheckedSize(helpers + 1, sizeof(ExecutionContext));
  try {
    leave.query = Start(binding, [gate](QueryState&, std::size_t) { gate->Help(); return InvokeResult::Finished; },
                        grant, {}, helpers, grant, false, {}, SIZE_MAX, nullptr, 0, /*has_reader=*/false, {}, /*visible=*/false);
  } catch (...) {}  // A closed session, for example. The caller works alone.
  work();
}

// `submitted` runs when no more helpers are asked for.
template <class Submitted>
static void ShareOn(Executor* waiting, std::size_t helpers, const std::function<void()>& work,
                    const std::shared_ptr<QueryProfiler>& profiler, const Submitted& submitted) {
  const std::function<void()> timed = [&] {
    const auto start = profiler ? QueryProfiler::ThreadCpu() : 0;
    work();
    if (profiler) profiler->task_cpu.fetch_add(QueryProfiler::ThreadCpu() - start, std::memory_order_relaxed);
  };
  const auto gate = std::make_shared<HelperGate>(timed);
  struct Leave {
    HelperGate& gate;
    ~Leave() { gate.Close(); }
  } leave{*gate};
  try {
    for (; waiting && helpers && waiting->Submit([gate] { gate->Help(); }); --helpers) {}
  } catch (...) {}  // The system has no more threads. Those that there are do the work.
  submitted();
  work();
}
void RuntimeAccess::ShareWaiting(const SessionBinding& binding, std::size_t helpers, const std::function<void()>& work) {
  // No query keeps the runtime open here. So Close() waits until all helpers have been asked for.
  struct Asking {
    explicit Asking(RuntimeState& state) : state(&state) {
      std::lock_guard lock(state.mutex);
      closed = state.closed;
      ++state.asking_helpers;
    }
    ~Asking() { End(); }
    void End() noexcept {
      if (!state) return;
      std::lock_guard lock(state->mutex);
      if (!--state->asking_helpers) state->changed.notify_all();
      state = nullptr;
    }
    RuntimeState* state;
    bool closed;
  } asking(*binding.runtime->state_);
  ShareOn(asking.state->waiting.get(), asking.closed ? 0 : helpers, work, {}, [&] { asking.End(); });
}
void QueryState::ShareHostCall(std::size_t helpers, const std::function<void()>& work) {
  ShareOn(runtime_->waiting.get(), helpers, work, profiler, [] {});
}
}  // namespace quixote::detail

namespace quixote {

SourceWake::SourceWake(std::shared_ptr<detail::PollLease> lease) noexcept : lease_(std::move(lease)) {}
SourceWake::SourceWake(SourceWake&& other) noexcept = default;
SourceWake& SourceWake::operator=(SourceWake&& other) noexcept {
  if (this == &other) return *this;
  SourceWake old(std::move(lease_));
  lease_ = std::move(other.lease_);
  return *this;
}
SourceWake::operator bool() const noexcept {
  return lease_ != nullptr && !lease_->woken.load(std::memory_order_acquire);
}

void SourceWake::Wake() noexcept {
  const auto& lease = lease_;
  if (!lease) return;
  lease->woken.store(true, std::memory_order_release);
  uint8_t s = lease->state.load(std::memory_order_acquire);
  for (;;) {
    if (s == detail::PollLease::kInPoll) {
      if (lease->state.compare_exchange_weak(s, detail::PollLease::kWokenEarly,
                                             std::memory_order_acq_rel, std::memory_order_acquire)) {
        return;
      }
    } else if (s == detail::PollLease::kWaiting) {
      if (lease->state.compare_exchange_weak(s, detail::PollLease::kWoken,
                                             std::memory_order_acq_rel, std::memory_order_acquire)) {
        if (auto q = lease->query.lock()) q->EndExternalWaitAndWake();
        return;
      }
    } else {
      return;
    }
  }
}

SourceWake::~SourceWake() {
  auto lease = std::move(lease_);
  if (!lease) return;
  uint8_t s = lease->state.load(std::memory_order_acquire);
  for (;;) {
    if (s == detail::PollLease::kInPoll) {
      if (lease->state.compare_exchange_weak(s, detail::PollLease::kAbandonedEarly,
                                             std::memory_order_acq_rel, std::memory_order_acquire)) {
        return;
      }
    } else if (s == detail::PollLease::kWaiting) {
      if (lease->state.compare_exchange_weak(s, detail::PollLease::kAbandoned,
                                             std::memory_order_acq_rel, std::memory_order_acquire)) {
        if (auto q = lease->query.lock()) {
          std::exception_ptr err;
          try {
            err = std::make_exception_ptr(
                EngineError(ErrorCode::Invalid, "poll source dropped SourceWake without waking"));
          } catch (...) {
            err = std::current_exception();
          }
          q->FailFromExternalWait(std::move(err));
        }
        return;
      }
    } else {
      return;
    }
  }
}

Runtime::Runtime(std::shared_ptr<detail::RuntimeState> state) : state_(std::move(state)) {}
Runtime::~Runtime() {
  if (state_->MayWait()) Close();
  else detail::RuntimeState::CloseElsewhere(state_);
}
std::shared_ptr<Runtime> detail::RuntimeAccess::Make(RuntimeOptions options,
    std::unique_ptr<Executor> (*make_cpu)(std::size_t), std::unique_ptr<Executor> (*make_waiting)(),
    std::unique_ptr<Executor> (*make_io)(std::size_t)) {
  if (options.cpu_threads == 0 || options.io_threads == 0 || options.memory_limit == 0) {
    throw EngineError(ErrorCode::Invalid, "runtime capacities must be positive");
  }
  auto cpu = make_cpu(options.cpu_threads);  // First, because a test can make the other one of it.
  auto state = std::make_shared<RuntimeState>(options, std::move(cpu), make_io(options.io_threads), make_waiting());
  if (!options.spill_directory.empty())
    state->ledger->spill = std::make_shared<detail::SpillDirectory>(options.spill_directory);
  state->ledger->max_spill_bytes = options.max_spill_bytes;
  state->ledger->memory_limit = options.memory_limit;
  state->ledger->pages = detail::PageHeap::Make({
      .cap = std::min(options.kept_memory_limit.value_or(detail::PageHeap::DefaultCap(options.memory_limit)),
                      options.memory_limit),
      // Under the address sanitizer the C++ allocator takes all blocks then, as by default.
      .always = options.kept_memory_limit && !detail::PageHeap::kSanitized,
      .memory_limit = options.memory_limit, .threads = options.cpu_threads});
  state->ledger->observer = state;
  return std::shared_ptr<Runtime>(new Runtime(std::move(state)));
}
std::shared_ptr<Runtime> Runtime::Make(RuntimeOptions options) {
  return detail::RuntimeAccess::Make(options, detail::MakeThreadPool);
}
void Runtime::Close() { state_->Close(); }
MemoryStats Runtime::stats() const {
  if (state_->IsForkedChild()) {
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  }
  return state_->ledger->stats();
}
std::vector<ExecutionInfo> Runtime::Executions() const {
  return state_->Executions(std::nullopt);
}
std::size_t Runtime::cpu_threads() const noexcept { return state_->options.cpu_threads; }
std::size_t Runtime::io_threads() const noexcept { return state_->options.io_threads; }
uint64_t Runtime::memory_limit() const noexcept { return state_->options.memory_limit; }
uint64_t Runtime::kept_memory_limit() const noexcept {
  const auto& pages = state_->ledger->pages;
  return pages ? pages->cap() : 0;
}

Database::Database(std::shared_ptr<Runtime> runtime, std::shared_ptr<detail::DatabaseCatalog> catalog)
    : runtime_(std::move(runtime)), catalog_(std::move(catalog)) {}
Database::~Database() = default;
std::shared_ptr<Database> Database::Make(std::shared_ptr<Runtime> runtime) {
  if (!runtime) throw EngineError(ErrorCode::Invalid, "database needs a runtime");
  detail::RuntimeAccess::CheckOpen(*runtime);
  return std::shared_ptr<Database>(new Database(std::move(runtime), std::make_shared<detail::DatabaseCatalog>()));
}
std::unique_ptr<Session> Database::Connect(uint64_t query_memory_limit) const {
  return detail::CatalogAccess::NewSession(runtime_, query_memory_limit, catalog_);
}

Session::Session(std::shared_ptr<Runtime> runtime, uint64_t query_memory_limit)
    : runtime_(std::move(runtime)) {
  if (!runtime_ || query_memory_limit == 0) {
    throw EngineError(ErrorCode::Invalid, "session needs a runtime and positive query budget");
  }
  if (runtime_->state_->IsForkedChild()) {
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  }
  const auto id = runtime_->state_->next_session_id.fetch_add(1, std::memory_order_relaxed);
  auto state = std::make_shared<detail::SessionState>(id, runtime_->state_->ledger, query_memory_limit);
  std::lock_guard lock(runtime_->state_->mutex);
  if (runtime_->state_->closed) throw EngineError(ErrorCode::Invalid, "runtime is closed");
  state_ = std::move(state);
}
Session::Session(std::shared_ptr<Runtime> runtime, std::shared_ptr<detail::SessionState> state)
    : runtime_(std::move(runtime)), state_(std::move(state)) {}
Session::~Session() {
  auto& runtime = *runtime_->state_;
  if (runtime.MayWait()) {
    Close();
    return;
  }
  // The last owner was a source or a function of the host.
  runtime.DropSession(state_);
  runtime.PumpTasks();  // Its cancels must not wait for what the catalog destroys.
  state_->catalog->Close();
  runtime.PumpTasks();
}
void Session::Cancel() noexcept {
  if (runtime_ && runtime_->state_->IsForkedChild()) return;
  runtime_->state_->CancelSession(state_, false);
}
void Session::Close() {
  if (runtime_ && runtime_->state_->IsForkedChild()) {
    if (state_) state_->closed = true;
    return;
  }
  runtime_->state_->CloseSession(state_);
}
uint64_t Session::id() const noexcept { return state_->id; }
std::vector<ExecutionInfo> Session::Executions() const {
  return runtime_->state_->Executions(state_->id);
}
uint64_t Session::query_memory_limit() const noexcept { return state_->limit; }

void Session::SetRuntimeDiagnostics(bool allow) {
  if (runtime_->state_->IsForkedChild()) {
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  }
  const auto lock = runtime_->state_->statements.Lock();
  detail::RuntimeAccess::CheckOpen(*this);
  state_->runtime_diagnostics.store(allow, std::memory_order_release);
}

bool Session::runtime_diagnostics() const noexcept {
  return state_->runtime_diagnostics.load(std::memory_order_acquire);
}

void Session::RegisterTable(std::string name, Table table) {
  detail::CatalogAccess::RegisterWithKey(*this, std::move(name), std::move(table), {});
}

void Session::RegisterQuery(std::string name, Query query) {
  detail::CatalogAccess::RegisterWithKey(*this, std::move(name), std::move(query), {});
}

void detail::CatalogAccess::RegisterWithKey(Session& session, std::string name, Table table,
                                            const std::vector<std::string>& primary_key,
                                            std::shared_ptr<const UnreadColumns> unread,
                                            std::shared_ptr<const RegisteredScan> scan) {
  Get(session)->Register(false, std::move(name), TableCatalogEntry{std::move(table), std::move(unread), std::move(scan)}, primary_key);
}

void detail::CatalogAccess::RegisterWithKey(Session& session, std::string name, Query query,
                                            const std::vector<std::string>& primary_key) {
  if (name.empty()) throw EngineError(ErrorCode::Invalid, "table name must be nonempty");
  if (!QueryAccess::BelongsTo(session, query))
    throw EngineError(ErrorCode::Invalid, "registered query must belong to the same session");
  Get(session)->Register(true, std::move(name), QueryCatalogEntry{std::move(query)}, primary_key);
}

void Session::DeclarePrimaryKey(std::string_view table, const std::vector<std::string>& columns) {
  if (!state_->catalog->DeclarePrimaryKey("", table, columns))
    throw EngineError(ErrorCode::Invalid, "table not found: " + std::string(table));
}

bool Session::Unregister(std::string_view name) { return state_->catalog->Unregister(name); }

void Session::RegisterCatalog(std::string name, std::shared_ptr<Catalog> catalog) {
  if (name.empty()) throw EngineError(ErrorCode::Invalid, "catalog name must be nonempty");
  if (!catalog) throw EngineError(ErrorCode::Invalid, "missing catalog");
  if (detail::FoldAscii(name) == detail::FoldAscii(state_->catalog->database->default_catalog()))
    throw EngineError(ErrorCode::Invalid, "catalog name is taken by the session's own tables: " + name);
  state_->catalog->RegisterHost(name, std::move(catalog));
}

std::optional<Query> Catalog::ResolveTable(const BindContext&, const TableName&) { return {}; }

std::shared_ptr<CatalogTransaction> Catalog::BeginStatement(const BindContext&) { return {}; }

bool Catalog::SupportsListing() const noexcept { return false; }

void Catalog::ListSchemas(const BindContext&, const CatalogListFilter&,
                          const std::function<bool(std::span<const CatalogSchemaInfo>)>&) {}

void Catalog::ListTables(const BindContext&, const CatalogListFilter&,
                         const std::function<bool(std::span<const CatalogTableInfo>)>&) {}

void Catalog::ListColumns(const BindContext&, const CatalogListFilter&,
                          const std::function<bool(std::span<const CatalogTableColumns>)>&) {}

TableVersion::TableVersion(Value value) : value_(std::move(value)) {
  const auto id = value_.type().id();
  if (value_.is_null() || (id != TypeId::Int64 && id != TypeId::Utf8 && id != TypeId::Timestamp))
    throw EngineError(ErrorCode::Type, "the version of a table is a BIGINT, a VARCHAR or a TIMESTAMP that is not NULL, not " +
                                           (value_.is_null() ? "NULL" : value_.type().ToString()));
  if (id != TypeId::Timestamp || value_.type().unit() == TimeUnit::Micro) return;
  const auto unit = value_.type().unit();
  int64_t micros = 0, back = 0;
  if (!detail::ConvertTicks(value_.as_int64(), unit, TimeUnit::Micro, micros) ||
      !detail::ConvertTicks(micros, TimeUnit::Micro, unit, back) || back != value_.as_int64())
    throw EngineError(ErrorCode::Type, "the time of a version has microseconds, which cannot hold " + value_.ToString());
  value_ = Value::Temporal(Type::Timestamp(TimeUnit::Micro, std::string(value_.type().timezone())), micros);
}

TableVersion::Kind TableVersion::kind() const noexcept {
  const auto id = value_.type().id();
  return id == TypeId::Int64 ? Kind::Number : id == TypeId::Utf8 ? Kind::Name : Kind::Time;
}

std::optional<Query> CatalogTransaction::ResolveTableAt(const BindContext&, const TableName& name, const TableVersion&) {
  throw EngineError(ErrorCode::NotImplemented, "the catalog of table " + std::string(name.schema) + "." + std::string(name.table) +
                                                   " has no versions of its tables");
}

void CatalogTransaction::ListSchemas(const BindContext&, const CatalogListFilter&,
                                     const std::function<bool(std::span<const CatalogSchemaInfo>)>&) {}

void CatalogTransaction::ListTables(const BindContext&, const CatalogListFilter&,
                                    const std::function<bool(std::span<const CatalogTableInfo>)>&) {}

void CatalogTransaction::ListColumns(const BindContext&, const CatalogListFilter&,
                                     const std::function<bool(std::span<const CatalogTableColumns>)>&) {}

void Session::RegisterCatalog(std::string name,
                              std::function<std::optional<Query>(const BindContext& context, const TableName& name)> resolve) {
  using Resolve = decltype(resolve);
  class Function final : public Catalog {
   public:
    explicit Function(Resolve resolve) : resolve_(std::move(resolve)) {}
    std::optional<Query> ResolveTable(const BindContext& context, const TableName& name) override { return resolve_(context, name); }

   private:
    const Resolve resolve_;
  };
  if (!resolve) throw EngineError(ErrorCode::Invalid, "missing catalog function");
  RegisterCatalog(std::move(name), std::make_shared<Function>(std::move(resolve)));
}

bool Session::UnregisterCatalog(std::string_view name) { return state_->catalog->UnregisterHost(name); }

namespace {
void CheckFunctionMetadata(const FunctionMetadata& metadata) {
  const auto check = [](std::string_view text, const char* field) {
    if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size()))
      throw EngineError(ErrorCode::Invalid, std::string("function metadata ") + field + " must be valid UTF-8");
  };
  if (metadata.description) check(*metadata.description, "description");
  for (const auto& ex : metadata.examples) check(ex, "example");
}

std::string FormatCheckedType(const Type& type, const char* role) {
  std::string text = type.ToString();
  if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size()))
    throw EngineError(ErrorCode::Invalid, std::string("function ") + role + " type must be valid UTF-8");
  return text;
}
}  // namespace

void Session::RegisterFunction(std::string name, ScalarFunction function) {
  if (function.arguments.empty()) throw EngineError(ErrorCode::Invalid, "a host function needs at least one argument");
  if (!function.open) throw EngineError(ErrorCode::Invalid, "missing host function");
  CheckFunctionMetadata(function.metadata);
  std::vector<std::string> parameter_types;
  parameter_types.reserve(function.arguments.size());
  for (const auto& arg : function.arguments) parameter_types.push_back(FormatCheckedType(arg, "parameter"));
  std::string return_type = FormatCheckedType(function.result, "return");
  sql::CheckFunctionName(*this, name);
  state_->catalog->RegisterFunction(
      {std::move(function), std::move(name), std::move(parameter_types), std::move(return_type)});
}

bool Session::UnregisterFunction(std::string_view name) { return state_->catalog->UnregisterFunction(name); }

void Session::RegisterAggregate(std::string name, AggregateFunction function) {
  auto& any = function.any_;
  if (any.arguments.empty()) throw EngineError(ErrorCode::Invalid, "an aggregate function needs at least one argument");
  if (!any.create || !any.update || !any.merge || !any.finish)
    throw EngineError(ErrorCode::Invalid, "an aggregate function needs create, update, merge and finish");
  CheckFunctionMetadata(any.metadata);
  std::vector<std::string> parameter_types;
  parameter_types.reserve(any.arguments.size());
  for (const auto& arg : any.arguments) parameter_types.push_back(FormatCheckedType(arg, "parameter"));
  std::string return_type = FormatCheckedType(any.result, "return");
  sql::CheckFunctionName(*this, name);
  state_->catalog->RegisterAggregate(
      {std::move(name), std::move(any), std::move(parameter_types), std::move(return_type)});
}

bool Session::UnregisterAggregate(std::string_view name) { return state_->catalog->UnregisterAggregate(name); }

void Session::RegisterTableFunction(std::string name, TableFunction function) {
  CheckFunctionMetadata(function.metadata);
  sql::CheckFunctionName(*this, name);
  sql::CheckTableFunction(name, function);
  std::vector<std::string> parameter_types;
  parameter_types.reserve(function.parameters.size());
  for (const auto& param : function.parameters) parameter_types.push_back(FormatCheckedType(param.type, "parameter"));
  state_->catalog->RegisterTableFunction({std::move(name), std::move(function), std::move(parameter_types)});
}

bool Session::UnregisterTableFunction(std::string_view name) {
  return state_->catalog->UnregisterTableFunction(name);
}

std::vector<CatalogEntry> Session::ListTables() const {
  const auto snapshot = state_->catalog->Snapshot();
  std::vector<CatalogEntry> out;
  auto append = [&](const detail::DatabaseCatalog::Version& version, bool is_temp) {
    for (const auto& [_, obj] : *version) {
      Schema schema = obj.table_schema();
      if (obj.kind() == CatalogObjectKind::View) {
        try {
          schema = sql::ResolveListedSchema(*this, snapshot, obj, is_temp);
        } catch (const EngineError&) {
          // Keep the stored creation-time schema if a view's dependency was dropped or became cyclic.
        }
      }
      out.push_back({obj.catalog, obj.schema, obj.name, obj.kind(), std::move(schema)});
    }
  };
  out.reserve(snapshot.main->size() + snapshot.temp->size());
  append(snapshot.main, false);
  append(snapshot.temp, true);
  return out;
}

std::vector<FunctionInfo> Session::ListFunctions() const {
  return detail::ActiveStatement::Plan(*this, [&](const detail::ActiveStatement&) {
    return sql::ListFunctions(state_->catalog->Snapshot());
  });
}

Schema Session::GetTableSchema(std::string_view name) const {
  return detail::ActiveStatement::Plan(*this, [&](const detail::ActiveStatement& statement) {
    const auto snapshot = state_->catalog->Snapshot();
    const auto temp = snapshot.FindTemp(name);
    const auto object = temp ? temp : snapshot.FindMain("", name);
    if (!object) throw EngineError(ErrorCode::Invalid, "unknown table or view: " + std::string(name));
    return sql::ResolveCatalogObjectSchema(*this, statement, snapshot, *object, temp.has_value());
  });
}

namespace detail {
DiagnosticsSnapshot RuntimeAccess::SnapshotDiagnostics(const SessionBinding& binding) {
  const auto& rt = *binding.runtime->state_;
  const auto& sess = *binding.session;
  DiagnosticsSnapshot out;
  out.runtime_diagnostics = sess.runtime_diagnostics.load(std::memory_order_acquire);
  out.query_memory_limit = sess.limit;
  if (out.runtime_diagnostics) {
    out.cpu_threads = rt.options.cpu_threads;
    out.io_threads = rt.options.io_threads;
    out.memory_limit = rt.options.memory_limit;
    out.kept_memory_limit = binding.runtime->kept_memory_limit();
    out.spill_enabled = rt.ledger->spill != nullptr;
    out.max_spill_bytes = rt.ledger->max_spill_bytes;
    out.memory = rt.ledger->stats();
  }
  return out;
}

void RuntimeAccess::SnapshotExecutions(const SessionBinding& binding,
                                       std::pmr::vector<ExecutionSnapshotRow>& out,
                                       bool include_tag) {
  const bool allow_runtime = binding.session->runtime_diagnostics.load(std::memory_order_acquire);
  binding.runtime->state_->SnapshotExecutions(
      allow_runtime ? std::nullopt : std::optional<uint64_t>{binding.session->id}, out, include_tag);
}

ActiveStatements& RuntimeAccess::Statements(const Session& session) { return session.runtime_->state_->statements; }
const SessionState* RuntimeAccess::State(const Session& session) noexcept { return session.state_.get(); }
bool RuntimeAccess::IsForkedChild(const Session& session) noexcept { return session.runtime_->state_->IsForkedChild(); }
void RuntimeAccess::CheckOpen(const Session& session) {
  if (session.runtime_->state_->closed) throw EngineError(ErrorCode::Invalid, "runtime is closed");
  if (session.state_->closed) throw EngineError(ErrorCode::Invalid, "session is closed");
}
void RuntimeAccess::CheckOpen(const Runtime& runtime) {
  if (runtime.state_->IsForkedChild()) throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  std::lock_guard lock(runtime.state_->mutex);
  if (runtime.state_->closed) throw EngineError(ErrorCode::Invalid, "runtime is closed");
}
void RuntimeAccess::LetQueriesGrow(const Session& session) noexcept { session.state_->default_limit = true; }
uint64_t RuntimeAccess::MostMemory(const SessionBinding& binding, std::optional<uint64_t> override) {
  return !override && binding.session->default_limit ? binding.runtime->memory_limit() / 16 * kMostSixteenths : 0;
}
std::shared_ptr<SessionCatalog> CatalogAccess::Get(const Session& session) {
  return session.state_->catalog;
}
Session CatalogAccess::MakeSession(std::shared_ptr<Runtime> runtime, uint64_t query_memory_limit,
                                   std::shared_ptr<DatabaseCatalog> shared_database) {
  auto state = NewSessionState(runtime, query_memory_limit, std::move(shared_database));
  return Session(std::move(runtime), std::move(state));
}
std::unique_ptr<Session> CatalogAccess::NewSession(std::shared_ptr<Runtime> runtime, uint64_t query_memory_limit,
                                                   std::shared_ptr<DatabaseCatalog> shared_database) {
  auto state = NewSessionState(runtime, query_memory_limit, std::move(shared_database));
  return std::unique_ptr<Session>(new Session(std::move(runtime), std::move(state)));
}
std::shared_ptr<SessionState> CatalogAccess::NewSessionState(const std::shared_ptr<Runtime>& runtime,
                                                            uint64_t query_memory_limit,
                                                            std::shared_ptr<DatabaseCatalog> shared_database) {
  if (!runtime || query_memory_limit == 0)
    throw EngineError(ErrorCode::Invalid, "session needs a runtime and positive query budget");
  if (runtime->state_->IsForkedChild())
    throw EngineError(ErrorCode::Invalid, "runtime cannot be used after fork");
  const auto id = runtime->state_->next_session_id.fetch_add(1, std::memory_order_relaxed);
  auto state = std::make_shared<SessionState>(id, runtime->state_->ledger, query_memory_limit, std::move(shared_database));
  std::lock_guard lock(runtime->state_->mutex);
  if (runtime->state_->closed) throw EngineError(ErrorCode::Invalid, "runtime is closed");
  return state;
}
void CatalogAccess::SetFormatHooks(Session& session, std::string format, FileFormatSqlHooks hooks) {
  session.state_->catalog->SetFormatHooks(std::move(format), std::move(hooks));
}
void CatalogAccess::RegisterFileEntry(Session& session, std::string format, std::string name,
                                      std::vector<std::string> paths, Schema schema, bool temporary,
                                      const std::vector<std::string>& primary_key,
                                      std::shared_ptr<const std::vector<UnreadColumn>> unread) {
  session.state_->catalog->Register(
      temporary, std::move(name),
      FileCatalogEntry{std::move(format), std::move(paths), std::move(schema), std::move(unread)}, primary_key);
}
}  // namespace detail
}  // namespace quixote
