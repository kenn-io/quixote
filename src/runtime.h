// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <chrono>
#include <exception>
#include <functional>
#include <list>
#include <memory_resource>
#include <optional>
#include <vector>

#include "memory.h"
#include "executor.h"
#include "regex_engine.h"
#include "quixote/cancel_token.h"
#include "quixote/runtime.h"

namespace quixote {
class Batch;
class SourceWake;
namespace detail {
class ActiveStatements;
// A context that is Resting waits too, but not for the turn of its rows, or for the caller to take some. See QueryState::WakeBusy. One that
// has rows, or a part of a file, that nobody else can take on must not return it.
enum class InvokeResult { Ready, Waiting, Resting, OutputBlocked, Finished, Cancelled };
class QueryProfiler;
class QueryState;
struct QueryQueueLink {
  QueryState* previous = nullptr;
  QueryState* next = nullptr;
};
using Invocation = std::function<InvokeResult(QueryState&, std::size_t)>;

// A context whose thread others wait for goes on for a while, because its data is in the caches of
// that thread. Tests change the lengths and the clock.
struct TimeSlices {
  // Nanoseconds from the first look that finds somebody waiting.
  std::atomic<int64_t> length{5'000'000};
  // The same while a query waits that has no thread at all.
  std::atomic<int64_t> length_for_new{200'000};
  std::atomic<int64_t (*)()> now;
  TimeSlices();
};
TimeSlices& TimeSliceSettings();
// How many nanoseconds a context that has found nothing looks for a wake before it sleeps. A thread takes longer to get
// up than many steps of a query last. It gives way at once to anybody who has work. A test can change this.
std::atomic<int64_t>& LookTime();

// An open result that nobody reads gives back the memory it does not use if another query waits for memory. In nanoseconds. Tests
// change these and move the clock.
struct IdleTimes {
  // So long after the last read, if another thread reads it than the one that waits. Such a reader can come back, and then the result can
  // need all that it was promised. If more results began meanwhile, one could fail that would only have waited before. The thread that
  // waits cannot come back, so what it has read last gives back at once.
  std::atomic<int64_t> until_idle{30'000'000'000};
  // So long a query waits if only open results are in its way and nobody reads any of them. Then it fails.
  std::atomic<int64_t> patience{30'000'000'000};
  // How often somebody looks whether one of these times is over, because nothing else happens then. This one is real time. The
  // threads that wait for memory do that, and share it: with many, each of them comes less often, see QueryState::LookTime().
  std::atomic<int64_t> look{50'000'000};
  std::atomic<int64_t (*)()> now;
  IdleTimes();
};
IdleTimes& IdleTimeSettings();

struct ExecutionContext {
  explicit ExecutionContext(Invocation body) : invoke(std::move(body)) {}
  enum class Phase { Ready, Running, Waiting, Finished };
  Invocation invoke;
  std::function<void()> io;
  ProfileSlot* io_profile = nullptr;
  Phase phase = Phase::Ready;
  bool io_pending = false, io_running = false;
  bool rests = false;  // Its last result was Resting. Only while it waits.
  uint32_t begun_io = 0;  // See QueryState::BegunIO(). Only the thread that runs the context looks at it.
  // Set by I/O completion while its CPU callback is still running.
  bool io_wake = false;
  // How many wakes were for the first few contexts alone, and this one is among them. See QueryState::Team.
  uint64_t news = 0;
};

class QueryState;

// Shared state between a PollBatchSource::PollNext() call and the SourceWake token handed to the host.
// State transitions are atomic:
//   InPoll -> WokenEarly      (host calls Wake() before PollNext returns)
//   InPoll -> AbandonedEarly  (host drops SourceWake before PollNext returns)
//   InPoll -> Waiting         (PollNext returned BatchPending{} after BeginExternalWait())
//   InPoll -> Done            (PollNext returned Batch/BatchEnd/threw, or stage stopped/cancelled)
//   Waiting -> Woken          (host calls Wake() after PollNext returned BatchPending{})
//   Waiting -> Abandoned      (host drops SourceWake without Wake() after BatchPending{})
//   Waiting -> Done           (stage stopped/cancelled before Wake())
struct PollLease {
  enum State : uint8_t {
    kInPoll = 0,
    kWokenEarly = 1,
    kAbandonedEarly = 2,
    kWaiting = 3,
    kWoken = 4,
    kAbandoned = 5,
    kDone = 6,
  };
  explicit PollLease(std::weak_ptr<QueryState> q) noexcept : query(std::move(q)) {}
  static SourceWake MakeWake(std::shared_ptr<PollLease> lease) noexcept;
  bool IsDone() const noexcept { return state.load(std::memory_order_acquire) == kDone; }
  std::weak_ptr<QueryState> query;
  std::atomic<uint8_t> state{kInPoll};
  std::atomic<bool> woken{false};
};

// Retires a PollLease on stage stop or cancellation. If the lease was in kWaiting,
// releases its external wait registration on the query. Safe to call multiple times or with null.
void RetirePollLease(const std::shared_ptr<PollLease>& lease) noexcept;

// RetirePollLease() calls this as the first thing, if a test sets it: a thread can stand still there.
inline constinit void (*before_retire)() noexcept = nullptr;

// Each QueryState::Wake() calls this as the last thing, if a test sets it.
inline constinit void (*after_wake)() noexcept = nullptr;

// What the contexts of a query can run first if it does not find all of its memory free. See SmallStart.
class SmallBeginning {
 public:
  virtual ~SmallBeginning() = default;
  // What they run instead of `whole`, which comes after it if `bytes` are not enough.
  virtual Invocation Begin(Invocation whole, uint64_t bytes) = 0;
};

class QueryState : public std::enable_shared_from_this<QueryState> {
 public:
  QueryState(std::shared_ptr<RuntimeState> runtime, std::shared_ptr<SessionState> session,
             uint64_t limit, uint64_t reservation, Invocation invoke,
             std::function<void()> cancel_hook, std::size_t contexts, bool serial_start);
  std::shared_ptr<QueryProfiler> profiler;
  std::shared_ptr<QueryBudget> budget() const;
  uint64_t execution_id() const noexcept { return execution_id_; }
  bool IsTerminal() const noexcept;
  // A different query has a CPU task, or is ready for one. A thread that idles now will soon be needed then. Any thread
  // can ask, also one that has no CPU task.
  bool OthersWork() const noexcept;
  // A different query has runnable CPU work without an I/O dependency, and the time slice of the
  // context on this thread is over.
  bool ShouldYield() const;
  void RestrictWorkingMemory(uint64_t additional_bytes);
  // Starts all contexts that wait. One that finds nothing sleeps until the next wake, so whoever writes what another
  // one can wait for calls this afterwards. tests/support/chosen_order.h finds a missing call without a clock.
  // The others can be done with everything before this returns, and have given back what they shared. So whoever calls it in
  // the middle of a step looks again afterwards at what there is to do. tests/support/stands_at_wakes.h finds who does not.
  void Wake() noexcept { WakeWaiting(Whom::All); }
  // Leaves those alone that rest. For what happens with each batch: there can be many that rest, and they would find nothing. With
  // `one`, it starts one of them if nobody else waits, because rows can be ready that somebody has to hand on.
  void WakeBusy(bool one = false) noexcept { WakeWaiting(one ? Whom::BusyOrOne : Whom::Busy); }
  // And up to `more` of those that rest, if there is work for so many.
  void WakeBusyAnd(std::size_t more) noexcept { WakeWaiting(Whom::Busy, more); }
  // While the first `size` contexts run a part of the query by themselves, such as a round of a recursion, what one of them
  // does there is news for these alone. As long as this lives, a Wake() on this thread starts only them. All others would get
  // up, find nothing and sleep again, which can take far longer than the part. Whoever brings news for others too, such as
  // the end of the part, does so after this. One inside another changes nothing.
  class Team {
   public:
    Team(QueryState& query, std::size_t size) noexcept;
    ~Team();
    Team(const Team&) = delete;
    Team& operator=(const Team&) = delete;

   private:
    friend class QueryState;
    QueryState* const query_;
    const std::size_t size_;
    const Team* const before_;
  };
  void StartIO(std::size_t context, std::function<void()> body);
  // For a part of the query that it can do without. From now on, an exception of a read sets `failed` and does not end the
  // query. The context goes on as after any read. Null ends that. Only while no context reads or is about to.
  void ForgiveReads(std::atomic<bool>* failed) noexcept { failed_reads_ = failed; }
  // Runs code of the host, which can wait forever: the next read of a source, a call of a function. Only for a
  // context that runs. The call has a thread of its own and belongs to no context: one that waited for it could not
  // hand on the rows that it holds. `body` wakes the query when there is something to do. The query does not end while
  // `body` runs. If it has ended before, `body` is destroyed without a call. An exception of `body` fails the query.
  // Throws ResourceLimit if the system gives no thread.
  void StartHostCall(std::function<void()> body);
  // Runs `work` on this thread and on up to `helpers` others that may wait too. Only for the body of a host call, and
  // as RuntimeAccess::ShareWaiting.
  void ShareHostCall(std::size_t helpers, const std::function<void()>& work);
  // Like StartIO, for the last step of a query, which publishes its result. `body` runs once no other task of the
  // query runs or is ready to. So nothing can fail after it, and an error or a cancel before it keeps it from
  // running. No thread waits for that. Call it when all input of the last step has arrived.
  void StartPublish(std::size_t context, std::function<void()> body);
  // Whether the task that asks is the last one of the query that runs or is ready to. It may then publish the result
  // itself, without StartPublish.
  bool IsLastTask() const noexcept;
  std::weak_ptr<QueryState> WeakSelf() noexcept { return weak_from_this(); }
  // Registers an external non-blocking wait (PollBatchSource). Returns false if the query is no longer active.
  bool BeginExternalWait() noexcept;
  // Releases one external wait registered by BeginExternalWait().
  void EndExternalWait() noexcept;
  // Releases one external wait and wakes the query on an engine worker thread.
  void EndExternalWaitAndWake() noexcept;
  // Releases one external wait and fails the query asynchronously on an engine worker thread (never running
  // cancel hooks or cleanup on the calling host thread).
  void FailFromExternalWait(std::exception_ptr error) noexcept;
  // The contexts from `usual` on are only there to wait for requests to the application. A scan lets them rest while that
  // gains nothing. Comes before the query starts.
  void SetMostMemory(uint64_t bytes) noexcept { most_ = std::max(limit_, bytes); }  // See BudgetState::most. Before it starts.
  // Of a query that has begun with a small part of its memory, see SmallStart: whether that is not enough, or whether it has the whole
  // now. Then it stops, lets go of all that it has, and calls BeginAgain(). After that none of its contexts runs until it has the whole.
  // It waits for that at its old place in the queue, like a query that has not begun. If it comes to its end before, it calls
  // EndSmallStart(), and others can have all but what its rows take. That returns false if a stream has to stop for somebody: its rows
  // could stay for ever, so it lets go of them and begins again.
  bool MustBeginAgain() const noexcept;
  void BeginAgain() noexcept;
  // If it gets the whole while it tries, it goes on, because all of its contexts run already. Comes before the others begin.
  void GoOnWithTheWhole() noexcept { goes_on_ = true; }
  bool EndSmallStart() noexcept;
  bool WaitsToBeginAgain() const noexcept { return gave_back_.load(std::memory_order_acquire); }
  void SetExtra(std::size_t usual) noexcept { wanted_contexts_ = usual_contexts_ = std::min(usual, context_count_); }
  // `complete` becomes true when the caller can take the whole result. If the query has one context, that does not look
  // for a wake any more then. It lives as long as the contexts, or is null if there is no such moment. Comes before the
  // query starts.
  void SetComplete(const std::atomic<bool>* complete) noexcept { complete_ = complete; }
  void SetSnapshotMeta(std::string tag, bool visible) {
    tag_ = tag.empty() ? nullptr : std::make_shared<const std::string>(std::move(tag));
    visible_ = visible;
  }
  std::size_t UsualContexts() const noexcept { return usual_contexts_; }
  bool HasExtraContexts() const noexcept { return usual_contexts_ < context_count_; }
  // How many may read for a caller that takes the rows as they come, and may want only the first ones.
  std::size_t WantedContexts() const noexcept { return wanted_contexts_.load(std::memory_order_acquire); }
  // Twice as many as before, because the caller goes on taking rows. Only one thread at a time calls this.
  void WantMore() noexcept;
  // The caller of a stream has asked for rows and there were none, or it has got some. Only one thread at a time calls these.
  // `waits` lives as long as the query, and is true until there are rows.
  void CallerAsks(const std::atomic<bool>& waits) noexcept;
  void CallerGotRows() noexcept;
  // Whether a scan may begin with one more part of its files for a caller who may want only the first rows. A query that
  // would have one context without the extra ones begins with few. Nothing holds it back while the caller has asked and
  // there are no rows, so the caller cannot wait for something that rests.
  bool MayBeginPart() const noexcept {
    if (usual_contexts_ != 1 || !HasExtraContexts() || begun_parts_.load(std::memory_order_seq_cst) < WantedContexts()) return true;
    const auto* waits = caller_waits_.load(std::memory_order_seq_cst);
    return waits && waits->load(std::memory_order_seq_cst);
  }
  void BeginsPart() noexcept { begun_parts_.fetch_add(1, std::memory_order_seq_cst); }
  bool HasOutstandingIO(std::size_t context) const;
  // How many reads and writes a context has begun so far. Only for a context that runs.
  uint32_t BegunIO(std::size_t context) const;
  std::size_t io_threads() const noexcept;
  bool IsForkedChild() const noexcept;
  // The table of states for a regular expression, which all contexts of this query share. Only for a
  // context that runs.
  RegexTable* TableOf(const std::shared_ptr<const RegexProgram>& program) const { return regexes_.Find(program, budget_); }
  void Cancel() noexcept;
  // Request-only cancellation for token callbacks: never runs cancel hooks or cleanup inline.
  void CancelAsync() noexcept;
  // For the destructor of a stream. Cancel() and Wait() if it may wait, else Drop(): that cancels without
  // running a cancel hook in the code of the host that destroys the stream.
  bool MayWait() const noexcept;
  void Drop() noexcept;
  void Fail(std::exception_ptr error) noexcept;
  // A sink has durably published its output; later cancellations must not fail it.
  void MarkPublished() noexcept;
  // The complete result was handed off; drain without resuming producers.
  void FinishOutput() noexcept;
  bool WaitFor(std::chrono::milliseconds duration) const;
  void Wait() const;
  // For a stream, whose reader comes when it likes, or never. Comes before the query starts.
  void SetReader() noexcept;
  // The reader takes rows or waits for some. Only one thread at a time reads. Who only asks whether there are any can do that for
  // ever, and another thread can take them. So this is the last read only if it `took` rows.
  void BeginRead() noexcept;
  void EndRead(bool took) noexcept;
  // Whether the query has not begun, for want of memory, or has given some back and does not have it again. Then the thread that waits
  // for it calls LookForMemory() and comes back after LookTime(). What has given memory back may only be waiting for news from
  // outside, and nobody tells the reader if there is no memory when they come. While it reads, nothing more is given back.
  bool WaitsForMemory() const noexcept { return gave_back_.load(std::memory_order_seq_cst) || waits_.load(std::memory_order_acquire); }
  void LookForMemory() const noexcept;
  std::chrono::nanoseconds LookTime() const noexcept;
  void Export(const Buffer& buffer);
  void Export(const Batch& batch);
  // Both return the bytes that the caller holds now, without storage that it shares with others.
  uint64_t TransferOutput(const Batch& batch);
  uint64_t TransferOutput(const Table& table);
 private:
  friend struct RuntimeState;
  friend struct RuntimeAccess;
  void WakeTeam(std::size_t size) noexcept;
  enum class Whom { All, Busy, BusyOrOne };
  void WakeWaiting(Whom whom, std::size_t more = 0) noexcept;
  void WakeAll(Whom whom, std::size_t more) noexcept;
  bool WaitUntil(std::unique_lock<std::mutex>& lock, std::optional<std::chrono::steady_clock::time_point> end) const;
  enum class Phase { Admission, Active, Stopping, Finalizing, Done };
  std::shared_ptr<RuntimeState> runtime_;
  std::shared_ptr<SessionState> session_;
  uint64_t session_id_;
  uint64_t limit_, reservation_, most_ = 0;  // See BudgetState::most.
  MetadataCharge metadata_;
  Invocation prepared_;
  std::function<void()> cancel_hook_;
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<BudgetResource> context_resource_;
  std::optional<std::pmr::vector<ExecutionContext>> contexts_;
  mutable RegexTables regexes_;
  std::size_t context_count_, next_context_ = 0, finished_contexts_ = 0;
  std::size_t usual_contexts_ = context_count_;
  std::atomic<std::size_t> wanted_contexts_{context_count_};
  std::atomic<const std::atomic<bool>*> caller_waits_{nullptr};  // see CallerAsks()
  std::atomic<std::size_t> begun_parts_{0};                      // since the caller last got rows
  std::exception_ptr error_;
  std::size_t pending_ = 0;
  std::size_t external_waiting_ = 0;
  std::list<std::shared_ptr<QueryState>>::iterator registry_position_;
  QueryQueueLink cpu_link_, io_link_;
  std::size_t cpu_running_ = 0, cpu_ready_ = 0, io_ready_ = 0;
  std::size_t publisher_ = SIZE_MAX;  // the context whose I/O waits for all other tasks
  std::atomic<std::size_t> cpu_queued_{0};
  // Trying: with a small part of its memory, see RuntimeState::NextWithWork().
  enum class CpuQueue { None, Unassigned, Assigned, Trying };
  Phase phase_ = Phase::Admission;
  CpuQueue cpu_queue_ = CpuQueue::None;
  bool io_queued_ = false, has_runnable_cpu_ = false;
  // True while at least one context of this query is Ready and waiting for a CPU slot.
  std::atomic<bool> has_cpu_ready_{false};
  // Whether any CPU task runs, for a look without the lock. It fills a gap here. Further up, it would push `wake_state_`
  // off the cache line of the fields above, and each wake would touch one line more.
  std::atomic<bool> works_{false};
  // Low bit records parked contexts. Each broadcast advances the generation by two.
  std::atomic<uint64_t> wake_state_{0};
  // No context before this one is parked. It can be too low after a read, and never too high. Changes under the lock.
  std::atomic<std::size_t> first_parked_{SIZE_MAX};
  // Keep frequently updated context I/O bits off the scheduler bookkeeping line.
  alignas(64) std::atomic<uint64_t> first_io_word_{0};
  std::unique_ptr<std::atomic<uint64_t>[]> extra_io_words_;
  std::atomic<bool> extra_io_ready_{false};
  std::atomic<uint64_t>& IoWord(std::size_t index) noexcept;
  void QueueIO(std::size_t index, std::function<void()> body, bool publish);
  bool IsCancelPending() const noexcept;
  std::atomic<bool> terminal_{false};
  const std::atomic<bool>* complete_ = nullptr;  // see SetComplete()
  std::atomic<bool>* failed_reads_ = nullptr;    // see ForgiveReads()
  bool hook_needed_ = false, hook_running_ = false, hook_called_ = false, hook_on_worker_only_ = false;
  std::atomic<bool> published_{false};
  bool serial_start_;
  // Whether it has begun with a small part of its memory, now or before. Set before its contexts run, and apart from what its reader writes.
  bool tried_small_ = false;
  std::atomic<bool> waits_{false};  // In MemoryLedger::waiting. Changes under the lock.
  int64_t waits_since_ = 0;
  bool registered_ = false;
  bool has_cancel_callback_ = false;
  CancelToken cancel_token_;
  CancelCallback cancel_callback_;
  bool visible_ = true;
  bool admission_ended_ = false;
  uint64_t execution_id_ = 0;
  std::chrono::steady_clock::time_point registered_at_{};
  std::chrono::steady_clock::time_point admission_ended_at_{};
  std::shared_ptr<const std::string> tag_{};
  // Of a stream. What it gives back, and when: see RuntimeState::IsIdle.
  bool has_reader_ = false;
  bool is_open_ = false;  // In RuntimeState::open_results.
  QueryQueueLink open_link_, stop_link_;
  std::atomic<bool> gave_back_{false};  // Its contexts do not run until it has its memory again. Changes under the lock.
  bool counts_as_giver_ = false;        // In RuntimeState::givers.
  std::atomic<bool> reading_{false};
  std::atomic<int64_t> last_read_{0};
  // The thread that took rows last, and the one that waited for this query last. At first both are the one that has started it.
  std::atomic<uintptr_t> reader_{0};
  mutable std::atomic<uintptr_t> waiter_{0};
  // The fields above share cache lines on purpose, so these come last.
  // With how much it may begin if its reservation is not free, or zero if it may not, and what its contexts run then.
  uint64_t small_bytes_ = 0;
  std::shared_ptr<SmallBeginning> small_start_;
  std::shared_ptr<BudgetState> small_state_;  // While its contexts run that. Changes under the lock when none of them does.
  bool begun_small_ = false;  // And has not got the whole. In RuntimeState::small_starts.
  bool has_to_stop_ = false;  // While it tries: somebody needs its small part.
  bool goes_on_ = false;      // See GoOnWithTheWhole().
  bool begins_again_ = false;  // Waits for the whole since then. In RuntimeState::queued.
  bool counts_as_usual_ = false;  // In RuntimeState::usual_running.
};

struct SessionBinding {
  std::shared_ptr<Runtime> runtime;
  std::shared_ptr<SessionState> session;
};
struct DiagnosticsSnapshot {
  bool runtime_diagnostics = false;
  uint64_t query_memory_limit = 0;
  std::size_t cpu_threads = 0;
  std::size_t io_threads = 0;
  uint64_t memory_limit = 0;
  uint64_t kept_memory_limit = 0;
  bool spill_enabled = false;
  uint64_t max_spill_bytes = 0;
  MemoryStats memory{};
};
struct ExecutionSnapshotRow {
  uint64_t execution_id = 0;
  uint64_t session_id = 0;
  ExecutionState state = ExecutionState::Queued;
  uint64_t elapsed_ns = 0;
  uint64_t admission_wait_ns = 0;
  uint64_t memory_limit = 0;
  uint64_t reserved_bytes = 0;
  std::shared_ptr<const std::string> tag;
};
struct RuntimeAccess {
  static DiagnosticsSnapshot SnapshotDiagnostics(const SessionBinding& binding);
  static void SnapshotExecutions(const SessionBinding& binding,
                                 std::pmr::vector<ExecutionSnapshotRow>& out,
                                 bool include_tag);
  static ActiveStatements& Statements(const Session& session);
  static const SessionState* State(const Session& session) noexcept;
  // Throws if the session or its runtime is closed. The lock of the statements is held.
  static void CheckOpen(const Session& session);
  static void CheckOpen(const Runtime& runtime);
  static bool IsForkedChild(const Session& session) noexcept;
  static std::shared_ptr<MemoryLedger> Ledger(const SessionBinding&);
  static std::shared_ptr<Runtime> Make(RuntimeOptions options,
      std::unique_ptr<Executor> (*make_cpu)(std::size_t), std::unique_ptr<Executor> (*make_waiting)() = MakeWaitingThreads,
      std::unique_ptr<Executor> (*make_io)(std::size_t) = MakeThreadPool);
  // Cancels the queries that run now and waits for them, but not longer than `wait`. Returns how many
  // tasks are left, at least one for each query. The runtime stays open.
  static std::size_t CancelQueries(Runtime& runtime, std::chrono::milliseconds wait);
  static SessionBinding Bind(const Session& session);
  static void CheckProcess(const SessionBinding& binding);
  static void CheckOpen(const SessionBinding& binding);
  static void CheckExternal(const SessionBinding& binding);
  // Runs `call`, code of the host that takes rows of a query which has not ended. Until the call returns, the query
  // keeps its memory. Another query that waits for that would never begin, so CheckExternal() fails inside.
  static void GiveRows(const Session& session, const std::function<void()>& call);
  static std::size_t IoCapacity(const SessionBinding&);
  static std::size_t CpuCapacity(const SessionBinding& binding);
  // How many queries the runtime has now, those that wait for memory included.
  static std::size_t Queries(const SessionBinding& binding);
  // How often the runtime has looked at a query that waits for memory. For tests.
  static uint64_t LooksAtWaiting(const SessionBinding& binding);
  // Whether a thread from outside is handing steps to the CPU executor now, and has not finished. For a test that runs them.
  static bool HandsOverSteps(const SessionBinding& binding);
  static uint64_t MemoryLimit(const SessionBinding&, std::optional<uint64_t> override);
  // The limit of this session is the usual one, and nobody has asked for it.
  static void LetQueriesGrow(const Session& session) noexcept;
  // How much a query may ask for beyond that, or zero if somebody has set its limit.
  static uint64_t MostMemory(const SessionBinding&, std::optional<uint64_t> override);
  static std::shared_ptr<QueryState> Start(Session& session, Invocation invoke,
      std::optional<uint64_t> memory_limit = {}, std::function<void()> cancel_hook = {},
      std::size_t contexts = 1);
  static std::shared_ptr<QueryState> Start(const SessionBinding& binding, Invocation invoke,
      std::optional<uint64_t> memory_limit = {}, std::function<void()> cancel_hook = {},
      std::size_t contexts = 1, std::optional<uint64_t> reservation = {}, bool serial_start = false,
      std::shared_ptr<QueryProfiler> profiler = {}, std::size_t usual_contexts = SIZE_MAX,
      const std::atomic<bool>* complete = nullptr, uint64_t most = 0, bool has_reader = false,
      std::string tag = {}, bool visible = true, const CancelToken& cancel = {}, std::shared_ptr<SmallBeginning> small_start = {});
  // With how much of the runtime's memory a query may begin if it does not find the whole.
  static uint64_t SmallPart(const SessionBinding& binding) noexcept;
  // For tests: every query of this runtime that may begin with a small part does so, and with so many bytes, also if the whole is free.
  // And none gets the whole without beginning again.
  static void BeginSmallWith(Runtime& runtime, uint64_t bytes);
  // Runs `work` on the calling thread and on up to `helpers` CPU threads of the runtime,
  // which take turns with running queries. `work` takes its tasks from a shared counter and
  // returns when none is left. It must not throw on a helper. The caller waits only for
  // helpers that have begun, and never for a thread to come free.
  static void Share(const SessionBinding& binding, std::size_t helpers, const std::function<void()>& work);
  // The same with threads for code of the application, which can wait as long as it likes.
  static void ShareWaiting(const SessionBinding& binding, std::size_t helpers, const std::function<void()>& work);
};
}  // namespace detail
}  // namespace quixote
