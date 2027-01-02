// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <memory>
#include <memory_resource>
#include <optional>
#include <mutex>
#include <span>
#include <string>
#include <utility>
#include <unordered_map>
#include <vector>

#include "quixote/memory.h"
#include "quixote/error.h"
#include "page_heap.h"

namespace quixote::detail {

uint64_t CurrentForkEpoch() noexcept;

class QueryBudget;
struct MemoryObserver {
  virtual ~MemoryObserver() = default;
  virtual void MemoryChanged() noexcept = 0;
  // A budget of this size for work outside of a query, or null if so much is not free right now or a query waits for
  // memory. Whoever has closed it calls MemoryLedger::NotifyRelease, because a query can be waiting by then.
  virtual std::shared_ptr<QueryBudget> TryReserve(uint64_t) { return {}; }
};

// Output retains accounting, but only a weak reference to an admission observer.
struct ProfileSlot;
class SpillDirectory;
struct BudgetState;
struct MemoryLedger {
  uint64_t owner_fork_epoch = CurrentForkEpoch();
  // Only the ledger of a runtime has one. Every allocation and every free reads this pointer
  // and the epoch above, so nothing that changes often shares their cache line.
  std::unique_ptr<PageHeap> pages;
  // Whoever has added to used or held memory calls this before the memory is used, so that kept
  // pages go back first, and whoever has freed a block of the heap calls it after that.
  // `working` is what its own query uses after the change, and what the others have announced.
  void MakeRoom(uint64_t working) const noexcept {
    if (pages) pages->MakeRoom(working + held.load(std::memory_order_seq_cst));
  }
  bool IsForkedChild() const noexcept {
    return owner_fork_epoch != CurrentForkEpoch();
  }
  std::shared_ptr<SpillDirectory> spill;
  uint64_t max_spill_bytes = 0, reserved_spill_bytes = 0;
  // `optional` bytes can stay in memory. They get at most half of the room, since others may have no other way.
  void ReserveSpill(uint64_t bytes, bool optional = false);
  void FinishWrite(uint64_t reserved, uint64_t written, ProfileSlot* op = nullptr) noexcept;
  void ReleaseSpill(uint64_t bytes, ProfileSlot* op = nullptr) noexcept;
  MemoryStats stats() const;
  // What the admission of a query needs. stats() adds up all queries, which would be too much for every small one.
  struct Commitments { uint64_t held, reserved; };
  Commitments commitments() const {
    std::lock_guard lock(mutex);
    return {held.load(std::memory_order_relaxed), counters.active_reserved_bytes};
  }
  // The working memory of all queries, added up.
  uint64_t Working() const;
  // A query counts from its start until it is closed and has given all its working memory back.
  void Register(const BudgetState* budget);
  void Unregister(const BudgetState* budget) noexcept;
  void NotifyRelease() noexcept;
  alignas(64) mutable std::mutex mutex;
  MemoryStats counters;
  // What all queries have announced, at least their working memory: see BudgetState::announced. stats() adds up what they
  // really use.
  alignas(64) std::atomic<uint64_t> working_announced{0};
  // Exact with one query. With several, each claim counts for the others what they have announced. So this is not too
  // low, but it can be too high.
  alignas(64) std::atomic<uint64_t> peak_working{0};
  alignas(64) std::atomic<uint64_t> metadata_logical{0};
  // Changes under the mutex.
  alignas(64) std::atomic<uint64_t> held{0};
  std::weak_ptr<MemoryObserver> observer;
  // What all queries and results together may have, or zero if nobody has said. Set before the first query.
  uint64_t memory_limit = 0;
  // Queries that wait until there is memory for them.
  std::atomic<uint32_t> waiting{0};
  // Queries that try with a small part of their memory. They still want the whole as soon as it is free.
  std::atomic<uint32_t> trying{0};
  // Open results that nobody reads and that have given back what they did not use: how many, and what they still have. See
  // QueryBudget::GiveBack. Changes under the mutex.
  uint64_t idle_results = 0, idle_bytes = 0;
  // What open results have lent to others in this way and do not have again. They will want all of it. Changes under the mutex.
  uint64_t lent_bytes = 0;

 private:
  mutable std::mutex budgets_mutex_;
  std::vector<const BudgetState*> budgets_;
};

// A pointer that does not count itself. For a member of an object that keeps `owner` alive in
// another way. All threads count at the same place, so with many of them each count that is made
// for every buffer or batch makes the others wait.
template <class T>
std::shared_ptr<T> Borrow(const std::shared_ptr<T>& owner) noexcept {
  return {std::shared_ptr<void>{}, owner.get()};
}

class MetadataCharge {
 public:
  MetadataCharge(std::shared_ptr<MemoryLedger> ledger, uint64_t bytes);
  ~MetadataCharge();
  void Resize(uint64_t bytes);
  void Release() noexcept;
  uint64_t bytes() const noexcept { return bytes_; }
  MetadataCharge(const MetadataCharge&) = delete;
  MetadataCharge& operator=(const MetadataCharge&) = delete;
 private:
  std::shared_ptr<MemoryLedger> ledger_;
  uint64_t bytes_;
};

// How much of the runtime's memory a query gets at most that is alone and of which nobody has set the limit, in sixteenths. It
// begins with a little less than four. With eight, a second and a third one still find a quarter beside it. More would bring a query
// that is alone little, and several processes on one machine come too near to what it has.
constexpr uint64_t kMostSixteenths = 8;
// From so much memory for each thread on, or for a whole query, the engine does some things in another way. These numbers were measured
// when a query had a quarter of the runtime's memory by default. Now it has 15/64, and round settings, such as 2 GiB with 8 threads, have to
// stay on the same side.
constexpr uint64_t OfDefaultLimit(uint64_t bytes_of_a_quarter) { return bytes_of_a_quarter / 16 * 15; }

// How much spare memory this thread is reading, see BudgetState::AddSpare, if whoever takes that back has to wait for it. Until it
// is zero again, the thread must not ask for memory, except with TryAllocate. It would wait for itself if nothing is left.
inline thread_local constinit uint32_t spare_readings = 0;

// For the errors about open results: "6.1 GiB", and "3 open results hold 6.1 GiB".
std::string SizeText(uint64_t bytes);
std::string OpenResults(uint64_t results, uint64_t bytes);

class QueryProfiler;
struct BudgetState {
  virtual ~BudgetState();
  // Memory of the query that it can do without, such as what a scan has read ahead. When the query runs out of memory,
  // it calls `give_back(owner)`, on any thread. The caller can hold any lock of a stage. So that must neither allocate
  // from the budget nor take a lock under which somebody does.
  void AddSpare(void* owner, void (*give_back)(void* owner) noexcept);
  // After this, nobody calls it any more.
  void RemoveSpare(void* owner) noexcept;
  // How often a thread asked for memory in spite of `spare_readings`. That is a mistake, and a query fails for it if nothing is
  // left. Tests look here, since there is nearly always enough.
  static inline constinit std::atomic<uint64_t> asked_while_reading{0};
  // Who keeps memory and cannot use temporary files says so here. If the query runs out of memory, the error has what
  // `reason(owner, limit)` returns, whoever has asked for the last bytes. It returns nothing if the owner keeps too little
  // to matter. It is called like `give_back`, so it takes no lock.
  void AddReason(const void* owner, std::string (*reason)(const void* owner, uint64_t limit));
  void RemoveReason(const void* owner) noexcept;
  // Returns the working memory of all queries for MakeRoom, or nothing if an optional request does not fit.
  virtual std::optional<uint64_t> Reserve(uint64_t bytes, bool optional = false);
  std::optional<uint64_t> Claim(uint64_t bytes, bool optional, uint64_t& usage);
  uint64_t Available() noexcept;
  // The working memory of the query. While a claim fails, it can read too high for an instant, but never too low.
  uint64_t Used() const noexcept;
  // What the limit leaves beside that.
  uint64_t Room() const noexcept {
    const auto used = Used();
    const uint64_t all = limit.load(std::memory_order_acquire);  // After `used`, since it only rises.
    return all - std::min(all, used);
  }
  // Returns the same without these bytes.
  uint64_t ReleaseWorking(uint64_t bytes) noexcept;
  BudgetState(std::shared_ptr<MemoryLedger> ledger, uint64_t limit, uint64_t reservation, uint64_t most = 0);
  std::shared_ptr<MemoryLedger> ledger;
  // It can rise while the query runs, but never falls, so whoever has found that something fits can rely on that.
  std::atomic<uint64_t> limit;
  // How far. A query of which nobody has set the limit begins with nearly a quarter of the runtime's memory, and can get more once it
  // would have to go to disk or to fail. See AskForMore.
  const uint64_t most;
  // A stream can stay open for ever and keep what it uses. So it only gets more if its rows do not stand in the way of others: besides the
  // quarter for the next query, there has to be a sixteenth for what callers hold, and all that idle streams have lent. Set before the
  // query runs.
  bool may_stay_open = false;
  // Raises the limit by a step if nobody else needs the memory, and says whether it is higher than `seen` now. The steps are
  // small, because other processes can ask the system at the same moment: what they take shows only when they use it. Three of
  // them that use nothing yet would still get their quarter.
  // A quarter of the runtime's memory always stays for the next query. After a refusal it looks again only now and then, unless
  // the query would fail. Not under the mutex of the ledger.
  bool AskForMore(uint64_t seen, bool or_fail = false) noexcept;
  // Whether `is_short()` still holds when the query has got all that it can. For the decision to go to disk.
  template <class Short> bool StaysShort(Short&& is_short) {
    for (;;) {
      const uint64_t seen = limit.load(std::memory_order_acquire);
      if (!is_short()) return false;
      if (!AskForMore(seen)) return true;
    }
  }
  // Every allocation and every free of all threads changes this number. With many threads its cache line is what they
  // wait for, so they share nothing else: what the query uses follows from it, and the ledger hears only of large
  // changes. Grant changes and allocations compete for the same remaining bytes. A claim subtracts first and puts the
  // bytes back when too few remained, so `remaining` can read low for an instant. Read or lower it through Exact.
  alignas(64) std::atomic<uint64_t> remaining;
  // Claims between their subtraction and its result. The others wait at `settling`.
  std::atomic<uint32_t> claiming{0};
  // What the other queries take this one for when they make room for their memory. See AnnouncedFits.
  std::atomic<uint64_t> announced{0};
  // Threads mostly read these.
  alignas(64) std::atomic<bool> settling{false};
  std::atomic<bool> active{true};
  // What the query was granted. Changes under the ledger mutex and Exact, together with `remaining`.
  std::atomic<uint64_t> reservation;
  // What it has given back of that and does not have again, see QueryBudget::GiveBack. Changes like the grant.
  std::atomic<uint64_t> given_back{0};
  // The query has begun with a small part of its grant, and `given_back` is the rest. Once that is not enough it is `too_small`: see
  // QueryState::BeginAgain. Whoever asks how much is free hears of the whole, so that its steps go about their work as they would with
  // it. `begins_small` changes under the mutex of the ledger.
  std::atomic<bool> begins_small{false}, too_small{false};
  // Odd while a thread changes `announced` and the sum of the ledger, and higher after each change.
  std::atomic<uint32_t> announcements{0};
  // What the rows take that sorts have. See SortClaims.
  std::atomic<uint64_t> in_sorts{0};
  // What sorts will still ask for to order their rows, and joins for the index of their build side. Who looks for free memory
  // leaves this out.
  std::atomic<uint64_t> will_need{0};
  // How many sorts have runs on disk that they still have to read.
  std::atomic<uint64_t> sorts_on_disk{0};
  // Whether any stage has written to disk.
  std::atomic<bool> on_disk{false};
  // In the list of the ledger. A closed query leaves it when it has given all its working memory back, so that results
  // that somebody keeps do not make the list long.
  std::atomic<bool> registered{true};
  // Makes `remaining` exact for its holder: no claim is in flight and none
  // starts. Releases still add to it. Hold the ledger mutex first.
  class Exact {
   public:
    explicit Exact(BudgetState& state) noexcept;
    ~Exact();
    Exact(const Exact&) = delete;
    Exact& operator=(const Exact&) = delete;
   private:
    BudgetState& state_;
  };
  MetadataCharge metadata;

 private:
  // How much more than it uses a query announces at once. Small queries take small steps.
  static uint64_t Step(uint64_t used) noexcept { return std::clamp<uint64_t>(used / 8, 64 << 10, 16 << 20); }
  static constexpr uint64_t kSpareSteps = 2;
  bool TakeStep(uint64_t seen) noexcept;
  virtual void Grew() noexcept {}  // For the profile. Under the mutex of the ledger.
  // So much of what it has given back as the runtime has free. With the mutex of the ledger and Exact.
  uint64_t TakeBackLocked(uint64_t most) noexcept;
  void RaiseLocked(uint64_t bytes) noexcept;
  void EndIdleLocked() noexcept;
  // Whether it counts in MemoryLedger::idle_results, and with how many bytes. Under that mutex.
  bool idle_ = false;
  uint64_t idle_bytes_ = 0;
  // How much of `given_back` others can have: what it counts for in MemoryLedger::lent_bytes. A query that has begun with a small part of
  // its memory has lent nothing.
  uint64_t lent_ = 0;
  std::atomic<uint32_t> refused_{0};  // How often AskForMore got nothing since the last look.
  bool WaitForOthers() const noexcept;
  bool AnnouncedFits() const noexcept;
  void Announce() noexcept;
  // What this query and all others have announced.
  struct Announced { uint64_t own, others; };
  Announced ReadAnnounced() const noexcept;
  std::atomic<uint32_t> grant_changes_{0};  // Odd while `remaining` and `reservation` do not fit together.
  friend class QueryBudget;
  struct Spare {
    void* owner;
    void (*give_back)(void* owner) noexcept;
  };
  struct Reason {
    const void* owner;
    std::string (*reason)(const void* owner, uint64_t limit);
  };
  std::mutex spare_mutex_;  // For both.
  std::vector<Spare> spare_;
  std::vector<Reason> reasons_;
};

class QueryBudget {
 public:
  // With `if_it_fits`, it is closed from the start if this grant and what others have are more than the runtime has. A query
  // that runs can get more at any moment, so a look before does not say that.
  QueryBudget(std::shared_ptr<MemoryLedger> ledger, uint64_t limit,
              std::optional<uint64_t> reservation = {}, QueryProfiler* profiler = nullptr, uint64_t most = 0, bool if_it_fits = false);
  ~QueryBudget();
  QueryBudget(const QueryBudget&) = delete;
  QueryBudget& operator=(const QueryBudget&) = delete;
  void Close() noexcept;
  bool RestrictRemaining(uint64_t additional_bytes);
  // For an open result that nobody reads: it keeps what it uses and `additional_bytes`, and others can have the rest. None of its
  // contexts runs until TakeBack() returns true. That takes back the whole, or nothing if that is not free. With `what_is_there`,
  // it takes what there is, and the query goes on with less than it was promised. A claim then takes more as soon as it is free, or
  // fails with an error that names the open results.
  void GiveBack(uint64_t additional_bytes) noexcept;
  bool TakeBack(bool what_is_there) noexcept;
  // For a query that begins with a small part of its memory: `rest` is what it lacks. TakeRest() gives it that, if it is free, and
  // what the callers hold counts for that as for a query that has not begun. BeginAgain() leaves it only what it still uses, so that
  // TakeBack() can give it the whole. EndSmall() leaves it a little beside that for good. See BudgetState::begins_small.
  void BeginSmall(uint64_t rest) noexcept;
  bool TakeRest() noexcept;
  void StopSmall() noexcept { state_->too_small.store(true, std::memory_order_release); }  // As if that were not enough.
  void BeginAgain() noexcept;
  void EndSmall(uint64_t additional_bytes) noexcept;
  const std::shared_ptr<BudgetState>& state() const noexcept { return state_; }
 private:
  // With the mutex of the ledger and Exact. Returns how much less the query has now.
  uint64_t RestrictLocked(uint64_t additional_bytes) noexcept;
  std::shared_ptr<BudgetState> state_;
};

std::shared_ptr<std::pmr::memory_resource> NewDeleteResource() noexcept;
[[noreturn]] void ThrowSizeOverflow();
inline std::size_t CheckedSize(uint64_t bytes) {
  if constexpr (sizeof(std::size_t) < sizeof(uint64_t)) {
    if (bytes > std::numeric_limits<std::size_t>::max()) ThrowSizeOverflow();
  }
  return static_cast<std::size_t>(bytes);
}
inline std::size_t CheckedSize(uint64_t count, uint64_t width) {
  if (width != 0 && count > std::numeric_limits<std::size_t>::max() / width) ThrowSizeOverflow();
  return static_cast<std::size_t>(count * width);
}

// Unknown or overflowing bounds retain the caller's original query budget.
class WorkingBound {
 public:
  explicit WorkingBound(uint64_t limit) : limit_(limit) {}
  void Add(uint64_t count, uint64_t width = 1) {
    if (width && count > (limit_ - bytes_) / width) bytes_ = limit_;
    else bytes_ += count * width;
  }
  uint64_t bytes() const { return bytes_; }
 private:
  uint64_t limit_, bytes_ = 0;
};

// A sealed resource can outlive its query, but its containers must retain it.
// Use a separate resource for immutable batch descriptors, not query scratch.
class BudgetResource : public std::pmr::memory_resource {
 public:
  explicit BudgetResource(const std::shared_ptr<QueryBudget>& budget,
      std::shared_ptr<std::pmr::memory_resource> upstream = NewDeleteResource());
  uint64_t Export();  // as for a Buffer
  bool SameBudget(const BudgetResource& other) const noexcept { return state_ == other.state_; }
  // Memory that the query can do without: null if it is not free. Unlike allocate(), this neither throws nor asks anybody
  // to give memory back, so AddSpare's `give_back` can wait for the caller. deallocate() frees it.
  void* TryAllocate(std::size_t bytes, std::size_t alignment);
  // What is allocated through this resource right now.
  uint64_t live() const noexcept { return live_bytes_.load(std::memory_order_relaxed); }
  const std::shared_ptr<MemoryLedger>& ledger() const noexcept { return state_->ledger; }
 private:
  void* do_allocate(std::size_t bytes, std::size_t alignment) override;
  void* Take(std::size_t bytes, std::size_t alignment, bool optional);
  void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) override;
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override;
  friend class Buffer;
  std::shared_ptr<BudgetState> state_;
  std::shared_ptr<std::pmr::memory_resource> upstream_;
  MetadataCharge metadata_;
  // Contexts allocate and free through one resource at the same time, so those calls take no
  // lock. Each counts itself in, then reads closing_. Export() sets closing_, then reads the
  // counts. One of the two always sees the other. A call that meets an Export() takes mutex_.
  std::mutex mutex_;
  alignas(64) std::atomic<uint64_t> live_bytes_{0};
  std::atomic<uint32_t> allocating_{0}, releasing_{0};
  alignas(64) std::atomic<bool> closing_{false};
  bool exported_ = false;  // under mutex_
};

// allocate_shared keeps a copy of this allocator until its control block is freed.
template <class T, std::size_t AllocationBound = 0>
struct ResourceAllocator {
  using value_type = T;
  template <class U> struct rebind { using other = ResourceAllocator<U, AllocationBound>; };
  explicit ResourceAllocator(std::shared_ptr<BudgetResource> resource) : resource(std::move(resource)) {}
  template <class U>
  ResourceAllocator(const ResourceAllocator<U, AllocationBound>& other) : resource(other.resource) {}
  T* allocate(std::size_t count) {
    static_assert(!AllocationBound || sizeof(T) <= AllocationBound,
                  "shared allocation exceeds the prepared working bound");
    if constexpr (AllocationBound != 0) {
      if (count != 1) throw EngineError(ErrorCode::Internal, "unexpected shared allocation count");
    }
    return static_cast<T*>(resource->allocate(CheckedSize(count, sizeof(T)), alignof(T)));
  }
  void deallocate(T* ptr, std::size_t count) noexcept {
    resource->deallocate(ptr, count * sizeof(T), alignof(T));
  }
  template <class U>
  bool operator==(const ResourceAllocator<U, AllocationBound>& other) const noexcept { return resource == other.resource; }
  std::shared_ptr<BudgetResource> resource;
};

// Gives back what `data` has reserved beyond its size. That takes a copy, and without memory for one `data` stays as it is.
// With vector::shrink_to_fit a query on Windows would fail then: only there it lets the exception out.
template <class T>
void ShrinkIfPossible(std::pmr::vector<T>& data) {
  try {
    std::pmr::vector<T>(data, data.get_allocator()).swap(data);
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
  }
}

// While a thread has one of these, memory of the application that it lets go of stays in `kept`. The runtime has one around
// each step of a query, and frees `kept` afterwards. When the last reference to such memory goes, a release function runs,
// which is code of the application: it can wait for what other steps do, or cancel the query. In the middle of a step
// that could be under any lock, or with an error on its way that nobody knows of yet.
class ReleaseScope {
 public:
  explicit ReleaseScope(std::vector<std::shared_ptr<void>>& kept) noexcept;
  ~ReleaseScope();
  ReleaseScope(const ReleaseScope&) = delete;
  ReleaseScope& operator=(const ReleaseScope&) = delete;
  // Whether this thread keeps nothing.
  static bool Empty() noexcept;
  // Hands `owner` to the scope of this thread, if there is one.
  static void Keep(std::shared_ptr<void>& owner) noexcept;

 private:
  friend class ApplicationCall;
  ReleaseScope* const outer_;
  std::vector<std::shared_ptr<void>>& kept_;
  int in_application_ = -1;  // See ApplicationCall.
};

// Around a call of the application that can wait, such as the next read of a source. It can let go of memory of its own
// and then wait for that in the same call, so this memory goes at once. But while an exception leaves the call, a
// ReleaseScope keeps it: the query does not know of the error yet.
class ApplicationCall {
 public:
  // With false, for the part of a source or a file that is code of the engine again.
  explicit ApplicationCall(bool application = true) noexcept;
  ~ApplicationCall();
  ApplicationCall(const ApplicationCall&) = delete;
  ApplicationCall& operator=(const ApplicationCall&) = delete;

 private:
  ReleaseScope* const scope_;
  const int outer_;
};

class Allocation;

// Immutable views share one allocation owner, including its original full charge.
class Buffer {
 public:
  Buffer() = default;
  const std::byte* data() const noexcept;
  std::size_t size() const noexcept { return length_; }
  // The size of the whole allocation this view keeps alive.
  std::size_t capacity() const noexcept;
  struct Storage {
    // What is freed as a whole: an allocation of the engine, or everything that one import from outside brought along.
    const void* origin = nullptr;
    const void* data = nullptr;  // the part of it that this view keeps alive, with `bytes`
    std::size_t bytes = 0;
  };
  Storage storage() const noexcept;
  // Whether it is memory of the application. A view of it can keep much more alive, for example all columns of an Arrow table.
  bool FromApplication() const noexcept;
  // Whether another view keeps the same allocation alive too.
  bool shared() const noexcept { return owner_.use_count() > 1; }
  bool ChargedTo(const QueryBudget& budget) const noexcept;
  bool ChargedTo(const BudgetResource& resource) const noexcept;  // to the budget of the resource
  Buffer Slice(std::size_t offset, std::size_t length) const;
  // Detach a view from a larger allocation before retaining it by visible size.
  void Compact(const std::shared_ptr<QueryBudget>& budget);
  // Moves the allocation from the working memory of its query to what the caller holds. Returns its bytes, or 0 if
  // it was there already or came from outside.
  uint64_t Export() const;
  Buffer ImportInto(const std::shared_ptr<MemoryLedger>& ledger,
                    std::pmr::unordered_map<const void*, Buffer>& owners) const;
  static Buffer Copy(const std::shared_ptr<QueryBudget>& budget,
                     std::span<const std::byte> source);
  static Buffer Import(std::shared_ptr<MemoryLedger> ledger,
                       std::shared_ptr<void> owner, std::span<const std::byte> bytes);
  // Identity and full declared extent for a foreign logical import, not physical capacity.
  std::pair<const void*, std::size_t> ForeignOwner(const MemoryLedger* target) const noexcept;
 private:
  friend class MutableBuffer;
  Buffer(std::shared_ptr<Allocation> owner, std::size_t offset, std::size_t length);
  std::shared_ptr<Allocation> owner_;
  std::size_t offset_ = 0;
  std::size_t length_ = 0;
};

class MutableBuffer {
 public:
  MutableBuffer() = default;
  MutableBuffer(MutableBuffer&&) noexcept = default;
  MutableBuffer& operator=(MutableBuffer&&) noexcept = default;
  MutableBuffer(const MutableBuffer&) = delete;
  MutableBuffer& operator=(const MutableBuffer&) = delete;
  static MutableBuffer Allocate(const std::shared_ptr<QueryBudget>& budget,
      std::size_t bytes, std::size_t alignment = 64,
      std::shared_ptr<std::pmr::memory_resource> upstream = NewDeleteResource());
  // Consume an exclusive, unexported allocation from this active budget.
  // Failure leaves the view unchanged; success restores the full capacity.
  static MutableBuffer TryReuse(const std::shared_ptr<QueryBudget>& budget,
      Buffer& buffer, std::size_t min_bytes);
  std::byte* data() noexcept;
  std::size_t size() const noexcept;
  Buffer Freeze() &&;
 private:
  explicit MutableBuffer(std::shared_ptr<Allocation> owner);
  std::shared_ptr<Allocation> owner_;
};

}  // namespace quixote::detail
