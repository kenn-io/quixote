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
#include <utility>
#include <unordered_map>
#ifndef _WIN32
#include <sys/types.h>
#include <unistd.h>
#endif

#include "quixote/memory.h"
#include "quixote/error.h"
#include "kept_files.h"
#include "page_heap.h"

namespace quixote::detail {

uint64_t CurrentForkEpoch() noexcept;

struct MemoryObserver {
  virtual ~MemoryObserver() = default;
  virtual void MemoryChanged() noexcept = 0;
};

// Output retains accounting, but only a weak reference to an admission observer.
struct ProfileSlot;
class SpillDirectory;
struct MemoryLedger {
  uint64_t owner_fork_epoch = CurrentForkEpoch();
#ifndef _WIN32
  pid_t owner_pid = getpid();
#endif
  // Only the ledger of a runtime has one. Every allocation and every free reads this pointer
  // and the epoch above, so nothing that changes often shares their cache line.
  std::unique_ptr<PageHeap> pages;
  uint64_t memory_limit = UINT64_MAX;  // For used, held and kept memory. Set before the first use.
  // Whoever has added to used or held memory calls this before the memory is used, so that kept
  // pages go back first, and then what tables keep about their files. Whoever has freed a block
  // of the heap calls it after that.
  // `working` is what `working_live` was right after the change. The last one to change it sees
  // what all others have added. Do not read it again for this: every allocation changes it, so
  // with many threads each more reading moves its cache line once more and slows all of them.
  void MakeRoom(uint64_t working) noexcept {
    const auto files = kept_files.bytes();
    if (!pages && !files) return;
    const auto others = working + held.load(std::memory_order_seq_cst);
    if (pages) pages->MakeRoom(others + files);
    if (files && others + files > memory_limit) kept_files.Trim(memory_limit - std::min(others, memory_limit));
  }
  // The most that tables may keep about their files now.
  uint64_t RoomForFiles() const noexcept {
    const auto others = working_live.load(std::memory_order_relaxed) + held.load(std::memory_order_relaxed);
    return std::min(KeptFiles::kMostBytes, memory_limit - std::min(others, memory_limit));
  }
  bool IsForkedChild() const noexcept {
    return owner_fork_epoch != CurrentForkEpoch();
  }
  bool IsForkedChildChecked() const noexcept {
#ifndef _WIN32
    return owner_fork_epoch != CurrentForkEpoch() || getpid() != owner_pid;
#else
    return false;
#endif
  }
  std::shared_ptr<SpillDirectory> spill;
  uint64_t max_spill_bytes = 0, reserved_spill_bytes = 0;
  void ReserveSpill(uint64_t bytes);
  void FinishWrite(uint64_t reserved, uint64_t written, ProfileSlot* op = nullptr) noexcept;
  void ReleaseSpill(uint64_t bytes, ProfileSlot* op = nullptr) noexcept;
  MemoryStats stats() const;
  void NotifyRelease() noexcept;
  alignas(64) mutable std::mutex mutex;
  MemoryStats counters;
  alignas(64) std::atomic<uint64_t> working_live{0};
  alignas(64) std::atomic<uint64_t> peak_working{0};
  alignas(64) std::atomic<uint64_t> metadata_logical{0};
  // Changes under the mutex.
  alignas(64) std::atomic<uint64_t> held{0};
  std::weak_ptr<MemoryObserver> observer;
  alignas(64) KeptFiles kept_files;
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
  MetadataCharge(const MetadataCharge&) = delete;
  MetadataCharge& operator=(const MetadataCharge&) = delete;
 private:
  std::shared_ptr<MemoryLedger> ledger_;
  uint64_t bytes_;
};

class QueryProfiler;
struct BudgetState {
  virtual ~BudgetState() = default;
  // Returns the working bytes of all queries with these, or nothing if an optional request does not fit.
  virtual std::optional<uint64_t> Reserve(uint64_t bytes, bool optional = false);
  std::optional<uint64_t> Claim(uint64_t bytes, bool optional, uint64_t& usage);
  uint64_t Available() noexcept;
  // Returns the working bytes of all queries without these.
  uint64_t ReleaseWorking(uint64_t bytes) noexcept;
  BudgetState(std::shared_ptr<MemoryLedger> ledger, uint64_t limit, uint64_t reservation);
  std::shared_ptr<MemoryLedger> ledger;
  const uint64_t limit;
  // Grant changes and allocations compete for the same remaining bytes. A
  // claim subtracts first and puts the bytes back when too few remained, so
  // `remaining` can read low for an instant. Read or lower it through Exact.
  alignas(64) std::atomic<uint64_t> remaining, used{0};
  // Claims between their subtraction and its result, and a request that new ones wait.
  std::atomic<uint32_t> claiming{0};
  alignas(64) std::atomic<bool> settling{false};
  std::atomic<bool> active{true};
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
  uint64_t reservation;
  MetadataCharge metadata;
};

class QueryBudget {
 public:
  QueryBudget(std::shared_ptr<MemoryLedger> ledger, uint64_t limit,
              std::optional<uint64_t> reservation = {}, QueryProfiler* profiler = nullptr);
  ~QueryBudget();
  QueryBudget(const QueryBudget&) = delete;
  QueryBudget& operator=(const QueryBudget&) = delete;
  void Close() noexcept;
  bool RestrictRemaining(uint64_t additional_bytes);
  const std::shared_ptr<BudgetState>& state() const noexcept { return state_; }
 private:
  std::shared_ptr<BudgetState> state_;
};

std::shared_ptr<std::pmr::memory_resource> NewDeleteResource() noexcept;
std::size_t CheckedSize(std::size_t count, std::size_t width);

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
  void Export();
  const std::shared_ptr<MemoryLedger>& ledger() const noexcept { return state_->ledger; }
 private:
  void* do_allocate(std::size_t bytes, std::size_t alignment) override;
  void do_deallocate(void* ptr, std::size_t bytes, std::size_t alignment) override;
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override;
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

class Allocation;

// Immutable views share one allocation owner, including its original full charge.
class Buffer {
 public:
  Buffer() = default;
  const std::byte* data() const noexcept;
  std::size_t size() const noexcept { return length_; }
  // The size of the whole allocation this view keeps alive.
  std::size_t capacity() const noexcept;
  bool ChargedTo(const QueryBudget& budget) const noexcept;
  Buffer Slice(std::size_t offset, std::size_t length) const;
  // Detach a view from a larger allocation before retaining it by visible size.
  void Compact(const std::shared_ptr<QueryBudget>& budget);
  void Export() const;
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
