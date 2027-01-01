// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <thread>
#include <utility>
#include <vector>

#if defined(__SANITIZE_ADDRESS__)
#define QUIXOTE_ADDRESS_SANITIZER 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define QUIXOTE_ADDRESS_SANITIZER 1
#endif
#endif

namespace quixote::detail {

// Memory that queries have freed and that stays with the runtime for a while.
// The system would clear and map its pages again for the next query. Freed space
// joins its neighbours, so what one query leaves serves requests of any size.
//
// No query budget counts what is kept, so no query spills, waits or fails
// because of it. The memory ledger instead makes room whenever used and held
// memory grow, and after each block that is freed. So what is kept never takes
// the sum of the three above the runtime's memory limit.
//
// Other processes need memory too. So no more is kept than the system still has free.
class PageHeap {
 public:
  // Smaller requests are left to the C++ allocator, which reuses them well.
  static constexpr std::size_t kSmallest = 64 << 10, kPage = 4096;
  static constexpr uint64_t kLargestDefault = uint64_t{8} << 30;
  static constexpr std::size_t kShared = 1 << 20;
  // The heap gives everything back once this many ticks in a row saw no request since the tick before.
  static constexpr unsigned kQuietTicks = 4;
  // While there are requests, it gives back what was left over all the time during this many ticks. That is longer, because a large
  // query that comes every few seconds would otherwise get all of its pages from the system again, and need a fifth more CPU time.
  static constexpr unsigned kSpareTicks = 20;
  // It asks how much the system has free at each tick. Between two ticks queries can free some GB, so it also asks once they
  // have freed half of what was free beyond the kept memory at the last answer, and at least so many bytes. A question can
  // take milliseconds: for a group with a limit the kernel first adds up the counts of all processors.
  static constexpr int64_t kAskAfter = 64 << 20;
#if defined(QUIXOTE_ADDRESS_SANITIZER)
  static constexpr bool kSanitized = true;
#else
  static constexpr bool kSanitized = false;
#endif

  struct Options {
    uint64_t cap = 0;           // The most to keep.
    uint64_t memory_limit = 0;  // For used, held and kept memory together.
    std::size_t threads = 1;
    // Zero leaves it to the caller to call Tick.
    std::chrono::milliseconds idle{2000};
  };
  // A quarter of the limit and at most 8 GiB. With less than 16 to 32 MiB for each thread,
  // blocks go back to the system all the time, and that costs more than it saves. So many
  // threads with little memory would be faster with more. But then a process in a small
  // container comes too close to its limit, because not all of its memory is counted. Zero,
  // which is off, under the address sanitizer, which finds a use after free only while
  // nobody reuses the memory, and the C++ allocator sees to that.
  static uint64_t DefaultCap(uint64_t memory_limit) noexcept;
  // Nothing if `cap` is too small for one block, or if this system or process cannot reserve
  // the address space or give back single pages. Everything then works without the heap.
  static std::unique_ptr<PageHeap> Make(const Options& options);
  ~PageHeap();
  PageHeap(const PageHeap&) = delete;
  PageHeap& operator=(const PageHeap&) = delete;

  static bool Serves(std::size_t bytes, std::size_t alignment) noexcept {
    return bytes >= kSmallest && alignment <= kPage;
  }
  struct Block {
    void* data = nullptr;
    bool fresh = false;  // The system still has to map its pages.
  };
  // No data if the address space is used up. The caller has already claimed the
  // bytes, and makes room before it uses the block.
  Block Allocate(std::size_t bytes);
  bool Owns(const void* data) const noexcept {
    const auto at = reinterpret_cast<uintptr_t>(data);
    return at >= begin_ && at < end_;
  }
  // The caller still counts the bytes as used or held. It takes them off next and then makes
  // room: whole pages are a little more than the bytes, and used and held memory may already
  // exceed the limit on their own.
  void Free(void* data, std::size_t bytes) noexcept;
  // Gives pages back until what is kept fits beside `others` bytes of used and held memory, and
  // waits for other threads that are already giving back a part of it. The caller reads `others`
  // before the call: a thread that frees a block adds it here before it takes it off there.
  void MakeRoom(uint64_t others) noexcept {
    if (kept() > Room(others)) MakeRoomSlow(others);
  }
  // Gives everything back, and from now on each block when it is freed. The heap's thread has ended.
  void Close() noexcept;
  // Called at even intervals. Returns whether nothing is kept any more.
  bool Tick() noexcept;
  // Pages count until the system has them. This order of reading misses none that is on its way.
  uint64_t kept() const noexcept {
    const auto stored = stored_.load(std::memory_order_seq_cst), returned = returned_.load(std::memory_order_seq_cst);
    return stored + (leaving_.load(std::memory_order_seq_cst) - returned);
  }
  // First bytes of each shard stay on 4 KiB pages so small queries never round up to 2 MiB.
  // Once a shard grows past this floor (and the heap cap is at least kShardLargePageMinCap),
  // shard space asks for MADV_HUGEPAGE in aligned 8 to 16 MiB chunks, with at most one record
  // per address range and re-advising when reused space from `empty` grows past the floor.
  static constexpr std::size_t kShardLargePageFloor = std::size_t{8} << 20;
  static constexpr std::size_t kShardLargePageStep = std::size_t{8} << 20;
  static constexpr std::size_t kShardLargePageMaxStep = std::size_t{16} << 20;
  static constexpr uint64_t kShardLargePageMinCap = uint64_t{32} << 20;
  bool UsesShardLargePages() const noexcept { return shard_large_pages_; }
  uint64_t cap() const noexcept { return cap_; }

 private:
  // Free space of one kind. Neighbours are always joined.
  struct Extents {
    std::map<uintptr_t, std::size_t> by_address;
    std::set<std::pair<std::size_t, uintptr_t>> by_size;
    uint64_t total = 0, least = 0;  // The bytes in all of them now, and the least since the last tick.
    void Add(uintptr_t at, std::size_t bytes);
    uintptr_t Take(std::size_t bytes) noexcept;  // The best fit, or zero.
    std::pair<uintptr_t, std::size_t> TakeUpTo(std::size_t most) noexcept;
    std::size_t Largest() const noexcept { return by_size.empty() ? 0 : std::prev(by_size.end())->first; }
  };
  // Each thread has one part of the address space, and usually no other active thread has the
  // same one. A buffer comes from there or from fresh pages, never from another part: otherwise
  // the other thread lacks it, takes one elsewhere as well, and soon the buffers go round. Each
  // thread of a scan then used 9 MiB in turn where 1.4 MiB were in use, and took up to 22% more
  // cycles for the same instructions. Requests from kShared up, such as the tables of a
  // grouping, take kept memory wherever it is. The threads that need them change from query to
  // query.
  struct alignas(64) Shard {
    std::mutex mutex;
    uintptr_t start = 0, next = 0, end = 0;  // Space that was never used.
    uintptr_t huge_end = 0;                  // High-water mark of shard space considered for MADV_HUGEPAGE.
    std::size_t huge_step = kShardLargePageStep;
    std::size_t empty_reused = 0;            // Bytes reused from `empty` since the last re-advise attempt.
    uint64_t shrink_epoch = 0;               // Bumped whenever pages are returned to the OS from this shard.
    std::size_t huge_busy = 0;               // In-flight RequestLargePages / ReleaseLargePages calls on this shard.
    std::vector<std::pair<uintptr_t, std::size_t>> huge_ranges;  // Disjoint advised [begin, length) chunks.
    Extents kept, empty;          // With and without pages.
    std::atomic<uint64_t> uses{0};
    // What was left over all the time between two ticks, for the last few. Only Tick uses it.
    std::array<uint64_t, kSpareTicks> spare{};
    // The largest kept extent, so that a search in other parts passes this one by.
    alignas(64) std::atomic<std::size_t> largest{0};
  };
  // Runs only while something is kept.
  struct Watcher {
    explicit Watcher(std::chrono::milliseconds interval) : interval(interval) {}
    const std::chrono::milliseconds interval;
    std::mutex mutex;
    std::condition_variable changed;
    std::atomic<bool> running{false};
    std::thread thread;
    std::once_flag stopped;
  };
  static constexpr uint64_t kAnyUse = std::numeric_limits<uint64_t>::max();
  PageHeap(const Options& options, uintptr_t begin, std::size_t shards, std::size_t shard_bytes);
  bool Forked() const noexcept;
  static void NoteLargest(Shard& shard) noexcept;
  // Gives back pages that leaving_ counts.
  void Return(uintptr_t at, std::size_t bytes) noexcept;
  void MakeRoomSlow(uint64_t others) noexcept;
  uint64_t Room(uint64_t others) const noexcept { return memory_limit_ - std::min(memory_limit_, others); }
  std::size_t Home() const noexcept;
  Shard& ShardOf(uintptr_t at) noexcept { return shards_[(at - begin_) / shard_bytes_]; }
  uint64_t Uses() const noexcept;
  // Gives back one piece of this part: at most `most` bytes, rounded to pages, and only what is beyond `keep`. Returns how many bytes it had.
  uint64_t ShrinkPart(Shard& shard, uint64_t keep, uint64_t most) noexcept;
  // If more is kept than the system has free, gives back half of the difference. Several processes that do so share what is left.
  void YieldToOthers() noexcept;
  // Stops early if the heap is used again after `uses`.
  void Shrink(uint64_t most, uint64_t uses = kAnyUse) noexcept;
  void Watch() noexcept;
  void StopWatching() noexcept;
  void Run() noexcept;

  void FinishHugeAdvise(Shard& shard, uintptr_t from, std::size_t length, uint64_t epoch) noexcept;
  void ReleaseOverlappingHuge(Shard& shard, uintptr_t at, std::size_t bytes) noexcept;
  void ReleaseAllHuge(bool unadvise) noexcept;

  const uint64_t cap_, memory_limit_;
  const uintptr_t begin_, end_;
  const std::size_t shard_count_, shard_bytes_;
  const uint64_t fork_epoch_;
  const bool shard_large_pages_;
  std::unique_ptr<Shard[]> shards_;
  alignas(64) std::atomic<uint64_t> stored_{0};  // In the parts now.
  std::atomic<int64_t> until_question_{kAskAfter};  // The bytes that may still come before the next one.
  // All bytes that ever left the parts for the system, counted before they leave stored_, and
  // all that the system has. The two only grow. Their difference is on its way.
  alignas(64) std::atomic<uint64_t> leaving_{0};
  std::atomic<uint64_t> returned_{0};
  alignas(64) std::atomic<bool> closed_{false};
  uint64_t seen_uses_ = 0;  // Only Tick reads and writes these three.
  unsigned quiet_ = 0, ticks_ = 0;
  std::unique_ptr<Watcher> watch_;
};

}  // namespace quixote::detail
