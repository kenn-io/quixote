// SPDX-License-Identifier: MIT
#include "page_heap.h"

#include <bit>
#include <cerrno>
#include <cstdlib>
#if defined(__linux__)
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <unistd.h>
#endif
#if defined(QUIXOTE_ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

#include "host_defaults.h"
#include "large_pages.h"
#include "memory.h"

namespace quixote::detail {
namespace {
// Under the address sanitizer a page behind each block stays invalid.
constexpr std::size_t kGuard = PageHeap::kSanitized ? PageHeap::kPage : 0;
// One call to the system gives back at most this much, so that no thread waits long for it.
constexpr std::size_t kPiece = std::size_t{16} << 20;
constexpr uint64_t kSlack = uint64_t{16} << 20;
constexpr std::size_t kMostShards = 128;
// The limit becomes twice this. glibc learns nothing from blocks above 32 MiB.
[[maybe_unused]] constexpr std::size_t kTaught = std::size_t{4} << 20;
constexpr uint64_t kAddressSpace = uint64_t{1} << 45;

// Below a limit, so that the next caller finds room without a call to the system.
constexpr uint64_t WithSlack(uint64_t most) { return most - std::min(most / 8, kSlack); }

constexpr std::size_t Pages(std::size_t bytes) {
  return (bytes + kGuard + PageHeap::kPage - 1) & ~(PageHeap::kPage - 1);
}
void Forbid([[maybe_unused]] uintptr_t at, [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(QUIXOTE_ADDRESS_SANITIZER)
  __asan_poison_memory_region(reinterpret_cast<void*>(at), bytes);
#endif
}
void Allow([[maybe_unused]] uintptr_t at, [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(QUIXOTE_ADDRESS_SANITIZER)
  __asan_unpoison_memory_region(reinterpret_cast<void*>(at), bytes);
#endif
}
void GiveBack([[maybe_unused]] uintptr_t at, [[maybe_unused]] std::size_t bytes) noexcept {
#if defined(__linux__)
  const int saved = errno;
  (void)::madvise(reinterpret_cast<void*>(at), bytes, MADV_DONTNEED);
  errno = saved;
#endif
}
// glibc returns the free end of its own memory to the system beyond a limit of 128 KiB. It
// raises the limit when a program frees a large block, which every query did before its blocks
// came from here. At the first limit it returned what the planner had freed, such as the
// contents of a Parquet footer, and each query mapped several MiB again on one thread. So
// show it one large block. A limit that the program itself has set stays.
void RaiseTrimLimit() noexcept {
#if defined(__GLIBC__)
  void* volatile block = std::malloc(kTaught);  // The compiler may drop the pair without volatile.
  std::free(block);
#endif
}
}  // namespace

namespace {
// Pages go back in other ways elsewhere, which nobody has measured yet.
bool GivesBackSinglePages() noexcept {
#if defined(__linux__) && __SIZEOF_POINTER__ == 8
  return ::sysconf(_SC_PAGESIZE) == long{PageHeap::kPage};
#else
  return false;
#endif
}
// Whether reserving addresses is free. It is not where the process has a limit for them, or
// where the system counts every mapping as used memory, whatever its flags say.
bool AddressesAreFree() noexcept {
#if defined(__linux__)
  rlimit space{};
  if (::getrlimit(RLIMIT_AS, &space) != 0 || space.rlim_cur != RLIM_INFINITY) return false;
  char mode = '0';
  if (const int file = ::open("/proc/sys/vm/overcommit_memory", O_RDONLY | O_CLOEXEC); file >= 0) {
    if (::read(file, &mode, 1) != 1) mode = '0';
    ::close(file);
  }
  return mode != '2';
#else
  return false;
#endif
}
}  // namespace

// Changes nothing if it cannot allocate.
void PageHeap::Extents::Add(uintptr_t at, std::size_t bytes) {
  const auto after = by_address.lower_bound(at);
  const auto before = after == by_address.begin() ? by_address.end() : std::prev(after);
  const bool joins_after = after != by_address.end() && after->first == at + bytes;
  const bool joins_before = before != by_address.end() && before->first + before->second == at;
  const auto begin = joins_before ? before->first : at;
  const auto size = bytes + (joins_before ? before->second : 0) + (joins_after ? after->second : 0);
  if (!joins_before && !joins_after) {
    const auto entry = by_size.emplace(size, begin).first;
    try { by_address.emplace_hint(after, at, bytes); }
    catch (...) { by_size.erase(entry); throw; }
    total += bytes;
    return;
  }
  total += bytes;
  // The nodes of a neighbour serve the joined space, so nothing is allocated under the lock.
  const auto& neighbour = joins_before ? *before : *after;
  auto by_size_node = by_size.extract(std::pair{neighbour.second, neighbour.first});
  if (joins_before && joins_after) by_size.erase(std::pair{after->second, after->first});
  by_size_node.value() = {size, begin};
  by_size.insert(std::move(by_size_node));
  if (joins_before) {
    before->second = size;
    if (joins_after) by_address.erase(after);
  } else {
    auto node = by_address.extract(after);
    node.key() = begin;
    node.mapped() = size;
    by_address.insert(std::move(node));
  }
}

uintptr_t PageHeap::Extents::Take(std::size_t bytes) noexcept {
  const auto fit = by_size.lower_bound({bytes, 0});
  if (fit == by_size.end()) return 0;
  total -= bytes;
  least = std::min(least, total);
  const auto [size, at] = *fit;
  if (size == bytes) {
    by_address.erase(at);
    by_size.erase(fit);
    return at;
  }
  // The rest keeps the two nodes, so nothing is allocated.
  auto by_size_node = by_size.extract(fit);
  by_size_node.value() = {size - bytes, at + bytes};
  by_size.insert(std::move(by_size_node));
  auto by_address_node = by_address.extract(at);
  by_address_node.key() = at + bytes;
  by_address_node.mapped() = size - bytes;
  by_address.insert(std::move(by_address_node));
  return at;
}

std::pair<uintptr_t, std::size_t> PageHeap::Extents::TakeUpTo(std::size_t most) noexcept {
  const auto bytes = std::min(Largest(), most);
  if (!bytes) return {};
  return {Take(bytes), bytes};
}

uint64_t PageHeap::DefaultCap(uint64_t memory_limit) noexcept {
  if (kSanitized || !GivesBackSinglePages()) return 0;
  return std::min(memory_limit / 4, kLargestDefault);
}

std::unique_ptr<PageHeap> PageHeap::Make(const Options& options) {
#if defined(__linux__)
  if (options.cap < kSmallest || !GivesBackSinglePages() || !AddressesAreFree()) return nullptr;
  // More than threads: those of the I/O pool and of the caller ask for memory too.
  const auto shards = std::min(kMostShards, 2 * std::bit_ceil(std::clamp<std::size_t>(options.threads, 1, kMostShards)));
  // Twice the limit for each: a thread can then fill the budget from its own part, also when
  // the space of earlier queries lies in pieces.
  const uint64_t wanted = std::max<uint64_t>(uint64_t{1} << 30, std::min(options.memory_limit, kAddressSpace) * 2);
  const auto shard_bytes = static_cast<std::size_t>(std::min(kAddressSpace / shards, wanted)) & ~(kLargePage - 1);
  void* space = ::mmap(nullptr, shards * shard_bytes, PROT_READ | PROT_WRITE,
                       MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (space == MAP_FAILED) return nullptr;
  // If the program crashes, the kernel writes a whole mapping into the dump as soon as one page of it is in use, and zeros for
  // the others. Here that can be TiB. To a program that takes the dumps, as most systems have one, it goes at a few seconds for
  // each GiB, and the crashed process stays until then.
  (void)::madvise(space, shards * shard_bytes, MADV_DONTDUMP);
  RaiseTrimLimit();
  try {
    return std::unique_ptr<PageHeap>(new PageHeap(options, reinterpret_cast<uintptr_t>(space), shards, shard_bytes));
  } catch (...) {
    ::munmap(space, shards * shard_bytes);
    throw;
  }
#else
  (void)options;
  return nullptr;
#endif
}

PageHeap::PageHeap(const Options& options, uintptr_t begin, std::size_t shards, std::size_t shard_bytes)
    : cap_(options.cap), memory_limit_(options.memory_limit), begin_(begin), end_(begin + shards * shard_bytes),
      shard_count_(shards), shard_bytes_(shard_bytes), fork_epoch_(CurrentForkEpoch()),
      shard_large_pages_(!kSanitized &&
                         cap_ >= std::max<uint64_t>(kShardLargePageMinCap, uint64_t{shards} * kLargePage) &&
                         LargePagesAvailable()),
      shards_(std::make_unique<Shard[]>(shards)),
      watch_(options.idle.count() ? std::make_unique<Watcher>(options.idle / kQuietTicks) : nullptr) {
  for (std::size_t i = 0; i < shards; ++i) {
    shards_[i].start = shards_[i].next = begin + i * shard_bytes;
    shards_[i].end = shards_[i].start + shard_bytes;
  }
}

PageHeap::~PageHeap() {
  if (Forked()) {
    // The child has no such thread. Threads of the parent may have held these locks at the fork
    // and may have been changing the lists, so the child can only leave them alone.
    (void)watch_.release();
    (void)shards_.release();
    return;
  }
  closed_.store(true, std::memory_order_seq_cst);
  StopWatching();
  ReleaseAllHuge(false);
#if defined(__linux__)
  for (std::size_t i = 0; i < shard_count_; ++i) {
    const auto begin = begin_ + i * shard_bytes_;
    Allow(begin, shards_[i].next - begin);
  }
  ::munmap(reinterpret_cast<void*>(begin_), end_ - begin_);
#endif
}

bool PageHeap::Forked() const noexcept { return fork_epoch_ != CurrentForkEpoch(); }

std::size_t PageHeap::Home() const noexcept {
  static std::atomic<std::size_t> threads{0};
  thread_local const auto thread = threads.fetch_add(1, std::memory_order_relaxed);
  return thread % shard_count_;
}

void PageHeap::NoteLargest(Shard& shard) noexcept {
  // Other threads read this line, so write it only if it changes.
  const auto largest = shard.kept.Largest();
  if (shard.largest.load(std::memory_order_relaxed) != largest) shard.largest.store(largest, std::memory_order_relaxed);
}

PageHeap::Block PageHeap::Allocate(std::size_t bytes) {
  if (bytes > shard_bytes_ - kPage - kGuard || Forked()) return {};
  const auto size = Pages(bytes);
  const auto home = Home();
  if (stored_.load(std::memory_order_relaxed) >= size) {
    const auto shards = bytes < kShared ? 1 : shard_count_;
    for (std::size_t i = 0; i < shards; ++i) {
      auto& shard = shards_[(home + i) % shard_count_];
      if (shard.largest.load(std::memory_order_relaxed) < size) continue;
      std::unique_lock lock(shard.mutex, std::defer_lock);
      if (i == 0) lock.lock();
      else if (!lock.try_lock()) continue;
      const auto at = shard.kept.Take(size);
      if (!at) continue;
      NoteLargest(shard);
      shard.uses.fetch_add(1, std::memory_order_relaxed);
      stored_.fetch_sub(size, std::memory_order_seq_cst);
      lock.unlock();
      Allow(at, bytes);
      return {reinterpret_cast<void*>(at), false};
    }
  }
  auto& shard = shards_[home];
  uintptr_t at;
  uintptr_t advise_from = 0;
  std::size_t advise_want = 0;
  uint64_t advise_epoch = 0;
  {
    std::lock_guard lock(shard.mutex);
    shard.uses.fetch_add(1, std::memory_order_relaxed);
    constexpr uintptr_t kHugePage = static_cast<uintptr_t>(kLargePage);
    constexpr std::size_t kHugePageBytes = static_cast<std::size_t>(kLargePage);
    constexpr std::size_t kLargeFromBytes = static_cast<std::size_t>(kLargePagesFrom);
    const auto trim_against_recorded = [&](uintptr_t from, std::size_t want) -> std::size_t {
      for (const auto [r_from, r_len] : shard.huge_ranges) {
        if (r_from <= from && r_from + r_len > from) return 0;
        if (r_from > from && r_from < from + want) want = static_cast<std::size_t>(r_from - from);
      }
      return want & ~(kHugePageBytes - 1);
    };
    const uintptr_t start_aligned = (shard.start + kHugePage - 1) & ~(kHugePage - 1);
    const uintptr_t floor_end = (shard.start + kShardLargePageFloor + kHugePage - 1) & ~(kHugePage - 1);
    const uintptr_t limit = shard.end & ~(kHugePage - 1);
    at = shard.empty.Take(size);
    if (!at) {
      if (shard.end - shard.next < size) return {};
      at = std::exchange(shard.next, shard.next + size);
      Forbid(at, size);
      if (shard_large_pages_ && shard.huge_busy == 0 && at + size > shard.huge_end &&
          (at + size > shard.start + kShardLargePageFloor || size >= kLargeFromBytes)) {
        const uintptr_t base = size >= kLargeFromBytes ? start_aligned : floor_end;
        const uintptr_t from = std::max(shard.huge_end, base);
        if (at + size > from && from < limit) {
          const std::size_t need = static_cast<std::size_t>(((at + size + kHugePage - 1) & ~(kHugePage - 1)) - from);
          const std::size_t raw =
              std::min<std::size_t>(std::max(shard.huge_step, need), static_cast<std::size_t>(limit - from));
          const std::size_t want = trim_against_recorded(from, raw);
          if (want >= kHugePageBytes) {
            advise_from = from;
            advise_want = want;
            advise_epoch = shard.shrink_epoch;
            ++shard.huge_busy;
            shard.huge_end = std::max<uintptr_t>(shard.huge_end, from + want);
            shard.huge_step = std::min(shard.huge_step * 2, kShardLargePageMaxStep);
          }
        }
      }
    } else if (shard_large_pages_ && shard.huge_busy == 0) {
      shard.empty_reused += size;
      if (size >= kLargeFromBytes || shard.empty_reused >= kShardLargePageStep) {
        const uintptr_t base = size >= kLargeFromBytes ? start_aligned : floor_end;
        uintptr_t from = 0;
        std::size_t raw = 0;
        if (at >= base) {
          const uintptr_t slot = base + ((at - base) / kShardLargePageStep) * kShardLargePageStep;
          from = slot;
          const uintptr_t end_need = std::max<uintptr_t>(
              slot + kShardLargePageStep, (at + size + kHugePage - 1) & ~(kHugePage - 1));
          const uintptr_t cap_end = std::min<uintptr_t>(limit, (shard.next + kHugePage - 1) & ~(kHugePage - 1));
          if (cap_end > from)
            raw = std::min<std::size_t>(static_cast<std::size_t>(end_need - from),
                                        static_cast<std::size_t>(cap_end - from));
        } else if (size >= kLargeFromBytes) {
          const uintptr_t up = (at + kHugePage - 1) & ~(kHugePage - 1);
          const uintptr_t down = (at + size) & ~(kHugePage - 1);
          if (down > up) {
            from = up;
            raw = static_cast<std::size_t>(down - up);
          }
        }
        const std::size_t want = raw >= kHugePageBytes ? trim_against_recorded(from, raw) : 0;
        if (want >= kHugePageBytes) {
          advise_from = from;
          advise_want = want;
          advise_epoch = shard.shrink_epoch;
          ++shard.huge_busy;
          shard.empty_reused = 0;
          shard.huge_end = std::max<uintptr_t>(shard.huge_end, from + want);
        } else if (shard.empty_reused >= kShardLargePageStep) {
          shard.empty_reused = 0;
        }
      }
    }
  }
  if (advise_want) {
    const auto taken = static_cast<std::size_t>(RequestLargePages(reinterpret_cast<void*>(advise_from), advise_want));
    FinishHugeAdvise(shard, advise_from, taken, advise_epoch);
  }
  Allow(at, bytes);
  return {reinterpret_cast<void*>(at), true};
}

void PageHeap::FinishHugeAdvise(Shard& shard, uintptr_t from, std::size_t length, uint64_t epoch) noexcept {
  bool release = false;
  {
    std::lock_guard lock(shard.mutex);
    // Reject if the heap closed or the shard returned pages to the OS while we advised outside the lock.
    if (length && !closed_.load(std::memory_order_seq_cst) && shard.shrink_epoch == epoch) {
      try {
        shard.huge_ranges.emplace_back(from, length);
      } catch (...) {
        release = true;
      }
    } else if (length) {
      release = true;
    }
    if (!release) --shard.huge_busy;
  }
  if (release) {
    ReleaseLargePages(reinterpret_cast<void*>(from), true);
    std::lock_guard lock(shard.mutex);
    --shard.huge_busy;
  }
}

void PageHeap::ReleaseOverlappingHuge(Shard& shard, uintptr_t at, std::size_t bytes) noexcept {
  if (!shard_large_pages_) return;
  std::vector<uintptr_t> to_release;
  bool hold_busy = false;
  {
    std::lock_guard lock(shard.mutex);
    auto& ranges = shard.huge_ranges;
    for (std::size_t i = 0; i < ranges.size();) {
      const auto [from, length] = ranges[i];
      if (from < at + bytes && from + length > at) {
        try { to_release.push_back(from); } catch (...) { ReleaseLargePages(reinterpret_cast<void*>(from), true); }
        ranges[i] = ranges.back();
        ranges.pop_back();
      } else {
        ++i;
      }
    }
    if (!to_release.empty()) {
      ++shard.huge_busy;
      hold_busy = true;
    }
  }
  if (hold_busy) {
    for (const auto from : to_release) ReleaseLargePages(reinterpret_cast<void*>(from), true);
    std::lock_guard lock(shard.mutex);
    --shard.huge_busy;
  }
}

void PageHeap::ReleaseAllHuge(bool unadvise) noexcept {
  if (!shard_large_pages_) return;
  for (std::size_t i = 0; i < shard_count_; ++i) {
    std::vector<std::pair<uintptr_t, std::size_t>> ranges;
    {
      std::lock_guard lock(shards_[i].mutex);
      ranges.swap(shards_[i].huge_ranges);
    }
    for (const auto [from, length] : ranges) {
      (void)length;
      ReleaseLargePages(reinterpret_cast<void*>(from), unadvise);
    }
  }
}

void PageHeap::Free(void* data, std::size_t bytes) noexcept {
  if (Forked()) return;  // Another thread may have held a lock at the fork.
  const auto at = reinterpret_cast<uintptr_t>(data);
  const auto size = Pages(bytes);
  Forbid(at, size);
  auto& shard = ShardOf(at);
  bool stored = false;
  {
    std::lock_guard lock(shard.mutex);
    // Close() takes this lock after it has set closed_, so it finds the block or this sees it.
    if (!closed_.load(std::memory_order_seq_cst)) {
      try {
        shard.kept.Add(at, size);
        stored = true;
      } catch (...) {}  // No memory to note the space.
    }
    if (stored) NoteLargest(shard);
    else ++shard.shrink_epoch;
    (stored ? stored_ : leaving_).fetch_add(size, std::memory_order_seq_cst);
    shard.uses.fetch_add(1, std::memory_order_relaxed);
  }
  // Then its pages go back at once, and its addresses stay unused.
  if (!stored) {
    Return(at, size);
    ReleaseOverlappingHuge(shard, at, size);
    return;
  }
  if (stored_.load(std::memory_order_seq_cst) > cap_) Shrink(WithSlack(cap_));
  // Only one thread sees the count end. The others go on while it asks.
  const auto until = until_question_.fetch_sub(static_cast<int64_t>(size), std::memory_order_relaxed);
  if (until > 0 && until <= static_cast<int64_t>(size)) YieldToOthers();
  Watch();
}

void PageHeap::Return(uintptr_t at, std::size_t bytes) noexcept {
  GiveBack(at, bytes);
  returned_.fetch_add(bytes, std::memory_order_seq_cst);
  returned_.notify_all();
}

void PageHeap::Close() noexcept {
  closed_.store(true, std::memory_order_seq_cst);
  if (Forked()) return;
  StopWatching();
  for (std::size_t i = 0; i < shard_count_; ++i) std::lock_guard lock(shards_[i].mutex);
  while (kept()) {
    const auto returned = returned_.load(std::memory_order_seq_cst);
    Shrink(0);
    if (leaving_.load(std::memory_order_seq_cst) != returned) returned_.wait(returned, std::memory_order_seq_cst);
  }
  ReleaseAllHuge(true);
}

void PageHeap::MakeRoomSlow(uint64_t others) noexcept {
  if (Forked()) return;
  const auto room = Room(others), most = WithSlack(room), now = kept();
  if (now <= room) return;
  // This many bytes were too many. Once the system has got as many, from whichever thread, the
  // caller has done its part: whoever takes more memory later makes room for it. Without this
  // end the loop could go on for as long as other threads free blocks.
  const auto enough = returned_.load(std::memory_order_seq_cst) + (now - room);
  for (;;) {
    const auto returned = returned_.load(std::memory_order_seq_cst);
    if (returned >= enough || kept() <= room) return;
    Shrink(most);
    // Equal if nothing is on its way and nothing went back since. Then another thread took kept
    // memory for itself, and the loop looks again. Otherwise returned_ changes or has changed.
    if (leaving_.load(std::memory_order_seq_cst) != returned) returned_.wait(returned, std::memory_order_seq_cst);
  }
}

uint64_t PageHeap::ShrinkPart(Shard& shard, uint64_t keep, uint64_t most) noexcept {
  std::pair<uintptr_t, std::size_t> piece;
  {
    std::lock_guard lock(shard.mutex);
    const auto bytes = std::min({uint64_t{kPiece}, most, shard.kept.total - std::min(shard.kept.total, keep)});
    piece = shard.kept.TakeUpTo(static_cast<std::size_t>((bytes + kPage - 1) & ~uint64_t{kPage - 1}));
    if (!piece.second) return 0;
    ++shard.shrink_epoch;
    NoteLargest(shard);
    leaving_.fetch_add(piece.second, std::memory_order_seq_cst);
    stored_.fetch_sub(piece.second, std::memory_order_seq_cst);
  }
  Return(piece.first, piece.second);
  ReleaseOverlappingHuge(shard, piece.first, piece.second);
  std::lock_guard lock(shard.mutex);
  // Without memory to note them, the addresses stay unused.
  try { shard.empty.Add(piece.first, piece.second); } catch (...) {}
  return piece.second;
}

void PageHeap::Shrink(uint64_t most, uint64_t uses) noexcept {
  const auto home = Home();
  for (std::size_t i = 0; i < shard_count_;) {
    const auto stored = stored_.load(std::memory_order_seq_cst);
    if (stored <= most || (uses != kAnyUse && Uses() != uses)) return;
    auto& shard = shards_[(home + i) % shard_count_];
    if (!shard.largest.load(std::memory_order_relaxed) || !ShrinkPart(shard, 0, stored - most)) ++i;
  }
}

void PageHeap::YieldToOthers() noexcept {
  const auto stored = stored_.load(std::memory_order_seq_cst);
  const int saved = errno;
  const auto available = stored ? AvailableMemory(FilePages::All) : std::nullopt;
  errno = saved;
  const uint64_t beyond = available && *available > stored ? *available - stored : 0;
  until_question_.store(std::max(kAskAfter, static_cast<int64_t>(beyond / 2)), std::memory_order_relaxed);
  if (available && *available < stored) Shrink(*available + (stored - *available) / 2);
}

uint64_t PageHeap::Uses() const noexcept {
  uint64_t uses = 0;
  for (std::size_t i = 0; i < shard_count_; ++i) uses += shards_[i].uses.load(std::memory_order_relaxed);
  return uses;
}

bool PageHeap::Tick() noexcept {
  YieldToOthers();
  const auto uses = Uses();
  if (uses != std::exchange(seen_uses_, uses)) quiet_ = 0;
  else if (++quiet_ >= kQuietTicks) Shrink(0, uses);
  const auto now = ticks_++ % kSpareTicks;
  for (std::size_t i = 0; i < shard_count_; ++i) {
    auto& shard = shards_[i];
    uint64_t keep, left;
    {
      std::lock_guard lock(shard.mutex);
      shard.spare[now] = std::exchange(shard.kept.least, shard.kept.total);
      const auto spare = *std::ranges::min_element(shard.spare);
      if (!spare) continue;
      for (auto& before : shard.spare) before -= spare;
      keep = shard.kept.total - spare, left = spare;  // What was left over all the time is still there.
    }
    // Ends early if somebody takes the memory now. What others free meanwhile stays.
    while (left)
      if (const auto gone = ShrinkPart(shard, keep, left)) left -= gone;
      else break;
  }
  return !kept();
}

void PageHeap::Watch() noexcept {
  // Free has raised stored_ before this read, and the thread lowers `running` before it reads kept().
  if (!watch_ || watch_->running.load(std::memory_order_seq_cst) || !kept()) return;
  bool started = true;
  {
    std::lock_guard lock(watch_->mutex);
    if (watch_->running.load(std::memory_order_seq_cst) || closed_.load(std::memory_order_seq_cst)) return;
    try {
      if (watch_->thread.joinable()) watch_->thread.join();  // It has ended.
      watch_->thread = std::thread([this] { Run(); });
      watch_->running.store(true, std::memory_order_seq_cst);
    } catch (...) { started = false; }
  }
  // Without a thread to give it back later, nothing is kept.
  if (!started) Shrink(0);
}

// After closed_ is set. No thread starts from then on. Whoever calls this second waits as well.
void PageHeap::StopWatching() noexcept {
  if (!watch_) return;
  std::call_once(watch_->stopped, [this] {
    std::thread thread;
    {
      std::lock_guard lock(watch_->mutex);
      thread = std::move(watch_->thread);
    }
    watch_->changed.notify_all();
    if (thread.joinable()) thread.join();
  });
}

void PageHeap::Run() noexcept {
  std::unique_lock lock(watch_->mutex);
  const auto closed = [this] { return closed_.load(std::memory_order_seq_cst); };
  while (!watch_->changed.wait_for(lock, watch_->interval, closed)) {
    lock.unlock();
    const bool empty = Tick();
    lock.lock();
    if (!empty) continue;
    watch_->running.store(false, std::memory_order_seq_cst);
    if (!kept()) return;
    watch_->running.store(true, std::memory_order_seq_cst);
  }
}

}  // namespace quixote::detail
