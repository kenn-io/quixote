// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <latch>
#include <memory>
#include <random>
#include <thread>
#include <utility>
#include <vector>
#if defined(__linux__)
#include <fstream>
#include <string>
#include <sys/mman.h>
#endif
#ifndef _WIN32
#include <sys/resource.h>
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "host_defaults.h"
#include "keeps_memory.h"
#include "large_pages.h"
#include "memory.h"
#include "page_heap.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "runtime.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#if defined(QUIXOTE_ADDRESS_SANITIZER)
#include <sanitizer/asan_interface.h>
#endif

using namespace quixote;
using namespace quixote::detail;
constexpr uint64_t MiB = 1 << 20;
constexpr std::size_t kBlock = PageHeap::kSmallest;
// Under the address sanitizer a page that nobody may touch lies behind each block.
constexpr std::size_t kGuard = PageHeap::kSanitized ? PageHeap::kPage : 0, kStride = kBlock + kGuard;
// The size of a request that takes the space of `count` blocks.
constexpr std::size_t Span(std::size_t count) { return count * kStride - kGuard; }

// A heap that gives nothing back by itself.
PageHeap::Options Manual(uint64_t cap, uint64_t memory_limit = 1 << 30, std::size_t threads = 1) {
  return {.cap = cap, .memory_limit = memory_limit, .threads = threads, .idle = {}};
}
std::byte* Take(PageHeap& heap, std::size_t bytes, bool fresh) {
  const auto block = heap.Allocate(bytes);
  CHECK(block.data && block.fresh == fresh && heap.Owns(block.data));
  std::memset(block.data, 0x5a, bytes);
  return static_cast<std::byte*>(block.data);
}
// A runtime whose heap does the same, so that no test depends on how fast it runs.
std::shared_ptr<Runtime> MakeKeepingRuntime(const RuntimeOptions& options) {
  auto runtime = MakeTestRuntime(options);
  const auto ledger = RuntimeAccess::Ledger(RuntimeAccess::Bind(Session(runtime, options.memory_limit)));
  if (ledger->pages) ledger->pages = PageHeap::Make(Manual(ledger->pages->cap(), options.memory_limit, options.cpu_threads));
  return runtime;
}
MemoryStats Idle(const Runtime& runtime) {
  const auto stats = runtime.stats();
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  return stats;
}

// The engine asks for large pages only here.
#if defined(__linux__) && (defined(__x86_64__) || defined(__aarch64__))
static_assert(
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
    true
#else
    false
#endif
    , "Linux x86_64 and ARM64 builds must define QUIXOTE_LINUX_LARGE_PAGES");
#endif
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
// Whether the system keeps this flag with the address: "hg" where it has been asked for large pages, and "nh"
// where it has been told to give none.
bool HasFlag(const void* data, const std::string& flag) {
  std::ifstream maps("/proc/self/smaps");
  bool here = false;
  for (std::string line; std::getline(maps, line);) {
    std::size_t end = 0, last = 0;
    const auto dash = line.find('-');
    if (dash != std::string::npos && dash < line.find(' ') && line.find(':') > dash) {
      const auto from = std::stoull(line, &end, 16), to = std::stoull(line.substr(dash + 1), &last, 16);
      here = from <= reinterpret_cast<uintptr_t>(data) && reinterpret_cast<uintptr_t>(data) < to;
    } else if (here && line.starts_with("VmFlags:")) return (line + ' ').find(' ' + flag + ' ') != std::string::npos;
  }
  throw std::runtime_error("no such address");
}

// The system keeps the request with the addresses, also when their pages go back. The next block there
// may come at a time when no large pages are free. But only the block that has asked changes anything: the
// system has a limit for the number of ranges that differ in this, and small blocks between others in use would
// each make one.
void AddressesForgetThatTheyAskedForLargePages() {
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->pages = PageHeap::Make(Manual(MiB));
  constexpr std::size_t kArray = 40 * MiB, kPiece = 256 << 10;
  const auto budget = std::make_shared<QueryBudget>(ledger, uint64_t{1} << 29);
  BudgetResource resource(budget);
  auto* const block = static_cast<std::byte*>(resource.allocate(kArray, 64));
  CHECK(ledger->pages->Owns(block));
  if (!HasFlag(block + kArray / 2, "hg")) {  // Perhaps none are free now.
    if (::madvise(block, kArray, MADV_HUGEPAGE) != 0) return;  // This system has none at all.
    (void)large_page_account.GiveBack(block);
    CHECK(large_page_account.Take(block, kArray - 2 * MiB, UINT64_MAX, UntouchedBytes) == kArray - 2 * MiB);
  }
  std::array<void*, 16> pieces;  // Behind the array, where nobody has asked.
  for (auto& piece : pieces) piece = resource.allocate(kPiece, 64);
  resource.deallocate(block, kArray, 64);
  CHECK(!HasFlag(block + kArray / 2, "hg"));
  for (std::size_t i = 0; i < pieces.size(); i += 2) resource.deallocate(pieces[i], kPiece, 64);
  ledger->pages->MakeRoom(uint64_t{1} << 30);
  CHECK(ledger->pages->kept() == 0);
  for (std::size_t i = 0; i < pieces.size(); i += 2) CHECK(!HasFlag(pieces[i], "nh"));
  for (std::size_t i = 1; i < pieces.size(); i += 2) resource.deallocate(pieces[i], kPiece, 64);
}

// What a block has asked for stops counting when it is used, which the system has to know.
void TouchedMemoryIsSeen() {
  constexpr std::size_t kArray = 34 * MiB;  // Has 32 MiB in whole large pages.
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->pages = PageHeap::Make(Manual(MiB));
  const auto budget = std::make_shared<QueryBudget>(ledger, uint64_t{1} << 29);
  BudgetResource resource(budget);
  auto* const block = static_cast<std::byte*>(resource.allocate(kArray, 64));
  CHECK(UntouchedBytes(block, 32 * MiB) == 32 * MiB);
  std::memset(block, 1, kArray / 2);
  CHECK(UntouchedBytes(block, 32 * MiB) == 16 * MiB);
  std::memset(block, 1, kArray);
  CHECK(UntouchedBytes(block, 32 * MiB) == 0);
  resource.deallocate(block, kArray, 64);
}

// Counts VMA bytes carrying `flag` inside [lo, hi) in /proc/self/smaps.
uint64_t FlaggedBytesInRange(uintptr_t lo, uintptr_t hi, const std::string& flag) {
  std::ifstream smaps("/proc/self/smaps");
  uint64_t total = 0;
  uintptr_t cur_lo = 0, cur_hi = 0;
  bool in_range = false;
  for (std::string line; std::getline(smaps, line);) {
    const auto dash = line.find('-'), space = line.find(' ');
    if (dash != line.npos && space != line.npos && dash < space) {
      cur_lo = std::stoull(line.substr(0, dash), nullptr, 16);
      cur_hi = std::stoull(line.substr(dash + 1, space - dash - 1), nullptr, 16);
      in_range = cur_lo < hi && cur_hi > lo;
    } else if (in_range && line.starts_with("VmFlags:")) {
      const auto at = line.find(" " + flag);
      if (at != line.npos && (at + 1 + flag.size() == line.size() || line[at + 1 + flag.size()] == ' ')) {
        const auto overlap_lo = std::max(lo, cur_lo);
        const auto overlap_hi = std::min(hi, cur_hi);
        if (overlap_hi > overlap_lo) total += overlap_hi - overlap_lo;
      }
      in_range = false;
    }
  }
  return total;
}

// Per-shard large pages skip the first kShardLargePageFloor bytes of each shard, avoid MADV_NOHUGEPAGE while
// blocks stay kept, clear the hint on ShrinkPart, re-advise reused empty space past the floor, and never
// create duplicate or overlapping records in large_page_account across reuse -> grow -> shrink.
void ShardLargePagesSkipSmallAndClearOnShrink() {
  // Verify /proc/zoneinfo Normal-zone high-watermark parsing across multiple nodes and zones.
  constexpr std::string_view kSampleZoneinfo =
      "Node 0, zone      DMA\n"
      "        high     6\n"
      "Node 0, zone   Normal\n"
      "  pages free     4898833\n"
      "        boost    90624\n"
      "        min      112442\n"
      "        low      231923\n"
      "        high     260780\n"
      "Node 1, zone   Normal\n"
      "        high     131072\n";
  CHECK(ZoneNormalHighWatermark(kSampleZoneinfo, 0) == uint64_t{260780} * 4096);
  CHECK(ZoneNormalHighWatermark(kSampleZoneinfo, 1) == uint64_t{131072} * 4096);
  CHECK(!ZoneNormalHighWatermark(kSampleZoneinfo, 2).has_value());

  if (::sysconf(_SC_PAGESIZE) != 4096) {
    CHECK(!LargePagesAvailable());
    return;
  }
  // A container-sized cap relative to shards leaves shard large pages off.
  auto small_cap = PageHeap::Make(Manual(64 * MiB, 256 * MiB, 64));
  CHECK(small_cap && !small_cap->UsesShardLargePages());

  const auto base_blocks = large_page_account.TrackedBlocks();
  const auto base_bytes = large_page_account.TrackedBytes();

  auto heap = PageHeap::Make(Manual(64 * MiB, uint64_t{1} << 30, 1));
  CHECK(heap);
  if (!heap->UsesShardLargePages()) return;

  // Allocations within the first kShardLargePageFloor bytes of the shard stay on 4 KiB pages.
  constexpr std::size_t kSmall = 256 << 10;
  std::vector<std::byte*> small_blocks;
  for (std::size_t total = 0; total + kSmall <= PageHeap::kShardLargePageFloor; total += kSmall) {
    auto* p = Take(*heap, kSmall, true);
    small_blocks.push_back(p);
    CHECK(!HasFlag(p, "hg"));
  }
  const auto heap_lo = reinterpret_cast<uintptr_t>(small_blocks.front());
  const auto heap_hi = heap_lo + (uint64_t{1} << 30);
  CHECK(large_page_account.TrackedBlocks() == base_blocks);

  // Growing past the floor asks for an aligned chunk of large pages (if the system has free 2 MiB blocks).
  std::vector<std::byte*> large_blocks;
  for (int i = 0; i < 24; ++i) large_blocks.push_back(Take(*heap, kSmall, true));
  const auto* probe = large_blocks.back() + kSmall / 2;
  const bool got_huge = HasFlag(probe, "hg");
  if (got_huge) {
#if defined(MADV_DONTDUMP)
    CHECK(HasFlag(probe, "dd"));
#endif
    CHECK(large_page_account.TrackedBlocks() == base_blocks + 1);
    CHECK(large_page_account.TrackedBytes() - base_bytes == FlaggedBytesInRange(heap_lo, heap_hi, "hg"));
  }
  // Freeing into `kept` keeps the pages resident and does not mark them MADV_NOHUGEPAGE.
  for (auto* p : large_blocks) heap->Free(p, kSmall);
  for (auto* p : small_blocks) heap->Free(p, kSmall);
  if (got_huge) CHECK(HasFlag(probe, "hg"));
  // Returning pages to the OS via MakeRoom clears VM_HUGEPAGE and releases all account entries.
  heap->MakeRoom(uint64_t{1} << 30);
  CHECK(heap->kept() == 0);
  CHECK(large_page_account.TrackedBlocks() == base_blocks);
  CHECK(large_page_account.TrackedBytes() == base_bytes);
  CHECK(FlaggedBytesInRange(heap_lo, heap_hi, "hg") == 0);
#if defined(MADV_DONTDUMP)
  CHECK(HasFlag(probe, "dd"));
#endif

  // Reuse from `empty`, then grow fresh space past `huge_end`, then shrink:
  // every advised byte is tracked once (account bytes == smaps `hg` bytes) and clears completely on shrink.
  std::vector<std::pair<std::byte*, std::size_t>> held;
  // Re-fill the floor + past-floor space from `empty` (small blocks) so empty re-advise runs.
  for (int i = 0; i < 80; ++i) held.emplace_back(Take(*heap, kSmall, true), kSmall);
  const auto reused_bytes = large_page_account.TrackedBytes() - base_bytes;
  CHECK(reused_bytes == FlaggedBytesInRange(heap_lo, heap_hi, "hg"));
  // Also grow further with a kLargePagesFrom block and more small blocks past the reused area.
  held.emplace_back(Take(*heap, kLargePagesFrom, true), kLargePagesFrom);
  for (int i = 0; i < 32; ++i) held.emplace_back(Take(*heap, kSmall, true), kSmall);
  const auto grown_bytes = large_page_account.TrackedBytes() - base_bytes;
  CHECK(grown_bytes == FlaggedBytesInRange(heap_lo, heap_hi, "hg"));
  if (got_huge) CHECK(grown_bytes > 0);
  // Free and shrink everything: both account and smaps `hg` must return to baseline.
  for (const auto& [p, sz] : held) heap->Free(p, sz);
  heap->MakeRoom(uint64_t{1} << 30);
  CHECK(heap->kept() == 0);
  CHECK(large_page_account.TrackedBlocks() == base_blocks);
  CHECK(large_page_account.TrackedBytes() == base_bytes);
  CHECK(FlaggedBytesInRange(heap_lo, heap_hi, "hg") == 0);
}
#endif

#if defined(__linux__)
// How much the kernel would write if this process crashed now: each mapping of its own with a page in use, in full, unless it
// has the flag "dd".
uint64_t BytesOfADump() {
  std::ifstream maps("/proc/self/smaps");
  uint64_t all = 0, size = 0, used = 0;
  for (std::string line; std::getline(maps, line);) {
    if (line.starts_with("Size:")) size = std::stoull(line.substr(5)) << 10;
    if (line.starts_with("Anonymous:")) used = std::stoull(line.substr(10));
    if (line.starts_with("VmFlags:") && used && (line + ' ').find(" dd ") == std::string::npos) all += size;
  }
  CHECK(all);
  return all;
}

// The heap has 4 GiB of addresses here, and uses a block. A crash must not write all of them.
void ACrashLeavesTheAddressesOut() {
  const auto before = BytesOfADump();
  auto heap = PageHeap::Make(Manual(64 * MiB));
  auto* const block = Take(*heap, kBlock, true);
  CHECK(BytesOfADump() < before + (uint64_t{1} << 30));
  heap->Free(block, kBlock);
}
#endif

// Three neighbours that are freed in any order serve one request of their joined size.
void FreedNeighboursServeALargerRequest() {
  auto heap = PageHeap::Make(Manual(64 * MiB));
  std::array<std::byte*, 3> blocks;
  for (auto& block : blocks) block = Take(*heap, kBlock, true);
  CHECK(blocks[1] == blocks[0] + kStride && blocks[2] == blocks[1] + kStride);
  Take(*heap, kBlock, true);
  auto* const other = Take(*heap, kBlock, true);
  Take(*heap, kBlock, true);
  for (const auto i : {0, 2, 1}) heap->Free(blocks[i], kBlock);
  CHECK(heap->kept() == 3 * kStride);
  CHECK(Take(*heap, Span(3), false) == blocks[0] && heap->kept() == 0);
  // A smaller request leaves the rest for the next one.
  heap->Free(blocks[0], Span(3));
  CHECK(Take(*heap, kBlock, false) == blocks[0] && heap->kept() == 2 * kStride);
  CHECK(Take(*heap, Span(2), false) == blocks[1] && heap->kept() == 0);
  // Nothing fits, although enough is kept in all.
  heap->Free(blocks[0], kBlock);
  heap->Free(other, kBlock);
  Take(*heap, Span(2), true);
  CHECK(heap->kept() == 2 * kStride);
}

// A buffer never comes from another thread's part: both threads would then use each other's memory
// in turn, which no cache holds. Large requests take kept memory wherever it is.
void SmallRequestsStayWithTheirThread() {
  constexpr std::size_t large = PageHeap::kShared;
  // Threads get the parts in turn. Of so many parts these two get different ones.
  auto heap = PageHeap::Make(Manual(64 * MiB, 1 << 30, 64));
  std::byte* theirs = nullptr;
  std::jthread([&] {
    theirs = Take(*heap, 2 * large, true);
    heap->Free(theirs, 2 * large);
  }).join();
  Take(*heap, large - 1, true);
  CHECK(heap->kept() == 2 * large + kGuard);
  auto* const mine = Take(*heap, large, false);
  CHECK(mine >= theirs && mine < theirs + 2 * large);
  // It goes back to the part it came from.
  heap->Free(mine, large);
  CHECK(heap->kept() == 2 * large + kGuard && Take(*heap, large - 1, true));
}

void KeepsNoMoreThanItsCap() {
  auto heap = PageHeap::Make(Manual(4 * kStride));
  std::vector<std::byte*> blocks;
  for (int i = 0; i < 8; ++i) blocks.push_back(Take(*heap, kBlock, true));
  for (auto* block : blocks) {
    heap->Free(block, kBlock);
    CHECK(heap->kept() <= 4 * kStride);
  }
  CHECK(heap->kept() > 0);
  heap->Close();
  CHECK(heap->kept() == 0);
  // A closed heap still serves requests, for results that outlive the runtime, but keeps nothing.
  auto* const late = Take(*heap, kBlock, true);
  heap->Free(late, kBlock);
  CHECK(heap->kept() == 0);
}

// Close() comes while other threads free their blocks. Each block goes back, whether Close()
// finds it or the thread sees that the heap is closed.
void ClosedHeapKeepsNothingThatIsFreedMeanwhile() {
  constexpr std::size_t threads = 3, count = 8;
  for (int round = 0; round < 200; ++round) {
    auto options = Manual(64 * MiB, 1 << 30, threads);
    options.idle = std::chrono::hours(1);
    auto heap = PageHeap::Make(options);
    std::latch start(threads + 1);
    std::vector<std::jthread> workers;
    for (std::size_t t = 0; t < threads; ++t) workers.emplace_back([&] {
      std::array<void*, count> blocks;
      for (auto& block : blocks) block = heap->Allocate(kBlock).data;
      start.arrive_and_wait();
      for (auto* block : blocks) heap->Free(block, kBlock);
    });
    start.arrive_and_wait();
    heap->Close();
    workers.clear();
    CHECK(heap->kept() == 0);
  }
}

// Two threads make room at the same time and share the work. Neither goes on while the other one
// is still giving back what both need.
void MakingRoomWaitsForOtherThreads() {
  auto heap = PageHeap::Make(Manual(64 * MiB));
  std::atomic<bool> early{false};
  for (int round = 0; round < 200; ++round) {
    std::array<std::byte*, 2> blocks;
    for (auto& block : blocks) {
      block = static_cast<std::byte*>(heap->Allocate(MiB).data);
      std::memset(block, 1, MiB);
      Take(*heap, kBlock, true);  // Keeps the two apart, so that each thread can take one.
    }
    for (auto* block : blocks) heap->Free(block, MiB);
    std::latch start(2);
    const auto work = [&] {
      start.arrive_and_wait();
      heap->MakeRoom(1 << 30);
      if (heap->kept()) early = true;
    };
    std::jthread other(work);
    work();
  }
  CHECK(!early);
}

std::size_t Threads() {
  return static_cast<std::size_t>(std::distance(std::filesystem::directory_iterator("/proc/self/task"), {}));
}

// Close() ends the heap's thread, however long that would still have waited.
void CloseEndsTheThread() {
#if defined(__linux__) && !defined(__SANITIZE_THREAD__)  // That one adds a thread of its own to the first.
  auto options = Manual(64 * MiB);
  options.idle = std::chrono::hours(1);
  auto heap = PageHeap::Make(options);
  auto* const block = Take(*heap, kBlock, true);
  const auto before = Threads();
  heap->Free(block, kBlock);
  CHECK(heap->kept() == kStride);
  // Gives the thread time to start and to wait. If it is late it ends by itself.
  for (int i = 0; i < 20000; ++i) heap->Free(Take(*heap, kBlock, false), kBlock);
  heap->Close();
  CHECK(heap->kept() == 0);
  while (Threads() > before) std::this_thread::yield();  // The system lists a joined thread a little longer.
#endif
}

// What is not kept any more has really left the process: its pages come back empty.
void ReleasedPagesLeaveTheProcess() {
  auto heap = PageHeap::Make(Manual(64 * MiB));
  auto* const block = Take(*heap, 4 * kBlock, true);
  heap->Free(block, 4 * kBlock);
  heap->MakeRoom(1 << 30);
  CHECK(heap->kept() == 0);
  const auto again = heap->Allocate(4 * kBlock);
  const auto* bytes = static_cast<const std::byte*>(again.data);
  CHECK(bytes == block && again.fresh);
  CHECK(std::all_of(bytes, bytes + 4 * kBlock, [](std::byte b) { return b == std::byte{}; }));
}

// Memory goes back once four ticks in a row have seen no new request, and not before.
void IdleMemoryGoesBack() {
  auto heap = PageHeap::Make(Manual(64 * MiB));
  heap->Free(Take(*heap, kBlock, true), kBlock);
  for (int round = 0; round < 2; ++round) {
    for (int i = 0; i < 3; ++i) CHECK(!heap->Tick());
    CHECK(heap->kept() == kStride);
    // A request starts the wait again.
    heap->Free(Take(*heap, kBlock, false), kBlock);
  }
  for (int i = 0; i < 4; ++i) CHECK(!heap->Tick() && heap->kept() == kStride);
  CHECK(heap->Tick() && heap->kept() == 0);
  Take(*heap, kBlock, true);
}

// A large query leaves 64 blocks, and small ones after it need one or two at a time. What they never need goes back while they run.
void WhatNobodyNeedsGoesBack() {
  auto heap = PageHeap::Make(Manual(64 * MiB));
  const auto use = [&](std::size_t blocks) {
    std::vector<std::byte*> taken;
    for (std::size_t i = 0; i < blocks; ++i) taken.push_back(static_cast<std::byte*>(heap->Allocate(kBlock).data));
    for (auto* block : taken) heap->Free(block, kBlock);
  };
  constexpr unsigned ticks = PageHeap::kSpareTicks;
  use(64);
  for (unsigned i = 0; i < ticks; ++i) {
    CHECK(!heap->Tick() && heap->kept() == 64 * kStride);
    use(1);
  }
  // Two were needed at some time during the last ticks, and later only one.
  use(2);
  CHECK(!heap->Tick() && heap->kept() == 2 * kStride);
  for (unsigned i = 0; i < 3 * ticks; ++i) {
    use(1);
    CHECK(!heap->Tick() && heap->kept() == (i < ticks - 1 ? 2 : 1) * kStride);
  }
  // If nothing runs after a large query, everything goes back sooner.
  use(32);
  for (int i = 0; i < 4; ++i) CHECK(!heap->Tick() && heap->kept() == 32 * kStride);
  CHECK(heap->Tick() && heap->kept() == 0);
}

// What a thread needs stays in its own part, also if another part has far more that nobody needs.
void EachPartKeepsWhatItsThreadNeeds() {
  auto heap = PageHeap::Make(Manual(64 * MiB, 1 << 30, 128));
  heap->Free(Take(*heap, Span(100), true), Span(100));
  std::jthread([&] {
    heap->Free(Take(*heap, Span(3), true), Span(3));
    for (unsigned i = 0; i <= PageHeap::kSpareTicks; ++i) {
      heap->Free(Take(*heap, Span(2), false), Span(2));
      CHECK(!heap->Tick());
    }
  }).join();
  CHECK(heap->kept() == 2 * kStride);
}

// A system with so much memory for the kept blocks of a heap and for others.
struct Machine {
  Machine(PageHeap& of, uint64_t bytes) {
    heap = &of, memory = bytes, asked = 0;
    AvailableMemoryForTests() = []() noexcept { return ++asked, std::optional(memory - std::min<uint64_t>(memory, heap->kept())); };
  }
  ~Machine() { AvailableMemoryForTests() = nullptr; }
  static inline PageHeap* heap;
  static inline std::atomic<uint64_t> memory, asked;
};

// No more is kept than the system has free, whether it runs short between two ticks or while a query frees much.
void KeptMemoryYieldsToTheSystem() {
  constexpr std::size_t large = 32 * MiB, guards = 6 * kGuard;
  auto heap = PageHeap::Make(Manual(256 * MiB));
  Machine machine(*heap, 512 * MiB);
  std::vector<std::byte*> blocks;
  for (int i = 0; i < 6; ++i) {
    const auto block = heap->Allocate(large);  // Nobody writes to it, so the system gives no memory for it.
    CHECK(block.data && block.fresh);
    blocks.push_back(static_cast<std::byte*>(block.data));
  }
  for (int i = 0; i < 4; ++i) heap->Free(blocks[i], large);
  CHECK(heap->kept() >= 4 * large && !heap->Tick() && heap->kept() >= 4 * large);  // As much is free as is kept, and more.
  machine.memory = 100 * MiB;
  CHECK(!heap->Tick() && heap->kept() <= 2 * large + guards && heap->kept() >= 48 * MiB);
  for (int i = 0; i < 4 && heap->kept() > 50 * MiB + PageHeap::kPage; ++i) heap->Tick();
  CHECK(heap->kept() >= 50 * MiB && heap->kept() <= 50 * MiB + PageHeap::kPage);  // Half of what the two have together.
  // Without a tick: it asks after 64 MiB at the latest, and not for each block.
  machine.memory = 60 * MiB, machine.asked = 0;
  for (int i = 4; i < 6; ++i) heap->Free(blocks[i], large);
  CHECK(machine.asked == 1 && heap->kept() <= 80 * MiB + guards);
  for (int i = 0; i < 30; ++i) heap->Free(static_cast<std::byte*>(heap->Allocate(kBlock).data), kBlock);
  CHECK(machine.asked == 1);
  // With much room it asks again only after half of that has been freed: here about 1 GB.
  machine.memory = 2048 * MiB;
  CHECK(!heap->Tick() && machine.asked == 2);
  const auto free = [&](int times) { for (int i = 0; i < times; ++i) heap->Free(static_cast<std::byte*>(heap->Allocate(large).data), large); };
  free(25);
  CHECK(machine.asked == 2);
  free(10);
  CHECK(machine.asked == 3);
  // And as often as before once there is little.
  machine.memory = 100 * MiB;
  heap->Tick(), machine.asked = 0;
  free(4);
  CHECK(machine.asked == 2);
  // If the system does not say how much it has, nothing changes.
  const auto before = heap->kept();
  AvailableMemoryForTests() = []() noexcept { return std::optional<uint64_t>(); };
  CHECK(!heap->Tick() && heap->kept() == before);
}

// The heap's own thread does the same without a call.
void IdleThreadGivesMemoryBack() {
  auto options = Manual(64 * MiB);
  options.idle = std::chrono::milliseconds(4);
  auto heap = PageHeap::Make(options);
  for (int round = 0; round < 3; ++round) {
    heap->Free(Take(*heap, kBlock, true), kBlock);
    while (heap->kept()) std::this_thread::yield();
  }
}

// A use after free of kept memory, and of what lies behind a block, is an error under the
// address sanitizer, which would otherwise see one large region that is always valid.
void SanitizerSeesFreedAndForeignBytes() {
#if defined(QUIXOTE_ADDRESS_SANITIZER)
  auto heap = PageHeap::Make(Manual(64 * MiB));
  auto* const block = Take(*heap, kBlock + 10, true);
  CHECK(!__asan_address_is_poisoned(block) && !__asan_address_is_poisoned(block + kBlock + 9));
  CHECK(__asan_address_is_poisoned(block + kBlock + 16) && __asan_address_is_poisoned(block + kBlock + PageHeap::kPage));
  heap->Free(block, kBlock + 10);
  CHECK(heap->kept() && __asan_region_is_poisoned(block, kBlock + 10) == block);
  heap->MakeRoom(1 << 30);
  CHECK(!heap->kept() && __asan_address_is_poisoned(block));
  // By default nothing is kept there, so that the C++ allocator can hold freed memory back.
  CHECK(PageHeap::DefaultCap(uint64_t{64} << 30) == 0);
#else
  CHECK(PageHeap::DefaultCap(uint64_t{64} << 30) == uint64_t{8} << 30);
  CHECK(PageHeap::DefaultCap(uint64_t{16} << 30) == uint64_t{4} << 30);
  CHECK(PageHeap::DefaultCap(512 * MiB) == 128 * MiB);
#endif
}

// Threads take, fill, check and free blocks of all sizes. No two of them ever share a byte.
void ConcurrentBlocksDoNotOverlap() {
  constexpr std::size_t threads = 4;
  auto heap = PageHeap::Make(Manual(24 * MiB, 1 << 30, threads));
  std::latch start(threads);
  std::vector<std::jthread> workers;
  std::array<std::exception_ptr, threads> errors;
  for (std::size_t t = 0; t < threads; ++t) workers.emplace_back([&, t] {
    try {
      std::minstd_rand random(static_cast<unsigned>(t + 1));
      struct Held { std::byte* data; std::size_t bytes; std::byte mark; };
      std::vector<Held> held;
      start.arrive_and_wait();
      for (int i = 0; i < 3000; ++i) {
        if (held.size() < 6 && random() % 2) {
          const std::size_t bytes = kBlock + random() % (random() % 8 ? 4 * kBlock : 32 * kBlock);
          const auto mark = std::byte(random());
          auto* data = static_cast<std::byte*>(heap->Allocate(bytes).data);
          for (std::size_t at = 0; at < bytes; at += 1024) data[at] = mark;
          data[bytes - 1] = mark;
          held.push_back({data, bytes, mark});
        } else if (!held.empty()) {
          std::swap(held[random() % held.size()], held.back());
          const auto [data, bytes, mark] = held.back();
          held.pop_back();
          for (std::size_t at = 0; at < bytes; at += 1024) CHECK(data[at] == mark);
          CHECK(data[bytes - 1] == mark);
          heap->Free(data, bytes);
        }
        if (t == 0 && i % 500 == 0) heap->Tick();
        if (t == 1 && i % 700 == 0) heap->MakeRoom((1 << 30) - MiB);
      }
      for (const auto& [data, bytes, mark] : held) heap->Free(data, bytes);
    } catch (...) { errors[t] = std::current_exception(); }
  });
  workers.clear();
  for (const auto& error : errors) if (error) std::rethrow_exception(error);
  CHECK(heap->kept() <= 24 * MiB);
  heap->MakeRoom(1 << 30);
  CHECK(heap->kept() == 0);
}

// Runs `work` as a query with `limit` bytes.
std::shared_ptr<QueryState> Start(Session& session, uint64_t limit, std::function<void(const std::shared_ptr<QueryBudget>&)> work) {
  return RuntimeAccess::Start(session, [work = std::move(work)](QueryState& state, std::size_t) {
    work(state.budget());
    return InvokeResult::Finished;
  }, limit);
}
// Fills the budget with blocks of `bytes` until it is used up, and frees them.
std::size_t Fill(const std::shared_ptr<QueryBudget>& budget, std::size_t bytes, const Runtime* runtime = nullptr, uint64_t limit = 0) {
  std::vector<MutableBuffer> blocks;
  while (budget->state()->Available() >= bytes) {
    blocks.push_back(MutableBuffer::Allocate(budget, bytes));
    std::memset(blocks.back().data(), 1, bytes);
    if (!runtime) continue;
    const auto stats = runtime->stats();
    CHECK(stats.working_live_bytes + stats.held_bytes + stats.kept_bytes <= limit);
  }
  return blocks.size();
}

// A large query leaves memory behind. A query of other sizes then gets its whole budget all the
// same, and used, held and kept memory together stay within the runtime's limit.
void KeptMemoryMakesRoomForAQuery() {
  constexpr uint64_t limit = 64 * MiB;
  for (const bool keep : {false, true}) {
    auto runtime = MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = keep ? limit : 0});
    Session session(runtime, limit);
    std::array<std::size_t, 3> filled{};
    Start(session, limit, [&](const auto& budget) { filled[0] = Fill(budget, 128 << 10, runtime.get(), limit); })->Wait();
    const auto kept = Idle(*runtime).kept_bytes;
    CHECK(keep ? kept >= limit / 2 && kept <= limit : kept == 0);
    Start(session, limit, [&](const auto& budget) { filled[1] = Fill(budget, 5 * MiB, runtime.get(), limit); })->Wait();
    // Small requests come from the C++ allocator, and kept memory must make room for them too.
    Start(session, limit, [&](const auto& budget) { filled[2] = Fill(budget, 32 << 10, runtime.get(), limit); })->Wait();
    CHECK(filled[0] >= 500 && filled[1] == 12 && filled[2] >= 2000);
    CHECK(Idle(*runtime).kept_bytes < (keep ? 2 * MiB : 1));
  }
}

#if defined(__GLIBC__) && !defined(QUIXOTE_ADDRESS_SANITIZER)
// The end of the mapped addresses around `data`.
uintptr_t EndOfMapping(const void* data) {
  std::ifstream maps("/proc/self/maps");
  for (std::string line; std::getline(maps, line);) {
    const auto from = std::stoull(line, nullptr, 16), to = std::stoull(line.substr(line.find('-') + 1), nullptr, 16);
    if (from <= reinterpret_cast<uintptr_t>(data) && reinterpret_cast<uintptr_t>(data) < to) return to;
  }
  throw std::runtime_error("no such address");
}

// Each time the heap of a thread grows, all threads that touch new memory wait. By itself glibc takes a step for
// nearly every one of these blocks.
void SmallBlocksEnlargeTheHeapInFewSteps() {
  auto runtime = MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = 64 * MiB, .kept_memory_limit = 16 * MiB});
  Session session(runtime, 64 * MiB);
  std::size_t steps = 0;
  Start(session, 64 * MiB, [&](const auto& budget) {
    std::vector<MutableBuffer> blocks;
    uintptr_t end = 0;
    while (blocks.size() < 256) {
      blocks.push_back(MutableBuffer::Allocate(budget, 32 << 10));
      const auto now = EndOfMapping(blocks.back().data());
      if (std::exchange(end, now) != now) ++steps;
    }
  })->Wait();
  CHECK(steps <= 20);
}
#endif

// Kept memory that lies in small pieces between results serves no large request. The new pages
// that such a request needs fit in all the same.
void KeptPiecesMakeRoomForNewPages() {
  constexpr uint64_t limit = 64 * MiB;
  auto runtime = MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit});
  Session session(runtime, limit / 2);
  std::vector<Buffer> results;
  Start(session, limit / 2, [&](const auto& budget) {
    std::vector<MutableBuffer> blocks;
    while (budget->state()->Available() >= 2 * kBlock) {
      blocks.push_back(MutableBuffer::Allocate(budget, kBlock));
      results.push_back(MutableBuffer::Allocate(budget, kBlock).Freeze());
      results.back().Export();
    }
  })->Wait();
  const auto before = runtime->stats();
  CHECK(before.held_bytes >= 14 * MiB && before.kept_bytes >= 14 * MiB);
  std::size_t filled = 0;
  Start(session, limit / 2, [&](const auto& budget) { filled = Fill(budget, MiB, runtime.get(), limit); })->Wait();
  CHECK(filled >= 30 && runtime->stats().kept_bytes > 0);
}

// The same for memory that a caller holds: results count before kept memory does.
void KeptMemoryMakesRoomForResults() {
  constexpr uint64_t limit = 64 * MiB;
  auto runtime = MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit});
  Session session(runtime, limit / 2);
  Buffer result;
  Start(session, limit / 2, [&](const auto& budget) { Fill(budget, MiB); })->Wait();
  Start(session, limit / 2, [&](const auto& budget) {
    result = MutableBuffer::Allocate(budget, 30 * MiB).Freeze();
    result.Export();
  })->Wait();
  Start(session, limit / 2, [&](const auto& budget) { Fill(budget, MiB, runtime.get(), limit); })->Wait();
  const auto stats = runtime->stats();
  CHECK(stats.held_bytes == 30 * MiB && stats.kept_bytes && stats.held_bytes + stats.kept_bytes <= limit);
  result = {};
  CHECK(runtime->stats().held_bytes == 0);
}

// A query that wants more than its quarter asks how much memory the machine has left. If that is less than what queries here are
// still promised, what is only kept for later ones goes back.
void KeptMemoryMakesRoomForOtherProcesses() {
  constexpr uint64_t limit = 256 * MiB, quarter = limit / 4;
  static std::atomic<uint64_t> left;
  const auto runtime = MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = 32 * MiB});
  const auto ledger = RuntimeAccess::Ledger(RuntimeAccess::Bind(Session(runtime, quarter)));
  struct Machine {
    Machine() { AvailableMemoryForTests() = []() noexcept { return std::optional(left.load()); }; }
    ~Machine() { AvailableMemoryForTests() = nullptr; }
  } const machine;
  const auto kept = [&](uint64_t bytes) {
    const auto budget = std::make_shared<QueryBudget>(ledger, quarter, std::nullopt, nullptr, limit / 2);
    { const auto used = MutableBuffer::Allocate(budget, 20 * MiB); }
    CHECK(runtime->stats().kept_bytes >= 20 * MiB);
    left = bytes;
    CHECK(!budget->state()->AskForMore(quarter, true));
    return runtime->stats().kept_bytes;
  };
  CHECK(kept(quarter) >= 20 * MiB && kept(quarter - MiB) == 0);
}

// Kept pages never take the sum above the limit when blocks are freed either: whole pages are more
// than the bytes asked for, and results that a caller holds may fill the limit or exceed it.
void FreedMemoryStaysWithinTheLimit() {
  constexpr uint64_t limit = 64 * MiB;
  auto runtime = MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit});
  Session session(runtime, limit);
  std::vector<Buffer> results;
  const auto hold = [&](const auto& budget, uint64_t bytes) {
    results.push_back(MutableBuffer::Allocate(budget, bytes).Freeze());
    results.back().Export();
  };
  const auto fits = [&] {
    const auto stats = runtime->stats();
    return stats.kept_bytes == 0 || stats.working_live_bytes + stats.held_bytes + stats.kept_bytes <= limit;
  };
  Start(session, limit / 2, [&](const auto& budget) { hold(budget, 30 * MiB); })->Wait();
  // A little more than whole pages each, until the query and the result nearly fill the limit.
  Start(session, limit / 2, [&](const auto& budget) { CHECK(Fill(budget, kBlock + 64) >= 500); })->Wait();
  CHECK(runtime->stats().kept_bytes > limit / 4 && fits());
  Start(session, limit / 2, [&](const auto& budget) {
    hold(budget, 28 * MiB);
    auto block = MutableBuffer::Allocate(budget, 20 * MiB);
    CHECK(runtime->stats().held_bytes + runtime->stats().working_live_bytes > limit && fits());
    block = {};
    CHECK(fits());
    // The same for the arrays of an operator, which come from a memory resource.
    BudgetResource resource(budget);
    resource.deallocate(resource.allocate(20 * MiB, 64), 20 * MiB, 64);
    CHECK(fits());
    hold(budget, 20 * MiB);
    CHECK(fits());
  })->Wait();
  // Results alone exceed the limit now. Freeing one keeps only what fits beside the others.
  CHECK(runtime->stats().held_bytes == 78 * MiB);
  results.pop_back();
  CHECK(runtime->stats().held_bytes == 58 * MiB && runtime->stats().kept_bytes && fits());
}

// Four queries take and free blocks of odd sizes at the same time and use nearly the whole limit.
// Whenever all have what they asked for, kept memory has made room for all of them.
void ConcurrentRequestsStayWithinTheLimit() {
  constexpr uint64_t limit = 64 * MiB;
  constexpr std::size_t threads = 4;
  auto runtime = MakeKeepingRuntime({.cpu_threads = threads, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit});
  Session session(runtime, limit / threads);
  std::atomic<bool> exceeded{false}, kept{false};
  std::barrier all(threads, [&]() noexcept {
    const auto stats = runtime->stats();
    if (stats.working_live_bytes + stats.held_bytes + stats.kept_bytes > limit) exceeded = true;
    if (stats.kept_bytes) kept = true;
  });
  std::vector<std::shared_ptr<QueryState>> queries;
  for (std::size_t t = 0; t < threads; ++t) queries.push_back(Start(session, limit / threads, [&, t](const auto& budget) {
    std::minstd_rand random(static_cast<unsigned>(t + 1));
    std::vector<MutableBuffer> blocks;
    for (int round = 0; round < 400; ++round) {
      for (auto n = random() % (blocks.size() + 1); n; --n) blocks.pop_back();
      const std::size_t bytes = kBlock + 64 * (1 + random() % (random() % 4 ? 1000 : 32000));
      while (budget->state()->Available() >= bytes) blocks.push_back(MutableBuffer::Allocate(budget, bytes));
      all.arrive_and_wait();
    }
  }));
  for (const auto& query : queries) query->Wait();
  CHECK(!exceeded && kept);
}

// Two queries share the runtime and both run into their limits again and again. Each gets its
// whole budget every time, whatever the other one leaves behind.
void ConcurrentQueriesGetTheirWholeBudgets() {
  constexpr uint64_t limit = 64 * MiB;
  auto runtime = MakeKeepingRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit});
  Session session(runtime, limit / 2);
  std::vector<std::shared_ptr<QueryState>> queries;
  for (const std::size_t bytes : {std::size_t{64} << 10, std::size_t{3} << 20})
    queries.push_back(Start(session, limit / 2, [bytes](const auto& budget) {
      const auto all = budget->state()->Available() / bytes;
      for (int round = 0; round < 20; ++round) CHECK(Fill(budget, bytes) == all);
    }));
  for (const auto& query : queries) query->Wait();
  const auto stats = Idle(*runtime);
  CHECK(stats.kept_bytes && stats.kept_bytes <= limit);
}

// Each runtime keeps its own memory. Closing one gives back all of its own and nothing else, and
// a result that outlives its runtime stays readable.
void RuntimesKeepTheirOwnMemory() {
  constexpr uint64_t limit = 64 * MiB;
  const auto make = [] { return MakeKeepingRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit / 2}); };
  auto first = make(), second = make();
  Buffer result;
  for (const auto& runtime : {first, second}) {
    Session session(runtime, limit / 2);
    Start(session, limit / 2, [&](const auto& budget) {
      Fill(budget, MiB);
      auto buffer = MutableBuffer::Allocate(budget, MiB);
      std::memset(buffer.data(), 7, MiB);
      result = std::move(buffer).Freeze();
      result.Export();
    })->Wait();
  }
  const auto kept = second->stats().kept_bytes;
  CHECK(first->stats().kept_bytes && kept);
  first->Close();
  CHECK(first->stats().kept_bytes == 0 && second->stats().kept_bytes == kept);
  second->Close();
  CHECK(second->stats().kept_bytes == 0);
  second.reset();
  CHECK(result.data()[0] == std::byte{7} && result.data()[MiB - 1] == std::byte{7});
}

// A grouping near its limit, right after a large query, does what it does without kept memory:
// with a spill directory it writes the same bytes to disk, and without one it finishes or fails alike.
void SpillsAndFailsAsWithoutKeptMemory() {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::vector<Batch> batches;
  for (int64_t begin = 0; begin < 60000; begin += 1000) {
    std::vector<Cell> k, v;
    for (int64_t i = begin; i < begin + 1000; ++i) { k.push_back(i * 7919 % 60013); v.push_back(i); }
    batches.push_back(FixtureBatch(schema, {k, v}));
  }
  const auto table = Table::FromBatches(schema, batches);
  bool failed_once = false, spilled_once = false;
  for (const bool spill : {false, true}) {
    for (const uint64_t limit : {2 * MiB, 4 * MiB, 16 * MiB}) {
      std::array<std::pair<bool, uint64_t>, 2> outcome;
      for (const bool keep : {false, true}) {
        const auto directory = MakeTestDirectory("quixote-page-heap");
        {
          RuntimeOptions options{.cpu_threads = 1, .io_threads = 1, .memory_limit = 32 * MiB, .kept_memory_limit = keep ? 32 * MiB : 0};
          if (spill) options.spill_directory = directory;
          auto runtime = MakeKeepingRuntime(options);
          Session session(runtime, 32 * MiB);
          Start(session, 32 * MiB, [&](const auto& budget) { Fill(budget, 256 << 10); })->Wait();
          CHECK((Idle(*runtime).kept_bytes > 0) == keep);
          bool failed = false;
          try {
            const auto result = session.FromTable(table).GroupBy({Col("k")}, {Col("v").Sum()})
                                    .Collect({.memory_limit = limit, .max_contexts = 1});
            CHECK(result.num_rows() == 60000);
          } catch (const EngineError& error) {
            CHECK(error.code() == ErrorCode::ResourceLimit);
            failed = true;
          }
          outcome[keep] = {failed, Idle(*runtime).total_spilled_bytes};
        }
        std::filesystem::remove_all(directory);
      }
      CHECK(outcome[0] == outcome[1]);
      failed_once |= outcome[0].first;
      spilled_once |= outcome[0].second > 0;
    }
  }
  CHECK(failed_once && spilled_once);
}

#ifndef _WIN32
// After a fork the child has the memory but not the threads. It can read and free a result, and end.
void ForkedChildCanFreeResults() {
  constexpr uint64_t limit = 64 * MiB;
  auto runtime = MakeKeepingRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = limit, .kept_memory_limit = limit});
  Buffer result;
  {
    Session session(runtime, limit / 2);
    Start(session, limit / 2, [&](const auto& budget) {
      Fill(budget, MiB);
      auto buffer = MutableBuffer::Allocate(budget, MiB);
      std::memset(buffer.data(), 7, MiB);
      result = std::move(buffer).Freeze();
      result.Export();
    })->Wait();
  }
  const auto child = fork();
  CHECK(child >= 0);
  if (child == 0) {
    alarm(10);
    const bool readable = result.data()[0] == std::byte{7} && result.data()[MiB - 1] == std::byte{7};
    result = {};
    runtime.reset();
    _exit(readable ? 0 : 1);
  }
  int status = 0;
  CHECK(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

// The same while another thread uses the heap all the time, so that it often holds a lock and is
// changing the lists when the process forks. The child can also destroy the heap.
void ForkedChildTakesNoLock() {
  auto options = Manual(64 * MiB);
  options.idle = std::chrono::hours(1);
  auto heap = PageHeap::Make(options);
  // From the other thread's part, so that the child needs the lock that this thread uses.
  std::atomic<void*> block{nullptr};
  std::jthread other([&, used = heap.get()](std::stop_token stop) {
    block = used->Allocate(kBlock).data;
    std::array<void*, 64> blocks;
    while (!stop.stop_requested()) {
      for (auto& each : blocks) each = used->Allocate(kBlock).data;
      for (std::size_t i = 0; i < blocks.size(); ++i) used->Free(blocks[i * 37 % blocks.size()], kBlock);
    }
  });
  while (!block) std::this_thread::yield();
  for (int i = 0; i < 12; ++i) {
    const auto child = fork();
    CHECK(child >= 0);
    if (child == 0) {
      alarm(10);
      heap->Free(block, kBlock);
      heap->MakeRoom(1 << 30);
      heap->Close();
      const bool serves = heap->Allocate(kBlock).data;
      // Without the C++ allocator, which may be locked in the child.
      std::destroy_at(heap.release());
      _exit(serves ? 1 : 0);
    }
    int status = 0;
    CHECK(waitpid(child, &status, 0) == child);
    if (!WIFEXITED(status) || WEXITSTATUS(status) != 0) CHECK(!"the child ended with an error or waited for a lock");
  }
}

// Where the process may not reserve the address space, the runtime works without the heap.
void RunsWithoutAddressSpace() {
#if defined(__SANITIZE_THREAD__) || defined(QUIXOTE_ADDRESS_SANITIZER)
  return;  // These sanitizers need terabytes of address space themselves.
#endif
  const auto child = fork();
  CHECK(child >= 0);
  if (child == 0) {
    alarm(10);
    const rlimit space{4096 * MiB, 4096 * MiB};
    if (setrlimit(RLIMIT_AS, &space) != 0) _exit(0);
    try {
      auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = uint64_t{16} << 30});
      Session session(runtime, 64 * MiB);
      Start(session, 64 * MiB, [&](const auto& budget) { CHECK(Fill(budget, MiB) >= 60); })->Wait();
      if (runtime->stats().kept_bytes) _exit(2);
      // This one could still reserve its addresses, but would leave little for the rest of the process.
      _exit(MakeTestRuntime({.memory_limit = 64 * MiB, .kept_memory_limit = 64 * MiB})->kept_memory_limit() ? 3 : 0);
    } catch (...) { _exit(1); }
  }
  int status = 0;
  CHECK(waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
}
#endif

int main() {
  try {
    if (!SystemKeepsMemory()) {
      CHECK(!PageHeap::Make(Manual(64 * MiB)));
      return 0;
    }
    RUN(CloseEndsTheThread());  // First, while no thread of another test can disturb the count.
#if defined(__GLIBC__) && !defined(QUIXOTE_ADDRESS_SANITIZER)
    RUN(SmallBlocksEnlargeTheHeapInFewSteps());  // Before a test leaves a large heap behind, which a new thread takes over.
#endif
    RUN(FreedNeighboursServeALargerRequest());
    RUN(SmallRequestsStayWithTheirThread());
    RUN(KeepsNoMoreThanItsCap());
    RUN(ClosedHeapKeepsNothingThatIsFreedMeanwhile());
    RUN(MakingRoomWaitsForOtherThreads());
    RUN(ReleasedPagesLeaveTheProcess());
#if defined(__linux__)
    RUN(ACrashLeavesTheAddressesOut());
#endif
#if defined(QUIXOTE_LINUX_LARGE_PAGES)
    RUN(AddressesForgetThatTheyAskedForLargePages());
    RUN(TouchedMemoryIsSeen());
    RUN(ShardLargePagesSkipSmallAndClearOnShrink());
#endif
    RUN(IdleMemoryGoesBack());
    RUN(WhatNobodyNeedsGoesBack());
    RUN(EachPartKeepsWhatItsThreadNeeds());
    RUN(KeptMemoryYieldsToTheSystem());
    RUN(IdleThreadGivesMemoryBack());
    RUN(SanitizerSeesFreedAndForeignBytes());
    RUN(ConcurrentBlocksDoNotOverlap());
    RUN(KeptMemoryMakesRoomForAQuery());
    RUN(KeptPiecesMakeRoomForNewPages());
    RUN(KeptMemoryMakesRoomForResults());
    RUN(KeptMemoryMakesRoomForOtherProcesses());
    RUN(FreedMemoryStaysWithinTheLimit());
    RUN(ConcurrentRequestsStayWithinTheLimit());
    RUN(ConcurrentQueriesGetTheirWholeBudgets());
    RUN(RuntimesKeepTheirOwnMemory());
    RUN(SpillsAndFailsAsWithoutKeptMemory());
#ifndef _WIN32
    RUN(ForkedChildCanFreeResults());
    RUN(ForkedChildTakesNoLock());
    RUN(RunsWithoutAddressSpace());
#endif
  } catch (const std::exception& error) { std::cerr << error.what() << '\n'; return 1; }
}
