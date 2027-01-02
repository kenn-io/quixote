// SPDX-License-Identifier: MIT
#include <algorithm>
#include <barrier>
#include <array>
#include <cstring>
#include <future>
#include <iostream>
#include <limits>
#include <optional>
#include <random>
#include <exception>
#include <latch>
#include <thread>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "batch.h"
#include "check.h"
#include "run_test.h"
#include "failing_resource.h"
#include "large_pages.h"
#include "memory.h"
#include "table_input.h"
#include "quixote/error.h"

using namespace quixote;
using namespace quixote::detail;

void IndependentAllocationsWhileLedgerIsBusy() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 256);
  BudgetResource resource(budget);
  std::promise<void> done;
  auto completed = done.get_future();
  std::latch started(1);
  std::unique_lock lock(ledger->mutex);
  std::jthread worker([&] {
    started.count_down();
    {
      auto buffer = MutableBuffer::Allocate(budget, 32);
      std::pmr::vector<int64_t> values(&resource);
      values.resize(4, 97);
      buffer.data()[0] = std::byte{17};
      CHECK(values.back() == 97 && buffer.data()[0] == std::byte{17});
    }
    done.set_value();
  });
  started.wait();
  const auto progress = completed.wait_for(std::chrono::seconds(2));
  lock.unlock();
  worker.join();
  CHECK(progress == std::future_status::ready);
  CHECK(ledger->stats().working_live_bytes == 0 && ledger->stats().peak_working_bytes == 64);
}

void ConcurrentWorkingCeilings() {
  for (int round = 0; round < 16; ++round) {
    auto ledger = std::make_shared<MemoryLedger>();
    std::array budgets{std::make_shared<QueryBudget>(ledger, 128),
                       std::make_shared<QueryBudget>(ledger, 128)};
    CHECK(ledger->stats().peak_working_bytes == 0);
    CHECK(ledger->stats().peak_reserved_bytes == 256);
    std::array<bool, 8> accepted{};
    std::barrier phases(9);
    std::vector<std::thread> workers;
    for (std::size_t i = 0; i < accepted.size(); ++i) workers.emplace_back([&, i] {
      BudgetResource resource(budgets[i / 4]);
      MutableBuffer buffer;
      Buffer retained;
      std::pmr::vector<std::byte> values(&resource);
      phases.arrive_and_wait();
      try {
        if (round % 2) {
          values.resize(128, std::byte{37});
        } else {
          buffer = MutableBuffer::Allocate(budgets[i / 4], 128);
          buffer.data()[0] = std::byte{37};
        }
        accepted[i] = true;
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
      phases.arrive_and_wait();
      phases.arrive_and_wait();
      if (accepted[i]) {
        if (round % 2) resource.Export();
        else { retained = std::move(buffer).Freeze(); retained.Export(); }
      }
      phases.arrive_and_wait();
      phases.arrive_and_wait();
      if (accepted[i]) CHECK((round % 2 ? values.front() : retained.data()[0]) == std::byte{37});
    });
    phases.arrive_and_wait();
    phases.arrive_and_wait();
    CHECK(int(accepted[0]) + accepted[1] + accepted[2] + accepted[3] == 1);
    CHECK(int(accepted[4]) + accepted[5] + accepted[6] + accepted[7] == 1);
    CHECK(ledger->stats().peak_held_bytes == 0);
    CHECK(ledger->stats().working_live_bytes == 256);
    CHECK(ledger->stats().active_reserved_bytes == 256);
    phases.arrive_and_wait();
    phases.arrive_and_wait();
    CHECK(ledger->stats().working_live_bytes == 0);
    CHECK(ledger->stats().held_bytes == 256);
    phases.arrive_and_wait();
    for (auto& worker : workers) worker.join();
    CHECK(ledger->stats().working_live_bytes == 0);
    CHECK(ledger->stats().held_bytes == 0);
    budgets = {};
    {
      auto smaller = std::make_shared<QueryBudget>(ledger, 64);
      auto output = MutableBuffer::Allocate(smaller, 32).Freeze();
      output.Export();
    }
    CHECK(ledger->stats().active_reserved_bytes == 0);
    CHECK(ledger->stats().metadata_logical_bytes == 0);
    const auto stats = ledger->stats();
    CHECK(stats.peak_working_bytes == 256);
    CHECK(stats.peak_reserved_bytes == 256);
    CHECK(stats.peak_held_bytes == 256);
  }
}

// A claim that finds too little left lowers the balance for an instant before it
// puts the bytes back. Claims that do fit must not see that dip. Threads that
// want `large` get in each other's way, because it fits only once. `small`
// always fits beside it.
void ClaimsThatFitSucceedBesideClaimsThatDoNot() {
  constexpr uint64_t limit = 4096, large = 3072, small = limit - large;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, limit);
  const auto state = budget->state();
  std::atomic<bool> stop{false};
  std::atomic<int> refused{0}, oversized{0};
  std::vector<std::thread> workers;
  for (int i = 0; i < 2; ++i) workers.emplace_back([&, i] {
    do {
      if (state->Reserve(limit + 1 + i, true)) refused.fetch_add(1);  // Must never be granted.
      oversized.fetch_add(1, std::memory_order_relaxed);
    } while (!stop.load(std::memory_order_relaxed));
  });
  for (int i = 0; i < 6; ++i) workers.emplace_back([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      if (state->Reserve(large, true)) state->ReleaseWorking(large);
    }
  });
  for (int i = 0; i < 20000; ++i) {
    if (state->Reserve(small, true)) state->ReleaseWorking(small);
    else refused.fetch_add(1);
  }
  stop = true;
  for (auto& worker : workers) worker.join();
  CHECK(oversized.load() > 0 && refused.load() == 0);
  CHECK(ledger->stats().peak_working_bytes <= limit);
  CHECK(state->Reserve(limit, true) && !state->Reserve(1, true));
  state->ReleaseWorking(limit);
  CHECK(ledger->stats().working_live_bytes == 0);
}

// Many threads claim more than there is, so claims fail all the time. What was granted never exceeds the limit, and
// nobody reads less memory in use than there is. Meanwhile the grant becomes smaller, and a second query comes and goes.
void ManyThreadsNearTheLimit() {
  constexpr uint64_t kLimit = 64 << 20, kKept = 5 << 20, kLess = 48 << 20;
  constexpr int kThreads = 32, kSteps = 3000;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, kLimit);
  const auto state = budget->state();
  CHECK(state->Reserve(kKept));  // All the time.
  std::atomic<uint64_t> granted{kKept};
  std::atomic<int> refused{0}, wrong{0};
  std::barrier start(kThreads + 1), holding(kThreads);
  std::vector<std::thread> workers;
  for (int t = 0; t < kThreads; ++t) workers.emplace_back([&, t] {
    std::mt19937 random(t);
    start.arrive_and_wait();
    // All of them at once want twice the limit, so some are refused, also if the threads take turns on one core.
    const bool first = state->Reserve(4 << 20, true).has_value();
    if (!first) ++refused;
    holding.arrive_and_wait();
    if (first) state->ReleaseWorking(4 << 20);
    for (int i = 0; i < kSteps; ++i) {
      const uint64_t bytes = 1 + random() % (i % 8 ? 4 << 20 : 40 << 20);
      const auto announced = state->Reserve(bytes, true);
      if (!announced) {
        ++refused;
        continue;
      }
      // Counted here after the claim and no longer before the release, so this is at most what is in use.
      const auto now = granted.fetch_add(bytes) + bytes;
      const auto used = state->Used();
      if (now > kLimit || used < kKept + bytes || used > kLimit || *announced < kKept + bytes ||
          ledger->stats().working_live_bytes < kKept + bytes) ++wrong;
      granted.fetch_sub(bytes);
      state->ReleaseWorking(bytes);
      if (state->Used() < kKept || state->Available() > kLimit - kKept) ++wrong;
    }
  });
  start.arrive_and_wait();
  for (int i = 0; i < 200; ++i) {
    QueryBudget other(ledger, 1 << 20);
    auto buffer = MutableBuffer::Allocate(std::make_shared<QueryBudget>(ledger, 1 << 20), 1000);  // It outlives its query.
    CHECK(other.state()->Reserve(1 << 19));
    if (ledger->stats().working_live_bytes < kKept + (1 << 19) + 1000) ++wrong;
    other.state()->ReleaseWorking(1 << 19);
    if (i == 100) budget->RestrictRemaining(kLess);
  }
  for (auto& worker : workers) worker.join();
  CHECK(refused > 0 && wrong == 0 && granted == kKept);
  CHECK(state->Used() == kKept && state->Available() == state->reservation - kKept);
  CHECK(ledger->stats().working_live_bytes == kKept && ledger->stats().peak_working_bytes <= ledger->stats().peak_reserved_bytes);
  CHECK(ledger->working_announced >= kKept && ledger->working_announced <= 3 * kKept);
  budget->Close();
  CHECK(ledger->working_announced == kKept);
  state->ReleaseWorking(kKept);
  CHECK(ledger->working_announced == 0 && ledger->stats().working_live_bytes == 0);
}

// One thread gives a large block back, so what the query has announced goes down, while others claim. When all stand still,
// the ledger still counts at least what is in use. Each step changes the thread on a loaded machine, so there are not more
// rounds. memory_orders_test has every order of these steps.
void AnnouncementsKeepUpWithClaims() {
  constexpr uint64_t kLimit = 1 << 30, kLarge = 16 << 20, kSmall = 3 << 20;
  constexpr int kClaims = 3, kRounds = 1000;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, kLimit);
  const auto state = budget->state();
  std::atomic<int> wrong{0};
  std::barrier step(kClaims + 1, [&]() noexcept {
    const auto used = state->Used(), announced = ledger->working_announced.load();
    if (announced < used || announced > 3 * used + (128 << 10) || announced != state->announced) ++wrong;
  });
  std::vector<std::thread> workers;
  for (int t = 0; t <= kClaims; ++t) workers.emplace_back([&, t] {
    for (int round = 0; round < kRounds; ++round) {
      if (t == kClaims) state->Reserve(kLarge);
      step.arrive_and_wait();
      if (t == kClaims) state->ReleaseWorking(kLarge);
      else state->Reserve(kSmall);
      step.arrive_and_wait();
      if (t != kClaims) state->ReleaseWorking(kSmall);
      step.arrive_and_wait();
    }
  });
  for (auto& worker : workers) worker.join();
  budget->Close();
  CHECK(wrong == 0 && ledger->working_announced == 0);
  // With one query, the peak is exact, also if threads look at the numbers while they change.
  const auto peak = ledger->stats().peak_working_bytes;
  CHECK(peak >= kLarge && peak <= kLarge + kClaims * kSmall);
}

// One thread gives much back, so the query announces less. Another one claims in the middle of that. What it got must be
// announced when the claim returns, or other queries count it too low. This does by hand what the first thread does.
void AClaimIsAnnouncedWhenItReturns() {
  constexpr uint64_t kBefore = 64 << 20, kClaimed = 60 << 20, kOther = 50 << 20;
  for (int round = 0; round < 10; ++round) {
    auto ledger = std::make_shared<MemoryLedger>();
    QueryBudget budget(ledger, uint64_t{1} << 30), other(ledger, uint64_t{1} << 30);
    const auto state = budget.state();
    state->Reserve(kBefore);
    ++state->announcements;
    state->remaining += kBefore;
    std::thread claims([&] {
      state->Reserve(kClaimed);
      other.state()->Reserve(kOther);
    });
    while (state->Used() != kClaimed) std::this_thread::yield();
    for (int i = 0; i < round; ++i) std::this_thread::yield();
    // It has looked at what is in use before the claim.
    ledger->working_announced -= state->announced;
    state->announced = 0;
    ++state->announcements;
    claims.join();
    CHECK(state->announced >= kClaimed && ledger->working_announced >= kClaimed + kOther);
    state->ReleaseWorking(kClaimed);
    other.state()->ReleaseWorking(kOther);
    CHECK(ledger->stats().peak_working_bytes >= kClaimed + kOther);
  }
}

// With one query, the peak is exact, although the ledger hears only of large changes.
void PeakOfOneQueryIsExact() {
  auto ledger = std::make_shared<MemoryLedger>();
  {
    auto budget = std::make_shared<QueryBudget>(ledger, uint64_t{1} << 30);
    std::vector<MutableBuffer> buffers;
    for (int i = 0; i < 100; ++i) buffers.push_back(MutableBuffer::Allocate(budget, 300'001));
    buffers.erase(buffers.begin(), buffers.begin() + 90);
    for (int i = 0; i < 50; ++i) buffers.push_back(MutableBuffer::Allocate(budget, 7));
    CHECK(ledger->stats().working_live_bytes == 10 * 300'001 + 50 * 7);
    CHECK(ledger->stats().peak_working_bytes == 100 * 300'001);
  }
  CHECK(ledger->stats().working_live_bytes == 0 && ledger->stats().peak_working_bytes == 100 * 300'001);
}

// What claims and releases return decides how many pages are kept. It stays exact while the grant becomes smaller.
void ClaimsAndReleasesSeeAGrantThatShrinks() {
  constexpr uint64_t kKept = 5000, kSmall = 300, kLess = 1 << 20;
  constexpr int kTimes = 100000;
  auto ledger = std::make_shared<MemoryLedger>();
  QueryBudget budget(ledger, (kTimes + 1) * kLess);
  const auto state = budget.state();
  CHECK(state->Reserve(kKept));
  std::atomic<bool> stop{false};
  int wrong = 0;
  std::thread worker([&] {
    do {
      if (state->Reserve(kSmall) != kKept + kSmall) ++wrong;
      if (state->ReleaseWorking(kSmall) != kKept) ++wrong;
    } while (!stop.load(std::memory_order_relaxed));
  });
  for (int i = 0; i < kTimes; ++i) budget.RestrictRemaining(state->Available() - kLess / 2);
  stop = true;
  worker.join();
  state->ReleaseWorking(kKept);
  CHECK(wrong == 0);
}

#ifndef _WIN32
// Threads change the numbers all the time, so one of them is often in the middle of it when the process forks. The child has
// none of these threads. It must not wait for them when it lets go of its memory.
void AForkedChildLetsGoOfItsMemory() {
  constexpr uint64_t kLarge = 8 << 20;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4 * kLarge + 1000);
  const auto state = budget->state();
  std::atomic<bool> stop{false};
  std::vector<std::thread> busy;
  for (int i = 0; i < 6; ++i) busy.emplace_back([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      if (state->Reserve(kLarge, true)) state->ReleaseWorking(kLarge);
    }
  });
  bool ended = true;
  for (int i = 0; i < 300 && ended; ++i) {
    state->Reserve(1000);
    const auto child = fork();
    if (child == 0) {
      alarm(10);
      state->ReleaseWorking(1000);
      budget->Close();
      budget.reset();
      _exit(0);
    }
    state->ReleaseWorking(1000);
    int status = 0;
    ended = child > 0 && waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0;
  }
  stop = true;
  for (auto& thread : busy) thread.join();
  CHECK(ended);
}
#endif

void AvailableNeverExposesWrappedOverdraw() {
  constexpr uint64_t limit = 4096, chunk = 512;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, limit);
  const auto state = budget->state();
  CHECK(state->Available() == limit);
  CHECK(state->Reserve(chunk, true));
  CHECK(state->Available() == limit - chunk);
  state->ReleaseWorking(chunk);
  CHECK(state->Available() == limit);

  std::atomic<bool> stop{false};
  std::atomic<int> overflowed{0}, oversized{0};
  std::vector<std::thread> workers;
  for (int i = 0; i < 6; ++i) workers.emplace_back([&, i] {
    do {  // At least once, also if the readers are done before this thread gets a core.
      if (state->Reserve(limit + 1024 + i, true)) overflowed.fetch_add(1);
      oversized.fetch_add(1, std::memory_order_relaxed);
    } while (!stop.load(std::memory_order_relaxed));
  });
  for (int i = 0; i < 2; ++i) workers.emplace_back([&] {
    while (!stop.load(std::memory_order_relaxed)) {
      if (state->Reserve(chunk, true)) state->ReleaseWorking(chunk);
    }
  });
  auto read_available = [&] {
    for (int i = 0; i < 50000; ++i) {
      if (state->Available() > limit) overflowed.fetch_add(1);
    }
  };
  std::thread reader_a(read_available), reader_b(read_available);
  reader_a.join();
  reader_b.join();
  stop = true;
  for (auto& worker : workers) worker.join();
  CHECK(oversized.load() > 0 && overflowed.load() == 0);
  CHECK(state->Available() == limit);
  CHECK(budget->RestrictRemaining(1024));
  CHECK(state->Available() == 1024);
  CHECK(ledger->stats().working_live_bytes == 0);
}

void CloseDuringAllocation() {
  struct BlockingResource : std::pmr::memory_resource {
    std::latch entered{1}, release{1};
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
      entered.count_down();
      release.wait();
      return std::pmr::new_delete_resource()->allocate(bytes, alignment);
    }
    void do_deallocate(void* data, std::size_t bytes, std::size_t alignment) override {
      std::pmr::new_delete_resource()->deallocate(data, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  };
  auto ledger = std::make_shared<MemoryLedger>();
  {
    auto upstream = std::make_shared<BlockingResource>();
    auto budget = std::make_shared<QueryBudget>(ledger, 128);
    BudgetResource resource(budget, upstream);
    std::pmr::vector<int64_t> values(&resource);
    std::exception_ptr error;
    std::thread allocating([&] {
      try { values.resize(8, 91); }
      catch (...) { error = std::current_exception(); }
    });
    upstream->entered.wait();
    budget->Close();
    CHECK(ledger->stats().active_reserved_bytes == 0);
    CHECK(ledger->stats().working_live_bytes == 64);
    bool busy = false;
    try { resource.Export(); }
    catch (const EngineError& e) { busy = e.code() == ErrorCode::Invalid; }
    CHECK(busy);
    upstream->release.count_down();
    allocating.join();
    if (error) std::rethrow_exception(error);
    CHECK(values.front() == 91 && values.back() == 91);
    resource.Export();
    CHECK(ledger->stats().working_live_bytes == 0 && ledger->stats().held_bytes == 64);
    budget.reset();
    bool closed = false;
    try { values.reserve(16); }
    catch (const EngineError& e) { closed = e.code() == ErrorCode::Invalid; }
    CHECK(closed && values.front() == 91);
  }
  CHECK(ledger->stats().held_bytes == 0 && ledger->stats().working_live_bytes == 0);
  CHECK(ledger->stats().metadata_logical_bytes == 0);
}

// The contexts of a query allocate and free through one resource at the same time. Every
// byte is counted once: what the threads still hold is the live count, and the export moves it.
void ContextsShareOneResource() {
  constexpr int kThreads = 8, kRounds = 4000;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  uint64_t kept_bytes = 0;
  {
    std::vector<std::pmr::vector<int64_t>> kept;
    for (int t = 0; t < kThreads; ++t) kept.emplace_back(&resource);
    std::barrier start(kThreads);
    std::vector<std::jthread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        start.arrive_and_wait();
        for (int r = 0; r < kRounds; ++r) {
          std::pmr::vector<int64_t> scratch(&resource);
          scratch.resize(1 + (r + t) % 16, r);
        }
        kept[t].resize(t + 1, t);
      });
    }
    threads.clear();
    for (const auto& values : kept) kept_bytes += values.capacity() * sizeof(int64_t);
    CHECK(ledger->stats().working_live_bytes == kept_bytes);
    resource.Export();
    CHECK(ledger->stats().working_live_bytes == 0 && ledger->stats().held_bytes == kept_bytes);
  }
  CHECK(ledger->stats().held_bytes == 0);
}

// A result is exported while other threads free blocks of its resource. A block freed before
// the export leaves the working count and one freed after it leaves the held count. A block
// counted in both, or in neither, leaves one of the two counts wrong at the end.
void ExportWhileOtherThreadsFree() {
  constexpr int kThreads = 4, kBlocks = 64, kBytes = 64;
  for (int round = 0; round < 200; ++round) {
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, kThreads * kBlocks * kBytes);
    BudgetResource resource(budget);
    std::array<std::array<void*, kBlocks>, kThreads> blocks;
    for (auto& mine : blocks)
      for (auto& block : mine) block = resource.allocate(kBytes, alignof(int64_t));
    std::barrier start(kThreads + 1);
    std::vector<std::jthread> threads;
    for (int t = 0; t < kThreads; ++t) {
      threads.emplace_back([&, t] {
        start.arrive_and_wait();
        for (void* block : blocks[t]) resource.deallocate(block, kBytes, alignof(int64_t));
      });
    }
    start.arrive_and_wait();
    resource.Export();
    threads.clear();
    const auto stats = ledger->stats();
    CHECK(stats.working_live_bytes == 0 && stats.held_bytes == 0);
  }
}

void VectorFailureAndRollback() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto upstream = std::make_shared<FailingResource>();
  auto budget = std::make_shared<QueryBudget>(ledger, 256);
  BudgetResource resource(budget, upstream);
  {
    std::pmr::vector<int64_t> values(&resource);
    values.reserve(8);
    values.assign({13, 29, 47});
    upstream->fail_next = true;
    bool failed = false;
    try {
      values.reserve(16);
    } catch (const std::bad_alloc&) {
      failed = true;
    }
    CHECK(failed);
    CHECK(ledger->stats().working_live_bytes == 64);
    CHECK(upstream->live_bytes == 64);
    CHECK(values[0] == 13 && values[2] == 47);
    values.reserve(16);
    CHECK(ledger->stats().working_live_bytes == 128);
    failed = false;
    try {
      values.reserve(32);
    } catch (const EngineError& error) {
      failed = error.code() == ErrorCode::ResourceLimit;
    }
    CHECK(failed);
    CHECK(values.size() == 3 && values[1] == 29);
    CHECK(ledger->stats().working_live_bytes == 128);
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  CHECK(upstream->live_bytes == 0);
  budget.reset();
  CHECK(ledger->stats().active_reserved_bytes == 0);
}

void ShrinksOnlyWithMemoryForACopy() {
  auto ledger = std::make_shared<MemoryLedger>();
  const auto budget = std::make_shared<QueryBudget>(ledger, 256);
  BudgetResource resource(budget);
  std::pmr::vector<int64_t> values({13, 29, 47}, &resource), others(&resource);
  values.reserve(16);
  others.reserve(14);  // Now 16 bytes are left, and the copy takes 24.
  ShrinkIfPossible(values);
  CHECK(values.capacity() == 16 && std::ranges::equal(values, std::array{13, 29, 47}));
  std::pmr::vector<int64_t>(&resource).swap(others);
  ShrinkIfPossible(values);
  CHECK(std::ranges::equal(values, std::array{13, 29, 47}) && ledger->stats().working_live_bytes == 24);
}

void SharedAllocationHandoff() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto upstream = std::make_shared<FailingResource>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  auto writable = MutableBuffer::Allocate(budget, 4096, 64, upstream);
  CHECK(reinterpret_cast<uintptr_t>(writable.data()) % 64 == 0);
  std::memset(writable.data(), 42, writable.size());
  auto original = std::move(writable).Freeze();
  auto left = original.Slice(0, 128);
  auto right = original.Slice(64, 128);
  original = {};
  left.Export();
  right.Export();
  CHECK(ledger->stats().held_bytes == 4096);
  CHECK(ledger->stats().working_live_bytes == 0);
  CHECK(ledger->stats().active_reserved_bytes == 4096);
  // The same query can allocate again while its previous output is retained.
  auto next = MutableBuffer::Allocate(budget, 4096);
  next = {};
  budget.reset();
  CHECK(ledger->stats().active_reserved_bytes == 0);
  left = {};
  CHECK(ledger->stats().held_bytes == 4096);
  CHECK(right.data()[0] == std::byte{42} && right.data()[127] == std::byte{42});
  right = {};
  CHECK(ledger->stats().held_bytes == 0);
  CHECK(upstream->live_bytes == 0);
}

void OwnerOutlivesRuntime() {
  auto ledger = std::make_shared<MemoryLedger>();
  std::weak_ptr<MemoryLedger> observer = ledger;
  auto upstream = std::make_shared<FailingResource>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64);
  auto writable = MutableBuffer::Allocate(budget, 64, 64, upstream);
  writable.data()[5] = std::byte{91};
  auto output = std::move(writable).Freeze();
  output.Export();
  budget.reset();
  ledger.reset();
  CHECK(output.data()[5] == std::byte{91});
  CHECK(observer.lock()->stats().held_bytes == 64);
  output = {};
  CHECK(upstream->live_bytes == 0);
  CHECK(observer.expired());
}

// A query can end while a batch still waits in its output, and its caller can drop everything else.
void WaitingBufferOutlivesItsQuery() {
  auto ledger = std::make_shared<MemoryLedger>();
  std::weak_ptr<MemoryLedger> observer = ledger;
  auto upstream = std::make_shared<FailingResource>();
  auto budget = std::make_shared<QueryBudget>(ledger, 64);
  auto writable = MutableBuffer::Allocate(budget, 64, 64, upstream);
  writable.data()[5] = std::byte{91};
  auto waiting = std::move(writable).Freeze();
  budget.reset();
  ledger.reset();
  CHECK(waiting.data()[5] == std::byte{91});
  CHECK(observer.lock()->stats().working_live_bytes == 64);
  auto delivered = waiting.Slice(0, 8);
  delivered.Export();
  CHECK(observer.lock()->stats().working_live_bytes == 0 && observer.lock()->stats().held_bytes == 64);
  waiting = {};
  CHECK(delivered.data()[5] == std::byte{91});
  delivered = {};
  CHECK(upstream->live_bytes == 0 && observer.expired());
}

void ReclaimExclusiveAllocation() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128);
  auto upstream = std::make_shared<FailingResource>();
  auto writable = MutableBuffer::Allocate(budget, 128, 64, upstream);
  writable.data()[77] = std::byte{91};
  const auto* address = writable.data();
  auto buffer = std::move(writable).Freeze();
  auto alias = buffer.Slice(64, 32);
  CHECK(MutableBuffer::TryReuse(budget, buffer, 128).size() == 0);
  CHECK(buffer.data()[77] == std::byte{91} && alias.data()[13] == std::byte{91});
  buffer = {};
  auto other_budget = std::make_shared<QueryBudget>(ledger, 128);
  CHECK(MutableBuffer::TryReuse(other_budget, alias, 128).size() == 0);
  CHECK(MutableBuffer::TryReuse(budget, alias, 129).size() == 0);
  // Reclaiming a slice restores the full allocation, without allocating or
  // reducing its charge to the logical slice length.
  upstream->fail_next = true;
  auto reclaimed = MutableBuffer::TryReuse(budget, alias, 100);
  CHECK(reclaimed.data() == address && reclaimed.size() == 128);
  CHECK(alias.size() == 0 && alias.data() == nullptr);
  CHECK(reclaimed.data()[77] == std::byte{91});
  CHECK(upstream->fail_next && upstream->live_bytes == 128);
  CHECK(ledger->stats().working_live_bytes == 128 && ledger->stats().held_bytes == 0);
  auto held = std::move(reclaimed).Freeze();
  held.Export();
  CHECK(MutableBuffer::TryReuse(budget, held, 128).size() == 0);
  CHECK(held.data()[77] == std::byte{91} && ledger->stats().held_bytes == 128);
  held = {};
  CHECK(upstream->live_bytes == 0 && ledger->stats().held_bytes == 0);

  auto foreign_owner = std::make_shared<std::array<std::byte, 128>>();
  (*foreign_owner)[7] = std::byte{37};
  auto foreign = Buffer::Import(ledger, foreign_owner, *foreign_owner);
  CHECK(MutableBuffer::TryReuse(budget, foreign, 128).size() == 0);
  CHECK(foreign.data()[7] == std::byte{37});
  auto closed = MutableBuffer::Allocate(budget, 128).Freeze();
  budget->Close();
  CHECK(MutableBuffer::TryReuse(budget, closed, 128).size() == 0);
  CHECK(closed.size() == 128 && ledger->stats().working_live_bytes == 128);
}

void CopyMutableScratch() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128);
  auto scratch = MutableBuffer::Allocate(budget, 32);
  std::memset(scratch.data(), 17, scratch.size());
  auto output = Buffer::Copy(budget, {scratch.data(), scratch.size()});
  output.Export();
  std::memset(scratch.data(), 63, scratch.size());
  CHECK(output.data()[0] == std::byte{17});
  CHECK(ledger->stats().working_live_bytes == 32);
  CHECK(ledger->stats().held_bytes == 32);
}

void ResourceHandoff() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128);
  BudgetResource resource(budget);
  {
    std::pmr::vector<int64_t> values(&resource);
    values.reserve(8);
    values.push_back(71);
    resource.Export();
    resource.Export();
    budget.reset();
    CHECK(ledger->stats().working_live_bytes == 0);
    CHECK(ledger->stats().held_bytes == 64);
    CHECK(values[0] == 71);
    bool failed = false;
    try {
      values.reserve(16);
    } catch (const EngineError& error) {
      failed = error.code() == ErrorCode::Invalid;
    }
    CHECK(failed);
  }
  CHECK(ledger->stats().held_bytes == 0);
}

void FreeLargeBlocksOfANode() {
  // Two nodes. The blocks of 2 and 4 MiB are the last two numbers of a line. Those for devices do not count.
  constexpr std::string_view text =
      "Node 0, zone      DMA      0      0      0      0      0      0      0      0      1      1      2 \n"
      "Node 0, zone   Normal 695429 311321 631961 355899 187993  48779  43394  16861   4029     10      3 \n"
      "Node 1, zone   Normal      5      5      5      5      5      5      5      5      5      0      0 \n";
  CHECK(FreeInLargeBlocks(text, 0) == (10 * 2 + 3 * 4) * (uint64_t{1} << 20));
  CHECK(FreeInLargeBlocks(text, 1) == 0);
  CHECK(!FreeInLargeBlocks(text, 2));
  // Cut off within the second line, as by a buffer that is too small.
  CHECK(FreeInLargeBlocks(text.substr(0, 120), 0) == 0);
  for (const std::string_view other : {"", "\n\n", "Node", "Node x, zone Normal 1", "Node 0", "nothing like it"})
    CHECK(!FreeInLargeBlocks(other, 0));
  CHECK(LargePagesOnRequest("always [madvise] never\n"));
  CHECK(!LargePagesOnRequest("[always] madvise never\n") && !LargePagesOnRequest("always madvise [never]\n"));
}

void LargePagesAreAskedForOnce() {
  constexpr uint64_t MiB = 1 << 20;
  LargePageAccount shared;
  const char blocks[4]{};
  std::size_t in_use = 0;  // The first ones, from beginning to end.
  struct {
    LargePageAccount& shared;
    const char* blocks;
    std::size_t& in_use;
    uint64_t Take(const char* data, uint64_t bytes, uint64_t free) {
      return shared.Take(data, bytes, free, [&](const void* other, uint64_t size) {
        return static_cast<const char*>(other) < blocks + in_use ? 0 : size;
      });
    }
    uint64_t GiveBack(const char* data) { return shared.GiveBack(data); }
  } account{shared, blocks, in_use};
  // Half of 6,000 MiB, in two parts. The memory still counts as free until it is used.
  CHECK(account.Take(&blocks[0], 2000 * MiB, 6000 * MiB) == 2000 * MiB);
  CHECK(account.Take(&blocks[1], 2000 * MiB, 6000 * MiB) == 1000 * MiB);
  CHECK(account.Take(&blocks[2], 2000 * MiB, 6000 * MiB) == 0);
  // The first block is in use now. It has left the free ones, and only the second one still needs some of them.
  in_use = 1;
  CHECK(account.Take(&blocks[2], 2000 * MiB, 4000 * MiB) == 1000 * MiB);
  CHECK(account.Take(&blocks[3], 2000 * MiB, 4000 * MiB) == 0);
  // A block gives back all that it has asked for, used or not. One that has not asked gives nothing back.
  CHECK(account.GiveBack(&blocks[0]) == 2000 * MiB && account.GiveBack(&blocks[3]) == 0);
  CHECK(account.Take(&blocks[3], 5000 * MiB, 6000 * MiB) == 1000 * MiB);
  CHECK(account.GiveBack(&blocks[2]) == 1000 * MiB);
  CHECK(account.GiveBack(&blocks[1]) == 1000 * MiB && account.GiveBack(&blocks[3]) == 1000 * MiB);
  // Nothing is left behind.
  CHECK(account.Take(&blocks[3], 3000 * MiB, 6000 * MiB) == 3000 * MiB && account.GiveBack(&blocks[3]) == 3000 * MiB);
  // While somebody looks at a block, it is freed and an equal one takes its place. That one still counts.
  const auto whole = [](const void*, uint64_t bytes) { return bytes; };
  CHECK(shared.Take(&blocks[0], 2000 * MiB, 6000 * MiB, whole) == 2000 * MiB);
  const auto replaced = [&](const void*, uint64_t) -> uint64_t {
    CHECK(shared.GiveBack(&blocks[0]) == 2000 * MiB);
    CHECK(shared.Take(&blocks[1], 2000 * MiB, UINT64_MAX, whole) == 2000 * MiB);
    return 0;
  };
  CHECK(shared.Take(&blocks[2], 2000 * MiB, 6000 * MiB, replaced) == 1000 * MiB);
  CHECK(shared.GiveBack(&blocks[1]) == 2000 * MiB && shared.GiveBack(&blocks[2]) == 1000 * MiB);
  // It looks at no more blocks than it has to, and at none if there is not enough room for any block.
  std::size_t looks = 0;
  const auto used = [&](const void*, uint64_t) -> uint64_t { return ++looks, 0; };
  for (int i = 0; i < 3; ++i) CHECK(shared.Take(&blocks[i], 1000 * MiB, UINT64_MAX, whole) == 1000 * MiB);
  CHECK(shared.Take(&blocks[3], 1000 * MiB, 62 * MiB, used) == 0 && looks == 0);
  CHECK(shared.Take(&blocks[3], 1000 * MiB, 6000 * MiB, used) == 1000 * MiB && looks == 1);
  for (const auto& block : blocks) CHECK(shared.GiveBack(&block) == 1000 * MiB);
  // Whole large pages only, and no small part of a block.
  CHECK(account.Take(&blocks[0], 100 * MiB, 83 * MiB) == 40 * MiB && account.GiveBack(&blocks[0]) == 40 * MiB);
  CHECK(account.Take(&blocks[0], 100 * MiB, 40 * MiB) == 0);

  // Many threads at once. Some blocks are freed while others are counted again, because there is no room for one more.
  constexpr std::size_t kMost = LargePageAccount::kMostBlocks;
  std::vector<char> many(kMost + 1);
  const auto half = [](const void*, uint64_t bytes) { return bytes / 2; };
  const auto take = [&](std::size_t i) { return shared.Take(&many[i], 32 * MiB, UINT64_MAX, half) == 32 * MiB; };
  std::vector<std::thread> threads;
  for (std::size_t t = 0; t < 4; ++t)
    threads.emplace_back([&, t] {
      for (std::size_t i = t; i < kMost; i += 4) {
        CHECK(take(i));
        if (i % 16 == t) CHECK(shared.Take(&many[kMost], 32 * MiB, 64 * MiB, half) == 0);
        if (i < kMost / 2 && i % 3 == 0) CHECK(shared.GiveBack(&many[i]) == 32 * MiB && take(i));
      }
    });
  for (auto& thread : threads) thread.join();
  CHECK(!take(kMost));  // The table is full.
  for (std::size_t i = 0; i < kMost; ++i) CHECK(shared.GiveBack(&many[i]) == 32 * MiB);
  CHECK(shared.Take(&many[0], 32 * MiB, 64 * MiB, [](const void*, uint64_t) -> uint64_t { throw std::logic_error("none is left"); }) == 32 * MiB);
}

void LargeResourceHandoff() {
  // Exercise a partial page at the limit without populating the whole allocation.
  constexpr std::size_t bytes = (32U << 20) + 1;
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, bytes);
  BudgetResource resource(budget);
  auto* data = static_cast<std::byte*>(resource.allocate(bytes, 64));
  data[bytes / 2] = std::byte{29};
  data[bytes - 1] = std::byte{37};
  bool limited = false;
  try { (void)resource.allocate(1); }
  catch (const EngineError& error) { limited = error.code() == ErrorCode::ResourceLimit; }
  CHECK(limited && ledger->stats().working_live_bytes == bytes);
  resource.Export();
  budget.reset();
  const auto stats = ledger->stats();
  CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0);
  CHECK(stats.peak_working_bytes == bytes && stats.held_bytes == bytes);
#ifndef _WIN32
  // A child can free its copy without entering the inherited ledger.
  auto child = fork();
  CHECK(child >= 0);
  if (!child) {
    resource.deallocate(data, bytes, 64);
    _exit(ledger->held == bytes ? 0 : 1);
  }
  int status;
  CHECK(waitpid(child, &status, 0) == child);
  CHECK(WIFEXITED(status) && WEXITSTATUS(status) == 0);
#endif
  CHECK(data[bytes / 2] == std::byte{29} && data[bytes - 1] == std::byte{37});
  resource.deallocate(data, bytes, 64);
  CHECK(ledger->stats().held_bytes == 0);
}

void ExternalOwnership() {
  auto ledger = std::make_shared<MemoryLedger>();
  int releases = 0;
  auto owner = std::shared_ptr<int64_t>(new int64_t(123), [&](int64_t* ptr) {
    ++releases;
    delete ptr;
  });
  auto buffer = Buffer::Import(ledger, owner,
      {reinterpret_cast<const std::byte*>(owner.get()), sizeof(int64_t)});
  auto alias = buffer.Slice(0, 8);
  owner.reset();
  buffer.Export();
  buffer = {};
  CHECK(ledger->stats().imported_logical_bytes == 8);
  CHECK(ledger->stats().held_bytes == 0);
  CHECK(ledger->stats().working_live_bytes == 0);
  int64_t value;
  std::memcpy(&value, alias.data(), sizeof(value));
  CHECK(value == 123 && releases == 0);
  alias = {};
  CHECK(releases == 1);
  CHECK(ledger->stats().imported_logical_bytes == 0);
}

void ConcurrentAliasExport() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  auto buffer = MutableBuffer::Allocate(budget, 4096).Freeze();
  auto alias = buffer.Slice(256, 32);
  std::barrier start(3);
  std::thread first([&] { start.arrive_and_wait(); buffer.Export(); });
  std::thread second([&] { start.arrive_and_wait(); alias.Export(); });
  start.arrive_and_wait();
  first.join();
  second.join();
  CHECK(ledger->stats().held_bytes == 4096);
  CHECK(ledger->stats().working_live_bytes == 0);
}

void InvalidRequests() {
  bool failed = false;
  try {
    (void)CheckedSize(std::numeric_limits<std::size_t>::max(), 2);
  } catch (const EngineError& error) {
    failed = error.code() == ErrorCode::ResourceLimit;
  }
  CHECK(failed);
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 128);
  failed = false;
  try {
    (void)MutableBuffer::Allocate(budget, 8, 3);
  } catch (const EngineError& error) {
    failed = error.code() == ErrorCode::Invalid;
  }
  CHECK(failed && ledger->stats().working_live_bytes == 0);
  auto buffer = MutableBuffer::Allocate(budget, 8).Freeze();
  failed = false;
  try {
    (void)buffer.Slice(7, std::numeric_limits<std::size_t>::max());
  } catch (const EngineError& error) {
    failed = error.code() == ErrorCode::Invalid;
  }
  CHECK(failed);
}

void OwnedFailureAndMetadataLifetime() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto upstream = std::make_shared<FailingResource>();
  {
    auto budget = std::make_shared<QueryBudget>(ledger, 4096);
    const auto metadata_before = ledger->stats().metadata_logical_bytes;
    upstream->fail_next = true;
    bool failed = false;
    try { (void)MutableBuffer::Allocate(budget, 128, 64, upstream); }
    catch (const std::bad_alloc&) { failed = true; }
    CHECK(failed);
    CHECK(ledger->stats().working_live_bytes == 0);
    CHECK(ledger->stats().metadata_logical_bytes == metadata_before);
    auto values = MutableBuffer::Allocate(budget, 128, 64, upstream).Freeze();
    const Schema schema{{Field{"x", Type::Int64, true, {}}}, {}};
    const std::array columns{Column{values, {}, 0}};
    auto batch = MakeBatch(budget, schema, 16, columns);
    ExportBatch(batch);
    CHECK(ledger->stats().held_bytes > 128);  // Includes the column descriptor storage.
  }
  CHECK(ledger->stats().held_bytes == 0);
  CHECK(ledger->stats().working_live_bytes == 0);
  CHECK(ledger->stats().metadata_logical_bytes == 0);
  CHECK(ledger->stats().active_reserved_bytes == 0);
  CHECK(upstream->live_bytes == 0);
}

void ReservationFailureAndClose() {
  auto ledger = std::make_shared<MemoryLedger>();
  bool failed = false;
  try { (void)QueryBudget(ledger, 0); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);
  auto large = std::make_shared<QueryBudget>(ledger, std::numeric_limits<uint64_t>::max());
  const auto metadata_before = ledger->stats().metadata_logical_bytes;
  failed = false;
  try { (void)QueryBudget(ledger, 1); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::ResourceLimit; }
  CHECK(failed);
  CHECK(ledger->stats().active_reserved_bytes == std::numeric_limits<uint64_t>::max());
  CHECK(ledger->stats().metadata_logical_bytes == metadata_before);
  large->Close();
  large->Close();
  CHECK(ledger->stats().active_reserved_bytes == 0);
  failed = false;
  try { (void)MutableBuffer::Allocate(large, 8); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed && ledger->stats().working_live_bytes == 0);
}

// Who takes spare memory back waits for the threads that read it. So if one of these asks for memory nevertheless, it gets an
// error, and does not wait for itself.
void AReaderOfSpareMemoryDoesNotTakeItBack() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 256);
  BudgetResource resource(budget);
  struct Owner {
    BudgetResource& resource;
    void* memory = resource.allocate(192);
    void GiveBack() noexcept { if (memory) resource.deallocate(std::exchange(memory, nullptr), 192); }
  } owner{resource};
  budget->state()->AddSpare(&owner, [](void* self) noexcept { static_cast<Owner*>(self)->GiveBack(); });
  const auto before = BudgetState::asked_while_reading.load();
  ++spare_readings;
  CHECK(!resource.TryAllocate(128, 64) && BudgetState::asked_while_reading == before);
  bool failed = false;
  try { resource.deallocate(resource.allocate(128), 128); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::ResourceLimit; }
  --spare_readings;
  CHECK(failed && owner.memory && BudgetState::asked_while_reading == before + 1);
  resource.deallocate(resource.allocate(128), 128);
  CHECK(!owner.memory && BudgetState::asked_while_reading == before + 1);
  budget->state()->RemoveSpare(&owner);
}

void LedgerLifetimeDuringForeignRelease() {
  std::weak_ptr<MemoryLedger> lifetime;
  bool released = false, ledger_live_at_release = false;
  uint64_t imported_at_release = 1;
  Buffer buffer;
  {
    auto ledger = std::make_shared<MemoryLedger>();
    lifetime = ledger;
    auto storage = std::shared_ptr<std::array<std::byte, 8>>(
        new std::array<std::byte, 8>{std::byte{7}}, [&](auto* data) {
          if (auto retained = lifetime.lock()) {
            ledger_live_at_release = true;
            imported_at_release = retained->stats().imported_logical_bytes;
          }
          released = true;
          delete data;
        });
    buffer = Buffer::Import(ledger, storage, *storage);
  }
  CHECK(!lifetime.expired() && buffer.data()[0] == std::byte{7});
  auto alias = buffer.Slice(0, 1);
  buffer = {};
  CHECK(!released && !lifetime.expired());
  alias = {};
  CHECK(released && ledger_live_at_release && imported_at_release == 0);
  CHECK(lifetime.expired());
}

void BatchValidation() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  const std::array<std::byte, 1> bits{std::byte{0x3c}};
  auto buffer = Buffer::Copy(budget, bits);
  const Schema boolean_schema{{Field{"b", Type::Boolean, false, {}}}, {}};
  std::array columns{Column{buffer, buffer, 2}};
  auto batch = MakeBatch(budget, boolean_schema, 4, columns);
  CHECK(batch.num_rows() == 4 && Columns(batch)[0].offset == 2);
  bool failed = false;
  try { (void)MakeBatch(budget, boolean_schema, 5, columns); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);  // The fifth validity bit is zero for a non-nullable field.
  columns[0].offset = 7;
  failed = false;
  try { (void)MakeBatch(budget, boolean_schema, 2, columns); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);  // Two bits at offset seven need a second byte.
  const Schema int_schema{{Field{"i", Type::Int64, true, {}}}, {}};
  columns[0].offset = 0;
  failed = false;
  try { (void)MakeBatch(budget, int_schema, 1, columns); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Invalid; }
  CHECK(failed);
  auto empty = MakeBatch(budget, Schema{}, 0, {});
  CHECK(Table::FromBatches(Schema{}, {empty}).num_rows() == 0);
  auto huge = MakeBatch(budget, Schema{}, std::numeric_limits<uint64_t>::max(), {});
  failed = false;
  try { (void)Table::FromBatches(Schema{}, {huge, huge}); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::ResourceLimit; }
  CHECK(failed);
}

void BatchOwnership() {
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 4096);
  auto writable = MutableBuffer::Allocate(budget, 16);
  int64_t literals[] = {11, 23};
  std::memcpy(writable.data(), literals, sizeof(literals));
  auto values = std::move(writable).Freeze();
  auto external_owner = std::make_shared<std::array<int64_t, 2>>(std::array<int64_t, 2>{37, 41});
  auto external = Buffer::Import(ledger, external_owner,
      {reinterpret_cast<const std::byte*>(external_owner->data()), 16});
  Schema schema{{Field{"x", Type::Int64, false, {{"unit", "items"}}},
                 Field{"z", Type::Int64, false, {}}}, {{"source", "fixture"}}};
  std::vector<Column> columns{{values, {}, 0}, {external, {}, 0}};
  auto batch = MakeBatch(budget, schema, 2, columns);
  schema.fields[0].name = "mutated";
  CHECK(batch.schema().fields[0].name == "x");
  auto table = Table::FromBatches(batch.schema(), {batch, batch});
  CHECK(table.num_rows() == 4 && table.batches().size() == 2);
  ExportBatch(batch);
  CHECK(ledger->stats().working_live_bytes == 0);
  CHECK(ledger->stats().held_bytes >= 16);
  CHECK(ledger->stats().imported_logical_bytes == 16);
  budget.reset();
  external_owner.reset();
  int64_t value;
  std::memcpy(&value, Columns(table.batches()[1])[0].values.data() + 8, 8);
  CHECK(value == 23);
  std::memcpy(&value, Columns(table.batches()[1])[1].values.data() + 8, 8);
  CHECK(value == 41);
  CHECK(table.schema().fields[0].metadata[0].second == "items");
  auto wrong_schema = table.schema();
  wrong_schema.fields[0].type = Type::Boolean;
  bool failed = false;
  try { (void)Table::FromBatches(wrong_schema, {batch}); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::Type; }
  CHECK(failed);
}

void TableInputLeaseOwnsOriginalBuffers() {
  auto target = std::make_shared<MemoryLedger>();
  std::weak_ptr<MemoryLedger> observer = target;
  auto foreign = std::make_shared<MemoryLedger>();
  std::optional<TableInputLease> lease;
  int releases = 0;
  bool ledger_alive_at_release = false;
  uint64_t imported_at_release = UINT64_MAX;
  {
    auto budget = std::make_shared<QueryBudget>(target, 128);
    BudgetResource scratch(budget);
    auto source_budget = std::make_shared<QueryBudget>(foreign, 4096);
    auto owner = std::shared_ptr<std::array<int64_t, 2>>(
        new std::array<int64_t, 2>{11, 23}, [&](auto* values) {
          if (auto ledger = observer.lock()) {
            ledger_alive_at_release = true;
            imported_at_release = ledger->stats().imported_logical_bytes;
          }
          delete values; ++releases;
        });
    auto values = Buffer::Import(foreign, owner,
        {reinterpret_cast<const std::byte*>(owner->data()), 16});
    const Schema schema{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};
    const std::array columns{Column{values.Slice(0, 8), {}, 0},
                             Column{values.Slice(8, 8), {}, 0}};
    auto batch = MakeBatch(source_budget, schema, 1, columns);
    ExportBatch(batch);
    lease.emplace(target, Table::FromBatches(schema, {batch, batch}), &scratch);
  }
  CHECK(releases == 0);
  // One logical import per batch, deduplicating its two slices; physical storage is 16.
  CHECK(target->stats().imported_logical_bytes == 32);
  CHECK(target->stats().working_live_bytes == 0);
  CHECK(lease->table().num_rows() == 2);
  int64_t value;
  std::memcpy(&value, Columns(lease->table().batches()[1])[1].values.data(), 8);
  CHECK(value == 23);
  target.reset();
  CHECK(!observer.expired());
  lease.reset();
  CHECK(releases == 1);
  CHECK(ledger_alive_at_release && imported_at_release == 0);
  CHECK(observer.expired());
  CHECK(foreign->stats().imported_logical_bytes == 0);
}

int main() {
  try {
    RUN(VectorFailureAndRollback());
    RUN(ShrinksOnlyWithMemoryForACopy());
    RUN(SharedAllocationHandoff());
    RUN(OwnerOutlivesRuntime());
    RUN(WaitingBufferOutlivesItsQuery());
    RUN(ReclaimExclusiveAllocation());
    RUN(CopyMutableScratch());
    RUN(ResourceHandoff());
    RUN(FreeLargeBlocksOfANode());
    RUN(LargePagesAreAskedForOnce());
    RUN(LargeResourceHandoff());
    RUN(ExternalOwnership());
    RUN(ConcurrentAliasExport());
    RUN(InvalidRequests());
    RUN(OwnedFailureAndMetadataLifetime());
    RUN(ReservationFailureAndClose());
    RUN(AReaderOfSpareMemoryDoesNotTakeItBack());
    RUN(LedgerLifetimeDuringForeignRelease());
    RUN(BatchValidation());
    RUN(BatchOwnership());
    RUN(TableInputLeaseOwnsOriginalBuffers());
    RUN(IndependentAllocationsWhileLedgerIsBusy());
    RUN(ConcurrentWorkingCeilings());
    RUN(ContextsShareOneResource());
    RUN(ExportWhileOtherThreadsFree());
    RUN(ClaimsThatFitSucceedBesideClaimsThatDoNot());
  RUN(ManyThreadsNearTheLimit());
  RUN(AnnouncementsKeepUpWithClaims());
  RUN(AClaimIsAnnouncedWhenItReturns());
  RUN(PeakOfOneQueryIsExact());
  RUN(ClaimsAndReleasesSeeAGrantThatShrinks());
#ifndef _WIN32
  RUN(AForkedChildLetsGoOfItsMemory());
#endif
    RUN(AvailableNeverExposesWrappedOverdraw());
    RUN(CloseDuringAllocation());
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
