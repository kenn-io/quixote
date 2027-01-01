// SPDX-License-Identifier: MIT
// How the threads of the pool are created on demand, woken in LIFO order, and closed:
// several create others at the same time, any of these creations can fail, and
// several pools can start at once.
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <functional>
#include <latch>
#include <memory>
#include <mutex>
#include <set>
#include <system_error>
#include <thread>
#include <vector>

#include "check.h"
#include "executor.h"

#ifndef _WIN32
#include <dlfcn.h>
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#endif
#ifdef __linux__
#include <sched.h>
#endif

#ifndef _WIN32
namespace {
std::atomic<int> fail_at{0};       // Which creation from now on fails, counted from 1. Never if 0.
std::atomic<bool> fail_all{false}; // Fail every pthread_create when true.
std::atomic<int> live{0};          // Threads that have been created and have not ended.
std::atomic<int> pause_us{0};      // Optional delay after pthread_create to expose parent/child races.

struct Start {
  void* (*body)(void*);
  void* argument;
};
}  // namespace

// Takes the place of the library's function in this program.
#ifdef __GLIBC__
extern "C" int pthread_create(pthread_t* thread, const pthread_attr_t* attributes, void* (*body)(void*), void* argument) noexcept {
#else
extern "C" int pthread_create(pthread_t* thread, const pthread_attr_t* attributes, void* (*body)(void*), void* argument) {
#endif
  static const auto create = reinterpret_cast<decltype(&pthread_create)>(dlsym(RTLD_NEXT, "pthread_create"));
  if (fail_all.load(std::memory_order_relaxed)) return EAGAIN;
  if (fail_at.load() && fail_at.fetch_sub(1) == 1) return EAGAIN;
  live.fetch_add(1);
  const int error = create(thread, attributes, [](void* start) -> void* {
    const auto own = std::unique_ptr<Start>(static_cast<Start*>(start));
    void* result = own->body(own->argument);
    live.fetch_sub(1);
    return result;
  }, new Start{body, argument});
  if (error) live.fetch_sub(1);
  if (const int us = pause_us.load(std::memory_order_relaxed); us > 0) usleep(static_cast<useconds_t>(us));
  return error;
}
#endif

using quixote::detail::MakeThreadPool;

namespace {
// Each of the workers takes one of as many tasks, and all have to be there before one ends.
void AllWorkersWork(quixote::detail::Executor& pool) {
  const auto count = static_cast<std::ptrdiff_t>(pool.capacity());
  std::latch here(count);
  std::mutex mutex;
  std::set<std::thread::id> ids;
  for (std::ptrdiff_t i = 0; i < count; ++i)
    CHECK(pool.Submit([&] {
      here.arrive_and_wait();
      std::lock_guard lock(mutex);
      ids.insert(std::this_thread::get_id());
    }));
  pool.Drain();
  CHECK(ids.size() == pool.capacity());
}

void EveryCountOfThreadsStarts() {
  for (std::size_t count = 1; count <= 20; ++count) AllWorkersWork(*MakeThreadPool(count));
  AllWorkersWork(*MakeThreadPool(100));
}

// The next task often comes just when the only thread goes to sleep, after the one before. If that wake got lost, this would stand still.
void NoWakeIsLost() {
  const auto pool = MakeThreadPool(1);
  for (int i = 0; i < 400'000; ++i) {
    std::atomic<bool> done{false};
    CHECK(pool->Submit([&] { done.store(true, std::memory_order_release); }));
    while (!done.load(std::memory_order_acquire)) std::this_thread::yield();
    // A little later each time, so that it meets every step of the thread on its way to sleep.
    for (int spin = i % 400; spin > 0; --spin) std::atomic_signal_fence(std::memory_order_relaxed);
  }
}

void UnusedPoolsClose() {
  for (std::size_t count = 1; count <= 20; ++count) {
    MakeThreadPool(count);
    auto pool = MakeThreadPool(count);
    pool->Close();
    pool->Close();
  }
}

void PoolsStartSideBySide() {
  std::vector<std::thread> owners;
  std::atomic<int> failed{0};
  for (int i = 0; i < 10; ++i)
    owners.emplace_back([&] {
      try {
        for (int round = 0; round < 5; ++round) AllWorkersWork(*MakeThreadPool(16));
      } catch (...) { failed.fetch_add(1); }
    });
  for (auto& owner : owners) owner.join();
  CHECK(failed == 0);
}

void CloseWhileGrowingAndRunning() {
  for (int round = 0; round < 100; ++round) {
    auto pool = MakeThreadPool(32);
    std::atomic<int> ran{0};
    for (int i = 0; i < 32; ++i) {
      if (!pool->Submit([&] { ran.fetch_add(1, std::memory_order_relaxed); })) break;
    }
    pool->Close();
    CHECK(ran.load() <= 32);
  }
}

#ifndef _WIN32
void LazyCreationAndLifoWake() {
  const int before = live.load();
  auto pool = MakeThreadPool(64);
  // Creating the pool eagerly starts only worker 0.
  CHECK(live.load() == before + 1);

  // Sequential single tasks stay on that single worker.
  for (int i = 0; i < 20; ++i) {
    CHECK(pool->Submit([] {}));
    pool->Drain();
  }
  CHECK(live.load() == before + 1);

  // Eight concurrent tasks grow the pool to 8 workers, not 64.
  {
    std::latch eight(8);
    for (int i = 0; i < 8; ++i) CHECK(pool->Submit([&] { eight.arrive_and_wait(); }));
    pool->Drain();
  }
  CHECK(live.load() == before + 8);

  // Subsequent single tasks reuse recently parked workers (LIFO) instead of rotating across all 8.
  std::set<std::thread::id> seen;
  for (int i = 0; i < 64; ++i) {
    for (int y = 0; y < 8; ++y) std::this_thread::yield();
    std::thread::id who;
    CHECK(pool->Submit([&] { who = std::this_thread::get_id(); }));
    pool->Drain();
    seen.insert(who);
  }
  CHECK(live.load() == before + 8);
  CHECK(seen.size() < 8);

  pool->Close();
  CHECK(live.load() == before);
}

// Concurrent submitters must never lose a target increase even when a parent's
// pthread_create returns after its child has already finished SpawnChildren().
void ConcurrentSubmittersNeverLoseGrowth() {
  for (int round = 0; round < 60; ++round) {
    auto pool = MakeThreadPool(3);
    CHECK(pool->Submit([] {}));
    pool->Drain();
    pause_us.store(300, std::memory_order_relaxed);
    std::latch here(3), go(3);
    std::vector<std::thread> submitters;
    for (int s = 0; s < 3; ++s) {
      submitters.emplace_back([&] {
        go.arrive_and_wait();
        CHECK(pool->Submit([&] { here.arrive_and_wait(); }));
      });
    }
    for (auto& t : submitters) t.join();
    pause_us.store(0, std::memory_order_relaxed);
    pool->Drain();
  }
}

// Failure to create the first worker throws EAGAIN from MakeThreadPool with zero leaked threads.
// Later failures still finish queued work on existing workers and reclaim their slot indices so
// subsequent bursts can still reach full pool capacity once the system allows threads again.
void FailedCreationReachesTheCaller() {
  for (const int count : {1, 2, 9, 40}) {
    const int before = live.load();
    fail_at = 1;
    bool failed = false;
    try {
      (void)MakeThreadPool(count);
    } catch (const std::system_error& error) {
      failed = error.code().value() == EAGAIN;
    }
    fail_at = 0;
    CHECK(failed);
    CHECK(live.load() == before);
  }

  // Repeated mid-run failures must not permanently consume slot indices.
  {
    const int before = live.load();
    auto pool = MakeThreadPool(9);
    for (int i = 0; i < 8; ++i) {
      std::latch hold(1);
      fail_at = 1;
      CHECK(pool->Submit([&] { hold.wait(); }));
      CHECK(pool->Submit([] {}));
      hold.count_down();
      pool->Drain();
      fail_at = 0;
    }
    AllWorkersWork(*pool);
    pool->Close();
    CHECK(live.load() == before);
  }

  // Complete exhaustion after construction still completes all queued work on worker 0.
  {
    const int before = live.load();
    auto pool = MakeThreadPool(16);
    fail_all.store(true, std::memory_order_relaxed);
    std::atomic<int> done{0};
    for (int i = 0; i < 16; ++i) {
      CHECK(pool->Submit([&] {
        for (int spin = 0; spin < 2000; ++spin) std::atomic_signal_fence(std::memory_order_relaxed);
        done.fetch_add(1, std::memory_order_relaxed);
      }));
    }
    pool->Drain();
    fail_all.store(false, std::memory_order_relaxed);
    CHECK(done.load() == 16);
    AllWorkersWork(*pool);
    pool->Close();
    CHECK(live.load() == before);
  }
}

void InheritsConstructorContext() {
  // Block SIGUSR1 only AFTER creating the pool; lazily spawned workers must inherit the
  // constructor's unblocked mask, not the submitting thread's temporary mask.
  sigset_t orig_mask, blocked;
  sigemptyset(&blocked);
  sigaddset(&blocked, SIGUSR1);
  CHECK(pthread_sigmask(SIG_UNBLOCK, &blocked, &orig_mask) == 0);

  auto pool = MakeThreadPool(4);
  CHECK(pthread_sigmask(SIG_BLOCK, &blocked, nullptr) == 0);

#ifdef __linux__
  cpu_set_t orig_aff;
  CPU_ZERO(&orig_aff);
  const bool have_aff = sched_getaffinity(0, sizeof(orig_aff), &orig_aff) == 0;
  int orig_cpu_count = have_aff ? CPU_COUNT(&orig_aff) : 0;
  int first_cpu = -1;
  if (orig_cpu_count >= 2) {
    for (int c = 0; c < CPU_SETSIZE; ++c) {
      if (CPU_ISSET(c, &orig_aff)) { first_cpu = c; break; }
    }
    cpu_set_t single;
    CPU_ZERO(&single);
    CPU_SET(first_cpu, &single);
    (void)sched_setaffinity(0, sizeof(single), &single);
  }
#endif

  std::atomic<int> bad_mask{0}, bad_aff{0};
  std::latch all(4);
  for (int i = 0; i < 4; ++i) {
    CHECK(pool->Submit([&] {
      sigset_t cur;
      if (pthread_sigmask(SIG_SETMASK, nullptr, &cur) == 0 && sigismember(&cur, SIGUSR1))
        bad_mask.fetch_add(1, std::memory_order_relaxed);
#ifdef __linux__
      if (orig_cpu_count >= 2) {
        cpu_set_t cur_aff;
        CPU_ZERO(&cur_aff);
        if (sched_getaffinity(0, sizeof(cur_aff), &cur_aff) == 0 && CPU_COUNT(&cur_aff) != orig_cpu_count)
          bad_aff.fetch_add(1, std::memory_order_relaxed);
      }
#endif
      all.arrive_and_wait();
    }));
  }
  pool->Drain();

#ifdef __linux__
  if (orig_cpu_count >= 2) (void)sched_setaffinity(0, sizeof(orig_aff), &orig_aff);
#endif
  (void)pthread_sigmask(SIG_SETMASK, &orig_mask, nullptr);
  CHECK(bad_mask.load() == 0);
  CHECK(bad_aff.load() == 0);
}
#endif
}  // namespace

int main() {
  EveryCountOfThreadsStarts();
  NoWakeIsLost();
  UnusedPoolsClose();
  PoolsStartSideBySide();
  CloseWhileGrowingAndRunning();
#ifndef _WIN32
  LazyCreationAndLifoWake();
  ConcurrentSubmittersNeverLoseGrowth();
  FailedCreationReachesTheCaller();
  InheritsConstructorContext();
#endif
  std::puts("thread pool: ok");
}
