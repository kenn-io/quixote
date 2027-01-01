// SPDX-License-Identifier: MIT
// How the threads of the pool are created: several create others at the same time, any of these creations can fail, and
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

namespace {
std::atomic<int> fail_at{0};  // Which creation from now on fails, counted from 1. Never if 0.
std::atomic<int> live{0};     // Threads that have been created and have not ended.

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
  if (fail_at.load() && fail_at.fetch_sub(1) == 1) return EAGAIN;
  live.fetch_add(1);
  const int error = create(thread, attributes, [](void* start) -> void* {
    const auto own = std::unique_ptr<Start>(static_cast<Start*>(start));
    void* result = own->body(own->argument);
    live.fetch_sub(1);
    return result;
  }, new Start{body, argument});
  if (error) live.fetch_sub(1);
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
    for (volatile int spin = i % 400; spin; spin = spin - 1) {}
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

#ifndef _WIN32
// The first, a middle or the last thread cannot be created. The caller gets that error, and no thread is left.
void FailedCreationReachesTheCaller() {
  for (const int count : {1, 2, 3, 9, 40})
    for (int nth = 1; nth <= count; ++nth) {
      const int before = live.load();
      fail_at = nth;
      bool failed = false;
      try {
        MakeThreadPool(count);
      } catch (const std::system_error& error) {
        failed = error.code().value() == EAGAIN;
      }
      fail_at = 0;
      CHECK(failed);
      CHECK(live.load() == before);
    }
  AllWorkersWork(*MakeThreadPool(9));
}
#endif
}  // namespace

int main() {
  EveryCountOfThreadsStarts();
  NoWakeIsLost();
  UnusedPoolsClose();
  PoolsStartSideBySide();
#ifndef _WIN32
  FailedCreationReachesTheCaller();
#endif
  std::puts("thread pool: ok");
}
