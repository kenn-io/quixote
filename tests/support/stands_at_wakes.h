// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <semaphore>
#include <thread>
#include <utility>

#include "chosen_order.h"
#include "runtime.h"

// Lets the other contexts of a ChosenOrder run in the middle of a step: after a wake, the context that woke them stands still until
// they have gone as far as they can, so until all of them wait or are done. Then it goes on. On a busy machine that happens by
// itself, and a step that has shared out its work can then find nothing left of it. Without this, a ChosenOrder changes from one
// context to another only between steps, and the thread sanitizer sees nothing wrong either, since each access has its turn.
//
//   auto [runtime, order] = ChosenOrder::Make({4, 1, 256 << 20});
//   order->Seed(seed);
//   order->StandAtWakes(2);  // At one wake in two, which the seed decides. At all of them with 1.
//   ...                      // Every stage of every query then does so, without a line of its own.
//
// Who wakes the others while it holds a lock would keep them from it. So it stands still when it gives back the last one. To
// know that, this file puts functions of its own in the place of those that take and return locks. So only one source file of a
// program can include it. Nobody stands still where kCanStand is false: where the system has other names for those functions, and
// with the thread sanitizer, which needs its own.
#if defined(__SANITIZE_THREAD__)
#define QUIXOTE_COUNTS_LOCKS 0
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer)
#define QUIXOTE_COUNTS_LOCKS 0
#endif
#endif
#if !defined(QUIXOTE_COUNTS_LOCKS) && defined(__GLIBC__)
#define QUIXOTE_COUNTS_LOCKS 1
#endif

class StandsAtWakes {
 public:
#if QUIXOTE_COUNTS_LOCKS
  static constexpr bool kCanStand = true;
#else
  static constexpr bool kCanStand = false;
#endif
  // How often somebody has stood still in this program.
  static uint64_t Times() { return times_; }

  static void Locked() noexcept { ++locks_; }
  static void Unlocked() noexcept {
    if (!--locks_ && std::exchange(owes_, false)) Stand();
  }

 private:
  // More steps than that while one context stands still mean that the others do not wait for it, but ask again and again.
  static constexpr std::size_t kMostSteps = 1'000'000;

  static void AfterWake() noexcept {
    // Only the steps of a ChosenOrder can stand still: nobody else could run the others.
    auto* const order = ChosenOrder::Current();
    if (!order || !order->StandsNow()) return;
    if (locks_) owes_ = true;
    else Stand();
  }

  // Runs the others while the thread that it belongs to stands still. They need a thread of their own, since the engine remembers
  // some things for each thread, such as whom a wake is for. If one of them stands still too, that thread has a helper as well.
  class Helper {
   public:
    ~Helper() {
      order_ = nullptr;
      begin_.release();
      thread_.join();
    }
    void RunOthers(ChosenOrder* order) {
      order_ = order;
      begin_.release();
      end_.acquire();
    }

   private:
    void Work() {
      for (;; end_.release()) {
        begin_.acquire();
        if (!order_) return;
        if (order_->RunSteps(kMostSteps) < kMostSteps) continue;
        std::fputs("while one context stands still, the others run on and on\n", stderr);
        std::abort();
      }
    }
    ChosenOrder* order_ = nullptr;
    std::binary_semaphore begin_{0}, end_{0};
    std::thread thread_{[this] { Work(); }};
  };

  static void Stand() noexcept {
    ++times_;
    static thread_local Helper helper;
    helper.RunOthers(ChosenOrder::Current());
  }

  static inline std::atomic<uint64_t> times_ = 0;
  static inline constinit thread_local int locks_ = 0;
  static inline constinit thread_local bool owes_ = false;
  static inline const bool set_ = kCanStand && (quixote::detail::after_wake = &AfterWake);
};

#if QUIXOTE_COUNTS_LOCKS
#include <dlfcn.h>
#include <pthread.h>

// Calls the function of the library, and then `count` if that took the lock.
#define QUIXOTE_TAKES_LOCK(name, lock_type)                                                     \
  extern "C" int name(lock_type* lock) noexcept {                                               \
    static constinit std::atomic<int (*)(lock_type*)> known = nullptr;                          \
    auto* take = known.load(std::memory_order_relaxed);                                         \
    if (!take) known = take = reinterpret_cast<int (*)(lock_type*)>(dlsym(RTLD_NEXT, #name));   \
    const int error = take(lock);                                                               \
    if (!error) StandsAtWakes::Locked();                                                        \
    return error;                                                                               \
  }
#define QUIXOTE_RETURNS_LOCK(name, lock_type)                                                   \
  extern "C" int name(lock_type* lock) noexcept {                                               \
    static constinit std::atomic<int (*)(lock_type*)> known = nullptr;                          \
    auto* give = known.load(std::memory_order_relaxed);                                         \
    if (!give) known = give = reinterpret_cast<int (*)(lock_type*)>(dlsym(RTLD_NEXT, #name));   \
    const int error = give(lock);                                                               \
    if (!error) StandsAtWakes::Unlocked();                                                      \
    return error;                                                                               \
  }
QUIXOTE_TAKES_LOCK(pthread_mutex_lock, pthread_mutex_t)
QUIXOTE_TAKES_LOCK(pthread_mutex_trylock, pthread_mutex_t)
QUIXOTE_RETURNS_LOCK(pthread_mutex_unlock, pthread_mutex_t)
QUIXOTE_TAKES_LOCK(pthread_rwlock_rdlock, pthread_rwlock_t)
QUIXOTE_TAKES_LOCK(pthread_rwlock_tryrdlock, pthread_rwlock_t)
QUIXOTE_TAKES_LOCK(pthread_rwlock_wrlock, pthread_rwlock_t)
QUIXOTE_TAKES_LOCK(pthread_rwlock_trywrlock, pthread_rwlock_t)
QUIXOTE_RETURNS_LOCK(pthread_rwlock_unlock, pthread_rwlock_t)
#undef QUIXOTE_TAKES_LOCK
#undef QUIXOTE_RETURNS_LOCK
#endif
