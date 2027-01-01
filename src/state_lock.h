// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <exception>
#include <mutex>

namespace quixote::detail {
// If a test sets this, it counts how often contexts lock a state that they share.
inline std::atomic<std::atomic<uint64_t>*> state_locks{nullptr};

// Holds the lock of a state that the contexts of an operator share. An exception can leave that state half changed. The
// query then fails, but contexts that wait for the lock can get it before the runtime knows. So `broken` is set first.
// Whoever gets the lock looks at it and leaves the state alone.
class StateLock : public std::unique_lock<std::mutex> {
 public:
  template <class... How>
  StateLock(std::mutex& mutex, std::atomic<bool>& broken, How... how) : unique_lock(mutex, how...), broken_(broken) {
    if (auto* const count = state_locks.load(std::memory_order_relaxed)) count->fetch_add(1, std::memory_order_relaxed);
  }
  ~StateLock() { if (std::uncaught_exceptions() > exceptions_) broken_ = true; }
  StateLock(const StateLock&) = delete;
  StateLock& operator=(const StateLock&) = delete;

 private:
  std::atomic<bool>& broken_;
  const int exceptions_ = std::uncaught_exceptions();
};
}  // namespace quixote::detail
