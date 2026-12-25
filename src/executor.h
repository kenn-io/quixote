// SPDX-License-Identifier: MIT
#pragma once
#include <chrono>
#include <cstddef>
#include <functional>
#include <limits>
#include <memory>

namespace quixote::detail {
class Executor {
 public:
  virtual ~Executor() = default;
  virtual bool Submit(std::function<void()> task) = 0;
  virtual std::size_t capacity() const noexcept = 0;
  virtual std::size_t metadata_bytes() const noexcept = 0;
  // A dedicated worker may continue in place while its executor has no queued
  // external work. Shared arenas return to their scheduler between ready turns.
  virtual bool CanContinueInPlace(std::size_t runtime_queued = 0) const noexcept {
    (void)runtime_queued;
    return false;
  }
  virtual bool IsWorker() const noexcept = 0;
  virtual void Drain() = 0;
  virtual void Close() = 0;
};
std::unique_ptr<Executor> MakeThreadPool(std::size_t workers);
// For tasks that can wait as long as they like. It has no thread before the first task and as many as run at the same
// time after that, unless the system gives no more. One without work for `idle_time` ends, by default two seconds. A test
// can say after how many threads the system gives none.
std::unique_ptr<Executor> MakeWaitingThreads(std::chrono::nanoseconds idle_time,
                                             std::size_t most = std::numeric_limits<std::size_t>::max());
std::unique_ptr<Executor> MakeWaitingThreads();
}  // namespace quixote::detail
