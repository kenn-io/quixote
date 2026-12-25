// SPDX-License-Identifier: MIT
#include "executor.h"
#include "worker_thread.h"

#include <condition_variable>
#include <limits>
#include <list>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>

namespace quixote::detail {
namespace {
using Task = std::function<void()>;

// Each task is given to one thread that is idle, or to a new one. So none waits behind another. The thread that went idle
// last takes the next one. If they took turns, a burst of 100 tasks and then one now and then would keep all 100 awake.
class WaitingThreads final : public Executor {
 public:
  explicit WaitingThreads(std::chrono::nanoseconds idle_time) : idle_time_(idle_time) {}
  ~WaitingThreads() override { Close(); }

  // Throws if the system gives no thread. Not during Close().
  bool Submit(Task task) override {
    if (!task) return false;
    std::list<Thread>::iterator thread;
    {
      std::lock_guard lock(mutex_);
      if (closed_) return false;
      ++busy_;
      if (idle_) {
        idle_->task.swap(task);
        idle_->ready.notify_one();  // Under the lock: the thread can end soon after it has the task.
        Remove(*idle_);
        return true;
      }
      try {
        thread = threads_.emplace(threads_.end());
      } catch (...) {
        Settle();
        throw;
      }
      thread->task.swap(task);
    }
    // Without the lock, because this can take long on a busy machine.
    try {
      thread->worker.emplace([this, thread] { Run(thread); });
    } catch (...) {
      thread->task.swap(task);  // Its captures go after the lock.
      std::lock_guard lock(mutex_);
      threads_.erase(thread);
      Settle();
      throw;
    }
    std::lock_guard lock(mutex_);
    thread->has_worker = true;
    return true;
  }
  std::size_t capacity() const noexcept override { return std::numeric_limits<std::size_t>::max(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this); }
  bool IsWorker() const noexcept override { return current_ == this; }
  // Returns when all threads are idle.
  void Drain() override {
    if (IsWorker()) throw std::logic_error("a waiting thread cannot drain itself");
    std::unique_lock lock(mutex_);
    settled_.wait(lock, [&] { return !busy_; });
  }
  void Close() override {
    if (IsWorker()) throw std::logic_error("a waiting thread cannot close itself");
    std::call_once(close_, [&] {
      std::list<Thread> all;
      {
        std::lock_guard lock(mutex_);
        closed_ = true;
        all.splice(all.end(), threads_);
        all.splice(all.end(), ended_);
        for (auto& thread : all) thread.ready.notify_one();
      }
      for (auto& thread : all) thread.worker->Join();
    });
  }

 private:
  struct Thread {
    std::optional<Worker> worker;
    bool has_worker = false;  // `worker` is complete. The thread can run before that.
    std::condition_variable ready;
    Task task;  // Always swapped: in libc++ a moved function can keep a copy of its captures.
    Thread *before = nullptr, *after = nullptr;  // among the idle threads
  };

  void Add(Thread& thread) noexcept {
    thread.before = nullptr;
    thread.after = std::exchange(idle_, &thread);
    if (thread.after) thread.after->before = &thread;
  }
  void Remove(Thread& thread) noexcept {
    (thread.before ? thread.before->after : idle_) = thread.after;
    if (thread.after) thread.after->before = thread.before;
  }
  void Settle() noexcept {
    if (!--busy_) settled_.notify_all();
  }

  void Run(std::list<Thread>::iterator self) noexcept {
    // Never reset. The destructors of the host's thread-local objects run after this function. They must not wait for this
    // thread either.
    current_ = this;
    Task task;
    self->task.swap(task);
    for (;;) {
      task();
      task = {};
      std::unique_lock lock(mutex_);
      Settle();
      if (closed_) return;
      Add(*self);
      // A source with small batches has the next task already. Then this thread need not go to sleep.
      lock.unlock();
      std::this_thread::yield();
      lock.lock();
      while (!self->ready.wait_for(lock, idle_time_, [&] { return self->task || closed_; }))
        if (self->has_worker) return End(self, lock);
      if (!self->task) return;
      self->task.swap(task);
    }
  }

  // Each thread that ends joins the one that ended before it. So none is left over, and nobody waits with a lock.
  void End(std::list<Thread>::iterator self, std::unique_lock<std::mutex>& lock) noexcept {
    Remove(*self);
    std::list<Thread> earlier;
    earlier.swap(ended_);
    ended_.splice(ended_.end(), threads_, self);
    lock.unlock();
    for (auto& thread : earlier) thread.worker->Join();
  }

  static thread_local const WaitingThreads* current_;
  const std::chrono::nanoseconds idle_time_;
  std::mutex mutex_;
  std::list<Thread> threads_, ended_;  // `ended_` has the last one that has ended, if any.
  Thread* idle_ = nullptr;             // the one that went idle last
  std::size_t busy_ = 0;
  bool closed_ = false;
  std::condition_variable settled_;
  std::once_flag close_;
};
thread_local const WaitingThreads* WaitingThreads::current_ = nullptr;
}  // namespace

std::unique_ptr<Executor> MakeWaitingThreads(std::chrono::nanoseconds idle_time) {
  return std::make_unique<WaitingThreads>(idle_time);
}
std::unique_ptr<Executor> MakeWaitingThreads() { return MakeWaitingThreads(std::chrono::seconds(2)); }
}  // namespace quixote::detail
