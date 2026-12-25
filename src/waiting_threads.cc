// SPDX-License-Identifier: MIT
#include "executor.h"
#include "worker_thread.h"

#include <atomic>
#include <condition_variable>
#include <limits>
#include <memory>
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
    {
      std::lock_guard lock(mutex_);
      if (closed_) return false;
      if (auto* const idle = idle_.first) {
        idle_.Remove(*idle);
        working_.Add(*idle);
        idle->task.swap(task);
        idle->ready.notify_one();  // Under the lock: the thread can end soon after it has the task.
        return true;
      }
    }
    auto thread = std::make_unique<Thread>();
    thread->task.swap(task);
    {
      std::lock_guard lock(mutex_);
      working_.Add(*thread);
    }
    // Without the lock, because this can take long on a busy machine.
    try {
      thread->worker.emplace([this, &thread = *thread] { Run(thread); });
    } catch (...) {
      std::lock_guard lock(mutex_);
      EndTask(*thread);
      throw;
    }
    std::lock_guard lock(mutex_);
    thread.release()->has_worker = true;
    return true;
  }
  std::size_t capacity() const noexcept override { return std::numeric_limits<std::size_t>::max(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this); }
  bool IsWorker() const noexcept override { return current_ == this; }
  // Returns when all threads are idle.
  void Drain() override {
    if (IsWorker()) throw std::logic_error("a waiting thread cannot drain itself");
    std::unique_lock lock(mutex_);
    settled_.wait(lock, [&] { return !working_.first; });
  }
  void Close() override {
    if (IsWorker()) throw std::logic_error("a waiting thread cannot close itself");
    std::call_once(close_, [&] {
      {
        std::lock_guard lock(mutex_);
        closed_ = true;
        for (auto* thread = idle_.first; thread; thread = thread->after) thread->ready.notify_one();
      }
      // From now on the threads leave the lists alone.
      for (auto* threads : {&working_, &idle_, &ended_}) threads->Join();
    });
  }

 private:
  struct Thread {
    std::optional<Worker> worker;
    bool has_worker = false;        // `worker` is complete. The thread can run, and even end, before that.
    std::atomic<bool> gone{false};  // Its thread-local objects are destroyed.
    std::condition_variable ready;
    Task task;  // Always swapped: in libc++ a moved function can keep a copy of its captures.
    Thread *before = nullptr, *after = nullptr;
  };
  // Needs no memory of its own, so a thread can always end.
  struct List {
    Thread* first = nullptr;
    void Add(Thread& thread) noexcept {
      thread.before = nullptr;
      thread.after = std::exchange(first, &thread);
      if (thread.after) thread.after->before = &thread;
    }
    void Remove(Thread& thread) noexcept {
      (thread.before ? thread.before->after : first) = thread.after;
      if (thread.after) thread.after->before = thread.before;
    }
    void Join() noexcept {
      while (first) {
        const std::unique_ptr<Thread> thread(first);
        Remove(*thread);
        thread->worker->Join();
      }
    }
  };
  // The thread-local objects of a thread are destroyed in reverse order. This is the first one, so those of the host are
  // gone when it is.
  struct Mark {
    ~Mark() { thread->gone.store(true, std::memory_order_release); }
    Thread* thread;
  };

  void EndTask(Thread& thread) noexcept {
    working_.Remove(thread);
    if (!working_.first) settled_.notify_all();
  }

  void Run(Thread& self) noexcept {
    static thread_local const Mark mark{&self};
    // Never reset. The destructors of the host's thread-local objects run after this function. They must not wait for this
    // thread either.
    current_ = this;
    Task task;
    self.task.swap(task);
    for (;;) {
      task();
      task = {};
      std::unique_lock lock(mutex_);
      if (closed_) return;
      EndTask(self);
      idle_.Add(self);
      // A source with small batches has the next task already. Then this thread need not go to sleep.
      lock.unlock();
      std::this_thread::yield();
      lock.lock();
      if (!self.ready.wait_for(lock, idle_time_, [&] { return self.task || closed_; })) return End(self, lock);
      if (!self.task) return;
      self.task.swap(task);
    }
  }

  // Joins the threads that have ended before. One whose thread-local objects still wait for something is left to the next
  // thread that ends, or to Close(). If it were joined here, all later threads would pile up behind it.
  void End(Thread& self, std::unique_lock<std::mutex>& lock) noexcept {
    idle_.Remove(self);
    List gone;
    for (auto* thread = ended_.first; thread;) {
      auto* const next = thread->after;
      if (thread->has_worker && thread->gone.load(std::memory_order_acquire)) {
        ended_.Remove(*thread);
        gone.Add(*thread);
      }
      thread = next;
    }
    ended_.Add(self);
    lock.unlock();
    gone.Join();
  }

  static thread_local const WaitingThreads* current_;
  const std::chrono::nanoseconds idle_time_;
  std::mutex mutex_;
  List working_, idle_, ended_;  // The first idle one is the one that went idle last.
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
