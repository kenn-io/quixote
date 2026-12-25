// SPDX-License-Identifier: MIT
#include "executor.h"
#include "worker_thread.h"

#include <atomic>
#include <chrono>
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

// Each task is given to a thread that has none, or to a new one. So none waits behind another. It stays there until that
// thread looks, and any other that finishes its own task before may take it.
// The best one is a thread that has only just finished, since it need not go to sleep. But on a busy machine it can stand in
// line for a core for long, so soon after that a sleeping one is better. Of these, the one that went to sleep last comes
// first. If they took turns, a burst of 100 tasks and then one now and then would keep all 100 awake.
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
      const auto* const last = looking_.first;
      auto& free = last && std::chrono::steady_clock::now() - last->finished < kJustFinished ? looking_ : idle_;
      if (auto* const thread = free.first) {
        free.Remove(*thread);
        working_.Add(*thread);
        thread->task.swap(task);
        given_.Add(*thread);
        thread->called = true;
        thread->ready.notify_one();  // Under the lock: the thread can end soon after it has the task.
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
      working_.Remove(*thread);
      if (Settled()) settled_.notify_all();
      throw;
    }
    std::lock_guard lock(mutex_);
    thread.release()->has_worker = true;
    return true;
  }
  std::size_t capacity() const noexcept override { return std::numeric_limits<std::size_t>::max(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this); }
  bool IsWorker() const noexcept override { return current_ == this; }
  // Returns when all threads are asleep.
  void Drain() override {
    if (IsWorker()) throw std::logic_error("a waiting thread cannot drain itself");
    std::unique_lock lock(mutex_);
    settled_.wait(lock, [&] { return Settled(); });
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
      for (auto* threads : {&working_, &looking_, &idle_, &ended_}) threads->Join();
    });
  }

 private:
  // Chosen by measurement: with 5 us, eight sources that answer at once took longer on a quiet machine. With 100 us they
  // took the same.
  static constexpr std::chrono::microseconds kJustFinished{20};

  struct Thread {
    std::optional<Worker> worker;
    bool has_worker = false;        // `worker` is complete. The thread can run, and even end, before that.
    std::atomic<bool> gone{false};  // Its thread-local objects are destroyed.
    std::condition_variable ready;
    std::chrono::steady_clock::time_point finished;  // While it is in `looking_`: since when.
    bool called = false;  // It was given a task, which can be gone when it looks.
    Task task;  // Always swapped: in libc++ a moved function can keep a copy of its captures.
    Thread *before = nullptr, *after = nullptr, *given_after = nullptr;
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
  // Threads that hold a task which nobody has taken yet, the oldest first. There are never more of them than threads
  // that were called and have not looked yet.
  struct Given {
    Thread *first = nullptr, *last = nullptr;
    void Add(Thread& thread) noexcept {
      thread.given_after = nullptr;
      (last ? last->given_after : first) = &thread;
      last = &thread;
    }
    void TakeFirst(Task& task) noexcept {
      task.swap(first->task);
      if (first == last) last = nullptr;
      first = first->given_after;
    }
  };
  // The thread-local objects of a thread are destroyed in reverse order. This is the first one, so those of the host are
  // gone when it is.
  struct Mark {
    ~Mark() { thread->gone.store(true, std::memory_order_release); }
    Thread* thread;
  };

  bool Settled() const noexcept { return !working_.first && !looking_.first; }

  void Run(Thread& self) noexcept {
    static thread_local const Mark mark{&self};
    // Never reset. The destructors of the host's thread-local objects run after this function. They must not wait for this
    // thread either.
    current_ = this;
    Task task;
    self.task.swap(task);
    do {
      task();
      task = {};
    } while (Next(self, task));
  }

  // Finds the next task of a thread that has none. False if the thread has to end.
  bool Next(Thread& self, Task& task) noexcept {
    std::unique_lock lock(mutex_);
    for (bool looked = false;;) {
      if (given_.first) {
        given_.TakeFirst(task);
        return true;
      }
      if (closed_) return false;
      working_.Remove(self);
      if (!std::exchange(looked, true)) {
        // A source with small batches has the next task already. Then this thread need not go to sleep.
        self.finished = std::chrono::steady_clock::now();
        looking_.Add(self);
        lock.unlock();
        std::this_thread::yield();
        lock.lock();
        if (!self.called) {
          if (closed_) return false;
          looking_.Remove(self);
        }
      }
      if (!self.called) {
        idle_.Add(self);
        if (Settled()) settled_.notify_all();
        if (!self.ready.wait_for(lock, idle_time_, [&] { return self.called || closed_; })) {
          End(self, lock);
          return false;
        }
        if (!self.called) return false;
      }
      self.called = false;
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
  // Those with a task or called for one, those that have just finished one, those asleep, and those that have ended. The
  // first one is the last that came.
  List working_, looking_, idle_, ended_;
  Given given_;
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
