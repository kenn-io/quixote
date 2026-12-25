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
#include <system_error>
#include <thread>
#include <utility>

namespace quixote::detail {
namespace {
using Task = std::function<void()>;

// Each task is given to a thread that has none, or to a new one. So none waits behind another. It stays there until that
// thread looks, and any other that has none by then may take it.
// The best one is a thread that has only just finished. It looks for its next task for a moment and need not go to sleep.
// But on a busy machine it can stand in line for a core for long, so soon after that a sleeping one is better. Of these,
// the one that went to sleep last comes first. If they took turns, a burst of 100 tasks and then one now and then would
// keep all 100 awake.
// Only if the system gives no more threads, a task stands in line until one of those that are there has finished its own.
class WaitingThreads final : public Executor {
 public:
  WaitingThreads(std::chrono::nanoseconds idle_time, std::size_t most) : idle_time_(idle_time), most_(most) {}
  ~WaitingThreads() override { Close(); }

  // Throws if there is no thread and the system gives none. Not during Close().
  bool Submit(Task task) override {
    if (!task) return false;
    {
      std::lock_guard lock(mutex_);
      if (closed_) return false;
      const auto* const last = looking_.first;
      const bool just_finished = last && std::chrono::steady_clock::now() - last->finished < kJustFinished;
      if (auto* const thread = just_finished ? looking_.first : idle_.first) {
        Give(*thread, just_finished ? looking_ : idle_, task);
        return true;
      }
    }
    auto thread = std::make_unique<Thread>();
    thread->task.swap(task);
    while (!thread->worker) {
      bool allowed;
      std::size_t ends;
      {
        std::lock_guard lock(mutex_);
        working_.Add(*thread);
        ++making_;
        ends = ends_;
        allowed = count_ < most_;
        count_ += allowed;
      }
      // Without the lock, because this can take long on a busy machine.
      try {
        if (!allowed) throw std::system_error(std::make_error_code(std::errc::resource_unavailable_try_again));
        thread->worker.emplace([this, &thread = *thread] { Run(thread); });
      } catch (const std::system_error&) {
        std::unique_lock lock(mutex_);
        Forget(*thread, allowed);
        if (StandInLine(thread, lock)) return true;
        // If the last one has ended since the system refused, it can give one now.
        if (closed_ || ends == ends_) throw;
      } catch (...) {
        std::lock_guard lock(mutex_);
        Forget(*thread, allowed);
        throw;
      }
    }
    std::lock_guard lock(mutex_);
    thread.release()->has_worker = true;
    --making_;
    changed_.notify_all();
    return true;
  }
  std::size_t capacity() const noexcept override { return std::numeric_limits<std::size_t>::max(); }
  std::size_t metadata_bytes() const noexcept override { return sizeof(*this); }
  bool IsWorker() const noexcept override { return current_ == this; }
  // Returns when all threads are asleep.
  void Drain() override {
    if (IsWorker()) throw std::logic_error("a waiting thread cannot drain itself");
    std::unique_lock lock(mutex_);
    changed_.wait(lock, [&] { return Settled(); });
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
  // How long a thread looks for its next task, and is the first to get one. Chosen by measurement: on a quiet machine, a
  // source that answers at once took half as long as with threads that look once. On a busy one, 100 us
  // gained nothing more.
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
  // Threads that hold a task which nobody has taken yet, the oldest first.
  struct Tasks {
    Thread *first = nullptr, *last = nullptr;
    void Add(Thread& thread) noexcept {
      thread.given_after = nullptr;
      (last ? last->given_after : first) = &thread;
      last = &thread;
    }
    Thread& TakeFirst(Task& task) noexcept {
      auto& thread = *first;
      task.swap(thread.task);
      if (first == last) last = nullptr;
      first = thread.given_after;
      return thread;
    }
  };
  // The thread-local objects of a thread are destroyed in reverse order. This is the first one, so those of the host are
  // gone when it is.
  struct Mark {
    ~Mark() { thread->gone.store(true, std::memory_order_release); }
    Thread* thread;
  };

  bool Settled() const noexcept { return !working_.first && !looking_.first; }

  // Calls a thread of `free`, which is `looking_` or `idle_`.
  void Give(Thread& thread, List& free, Task& task) noexcept {
    free.Remove(thread);
    working_.Add(thread);
    thread.task.swap(task);
    given_.Add(thread);
    gives_.fetch_add(1, std::memory_order_relaxed);
    thread.called = true;
    thread.ready.notify_one();  // Under the lock: the thread can end soon after it has the task.
  }
  // One that the system has not given.
  void Forget(Thread& thread, bool counted) noexcept {
    working_.Remove(thread);
    count_ -= counted;
    --making_;
    changed_.notify_all();
  }
  // Leaves the task of a thread that the system has not given to one that is there. False if there is none.
  bool StandInLine(std::unique_ptr<Thread>& missing, std::unique_lock<std::mutex>& lock) noexcept {
    // Each of these looks for tasks when it has finished its own.
    const auto at_work = [&] {
      auto* thread = working_.first;
      while (thread && !thread->has_worker) thread = thread->after;
      return thread;
    };
    // Others can be about to get the first thread. They fail or not in a moment.
    changed_.wait(lock, [&] { return looking_.first || idle_.first || at_work() || !making_; });
    if (closed_) return false;
    if (auto* const thread = looking_.first ? looking_.first : idle_.first) {
      Give(*thread, looking_.first ? looking_ : idle_, missing->task);
      return true;
    }
    if (!at_work()) return false;
    line_.Add(*missing.release());
    return true;
  }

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
        (void)given_.TakeFirst(task);
        return true;
      }
      if (line_.first) {
        const std::unique_ptr<Thread> missing(&line_.TakeFirst(task));
        return true;
      }
      if (closed_) return false;
      working_.Remove(self);
      if (!std::exchange(looked, true)) {
        // A source with small batches has the next task soon. Then this thread need not go to sleep.
        self.finished = std::chrono::steady_clock::now();
        looking_.Add(self);
        const auto gives = gives_.load(std::memory_order_relaxed);
        lock.unlock();
        do std::this_thread::yield();
        while (gives_.load(std::memory_order_relaxed) == gives && std::chrono::steady_clock::now() - self.finished < kJustFinished);
        lock.lock();
        if (!self.called) {
          if (closed_) return false;
          looking_.Remove(self);
          // On a busy machine this thread can be back before the one that was given a task.
          if (given_.first) {
            working_.Add(self);
            continue;
          }
        }
      }
      if (!self.called) {
        idle_.Add(self);
        if (Settled()) changed_.notify_all();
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
    --count_, ++ends_;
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
  const std::size_t most_;
  std::mutex mutex_;
  // Those with a task or called for one, those that have just finished one, those asleep, and those that have ended. The
  // first one is the last that came.
  List working_, looking_, idle_, ended_;
  std::atomic<std::size_t> gives_{0};  // How many tasks were given to a thread so far. Read without the lock.
  std::size_t count_ = 0;   // Of all but the last of these.
  std::size_t making_ = 0;  // Those of `working_` that the system has not given yet.
  std::size_t ends_ = 0;    // How many have ended so far.
  Tasks given_;  // Never more than there are threads that were called and have not looked yet.
  Tasks line_;   // While there is any, no thread looks or sleeps. These have no worker, and whoever takes the task frees them.
  bool closed_ = false;
  std::condition_variable changed_;
  std::once_flag close_;
};
thread_local const WaitingThreads* WaitingThreads::current_ = nullptr;
}  // namespace

std::unique_ptr<Executor> MakeWaitingThreads(std::chrono::nanoseconds idle_time, std::size_t most) {
  return std::make_unique<WaitingThreads>(idle_time, most);
}
std::unique_ptr<Executor> MakeWaitingThreads() { return MakeWaitingThreads(std::chrono::seconds(2)); }
}  // namespace quixote::detail
