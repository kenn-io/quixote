// SPDX-License-Identifier: MIT
#include "executor.h"
#include "task_trace.h"
#include "worker_thread.h"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <pthread.h>
#include <signal.h>
#include <unistd.h>
#endif
#ifdef __linux__
#include <cerrno>
#include <sched.h>
#endif

namespace quixote::detail {
namespace {
using Task = std::function<void()>;

struct alignas(64) TaskQueue {
  // The ring offset is at most one capacity past first.
  std::size_t Slot(std::size_t offset) const noexcept {
    const auto index = first + offset;
    return index < slots.size() ? index : index - slots.size();
  }

  bool Push(Task& task) {
    std::lock_guard lock(mutex);
    const auto size = count.load(std::memory_order_relaxed);
    if (size == slots.size()) return false;
    slots[Slot(size)].swap(task);
    count.store(size + 1, std::memory_order_release);
    return true;
  }

  bool Pop(Task& task, bool prefer_newest) {
    if (!count.load(std::memory_order_acquire)) return false;
    std::lock_guard lock(mutex);
    const auto size = count.load(std::memory_order_relaxed);
    if (!size) return false;
    // After the owner passes older work, the next pop must serve the oldest.
    const bool newest = prefer_newest && !oldest_due;
    const auto index = newest ? Slot(size - 1) : first;
    task.swap(slots[index]);
    if (!newest) first = Slot(1);
    oldest_due = newest && size > 1;
    count.store(size - 1, std::memory_order_release);
    return true;
  }

  std::mutex mutex;
  std::atomic<std::size_t> count{0};
  std::size_t first = 0;
  bool oldest_due = false;
  std::vector<Task> slots;
};

#ifdef __linux__
struct SavedAffinity {
  cpu_set_t* set = nullptr;
  std::size_t bytes = 0;

  SavedAffinity() noexcept {
    for (std::size_t max_cpus = 1024; max_cpus <= 65536; max_cpus *= 2) {
      cpu_set_t* buf = CPU_ALLOC(max_cpus);
      if (!buf) return;
      const std::size_t sz = CPU_ALLOC_SIZE(max_cpus);
      CPU_ZERO_S(sz, buf);
      if (sched_getaffinity(0, sz, buf) == 0) {
        set = buf;
        bytes = sz;
        return;
      }
      const int err = errno;
      CPU_FREE(buf);
      if (err != EINVAL) return;
    }
  }
  ~SavedAffinity() {
    if (set) CPU_FREE(set);
  }
  SavedAffinity(const SavedAffinity&) = delete;
  SavedAffinity& operator=(const SavedAffinity&) = delete;

  void Apply() const noexcept {
    if (set) (void)sched_setaffinity(0, bytes, set);
  }
};
#endif

class ThreadPool final : public Executor {
 public:
  explicit ThreadPool(std::size_t count)
      : locals_(count), workers_(std::make_unique<std::vector<std::optional<Worker>>>(count)),
        park_(std::make_unique<ParkState>(count)) {
    if (count == 0) throw std::invalid_argument("pool capacity must be positive");
    injection_.slots.resize(count);
    for (auto& queue : locals_) queue.slots.resize(std::min<std::size_t>(4, count));
#ifndef _WIN32
    has_sigmask_ = pthread_sigmask(SIG_SETMASK, nullptr, &ctor_sigmask_) == 0;
#endif
  }
  ~ThreadPool() override { Close(); }

  bool Submit(Task task) override {
    if (!task) return false;
    if (queued_.load(std::memory_order_acquire) & closed_bit) return false;
    // Create the first worker before reserving a task slot so a thread-creation
    // failure with zero workers leaves the pool empty and surfaces the OS error.
    if (live_workers_.load(std::memory_order_acquire) == 0) {
      if (!EnsureFirstWorker()) return false;
    }
    auto queued = queued_.load(std::memory_order_relaxed);
    do {
      if (queued >= capacity()) return false;
    } while (!queued_.compare_exchange_weak(queued, queued + 1, std::memory_order_acq_rel, std::memory_order_relaxed));
    const auto outstanding = outstanding_.fetch_add(1, std::memory_order_acq_rel) + 1;
    // A global slot is already reserved. A full local deque can always spill
    // into the injection queue, which holds the pool's entire queued capacity.
    if (!IsWorker() || !locals_[worker_index_].Push(task)) injection_.Push(task);
    // Publish after Push completes so a waking thread sees the queued task
    // without locking queues under the park mutex. Signed accounting handles an
    // active worker stealing the task before this increment runs.
    if (available_.fetch_add(1, std::memory_order_seq_cst) >= 0) {
      if (parked_.load(std::memory_order_seq_cst) > 0) {
        Slot* wake = nullptr;
        {
          std::lock_guard lock(park_->mutex);
          if (park_->idle) {
            wake = park_->idle;
            park_->idle = wake->next_idle;
            wake->next_idle = nullptr;
            wake->parked = false;
            wake->woken = true;
            parked_.fetch_sub(1, std::memory_order_relaxed);
          }
        }
        if (wake) {
          // Unlock before notify so the woken worker does not immediately block on park_->mutex.
          wake->ready.notify_one();
          return true;
        }
      }
      const auto created = created_.load(std::memory_order_acquire);
      if (created < capacity() && outstanding > live_workers_.load(std::memory_order_acquire)) {
        Grow(std::min(capacity(), outstanding));
      }
    }
    return true;
  }

  std::size_t capacity() const noexcept override { return locals_.size(); }
  std::size_t metadata_bytes() const noexcept override {
    return sizeof(*this) + injection_.slots.capacity() * sizeof(Task) +
           locals_.capacity() * sizeof(TaskQueue) +
           locals_.size() * locals_.front().slots.capacity() * sizeof(Task) +
           (workers_ ? workers_->capacity() * sizeof(std::optional<Worker>) : 0) +
           (park_ ? sizeof(ParkState) + park_->slots.size() * sizeof(Slot) : 0);
  }
  bool CanContinueInPlace(std::size_t runtime_queued = 0) const noexcept override {
    return (queued_.load(std::memory_order_acquire) & ~closed_bit) <= runtime_queued;
  }
  bool IsWorker() const noexcept override { return current_ == this; }
  void Drain() override {
    if (IsWorker()) throw std::logic_error("a pool worker cannot drain itself");
    for (auto n = outstanding_.load(); n; n = outstanding_.load()) outstanding_.wait(n);
  }
  void Close() override {
#ifndef _WIN32
    // A forked child does not inherit the parent's worker threads; abandon
    // their handles and condition variables instead of joining or blocking in
    // pthread_cond_destroy on dead parent waiters.
    if (getpid() != owner_pid_) {
      (void)workers_.release();
      (void)park_.release();
      return;
    }
#endif
    if (IsWorker()) throw std::logic_error("a pool worker cannot close itself");
    std::call_once(close_, [&] {
      std::size_t created = 0;
      {
        std::unique_lock lock(park_->mutex);
        park_->closed = true;
        queued_.fetch_or(closed_bit, std::memory_order_seq_cst);
        while (auto* slot = park_->idle) {
          park_->idle = slot->next_idle;
          slot->next_idle = nullptr;
          slot->parked = false;
          slot->woken = true;
          parked_.fetch_sub(1, std::memory_order_relaxed);
          slot->ready.notify_one();
        }
        park_->first_ready.notify_all();
        park_->create_done.wait(lock, [&] { return park_->creating == 0; });
        created = park_->created;
      }
      for (std::size_t i = 0; i < created; ++i)
        if ((*workers_)[i]) (*workers_)[i]->Join();
    });
  }

 private:
  struct WorkerSchedule {
    std::size_t index;
    std::size_t last_peer;
    unsigned nonsteal_pops = 0;
    bool local_first = false;
  };

  struct Slot {
    std::condition_variable ready;
    Slot* next_idle = nullptr;
    bool parked = false;
    bool woken = false;
  };

  struct ParkState {
    explicit ParkState(std::size_t count) : slots(count) {}
    std::mutex mutex;
    std::vector<Slot> slots;
    Slot* idle = nullptr;  // Intrusive LIFO stack of parked workers.
    std::size_t created = 0;
    std::size_t target = 0;
    std::size_t creating = 0;  // Parent emplace + child SpawnChildren tokens; Close() waits for 0.
    std::size_t live = 0;
    bool closed = false;
    std::condition_variable create_done;
    std::condition_variable first_ready;
  };

  // On Linux each newly created worker spawns up to two children while created < target.
  // This spreads threads across cores and avoids serial pthread_create stalls in Submit().
#ifdef __linux__
  static constexpr bool tree = true;
#else
  static constexpr bool tree = false;
#endif

  void ApplyConstructorContext() const noexcept {
#ifndef _WIN32
    if (has_sigmask_) (void)pthread_sigmask(SIG_SETMASK, &ctor_sigmask_, nullptr);
#endif
#ifdef __linux__
    ctor_affinity_.Apply();
#endif
  }

  // Ensures at least one worker exists before queuing the first task.
  // Returns false if the pool is closed. Rethrows OS errors if creation fails with 0 workers.
  bool EnsureFirstWorker() {
    for (;;) {
      std::size_t idx = 0;
      {
        std::unique_lock lock(park_->mutex);
        if (park_->closed) return false;
        if (park_->live > 0) return true;
        if (park_->creating > 0) {
          park_->first_ready.wait(lock, [&] {
            return park_->closed || park_->live > 0 || park_->creating == 0;
          });
          continue;
        }
        idx = park_->created++;
        if (park_->target < park_->created) park_->target = park_->created;
        park_->creating += 2;  // 1 for parent emplace, 1 for child SpawnChildren.
        created_.store(park_->created, std::memory_order_release);
      }
      try {
        SpawnWorker(idx);
      } catch (...) {
        {
          std::lock_guard lock(park_->mutex);
          if (park_->live == 0 && park_->created == idx + 1) {
            --park_->created;
            if (park_->target > park_->created) park_->target = park_->created;
            created_.store(park_->created, std::memory_order_release);
          } else {
            park_->target = park_->created;
          }
          park_->creating -= 2;
          if (park_->creating == 0 && park_->closed) park_->create_done.notify_all();
          park_->first_ready.notify_all();
        }
        throw;
      }
      {
        std::lock_guard lock(park_->mutex);
        ++park_->live;
        live_workers_.store(park_->live, std::memory_order_release);
        if (--park_->creating == 0 && park_->closed) park_->create_done.notify_all();
        park_->first_ready.notify_all();
      }
      return true;
    }
  }

  // Raises target up to `want` and launches worker(s) if no spawner is currently active.
  // If creation fails while at least one worker exists, stops growing this burst and lets
  // existing workers finish the queued tasks.
  void Grow(std::size_t want) noexcept {
    std::size_t claim = 0;
    std::size_t indices[2];
    {
      std::lock_guard lock(park_->mutex);
      if (park_->closed) return;
      if (want > park_->target) park_->target = want;
      if (park_->created >= park_->target) return;
      // On Linux, if a spawner is already active, let the tree claim children in parallel.
      // On non-Linux (no tree), Submit creates directly up to target.
      if (tree && park_->creating > 0) return;
      const std::size_t batch = tree ? std::size_t{1} : (park_->target - park_->created);
      for (std::size_t i = 0; i < batch && park_->created < park_->target; ++i) {
        if (tree) {
          indices[claim++] = park_->created++;
          park_->creating += 2;
        } else {
          const std::size_t idx = park_->created++;
          park_->creating += 2;
          created_.store(park_->created, std::memory_order_release);
          park_->mutex.unlock();
          const bool ok = SpawnAndFinishParent(idx);
          park_->mutex.lock();
          if (!ok || park_->closed) return;
        }
      }
      if (claim) created_.store(park_->created, std::memory_order_release);
    }
    for (std::size_t i = 0; i < claim; ++i) (void)SpawnAndFinishParent(indices[i]);
  }

  void SpawnWorker(std::size_t index) {
    (*workers_)[index].emplace(Task([this, index] {
      ApplyConstructorContext();
      SpawnChildren();
      Run(index);
    }));
  }

  // Runs emplace outside park_->mutex and updates parent's creating/live bookkeeping.
  bool SpawnAndFinishParent(std::size_t index) noexcept {
    try {
      SpawnWorker(index);
    } catch (...) {
      std::lock_guard lock(park_->mutex);
      // Stop growing this burst; existing workers will drain the queue.
      park_->target = park_->created;
      park_->creating -= 2;
      if (park_->creating == 0 && park_->closed) park_->create_done.notify_all();
      return false;
    }
    std::lock_guard lock(park_->mutex);
    ++park_->live;
    live_workers_.store(park_->live, std::memory_order_release);
    if (--park_->creating == 0 && park_->closed) park_->create_done.notify_all();
    return true;
  }

  // Called once by each newly started worker before entering Run(). Releases its child
  // spawner token only after ensuring no unsatisfied target is left without a spawner.
  void SpawnChildren() noexcept {
    for (;;) {
      std::size_t claim = 0;
      std::size_t indices[2];
      {
        std::lock_guard lock(park_->mutex);
        if (tree && !park_->closed && park_->created < park_->target) {
          for (int i = 0; i < 2 && park_->created < park_->target; ++i) {
            indices[claim++] = park_->created++;
            park_->creating += 2;
          }
          created_.store(park_->created, std::memory_order_release);
        }
        if (claim == 0) {
          if (--park_->creating == 0 && park_->closed) park_->create_done.notify_all();
          return;
        }
      }
      bool ok = true;
      for (std::size_t i = 0; i < claim; ++i) {
        if (!SpawnAndFinishParent(indices[i])) ok = false;
      }
      if (!ok) {
        std::lock_guard lock(park_->mutex);
        if (--park_->creating == 0 && park_->closed) park_->create_done.notify_all();
        return;
      }
      // If other spawners are still active, hand off the rest of the tree and start working.
      // Only loop again if we hold the very last creating token and target grew meanwhile.
      std::lock_guard lock(park_->mutex);
      if (!park_->closed && park_->created < park_->target && park_->creating == 1) continue;
      if (--park_->creating == 0 && park_->closed) park_->create_done.notify_all();
      return;
    }
  }

  bool TakeLocalOrExternal(WorkerSchedule& worker, Task& task) {
    auto& local = locals_[worker.index];
    auto& first = worker.local_first ? local : injection_;
    auto& second = worker.local_first ? injection_ : local;
    // Alternate when both queues have work. A reserved local turn serves its oldest task.
    if (first.Pop(task, false)) {
      worker.local_first = !worker.local_first;
      return true;
    }
    return second.Pop(task, !worker.local_first);
  }

  bool Steal(WorkerSchedule& worker, Task& task, std::size_t attempts, std::size_t active) {
    const auto next = [size = active](std::size_t index) {
      return index + 1 >= size ? std::size_t{0} : index + 1;
    };
    for (std::size_t i = 0; i < attempts; ++i) {
      worker.last_peer = next(worker.last_peer);
      if (worker.last_peer == worker.index) worker.last_peer = next(worker.index);
      if (locals_[worker.last_peer].Pop(task, false)) return true;
    }
    return false;
  }

  bool Take(WorkerSchedule& worker, Task& task) {
    if (!(queued_.load(std::memory_order_acquire) & ~closed_bit)) return false;
    const auto active = std::max(worker.index + 1, created_.load(std::memory_order_acquire));
    const auto peers = active - 1;
    // Busy workers probe one peer per interval. Idle workers try every peer
    // before parking. Both advance the same cursor on hits and misses.
    constexpr unsigned peer_interval = 16;
    if (worker.nonsteal_pops == peer_interval) {
      worker.nonsteal_pops = 0;
      if (peers) Steal(worker, task, 1, active);
    }
    if (!task) {
      if (TakeLocalOrExternal(worker, task)) {
        ++worker.nonsteal_pops;
      } else {
        if (!peers || !Steal(worker, task, peers, active)) return false;
        worker.nonsteal_pops = 0;
      }
    }
    available_.fetch_sub(1, std::memory_order_relaxed);
    queued_.fetch_sub(1, std::memory_order_acq_rel);
    return true;
  }

  void Run(std::size_t index) noexcept {
    current_ = this;
    worker_index_ = index;
    bool just_ran = false;
    WorkerSchedule schedule{index, index};
    auto& slot = park_->slots[index];
    for (;;) {
      Task task;
      if (!Take(schedule, task) && just_ran) {
        std::this_thread::yield();
        Take(schedule, task);
      }
      if (!task) {
        std::unique_lock lock(park_->mutex);
        // Publish parked_ BEFORE re-checking available_ and closed_bit (Dekker pair with Submit).
        parked_.fetch_add(1, std::memory_order_seq_cst);
        if (available_.load(std::memory_order_seq_cst) > 0 ||
            (queued_.load(std::memory_order_seq_cst) & closed_bit) != 0) {
          parked_.fetch_sub(1, std::memory_order_relaxed);
          const bool closing = available_.load(std::memory_order_relaxed) <= 0 &&
                               queued_.load(std::memory_order_relaxed) == closed_bit;
          lock.unlock();
          if (closing) break;
          just_ran = false;
          continue;
        }
        slot.woken = false;
        slot.parked = true;
        slot.next_idle = park_->idle;
        park_->idle = &slot;
        slot.ready.wait(lock, [&] { return slot.woken || park_->closed; });
        if (slot.parked) {
          // Woken by Close() while still on park_->idle.
          slot.parked = false;
          parked_.fetch_sub(1, std::memory_order_relaxed);
        }
        const bool closing = available_.load(std::memory_order_relaxed) <= 0 &&
                             queued_.load(std::memory_order_relaxed) == closed_bit;
        lock.unlock();
        if (closing) break;
        just_ran = false;
        continue;
      }
      QUIXOTE_TRACE(task_trace::WorkerScope trace_worker;)
      task();
      QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::body_end);)
      task = {};
      QUIXOTE_TRACE(task_trace::Mark(task_trace::Kind::captures_released);)
      if (outstanding_.fetch_sub(1, std::memory_order_acq_rel) == 1) outstanding_.notify_all();
      just_ran = true;
    }
    current_ = nullptr;
  }

  static constexpr auto closed_bit = std::size_t{1} << (std::numeric_limits<std::size_t>::digits - 1);
  static thread_local ThreadPool* current_;
  static thread_local std::size_t worker_index_;
  std::vector<TaskQueue> locals_;
  TaskQueue injection_;
  std::unique_ptr<std::vector<std::optional<Worker>>> workers_;
#ifndef _WIN32
  pid_t owner_pid_ = getpid();
  sigset_t ctor_sigmask_{};
  bool has_sigmask_ = false;
#endif
#ifdef __linux__
  SavedAffinity ctor_affinity_;
#endif
  alignas(64) std::atomic<std::size_t> queued_{0}, outstanding_{0};
  alignas(64) std::atomic<int64_t> available_{0};
  alignas(64) std::atomic<std::size_t> parked_{0};
  alignas(64) std::atomic<std::size_t> created_{0};
  alignas(64) std::atomic<std::size_t> live_workers_{0};
  std::unique_ptr<ParkState> park_;
  std::once_flag close_;
};
thread_local ThreadPool* ThreadPool::current_ = nullptr;
thread_local std::size_t ThreadPool::worker_index_ = 0;
}  // namespace
std::unique_ptr<Executor> MakeThreadPool(std::size_t workers) {
  return std::make_unique<ThreadPool>(workers);
}
}  // namespace quixote::detail
