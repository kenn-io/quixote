// SPDX-License-Identifier: MIT
#include "executor.h"
#include "task_trace.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>
#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>

#include <process.h>
#else
#include <pthread.h>
#include <unistd.h>
#endif

namespace quixote::detail {
namespace {
using Task = std::function<void()>;

// A thread with at least the stack of a Linux thread. Others are smaller, 512 KiB on macOS,
// and an expression that was planned on a main thread must also run here.
class Worker {
 public:
  explicit Worker(Task body) {
    constexpr size_t stack = 8 << 20;
    auto start = std::make_unique<Task>(std::move(body));
#ifdef _WIN32
    thread_ = reinterpret_cast<HANDLE>(
        _beginthreadex(nullptr, stack, &Run, start.get(), STACK_SIZE_PARAM_IS_A_RESERVATION, nullptr));
    if (!thread_) throw std::system_error(errno, std::generic_category(), "cannot start a worker thread");
#else
    pthread_attr_t attributes;
    size_t size = 0;
    int error = pthread_attr_init(&attributes);
    if (!error) {
      if (pthread_attr_getstacksize(&attributes, &size) == 0 && size < stack)
        (void)pthread_attr_setstacksize(&attributes, stack);
      error = pthread_create(&thread_, &attributes, &Run, start.get());
      pthread_attr_destroy(&attributes);
    }
    if (error) throw std::system_error(error, std::generic_category(), "cannot start a worker thread");
#endif
    (void)start.release();
  }
  Worker(Worker&& other) noexcept : thread_(std::exchange(other.thread_, {})) {}
  Worker(const Worker&) = delete;
  Worker& operator=(const Worker&) = delete;

  void Join() {
#ifdef _WIN32
    WaitForSingleObject(thread_, INFINITE);
    CloseHandle(thread_);
#else
    pthread_join(thread_, nullptr);
#endif
  }

 private:
#ifdef _WIN32
  static unsigned __stdcall Run(void* start) {
    (*std::unique_ptr<Task>(static_cast<Task*>(start)))();
    return 0;
  }
  HANDLE thread_;
#else
  static void* Run(void* start) {
    (*std::unique_ptr<Task>(static_cast<Task*>(start)))();
    return nullptr;
  }
  pthread_t thread_;
#endif
};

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

class ThreadPool final : public Executor {
 public:
  explicit ThreadPool(std::size_t count)
      : locals_(count), workers_(std::make_unique<std::vector<std::optional<Worker>>>(count)),
        park_(std::make_unique<ParkState>()) {
    if (count == 0) throw std::invalid_argument("pool capacity must be positive");
    injection_.slots.resize(count);
    for (auto& queue : locals_) queue.slots.resize(std::min<std::size_t>(4, count));
    uncreated_ = count;
    for (std::size_t i = 0; i < std::min<std::size_t>(2, count); ++i) Create(i);
    for (auto n = uncreated_.load(); n; n = uncreated_.load()) uncreated_.wait(n);
    if (create_error_) {
      Close();
      std::rethrow_exception(create_error_);
    }
  }
  ~ThreadPool() override { Close(); }

  bool Submit(Task task) override {
    if (!task) return false;
    auto queued = queued_.load();
    do {
      if (queued >= capacity()) return false;
    } while (!queued_.compare_exchange_weak(queued, queued + 1));
    outstanding_.fetch_add(1);
    // A global slot is already reserved. A full local deque can always spill
    // into the injection queue, which holds the pool's entire queued capacity.
    if (!IsWorker() || !locals_[worker_index_].Push(task)) injection_.Push(task);
    // Publish after Push completes so a waking thread sees the queued task
    // without locking queues under park_mutex_. Signed accounting handles an
    // active worker stealing the task before this increment runs.
    if (available_.fetch_add(1, std::memory_order_seq_cst) >= 0 && parked_.load(std::memory_order_seq_cst)) {
      std::lock_guard lock(park_->mutex);
      park_->ready.notify_one();
    }
    return true;
  }
  std::size_t capacity() const noexcept override { return locals_.size(); }
  std::size_t metadata_bytes() const noexcept override {
    return sizeof(*this) + injection_.slots.capacity() * sizeof(Task) +
           locals_.capacity() * sizeof(TaskQueue) +
           locals_.size() * locals_.front().slots.capacity() * sizeof(Task) +
           (workers_ ? workers_->capacity() * sizeof(std::optional<Worker>) : 0);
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
    // their handles and condition variable instead of joining or blocking in
    // pthread_cond_destroy on dead parent waiters.
    if (getpid() != owner_pid_) {
      (void)workers_.release();
      (void)park_.release();
      return;
    }
#endif
    if (IsWorker()) throw std::logic_error("a pool worker cannot close itself");
    std::call_once(close_, [&] {
      {
        std::lock_guard lock(park_->mutex);
        queued_.fetch_or(closed_bit);
        park_->ready.notify_all();
      }
      for (auto& worker : *workers_)
        if (worker) worker->Join();
    });
  }
 private:
  struct WorkerSchedule {
    std::size_t index;
    std::size_t last_peer;
    unsigned nonsteal_pops = 0;
    bool local_first = false;
  };

  // Creates a worker. Its thread creates two more, and so on, which takes half as long as one after the other.
  void Create(std::size_t index) noexcept {
    std::size_t settled = 1;
    try {
      (*workers_)[index].emplace(Task([this, index] {
        for (const auto next : {2 * index + 2, 2 * index + 3})
          if (next < capacity()) Create(next);
        Run(index);
      }));
    } catch (...) {
      if (!create_failed_.exchange(true)) create_error_ = std::current_exception();
      // Nobody creates the workers that this one would have, nor those after them.
      for (auto first = 2 * index + 2, width = std::size_t{2}; first < capacity(); first = 2 * first + 2, width *= 2)
        settled += std::min(width, capacity() - first);
    }
    if (uncreated_.fetch_sub(settled) == settled) uncreated_.notify_all();
  }

  // The kernel puts a new thread on the core with the least to do. If the threads before it sleep already, that is one of
  // their cores. In the end all rest on a few, and the first query has to wait until the kernel has spread them. So each
  // stays awake until all have started, but gives up its core to whoever needs it.
  void AwaitOthers() noexcept {
    started_.fetch_add(1);
    const auto end = std::chrono::steady_clock::now() + std::chrono::microseconds(300);
    while (started_.load() < capacity() && !(queued_.load() & closed_bit) && std::chrono::steady_clock::now() < end)
      std::this_thread::yield();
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

  bool Steal(WorkerSchedule& worker, Task& task, std::size_t attempts) {
    const auto next = [size = locals_.size()](std::size_t index) {
      return index + 1 == size ? std::size_t{0} : index + 1;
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
    const auto peers = locals_.size() - 1;
    // Busy workers probe one peer per interval. Idle workers try every peer
    // before parking. Both advance the same cursor on hits and misses.
    constexpr unsigned peer_interval = 16;
    if (worker.nonsteal_pops == peer_interval) {
      worker.nonsteal_pops = 0;
      if (peers) Steal(worker, task, 1);
    }
    if (!task) {
      if (TakeLocalOrExternal(worker, task)) {
        ++worker.nonsteal_pops;
      } else {
        if (!Steal(worker, task, peers)) return false;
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
    AwaitOthers();
    bool just_ran = false;
    WorkerSchedule schedule{index, index};
    for (;;) {
      Task task;
      if (!Take(schedule, task) && just_ran) {
        std::this_thread::yield();
        Take(schedule, task);
      }
      if (!task) {
        std::unique_lock lock(park_->mutex);
        ++parked_;
        park_->ready.wait(lock, [&] {
          return available_.load(std::memory_order_seq_cst) > 0 ||
                 (queued_.load(std::memory_order_seq_cst) & closed_bit) != 0;
        });
        --parked_;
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
      if (outstanding_.fetch_sub(1) == 1) outstanding_.notify_all();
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
#endif
  struct ParkState {
    std::mutex mutex;
    std::condition_variable ready;
  };
  alignas(64) std::atomic<std::size_t> queued_{0}, outstanding_{0};
  alignas(64) std::atomic<int64_t> available_{0};
  alignas(64) std::atomic<std::size_t> parked_{0};
  std::atomic<std::size_t> uncreated_{0}, started_{0};
  std::atomic<bool> create_failed_{false};
  std::exception_ptr create_error_;  // Of the first creation that failed. Written before `uncreated_` counts it.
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
