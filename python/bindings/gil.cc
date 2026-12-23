// SPDX-License-Identifier: MIT
#include "gil.h"

#include <mutex>
#include <vector>

namespace quixote::python {
namespace {
// Threads that have got in through a WithGil or are about to. During the shutdown nobody gets out.
std::atomic<std::size_t> threads_inside{0};
thread_local bool this_thread_inside = false;
// The thread that runs the exit handlers.
std::atomic<std::thread::id> ending_thread{};

#if PY_VERSION_HEX >= 0x030F0000
struct Guards {
  // Whoever holds it does not wait for the GIL, except for a thread that forks.
  std::mutex mutex;
  WithGil* first = nullptr;
  // A thread holds the mutex while it forks. Only used with the GIL.
  bool forking = false;
  // Never closed, like the interpreter that it stands for.
  PyInterpreterView* const interpreter = PyInterpreterView_FromMain();
};
// Threads can come here until the process ends, so this is never destroyed.
Guards& AllGuards() {
  static auto* const guards = new Guards;
  return *guards;
}
#endif
}  // namespace

bool ShuttingDown() noexcept {
#if PY_VERSION_HEX >= 0x030D0000
  return Py_IsFinalizing();
#else
  return _Py_IsFinalizing();
#endif
}

std::size_t ThreadsInside() noexcept { return threads_inside.load(std::memory_order_seq_cst); }
void BeginExit() noexcept { ending_thread.store(std::this_thread::get_id(), std::memory_order_release); }
bool LeftBehind() noexcept {
  const auto ending = ending_thread.load(std::memory_order_acquire);
  return ending != std::thread::id{} && ending != std::this_thread::get_id();
}

bool CanFinish() noexcept { return !ShuttingDown() || !ThreadsInside(); }

void Abandon(std::shared_ptr<void> object) {
  static auto* const abandoned = new std::vector<std::shared_ptr<void>>;
  abandoned->push_back(std::move(object));
}

WithGil::WithGil() noexcept {
  const bool attached = PyGILState_Check();
  if (!attached) {
    // Counted first: whoever sees nobody inside during the shutdown knows that nobody gets in.
    threads_inside.fetch_add(1, std::memory_order_seq_cst);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    counted_ = this_thread_inside = true;
  }
#if PY_VERSION_HEX >= 0x030F0000
  if (attached) { inside_ = true; return; }
  auto& guards = AllGuards();
  {
    std::lock_guard lock(guards.mutex);
    guard_ = guards.interpreter ? PyInterpreterGuard_FromView(guards.interpreter) : nullptr;
    if (guard_) {
      thread_ = std::this_thread::get_id();
      next_ = guards.first;
      if (next_) next_->previous_ = this;
      guards.first = this;
    }
  }
  if (guard_ && (token_ = PyThreadState_Ensure(guard_))) {
    inside_ = true;
    // The thread is in and needs the guard no more. With it, a source that blocks would hold up
    // the end of the program. A thread that forks may want the GIL back, which this one has now,
    // so do not wait for that thread. It closes the guard after the fork.
    if (guards.forking) { leave_guard_ = true; return; }
    std::lock_guard lock(guards.mutex);
    CloseGuard();
    return;
  }
  if (guard_) {
    std::lock_guard lock(guards.mutex);
    CloseGuard();
  }
#else
  if (attached || !ShuttingDown()) {
    state_ = PyGILState_Ensure();
    // A thread that comes in for the first time gets in even during the shutdown, and Python is
    // taken apart around it. With the GIL the answer is certain, and the way out still open.
    if (attached || !ShuttingDown()) { inside_ = true; return; }
    PyGILState_Release(state_);
  }
#endif
  counted_ = this_thread_inside = false;
  threads_inside.fetch_sub(1, std::memory_order_seq_cst);
}

WithGil::~WithGil() {
  if (!inside_) return;
#if PY_VERSION_HEX >= 0x030F0000
  if (token_) PyThreadState_Release(token_);
  if (leave_guard_) {
    std::lock_guard lock(AllGuards().mutex);
    if (guard_) CloseGuard();
  }
#else
  PyGILState_Release(state_);
#endif
  if (!counted_) return;
  this_thread_inside = false;
  threads_inside.fetch_sub(1, std::memory_order_seq_cst);
}

#if PY_VERSION_HEX >= 0x030F0000
// Call it with the lock.
void WithGil::CloseGuard() noexcept {
  if (previous_) previous_->next_ = next_;
  else AllGuards().first = next_;
  if (next_) next_->previous_ = previous_;
  previous_ = next_ = nullptr;
  PyInterpreterGuard_Close(std::exchange(guard_, nullptr));
}
void WithGil::CloseGuards(bool (*done)(const WithGil&)) noexcept {
  auto& guards = AllGuards();
  for (auto* each = guards.first; each;) {
    auto* const next = each->next_;
    if (done(*each)) each->CloseGuard();
    each = next;
  }
  guards.forking = false;
  guards.mutex.unlock();
}
void WithGil::BeforeFork() {
  AllGuards().mutex.lock();
  AllGuards().forking = true;
}
void WithGil::AfterForkInParent() {
  CloseGuards([](const WithGil& each) { return each.leave_guard_; });
}
#else
void WithGil::BeforeFork() {}
void WithGil::AfterForkInParent() {}
#endif

// Only the thread that forked lives on.
void WithGil::AfterForkInChild() {
  threads_inside.store(this_thread_inside, std::memory_order_seq_cst);
#if PY_VERSION_HEX >= 0x030F0000
  CloseGuards([](const WithGil& each) { return each.thread_ != std::this_thread::get_id(); });
#endif
}
}  // namespace quixote::python
