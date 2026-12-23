// SPDX-License-Identifier: MIT
#pragma once
#include <nanobind/nanobind.h>
#include <atomic>
#include <cstddef>
#include <memory>
#include <optional>
#include <thread>
#include <utility>

// How the engine's threads and Python's shutdown get along.
//
// Python does not wait for threads that it has not started. Once it shuts down, no thread but the
// one that ends it may get in any more. Up to 3.14 such a thread stops for ever, or gets in and
// crashes. From 3.15 on it is refused (PEP 788). A worker reads Python sources and releases
// Python objects, and destructors wait for workers. So without care the end of a program becomes
// a crash or a wait without end.
//
// - Before the shutdown FinishQueries() cancels the queries and waits for them.
// - During the shutdown WithGil refuses every other thread, and WithoutGil keeps the last one
//   attached, which could not come back through WithGil.
// - A worker that is inside a Python source when the shutdown begins never returns. Nobody may
//   wait for the engine then: see CanFinish().
namespace quixote::python {
bool ShuttingDown() noexcept;

// Destructors and foreign C consumers may arrive with or without the GIL.
class WithoutGil {
 public:
  WithoutGil() : state_(PyGILState_Check() && !ShuttingDown() ? PyEval_SaveThread() : nullptr) {}
  ~WithoutGil() { if (state_) PyEval_RestoreThread(state_); }
  WithoutGil(const WithoutGil&) = delete;
  WithoutGil& operator=(const WithoutGil&) = delete;
 private:
  PyThreadState* state_;
};

// Lets a thread of any kind into Python. False if Python is shutting down: then touch no Python
// object and call nothing that might. What cannot be released stays.
class WithGil {
 public:
  WithGil() noexcept;
  ~WithGil();
  explicit operator bool() const noexcept { return inside_; }
  WithGil(const WithGil&) = delete;
  WithGil& operator=(const WithGil&) = delete;

  // For os.register_at_fork.
  static void BeforeFork();
  static void AfterForkInParent();
  static void AfterForkInChild();

 private:
  bool inside_ = false, counted_ = false;
#if PY_VERSION_HEX >= 0x030F0000
  void CloseGuard() noexcept;
  static void CloseGuards(bool (*done)(const WithGil&)) noexcept;
  // The shutdown waits while a guard is open, so the thread gets in or is refused, and never
  // stops half-way. A fork copies the number of open guards but not the threads that would close
  // them, and the child would wait for them at its end. So the open ones are in a list.
  PyThreadStateToken* token_ = nullptr;
  PyInterpreterGuard* guard_ = nullptr;
  bool leave_guard_ = false;
  std::thread::id thread_;
  WithGil *previous_ = nullptr, *next_ = nullptr;
#else
  PyGILState_STATE state_{};
#endif
};

// The threads that are inside Python through a WithGil, or are about to get in.
std::size_t ThreadsInside() noexcept;
// False if Python is shutting down and a worker is inside a Python source, which it will never
// leave. A wait for the engine would then not end.
bool CanFinish() noexcept;
// The program has begun to end in the calling thread.
void BeginExit() noexcept;
// Whether it has begun to end in another thread. Python stops daemon threads soon after that.
bool LeftBehind() noexcept;
// Keeps an object until the process ends.
void Abandon(std::shared_ptr<void> object);
template <class T> void Abandon(std::shared_ptr<T>& object) {
  if (object) Abandon(std::shared_ptr<void>(std::move(object)));
}
template <class T> void Abandon(std::optional<T>& object) {
  if (object) Abandon(std::shared_ptr<void>(std::make_shared<T>(std::move(*object))));
}
// Destroys handles of the engine in this order, which can wait for its threads.
template <class... Handle> void Drop(Handle&... handles) {
  if (!CanFinish()) { (Abandon(handles), ...); return; }
  WithoutGil unlock;
  (handles.reset(), ...);
}
}  // namespace quixote::python
