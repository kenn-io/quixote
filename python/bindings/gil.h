// SPDX-License-Identifier: MIT
#pragma once
#include <nanobind/nanobind.h>
#include <atomic>
#include <cstddef>
#include <exception>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>

// How the engine's threads and Python's shutdown get along.
//
// Python does not wait for threads that it has not started. Once it shuts down, no thread but the
// one that ends it may get in any more. Up to 3.14 such a thread is ended or stops for ever, or
// gets in and crashes. From 3.15 on it is refused (PEP 788). A worker reads Python sources and
// releases Python objects, and destructors wait for workers. So without care the end of a program
// becomes a crash or a wait without end.
//
// - Before the shutdown FinishQueries() cancels the queries and waits for them, and the threads
//   that Python leaves behind can start no new ones: see Starting.
// - During the shutdown WithGil refuses every other thread, and WithoutGil keeps the last one
//   attached, which could not come back through WithGil.
// - A worker that is inside a Python source when the shutdown begins never returns. Nobody may
//   wait for the engine then: see CanFinish().
namespace quixote::python {
bool ShuttingDown() noexcept;
// Whether the calling thread is inside Python, also after Python has shut down.
bool IsAttached() noexcept;

// Stops the calling thread for ever.
[[noreturn]] void StopThread() noexcept;
// Before 3.14 Python ends a thread that it does not let in any more. glibc does that by unwinding
// the stack, and C++ aborts at the first function on it that is noexcept. This stops the thread
// instead, like Python 3.14 does. Use it around calls that can take the GIL where such a function
// is on the stack. Elsewhere `catch (...)` catches the unwinding, without an exception:
// std::current_exception() is null then. Stop the thread there.
#if defined(__GLIBC__) && PY_VERSION_HEX < 0x030E0000
// Not with a catch clause: C++ aborts if this one runs while another exception is handled.
struct StopOnUnwind {
  ~StopOnUnwind() { if (!left && std::uncaught_exceptions() == exceptions) StopThread(); }
  const int exceptions = std::uncaught_exceptions();
  bool left = false;
};
template <class Enter> auto StopIfEnded(Enter&& enter) {
  StopOnUnwind stop;
  if constexpr (std::is_void_v<decltype(enter())>) {
    enter();
    stop.left = true;
  } else {
    auto result = enter();
    stop.left = true;
    return result;
  }
}
#else
template <class Enter> auto StopIfEnded(Enter&& enter) { return enter(); }
#endif

// Destructors and foreign C consumers may arrive with or without the GIL.
class WithoutGil {
 public:
  WithoutGil() : state_(IsAttached() && !ShuttingDown() ? PyEval_SaveThread() : nullptr) {}
  ~WithoutGil() { if (state_) StopIfEnded([this] { PyEval_RestoreThread(state_); }); }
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
 private:
  bool inside_ = false, counted_ = false;
#if PY_VERSION_HEX >= 0x030F0000
  PyThreadStateToken* token_ = nullptr;
#else
  PyGILState_STATE state_{};
#endif
};

// Prepares WithGil when the module is loaded.
void PrepareWithGil();
// Only the thread that forked lives on in the child.
void AfterForkInChild();

// The threads that are inside Python through a WithGil, or are about to get in.
std::size_t ThreadsInside() noexcept;
// The program has begun to end in the calling thread.
void BeginExit() noexcept;
// Whether the calling thread is one that Python stops soon because the program ends: a daemon
// thread. Python waits for ordinary threads. Requires the GIL.
bool LeftBehind() noexcept;
// A Python source has not returned at the exit. From now on nobody may wait for the engine.
void GiveUp() noexcept;
// False after GiveUp(), and if Python is shutting down while a worker is inside a Python source,
// which it will never leave. A wait for the engine would not end.
bool CanFinish() noexcept;
// Throws Cancelled if the calling thread may start no query and wait for none. Requires the GIL.
void CheckMayRun();
// A thread that starts queries, from CheckMayRun() until their runtime knows them. The exit waits
// for it for a moment. Make it with the GIL.
class Starting {
 public:
  Starting();
  ~Starting();
  Starting(const Starting&) = delete;
  Starting& operator=(const Starting&) = delete;
};
std::size_t ThreadsStarting() noexcept;

// Keeps an object until the process ends.
void Abandon(std::shared_ptr<void> object);
// Destroys handles of the engine in this order, which can wait for its threads.
template <class... Handle> void Drop(Handle&... handles) {
  if (!CanFinish()) {
    const auto abandon = [](auto& handle) {
      if (!handle) return;
      Abandon(std::make_shared<std::remove_reference_t<decltype(handle)>>(std::move(handle)));
      handle.reset();
    };
    (abandon(handles), ...);
    return;
  }
  WithoutGil unlock;
  (handles.reset(), ...);
}
}  // namespace quixote::python
