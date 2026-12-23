// SPDX-License-Identifier: MIT
#include "gil.h"

#include <chrono>
#include <new>
#include <thread>

#include "quixote/error.h"

namespace quixote::python {
namespace nb = nanobind;
namespace {
// Threads that have got in through a WithGil or are about to. During the shutdown nobody gets out.
std::atomic<std::size_t> threads_inside{0};
std::atomic<std::size_t> threads_starting{0};
// How often this thread is one of them. It counts once: a source can run queries of its own.
thread_local int times_inside = 0, times_starting = 0;
void CountIn(std::atomic<std::size_t>& threads, int& times) noexcept {
  if (!times++) threads.fetch_add(1, std::memory_order_seq_cst);
}
void CountOut(std::atomic<std::size_t>& threads, int& times) noexcept {
  if (!--times) threads.fetch_sub(1, std::memory_order_seq_cst);
}
// The thread that runs the exit handlers.
std::atomic<std::thread::id> ending_thread{};
std::atomic<bool> gave_up{false};

#if PY_VERSION_HEX >= 0x030F0000
// Python does not begin to shut down while a guard is open. A thread needs one while it gets in and
// while it gets out, because it must not stop half-way there. In between it has none: a source that
// does not return would hold up the end of the program.
//
// Until the exit handlers run, all threads share one guard. A fork copies the number of open guards
// but not the threads that would close theirs, and Python would wait for those in the child
// (python/cpython#164116). Of a shared guard the child has exactly one, whatever the other threads
// were doing, and needs no lock to know that.
using Guard = std::shared_ptr<PyInterpreterGuard>;
struct Interpreter {
  PyInterpreterView* view = nullptr;
  Guard guard;  // Only used with the GIL.
  std::weak_ptr<PyInterpreterGuard> shared;
};
// Threads can come here until the process ends, so this is never destroyed.
Interpreter& Main() {
  static auto* const main = new Interpreter;
  return *main;
}
// Null if Python is shutting down.
Guard ShareGuard() noexcept {
  if (auto guard = Main().shared.lock()) return guard;
  // The exit handlers have closed it. A handler that forks while another thread is exactly here
  // would leave the child a guard that nobody closes.
  auto* const own = PyInterpreterGuard_FromView(Main().view);
  if (!own) return {};
  try { return {own, PyInterpreterGuard_Close}; } catch (...) { return {}; }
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
bool IsAttached() noexcept {
  // PyGILState_Check() alone says yes to every thread once Python has shut down.
#if PY_VERSION_HEX >= 0x030D0000
  return PyThreadState_GetUnchecked() != nullptr;
#else
  return PyGILState_GetThisThreadState() && PyGILState_Check();
#endif
}
void StopThread() noexcept {
  for (const std::atomic<int> never{0};;) never.wait(0);
}

std::size_t ThreadsInside() noexcept { return threads_inside.load(std::memory_order_seq_cst); }
void BeginExit() noexcept { ending_thread.store(std::this_thread::get_id(), std::memory_order_release); }
bool LeftBehind() noexcept {
  const auto ending = ending_thread.load(std::memory_order_acquire);
  if (ending == std::thread::id{} || ending == std::this_thread::get_id()) return false;
  // Not through nanobind: this can be where Python ends the thread. See StopIfEnded().
  const int daemon = StopIfEnded([] {
    auto* const threading = PyImport_ImportModule("threading");
    auto* const thread = threading ? PyObject_CallMethod(threading, "current_thread", nullptr) : nullptr;
    auto* const value = thread ? PyObject_GetAttrString(thread, "daemon") : nullptr;
    const int result = value ? PyObject_IsTrue(value) : -1;
    Py_XDECREF(value);
    Py_XDECREF(thread);
    Py_XDECREF(threading);
    return result;
  });
  // Without an answer, end the thread without a message.
  if (daemon < 0) PyErr_Clear();
  return daemon != 0;
}
void GiveUp() noexcept { gave_up.store(true, std::memory_order_seq_cst); }
bool CanFinish() noexcept {
  if (gave_up.load(std::memory_order_seq_cst)) return false;
  if (!ShuttingDown() || !ThreadsInside()) return true;
#if PY_VERSION_HEX < 0x030F0000
  // No guard kept Python alive for a thread that found it running and has not reached it yet. This
  // happens only if an exit handler that ran after ours has left a stream open. Python is still
  // there now, so let the thread get in and turn back. Later it would crash.
  if (IsAttached()) {
    auto* const state = PyEval_SaveThread();
    const auto patience = std::chrono::steady_clock::now() + std::chrono::seconds(1);
    while (ThreadsInside() && std::chrono::steady_clock::now() < patience) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    PyEval_RestoreThread(state);
    if (!ThreadsInside()) return true;
  }
#endif
  GiveUp();
  return false;
}
void CheckMayRun() {
  if (!CanFinish()) {
    throw EngineError(ErrorCode::Cancelled, "the program is ending and a Python source does not return");
  }
  if (LeftBehind()) throw EngineError(ErrorCode::Cancelled, "the program is ending");
}
std::size_t ThreadsStarting() noexcept { return threads_starting.load(std::memory_order_seq_cst); }
Starting::Starting() {
  // The GIL keeps BeginExit() from coming in between.
  CheckMayRun();
  CountIn(threads_starting, times_starting);
}
Starting::~Starting() { CountOut(threads_starting, times_starting); }

void Abandon(std::shared_ptr<void> object) {
  struct Node { std::shared_ptr<void> object; Node* next; };
  static std::atomic<Node*> abandoned{nullptr};
  auto* const node = new Node{std::move(object), abandoned.load(std::memory_order_relaxed)};
  while (!abandoned.compare_exchange_weak(node->next, node, std::memory_order_release, std::memory_order_relaxed)) {}
}

WithGil::WithGil() noexcept {
  const bool attached = IsAttached();
  if (!attached) {
    // Before anything else: whoever sees nobody inside during the shutdown knows that nobody gets in.
    CountIn(threads_inside, times_inside);
    std::atomic_thread_fence(std::memory_order_seq_cst);
    counted_ = true;
  }
#if PY_VERSION_HEX >= 0x030F0000
  if (attached) { inside_ = true; return; }
  if (const auto guard = ShareGuard()) token_ = PyThreadState_Ensure(guard.get());
  if (token_) { inside_ = true; return; }
#else
  if (attached || !ShuttingDown()) {
    state_ = StopIfEnded(PyGILState_Ensure);
    // A thread that comes in for the first time gets in even during the shutdown, and Python is
    // taken apart around it. With the GIL the answer is certain, and the way out still open.
    if (attached || !ShuttingDown()) { inside_ = true; return; }
    StopIfEnded([this] { PyGILState_Release(state_); });
  }
#endif
  counted_ = false;
  CountOut(threads_inside, times_inside);
}

WithGil::~WithGil() {
  if (!inside_) return;
#if PY_VERSION_HEX >= 0x030F0000
  if (token_) {
    // It takes the thread out first and deletes its state after that.
    const auto guard = ShareGuard();
    PyThreadState_Release(token_);
  }
#else
  StopIfEnded([this] { PyGILState_Release(state_); });
#endif
  if (counted_) CountOut(threads_inside, times_inside);
}

void PrepareWithGil() {
#if PY_VERSION_HEX >= 0x030F0000
  auto& main = Main();
  if (main.guard) return;
  if (!main.view && !(main.view = PyInterpreterView_FromMain())) throw std::bad_alloc();
  auto* const guard = PyInterpreterGuard_FromCurrent();
  if (!guard) throw nb::python_error();
  main.guard = Guard(guard, PyInterpreterGuard_Close);
  main.shared = main.guard;
  // Python would wait for ever for a guard that stays open. IDLE deletes the exit handlers before
  // it ends, so deleting this one closes it as well.
  std::shared_ptr<void> last(nullptr, [](void*) { Main().guard.reset(); });
  nb::module_::import_("atexit").attr("register")(nb::cpp_function([last] { Main().guard.reset(); }));
#endif
}

void AfterForkInChild() {
  threads_inside.store(times_inside > 0, std::memory_order_seq_cst);
  threads_starting.store(times_starting > 0, std::memory_order_seq_cst);
  gave_up.store(false, std::memory_order_seq_cst);
  if (ending_thread.load(std::memory_order_acquire) != std::this_thread::get_id()) ending_thread.store({});
#if PY_VERSION_HEX >= 0x030F0000
  // Threads that are gone may have shares, so the old count never becomes zero.
  auto& main = Main();
  if (auto old = main.shared.lock()) {
    Guard guard(old.get(), PyInterpreterGuard_Close);
    main.shared = guard;
    // Otherwise the exit handlers have closed it, and only a dead thread had a share: close it here.
    if (main.guard) main.guard = std::move(guard);
    Abandon(std::make_shared<Guard>(std::move(old)));
  }
#endif
}
}  // namespace quixote::python
