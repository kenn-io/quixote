// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <new>
#include <utility>

// Queries nest as deep as their author likes, and most of the engine walks them with
// functions that call themselves. No query may overflow the stack, so:
// - A function that calls itself with a frame of more than about 500 bytes starts with
//   CheckStack. Smaller ones rely on DepthLimit, which bounds a syntax tree when it is built.
// - Trees behind shared pointers link their nodes with TreePtr, which destroys them in a
//   loop, because a destructor cannot throw.
// - A handler on such a path keeps the error and ends before the error is thrown on; see
//   WithCleanup.
// A main thread has 8 MiB on Linux and macOS and 1 MiB on Windows. A thread that a macOS
// program starts has 512 KiB.
namespace quixote::detail {

#if !defined(__OPTIMIZE__) || defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
#define QUIXOTE_LARGE_FRAMES 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer) || __has_feature(thread_sanitizer) || __has_feature(memory_sanitizer)
#define QUIXOTE_LARGE_FRAMES 1
#endif
#endif
// Sanitizers put more on the stack, and so does a compiler that does not optimize.
#ifdef QUIXOTE_LARGE_FRAMES
inline constexpr size_t kFrameScale = 4;
#else
inline constexpr size_t kFrameScale = 1;
#endif
// What the functions below a check may use. The largest frame in the engine is 12 KB. On Windows
// an error is also handled here, with every destructor it runs, on top of the function that threw.
// That took 36 KB in 30,000 random statements.
inline constexpr size_t kStackReserve = kFrameScale * 64 * 1024;
// The most that walking, copying or destroying a syntax tree takes for each level.
inline constexpr size_t kStackPerLevel = kFrameScale * 640;

// The bytes the calling thread can still use, or SIZE_MAX on a stack the system does not
// know, such as that of a fiber.
size_t StackLeft() noexcept;
[[noreturn]] void ThrowStackDepth();

// Where the reserve of the calling thread's stack begins. A frame above it has room, or is on a stack the system does
// not know. No frame is above it before the thread has asked for its stack the first time.
extern constinit thread_local uintptr_t stack_reserve_end;

// Whether the stack is nearly used up. `levels` is the depth of the tree that remains. Planning asks this hundreds of
// times for a small statement, so usually it is one comparison.
inline bool StackIsLow(size_t levels = 0) noexcept {
  const auto here = reinterpret_cast<uintptr_t>(__builtin_frame_address(0));
  if (here >= stack_reserve_end && here - stack_reserve_end >= levels * kStackPerLevel) [[likely]] return false;
  return StackLeft() < kStackReserve + levels * kStackPerLevel;
}
// Throws when it is.
inline void CheckStack(size_t levels = 0) {
  if (StackIsLow(levels)) [[unlikely]] ThrowStackDepth();
}

// Returns run(). If that fails, calls failed(), which can throw another error, and then throws the first one
// on. For functions that call themselves through others, such as a statement whose table function plans the next
// one. On Windows a handler runs on top of the function that threw, and frees that stack only when it ends. A
// throw inside the handler would add to the stack at every level on the way out.
template <class Run, class Failed>
auto WithCleanup(const Run& run, const Failed& failed) {
  std::exception_ptr error;
  try {
    return run();
  } catch (...) {
    error = std::current_exception();
    // Not an exception: glibc ends a thread by unwinding its stack, for example when host code calls pthread_exit(),
    // as Python before 3.14 does when it shuts down. current_exception() is null then. Only a `throw;` inside the
    // handler goes on with it, and a handler that ends without one ends the process.
    if (!error) throw;
  }
  failed();
  std::rethrow_exception(std::move(error));
}

// The depth a syntax tree may have on this thread, at most `most`. It leaves room to plan it.
inline size_t DepthLimit(size_t most) noexcept {
  const size_t left = StackLeft();
  return left <= kStackReserve ? 0 : std::min(most, (left - kStackReserve) / (kFrameScale * 1024));
}

// Never destroys a value, where that would overflow the stack and there is no memory to avoid it.
template <class T>
void Abandon(T value) noexcept {
  alignas(T) std::byte kept[sizeof(T)];
  ::new (kept) T(std::move(value));
}

// Releases the root of a tree. A node that this frees hands its own children to the outermost
// call, so the depth of the tree does not matter.
void ReleaseTree(std::shared_ptr<const void> node) noexcept;

// A link from a node of a tree to its child.
template <class T>
class TreePtr : public std::shared_ptr<T> {
 public:
  using std::shared_ptr<T>::shared_ptr;
  TreePtr() = default;
  TreePtr(std::shared_ptr<T> other) noexcept : std::shared_ptr<T>(std::move(other)) {}
  TreePtr(const TreePtr&) = default;
  TreePtr(TreePtr&&) noexcept = default;
  TreePtr& operator=(const TreePtr&) = default;
  TreePtr& operator=(TreePtr&&) noexcept = default;
  ~TreePtr() {
    if (this->get()) Release();
  }

 private:
  // Apart from the destructor, which is inlined then. Most links of a syntax tree are null.
  [[gnu::noinline]] void Release() noexcept { ReleaseTree(std::move(*this)); }
};
}  // namespace quixote::detail

// Clang gives every variable of a function its own stack slot, also when no two of them live
// at the same time. A function that calls itself and has many cases therefore puts each case
// in a lambda marked with this, so that a call takes only the space of the case it runs:
//   case Kind::Binary: return [&]() QUIXOTE_OWN_FRAME -> Result { ... }();
#if defined(__GNUC__) || defined(__clang__)
#define QUIXOTE_OWN_FRAME __attribute__((noinline))
#else
#define QUIXOTE_OWN_FRAME
#endif
