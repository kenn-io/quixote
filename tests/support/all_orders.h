// SPDX-License-Identifier: MIT
#pragma once

// Runs a few threads of a test in every order of their steps. A step is one access to an atomic number that the test
// watches, or the lock of a watched mutex. The threads are contexts on one thread of the system, so each order is exact and
// repeats. The test starts again for each order. If it gets to a state that is known, it does not go on from there.
//
// A state is what the shared numbers and the test itself hold, and what each thread still knows: its registers and the used
// part of its stack. A value that nobody needs any more can be left there, and an address can be another one in the next
// order. Then the same state looks new, which only costs time.
//
// All threads see the steps in the same order. So this finds wrong algorithms, but not a memory order that is too weak for a
// processor. The thread sanitizer and the tests with real threads look at those.
//
// Needs glibc, no sanitizer, and no _FORTIFY_SOURCE, which forbids the jumps between stacks.

#include <atomic>
#include <csetjmp>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iterator>
#include <memory>
#include <stdexcept>
#include <string>
#include <ucontext.h>
#include <unordered_set>
#include <utility>
#include <vector>

namespace orders {

inline uint64_t Mix(uint64_t a, uint64_t b) {
  a = (a ^ b) * 0x9e3779b97f4a7c15u;
  a = (a ^ (a >> 32)) * 0xd6e8feb86659fd93u;
  return a ^ (a >> 29);
}

inline uint64_t MixAll(const uint64_t* begin, const uint64_t* end) {
  uint64_t all = 0;
  for (; begin < end; ++begin) {
    all = ((all + 1) ^ *begin) * 0x9e3779b97f4a7c15u;
    all ^= all >> 32;
  }
  return all;
}

class Explorer {
 public:
  struct Case {
    std::function<void()> prepare;               // Runs alone before the threads.
    std::vector<std::function<void()>> threads;  // They must not own memory while they take steps: an order can end there.
    std::function<void()> look;                  // After every step. It throws if something is wrong.
    std::function<uint64_t()> state;             // What the test itself remembers, and what the mutexes protect.
    std::function<void()> finish;                // Runs alone when all threads are done.
    // Only orders in which a thread that could go on has to stop at most so many times. Most faults need one or two.
    size_t most_stops = SIZE_MAX;
  };

  // Returns how many different states there were.
  size_t Run(const Case& c) {
    case_ = &c;
    known_.clear();
    path_.clear();
    orders = steps = 0;
    threads_ = std::vector<Thread>(c.threads.size());
    for (size_t i = 0; i < threads_.size(); ++i) {
      auto& thread = threads_[i];
      thread.stack = std::make_unique<uint64_t[]>(kStack);
      getcontext(&context_);
      context_.uc_stack.ss_sp = thread.stack.get();
      context_.uc_stack.ss_size = kStack * sizeof(uint64_t);
      context_.uc_link = nullptr;
      makecontext(&context_, &Explorer::Enter, 0);
      current_ = i;
      if (!_setjmp(main_)) setcontext(&context_);
      current_ = kNone;
    }
    do { Once(); } while (NextOrder());
    return known_.size();
  }
  size_t orders = 0, steps = 0;

  // From here on the other threads do not exist, as in the child after a fork().
  void Alone() {
    for (size_t i = 0; i < threads_.size(); ++i) if (i != current_) threads_[i].gone = true;
  }

  // Whether one of the threads runs right now, and not the search or the test around it.
  bool running() const { return current_ != kNone; }

  // Atomics and mutexes in this memory are watched, but not those that Leave names.
  void Watch(const void* begin, size_t bytes) { watched_.push_back({reinterpret_cast<uintptr_t>(begin), bytes}); }
  void Leave(const void* at) { left_.push_back(at); }
  void Forget() { watched_.clear(); left_.clear(); }
  bool Watches(const void* at) const {
    if (current_ == kNone) return false;
    for (const auto* left : left_) if (left == at) return false;
    for (const auto& [begin, bytes] : watched_) if (reinterpret_cast<uintptr_t>(at) - begin < bytes) return true;
    return false;
  }

  // Another thread can go on here, before the access that must follow. With `locked`, this one goes on when that is false.
  [[gnu::noinline]] void Step(const bool* locked = nullptr) {
    if (current_ == kNone) return;
    auto& thread = threads_[current_];
    thread.locked = locked;
    thread.frame = static_cast<uint64_t*>(__builtin_frame_address(0));
    if (!_setjmp(thread.registers)) _longjmp(main_, 1);
  }
  void Changed(const void* at, uint64_t before, uint64_t after) {
    if (before == after) return;
    memory_ ^= Mix(Place(at), before) ^ Mix(Place(at), after);
    for (auto& thread : threads_) thread.waits = thread.nothing_new = false;
  }
  // A thread that waits in a loop runs again when something has changed since its last turn.
  void Yield() {
    if (current_ == kNone) return;
    auto& thread = threads_[current_];
    thread.waits = std::exchange(thread.nothing_new, true);
  }

  static Explorer& Get() { static Explorer explorer; return explorer; }

 private:
  static constexpr size_t kNone = SIZE_MAX, kKnown = SIZE_MAX - 1;
  static constexpr size_t kStack = 8 << 10, kBelow = 32, kCleared = 512;  // Words. The last frame has the registers of the one before below it.
  struct Thread {
    std::unique_ptr<uint64_t[]> stack;
    jmp_buf start, registers;
    uint64_t* frame = nullptr;
    bool waits = false, nothing_new = false, done = false, gone = false;
    const bool* locked = nullptr;
    bool CanRun() const { return !done && !gone && !waits && !(locked && *locked); }
  };
  struct Choice { uint32_t open, taken; };  // Threads that nobody has tried here yet, and the one that runs now.

  uint64_t Place(const void* at) const {
    for (size_t i = 0; i < watched_.size(); ++i)
      if (const auto offset = reinterpret_cast<uintptr_t>(at) - watched_[i].first; offset < watched_[i].second) return Mix(i + 1, offset);
    std::abort();
  }

  static void Enter() {
    auto& e = Get();
    // Each order goes on from here.
    if (!_setjmp(e.threads_[e.current_].start)) _longjmp(e.main_, 1);
    try { e.case_->threads[e.current_](); }
    catch (const std::exception& error) {
      const auto current = std::exchange(e.current_, kNone);
      e.error_ = error.what();
      e.current_ = current;
    }
    e.threads_[e.current_].done = true;
    _longjmp(e.main_, 1);
  }

  // Until its next step.
  void Resume(size_t next) {
    current_ = next;
    if (!_setjmp(main_)) _longjmp(threads_[next].registers, 1);
    auto& thread = threads_[current_];
    current_ = kNone;
    // What earlier calls have left there would look like something that the thread knows.
    if (!thread.done) std::memset(thread.frame - 2 * kBelow - kCleared, 0, kCleared * sizeof(uint64_t));
  }

  uint64_t Knows(const Thread& thread) const {
    if (thread.done || !thread.frame) return 0;
    uint64_t registers[sizeof(thread.registers[0].__jmpbuf) / sizeof(uint64_t)];
    std::memcpy(registers, thread.registers[0].__jmpbuf, sizeof(registers));
    return Mix(MixAll(thread.frame - kBelow, thread.stack.get() + kStack), MixAll(registers, std::end(registers)));
  }

  void Once() {
    ++orders;
    depth_ = stops_ = 0;
    last_ = kNone;
    memory_ = 0;
    error_.clear();
    case_->prepare();
    for (auto& thread : threads_) {
      std::memcpy(thread.registers, thread.start, sizeof(jmp_buf));
      thread.frame = nullptr;
      thread.waits = thread.nothing_new = thread.done = thread.gone = false;
      thread.locked = nullptr;
    }
    size_t next, taken = 0;
    while ((next = Choose()) < kKnown) {
      if (++taken > 20000) error_ = "no end after 20000 steps";
      else Resume(next);
      if (!error_.empty()) break;
    }
    steps += taken;
    if (error_.empty() && next == kNone) try { case_->finish(); } catch (const std::exception& error) { error_ = error.what(); }
    if (error_.empty()) return;
    std::string order;
    for (const auto& choice : path_) order += std::to_string(choice.taken);
    throw std::runtime_error(error_ + " in order " + std::to_string(orders) + ": " + order);
  }

  // The thread that takes the next step. kNone if all are done, kKnown if all that can follow is known.
  size_t Choose() {
    const bool again = depth_ < path_.size();
    if (!again) try { case_->look(); } catch (const std::exception& error) { error_ = error.what(); return kNone; }
    uint32_t can = 0;
    bool left = false;
    for (size_t i = 0; i < threads_.size(); ++i) {
      if (threads_[i].CanRun()) can |= 1u << i;
      if (!threads_[i].done && !threads_[i].gone) left = true;
    }
    if (!can) {
      if (left) error_ = "the threads wait for each other";
      return kNone;
    }
    const bool could = last_ != kNone && (can >> last_ & 1);
    if (could && stops_ == case_->most_stops) can = 1u << last_;
    auto next = static_cast<uint32_t>(__builtin_ctz(can));
    if (can & (can - 1)) {
      if (again) next = path_[depth_].taken;
      else {
        uint64_t state = Mix(memory_, case_->state());
        for (const auto& thread : threads_)
          state = Mix(state, Mix(Knows(thread), thread.waits + 2 * thread.nothing_new + 4 * thread.done + 8 * thread.gone));
        if (case_->most_stops != SIZE_MAX) state = Mix(state, Mix(last_, stops_));
        if (!known_.insert(state).second) return kKnown;
        path_.push_back({can & ~(1u << next), next});
      }
      ++depth_;
    }
    if (could && next != last_) ++stops_;
    return last_ = next;
  }

  bool NextOrder() {
    while (!path_.empty() && !path_.back().open) path_.pop_back();
    if (path_.empty()) return false;
    auto& last = path_.back();
    last.taken = static_cast<uint32_t>(__builtin_ctz(last.open));
    last.open &= last.open - 1;
    return true;
  }

  const Case* case_ = nullptr;
  std::vector<Thread> threads_;
  ucontext_t context_;
  jmp_buf main_;
  size_t current_ = kNone, last_ = kNone, depth_ = 0, stops_ = 0;
  uint64_t memory_ = 0;  // Of all changes since the start.
  std::string error_;
  std::vector<Choice> path_;
  std::unordered_set<uint64_t> known_;
  std::vector<std::pair<uintptr_t, size_t>> watched_;
  std::vector<const void*> left_;
};

// As std::atomic and std::mutex. If the test does not watch one, it is only a number.
template <class T>
class Atomic {
 public:
  constexpr Atomic() = default;
  constexpr Atomic(T value) : value_(value) {}
  Atomic(const Atomic&) = delete;
  Atomic& operator=(const Atomic&) = delete;
  T load(std::memory_order = std::memory_order_seq_cst) const { return Access([&] { return value_; }); }
  void store(T value, std::memory_order = std::memory_order_seq_cst) { exchange(value); }
  T exchange(T value, std::memory_order = std::memory_order_seq_cst) { return Access([&] { return std::exchange(value_, value); }); }
  T fetch_add(T by, std::memory_order = std::memory_order_seq_cst) { return Access([&] { return std::exchange(value_, T(value_ + by)); }); }
  T fetch_sub(T by, std::memory_order = std::memory_order_seq_cst) { return Access([&] { return std::exchange(value_, T(value_ - by)); }); }
  T fetch_and(T by, std::memory_order = std::memory_order_seq_cst) { return Access([&] { return std::exchange(value_, T(value_ & by)); }); }
  bool compare_exchange_strong(T& expected, T value, std::memory_order = std::memory_order_seq_cst, std::memory_order = std::memory_order_seq_cst) {
    const auto before = Access([&] { return value_ == expected ? std::exchange(value_, value) : value_; });
    if (before == expected) return true;
    expected = before;
    return false;
  }
  bool compare_exchange_weak(T& expected, T value, std::memory_order = std::memory_order_seq_cst, std::memory_order = std::memory_order_seq_cst) {
    return compare_exchange_strong(expected, value);
  }
  operator T() const { return load(); }
  T operator=(T value) { store(value); return value; }

 private:
  template <class F>
  T Access(F f) const {
    auto& e = Explorer::Get();
    if (!e.Watches(this)) return f();
    e.Step();
    const auto before = value_;
    const auto result = f();
    e.Changed(this, uint64_t(before), uint64_t(value_));
    return result;
  }
  mutable T value_{};
};

class Mutex {
 public:
  constexpr Mutex() = default;
  Mutex(const Mutex&) = delete;
  Mutex& operator=(const Mutex&) = delete;
  void lock() {
    auto& e = Explorer::Get();
    const bool watched = e.Watches(this);
    if (watched) e.Step(&locked_);
    if (locked_) std::abort();
    locked_ = true;
    if (watched) e.Changed(this, false, true);
  }
  void unlock() {
    locked_ = false;
    if (auto& e = Explorer::Get(); e.Watches(this)) e.Changed(this, true, false);
  }

 private:
  bool locked_ = false;
};

}  // namespace orders
