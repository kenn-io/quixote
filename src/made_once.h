// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>

namespace quixote::detail {
uint64_t CurrentForkEpoch() noexcept;  // in memory.cc

// What `make` returns, made at the first call from this place and never destroyed. Threads that come at the same time each make
// one and keep the first, so `make` has to give the same every time.
//
// In place of a function-local `static` that needs code to be made. While one thread makes that, others wait for it, and in
// a child process that was forked just then they would wait for ever: the thread is not there.
template <class Make>
const auto& MadeOnce(Make make) {
  using Value = const decltype(make());
  static constinit std::atomic<Value*> made{nullptr};  // Each place has its own, because each lambda is a type.
  if (auto* const value = made.load(std::memory_order_acquire)) return *value;
  std::unique_ptr<Value> fresh(new Value(make()));
  Value* first = nullptr;
  return *(made.compare_exchange_strong(first, fresh.get(), std::memory_order_acq_rel, std::memory_order_acquire) ? fresh.release() : first);
}

// The one T of this process, never destroyed. A forked child makes its own: threads that are not there can have left that of its parent locked. So
// whoever has put something into it only takes it out again in the same process, see CurrentForkEpoch().
template <class T>
T& OfThisProcess() {
  struct Made {
    const uint64_t epoch = CurrentForkEpoch();
    T value;
  };
  static constinit std::atomic<Made*> made{nullptr};
  auto* value = made.load(std::memory_order_acquire);
  if (value && value->epoch == CurrentForkEpoch()) return value->value;
  auto fresh = std::make_unique<Made>();
  while (!made.compare_exchange_strong(value, fresh.get(), std::memory_order_acq_rel, std::memory_order_acquire))
    if (value && value->epoch == fresh->epoch) return value->value;
  return fresh.release()->value;
}
}  // namespace quixote::detail
