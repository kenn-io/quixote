// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace quixote::detail {
// Of a pipeline that the contexts of a query run together inside of that query, perhaps one of many in a row. Each step of a
// context enters the round and leaves it again. Whoever leaves last, once the round is closed, owns everything until the next one.
class RoundGate {
 public:
  explicit RoundGate(size_t contexts) : held_(contexts) {}
  // Others can end the round before this returns. So it is the last thing that the owner does.
  void Open() noexcept { state_.store(0, std::memory_order_release); }
  void Close() noexcept { state_.fetch_or(kClosed, std::memory_order_acq_rel); }
  bool Enter() noexcept {
    auto state = state_.load(std::memory_order_acquire);
    while (!(state & kClosed))
      if (state_.compare_exchange_weak(state, state + kInside, std::memory_order_acquire)) return true;
    return false;
  }
  // Whether the caller was the last one in a round that is over.
  bool Leave() noexcept { return state_.fetch_sub(kInside, std::memory_order_acq_rel) == (kInside | kClosed); }
  // Whether a context is still inside since its last step, because of a read.
  bool& Held(size_t context) noexcept { return held_[context].value; }

 private:
  // The contexts inside, times two, and whether it is closed to others.
  static constexpr uint64_t kClosed = 1, kInside = 2;
  struct alignas(64) Flag { bool value = false; };
  std::atomic<uint64_t> state_{kClosed};
  std::vector<Flag> held_;
};
}  // namespace quixote::detail
