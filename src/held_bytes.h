// SPDX-License-Identifier: MIT
#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <utility>

namespace quixote::detail {
// The bytes of something that can grow while others use it, and as long as it is part of a whole, also in the sum of that. So nobody
// has to add up the parts to know it. Threads may call every member at the same time.
class HeldBytes {
 public:
  // It has a sign because a part that leaves can be taken off before the last that it has grown by is added.
  using Sum = std::atomic<int64_t>;

  void Add(uint64_t bytes) noexcept {
    if (bytes_.fetch_add(bytes, std::memory_order_acquire) & kJoined) sum_->fetch_add(static_cast<int64_t>(bytes), std::memory_order_relaxed);
  }
  uint64_t bytes() const noexcept { return bytes_.load(std::memory_order_relaxed) & ~kJoined; }
  // Once, and then it can leave once.
  void Join(std::shared_ptr<Sum> sum) noexcept {
    sum_ = std::move(sum);
    sum_->fetch_add(static_cast<int64_t>(bytes_.fetch_or(kJoined, std::memory_order_release)), std::memory_order_relaxed);
  }
  void Leave() noexcept {
    sum_->fetch_sub(static_cast<int64_t>(bytes_.fetch_and(~kJoined, std::memory_order_relaxed) & ~kJoined), std::memory_order_relaxed);
  }

 private:
  static constexpr uint64_t kJoined = uint64_t{1} << 63;
  std::atomic<uint64_t> bytes_{0};
  std::shared_ptr<Sum> sum_;
};
}  // namespace quixote::detail
