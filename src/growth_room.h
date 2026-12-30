// SPDX-License-Identifier: MIT
#pragma once

#include <atomic>
#include <cstdint>
#include <optional>
#include <utility>

#include "memory.h"

namespace quixote::detail {

// Memory for tables that several threads let grow at the same time. A thread takes the bytes here before its table grows, and
// gives them back once the table has them. To ask and to take is one step, so tables that ask at the same moment do not all
// get the same free memory. A table that gets nothing must stay as it is. Then the operator writes to disk, and for that
// `kept` bytes stay free.
class GrowthRoom {
 public:
  // While somebody has one, its bytes can count twice: here, and in what the query uses. So the others get too little for a
  // moment, but never too much.
  class Taken {
   public:
    Taken() noexcept = default;  // Nothing, for who needs none.
    Taken(GrowthRoom& room, uint64_t bytes) noexcept : room_(&room), bytes_(bytes) {}
    Taken(Taken&& other) noexcept : room_(std::exchange(other.room_, nullptr)), bytes_(other.bytes_) {}
    Taken& operator=(Taken&&) = delete;
    ~Taken() { if (room_) room_->taken_.fetch_sub(bytes_, std::memory_order_acq_rel); }
   private:
    GrowthRoom* room_ = nullptr;
    uint64_t bytes_ = 0;
  };

  explicit GrowthRoom(uint64_t kept) noexcept : kept_(kept) {}
  uint64_t kept() const noexcept { return kept_; }
  // Nothing if the bytes do not fit. That is remembered.
  std::optional<Taken> Take(const BudgetState& state, uint64_t bytes) noexcept {
    // Who has given back what it took allocated its memory before that, and this sees both or neither.
    const auto all = taken_.fetch_add(bytes, std::memory_order_acq_rel) + bytes;
    std::optional<Taken> taken(std::in_place, *this, bytes);
    if (const auto used = state.Used(); all + kept_ <= state.limit - std::min(state.limit, used)) return taken;
    refused_.store(true, std::memory_order_release);
    return std::nullopt;
  }
  bool Refused() const noexcept { return refused_.load(std::memory_order_acquire); }

 private:
  const uint64_t kept_;
  std::atomic<bool> refused_{false};  // Read far more often than anything grows.
  alignas(64) std::atomic<uint64_t> taken_{0};
};

}  // namespace quixote::detail
