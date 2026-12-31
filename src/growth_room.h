// SPDX-License-Identifier: MIT
#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <utility>
#include <vector>

#include "memory.h"

namespace quixote::detail {

// How a vector grows until `need` entries have room: its last size, and the one before, which stands beside it while the
// entries move. Most libraries double a full one, and Microsoft's adds half. This is enough for both.
struct VectorGrowth { size_t last, before; };
inline VectorGrowth GrowVector(size_t capacity, size_t need) {
  if (need <= capacity + capacity / 2) return {2 * capacity, capacity};
  if (need <= 2 * capacity) return {capacity / 4 * 9 + 9, capacity / 2 * 3 + 3};  // Once, or two times by half.
  return {2 * need, need};
}
// The same for a vector that begins without room and gets `need` entries one after the other, exactly as the library at hand does it.
inline VectorGrowth FillVector(size_t need) {
  static const bool doubles = [] {
    std::vector<char> full(64);
    full.push_back(0);
    return full.capacity() >= 128;
  }();
  VectorGrowth out{1, 0};
  while (out.last < need) out = {out.last + (doubles ? out.last : std::max<size_t>(1, out.last / 2)), out.last};
  return out;
}

// What it takes to add entries to the arrays of a table: so many bytes `more` than now, and while the largest array moves to
// its new place also its old one, `moved`.
struct ArrayGrowth {
  // With `tight` an array grows by an eighth, because the table reserves so much.
  template <class Array>
  void Add(const Array& array, size_t added, bool tight) {
    const size_t need = array.size() + added, capacity = array.capacity();
    if (need <= capacity) return;
    const auto [last, before] = tight ? VectorGrowth{std::max(need, array.size() + array.size() / 8), capacity} : GrowVector(capacity, need);
    more += (last - capacity) * sizeof(array[0]);
    moved = std::max(moved, before * sizeof(array[0]));
  }
  size_t more = 0, moved = 0;
};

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
    friend GrowthRoom;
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
  // Changes what `taken` has, in one step, so that nobody else gets what it had before. It is for those who cannot wait, so it
  // has the bytes also if they do not fit. Then this returns false, and that is remembered.
  bool Change(const BudgetState& state, Taken& taken, uint64_t bytes) noexcept {
    const auto more = bytes - std::exchange(taken.bytes_, bytes);  // Can wrap, and the sum wraps back.
    const auto all = taken_.fetch_add(more, std::memory_order_acq_rel) + more;
    if (const auto used = state.Used(); all + kept_ <= state.limit - std::min(state.limit, used)) return true;
    refused_.store(true, std::memory_order_release);
    return false;
  }
  bool Refused() const noexcept { return refused_.load(std::memory_order_acquire); }

 private:
  const uint64_t kept_;
  std::atomic<bool> refused_{false};  // Read far more often than anything grows.
  alignas(64) std::atomic<uint64_t> taken_{0};
};

}  // namespace quixote::detail
