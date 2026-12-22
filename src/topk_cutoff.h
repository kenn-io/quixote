// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <atomic>
#include <compare>
#include <cstdint>
#include <optional>
#include "batch.h"
#include "expression.h"
#include "simd_filter.h"

namespace quixote::detail {
// The worst row a top-K still keeps, shared with the scan that feeds it. Once
// a context's heap is full, its worst row bounds the result: at least K rows
// sort at or before it, so the scan can drop every row that sorts after it.
// A published bound stays true whatever later happens to that heap.
//
// Keys are compared as ranks. A rank orders the first sort key's values as
// unsigned integers, reversed for a descending key, so a lower rank always
// sorts first. Later sort keys do not take part: rows that tie on the first
// key are kept, unless it is the only key and source order decides.
class TopKCutoff {
 public:
  struct Bound {
    uint64_t rank = UINT64_MAX;
    // Source row of the bounding row, or UINT64_MAX to keep every tie.
    uint64_t ordinal = UINT64_MAX;
    auto operator<=>(const Bound&) const = default;
  };
  // One reader's copy. An outdated copy keeps more rows and stays correct.
  struct View {
    Bound bound;
    uint64_t version = 0;
    bool active() const { return version != 0; }
  };

  // `column` is the first sort key's position in the scan's schema.
  TopKCutoff(size_t column, Type type, const BoundPlan::OrderKey& key, bool only_key)
      : column(column), type(type), descending(key.descending), nulls_first(key.nulls_first), only_key(only_key) {}

  static bool Supports(Type type) {
    return type.integer_bits() || type.is_date() || type.is_time() || type.id() == TypeId::Timestamp ||
        (type.id() == TypeId::Decimal128 && type.precision() <= 18);
  }

  uint64_t Rank(Int128 value) const {
    const auto rank = static_cast<uint64_t>(value) ^ (type == Type::UInt64 ? 0 : uint64_t{1} << 63);
    return descending ? ~rank : rank;
  }

  // Never waits: a context that meets another writer tries again after its next batch.
  void Tighten(Int128 value, uint64_t ordinal) {
    const Bound bound{Rank(value), only_key ? ordinal : UINT64_MAX};
    auto version = version_.load(std::memory_order_acquire);
    if (version % 2 || bound >= Bound{rank_.load(std::memory_order_relaxed), ordinal_.load(std::memory_order_relaxed)} ||
        !version_.compare_exchange_strong(version, version + 1, std::memory_order_acquire, std::memory_order_relaxed)) return;
    // A reader that sees either release store also sees the odd version.
    rank_.store(bound.rank, std::memory_order_release);
    ordinal_.store(bound.ordinal, std::memory_order_release);
    version_.store(version + 2, std::memory_order_release);
  }

  void Refresh(View& view) const {
    const auto version = version_.load(std::memory_order_acquire);
    if (version == view.version || version % 2) return;
    const Bound bound{rank_.load(std::memory_order_acquire), ordinal_.load(std::memory_order_acquire)};
    if (version_.load(std::memory_order_relaxed) == version) view = {bound, version};
  }

  // The values in one physical lane width that can still win, for rows of a
  // slice that starts at source row `ordinal`. Nulls never match.
  IntegerRange Range(const View& view, const Column& values, unsigned width, uint64_t ordinal) const {
    const auto offset = values.offset;
    const auto* validity = values.validity.size() ? reinterpret_cast<const uint8_t*>(values.validity.data()) : nullptr;
    const IntegerRange none{nullptr, validity, offset, 0, 0, 0};
    auto rank = view.bound.rank;
    if (ordinal > view.bound.ordinal) {
      if (!rank) return none;
      --rank;
    }
    const auto bits = (descending ? ~rank : rank) ^ (type == Type::UInt64 ? 0 : uint64_t{1} << 63);
    const Int128 last = type == Type::UInt64 ? Int128{bits} : Int128{static_cast<int64_t>(bits)};
    const Int128 size = Int128{1} << (8 * width);
    const Int128 minimum = type.is_unsigned_integer() ? 0 : -size / 2, maximum = minimum + size - 1;
    const Int128 low = descending ? std::max(last, minimum) : minimum;
    const Int128 high = descending ? maximum : std::min(last, maximum);
    if (low > high) return none;
    return {values.values.data() + offset * width, validity, offset, width,
            static_cast<uint64_t>(low), static_cast<uint64_t>(high - low)};
  }

  const size_t column;
  const Type type;
  const bool descending, nulls_first, only_key;

 private:
  // Even versions are stable. Writers are rare once the bound settles, so
  // readers share this line without contention.
  alignas(64) std::atomic<uint64_t> version_{0};
  std::atomic<uint64_t> rank_{UINT64_MAX}, ordinal_{UINT64_MAX};
};
}  // namespace quixote::detail
