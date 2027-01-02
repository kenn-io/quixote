// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <compare>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string_view>
#include "batch.h"
#include "column_range.h"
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
//
// A text or binary key has no such rank. Its bound is the string itself or, if
// it is long, the start of it. The scan only compares it with the statistics of
// row groups, never with single rows.
class TopKCutoff {
 public:
  static constexpr size_t text_bytes = 64;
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
    std::array<uint64_t, text_bytes / 8> words{};
    uint64_t text_size = 0;  // Of the whole string.
    bool active() const { return version != 0; }
    bool cut() const { return text_size > text_bytes; }
    std::string_view text() const {
      return {reinterpret_cast<const char*>(words.data()), std::min<size_t>(text_size, text_bytes)};
    }
  };

  // `column` is the first sort key's position in the scan's schema.
  TopKCutoff(size_t column, Type type, const BoundPlan::OrderKey& key, bool only_key)
      : column(column), type(type), descending(key.descending), nulls_first(key.nulls_first), only_key(only_key) {}
  // For a first key that is a conversion of a column. The bound is then the one of the column, which the scan reads.
  TopKCutoff(std::shared_ptr<const WayBack> back, const BoundPlan::OrderKey& key, bool only_key)
      : column(back->column), type(back->type), descending(key.descending != back->turned), nulls_first(key.nulls_first), only_key(only_key), back_(std::move(back)) {}

  // Only the Parquet reader takes a cutoff, and it refuses a decimal of up to 18 digits that needs more than 64 bits.
  static bool Supports(Type type) {
    return type.has_byte_offsets() || type.integer_bits() || type.is_date() || type.has_unit() ||
        (type.id() == TypeId::Decimal128 && type.precision() <= 18);
  }

  uint64_t Rank(Int128 value) const {
    const auto rank = static_cast<uint64_t>(value) ^ (type == Type::UInt64 ? 0 : uint64_t{1} << 63);
    return descending ? ~rank : rank;
  }

  // `value` is one of the first key. Never waits: a context that meets another writer tries again after its next batch.
  void Tighten(Int128 value, uint64_t ordinal) {
    if (back_) {
      const auto last = back_->last(value, descending != back_->turned);
      if (!last) return;
      value = *last;
    }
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
    View next{{rank_.load(std::memory_order_acquire), ordinal_.load(std::memory_order_acquire)}, version};
    if (is_text()) {
      next.text_size = text_size_.load(std::memory_order_acquire);
      for (size_t i = 0; i < next.words.size(); ++i) next.words[i] = words_[i].load(std::memory_order_acquire);
    }
    if (version_.load(std::memory_order_relaxed) == version) view = next;
  }

  bool is_text() const { return type.has_byte_offsets(); }
  // Whether the scan drops every row that comes after the bound. If many values of the column give the same key, or if there are more
  // keys, it keeps some that the sort has to drop.
  bool drops_all() const { return only_key && !is_text() && (!back_ || back_->one_to_one); }

  // Tighten, for a text or binary key.
  void TightenText(std::string_view value, uint64_t ordinal) {
    View now;
    Refresh(now);
    // Source order decides only between strings that are known to be equal.
    View next{{0, only_key && value.size() <= text_bytes ? ordinal : UINT64_MAX}};
    next.text_size = value.size();
    if (!value.empty()) std::memcpy(next.words.data(), value.data(), std::min(value.size(), text_bytes));
    if (now.active()) {
      auto order = next.text() <=> now.text();
      if (descending) order = 0 <=> order;
      // Of two strings that begin alike, the one that was cut sorts later.
      if (order == 0) order = descending ? now.cut() <=> next.cut() : next.cut() <=> now.cut();
      if (order == 0) order = next.bound.ordinal <=> now.bound.ordinal;
      if (order >= 0) return;
    }
    auto version = now.version;
    if (!version_.compare_exchange_strong(version, version + 1, std::memory_order_acquire, std::memory_order_relaxed)) return;
    ordinal_.store(next.bound.ordinal, std::memory_order_release);
    text_size_.store(next.text_size, std::memory_order_release);
    for (size_t i = 0; i < next.words.size(); ++i) words_[i].store(next.words[i], std::memory_order_release);
    version_.store(version + 2, std::memory_order_release);
  }

  // Whether every string loses that is no better than `best`, in the rows from
  // `ordinal` on. Of a bound that was cut only the start P is known. The bound
  // itself sorts after P, but before every string that is greater than P within
  // its length.
  bool ExcludesText(const View& view, std::string_view best, uint64_t ordinal) const {
    if (view.cut()) return descending ? best <= view.text() : best.substr(0, text_bytes) > view.text();
    if (best == view.text()) return ordinal > view.bound.ordinal;
    return descending ? best < view.text() : best > view.text();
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
  const std::shared_ptr<const WayBack> back_;
  // Even versions are stable. Writers are rare once the bound settles, so
  // readers share this line without contention.
  alignas(64) std::atomic<uint64_t> version_{0};
  std::atomic<uint64_t> rank_{UINT64_MAX}, ordinal_{UINT64_MAX};
  std::atomic<uint64_t> text_size_{0};
  std::array<std::atomic<uint64_t>, text_bytes / 8> words_{};
};
}  // namespace quixote::detail
