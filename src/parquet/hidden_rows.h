// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <bit>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <memory_resource>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "memory.h"
#include "quixote/error.h"
#include "quixote/parquet.h"

namespace quixote::detail::parquet_scan {
struct HiddenCancelCheck {
  const void* ctx = nullptr;
  bool (*fn)(const void*) noexcept = nullptr;
  bool operator()() const noexcept { return fn && fn(ctx); }
};

// The rows that a scan leaves out, as positions in all of its files together: explicit sorted
// non-overlapping ranges and optional per-file RowMask bitmaps. Their union defines hidden rows.
// A context steps forward with a Cursor of its own; when no RowMask is present, the range-only
// fast path does zero extra allocation or bit-window work.
class HiddenRows {
 public:
  static constexpr uint32_t kCacheRows = 4096;
  using CancelCheck = HiddenCancelCheck;

  struct Cursor {
    explicit Cursor(std::pmr::memory_resource* r = std::pmr::get_default_resource()) : cache(r) {}
    void Reset(size_t range_at) noexcept {
      at = range_at;
      cache_begin = cache_end = 0;
    }
    size_t at = 0;
    uint64_t cache_begin = 0, cache_end = 0;
    std::pmr::vector<uint64_t> cache;
  };

  explicit HiddenRows(size_t ranges, size_t masks = 0) {
    ranges_.reserve(ranges);
    masks_.reserve(masks);
  }
  // Adds explicit ranges of the next file, whose rows start at `first`. Files come in the order of the scan.
  void Add(std::span<const RowRange> hidden, uint64_t first, uint64_t rows, std::string_view file) {
    const auto fail = [&](const std::string& what) {
      throw EngineError(ErrorCode::Invalid, "the hidden rows of " +
          (file.empty() ? "a Parquet file" : "Parquet file '" + std::string(file) + "'") + " " + what);
    };
    uint64_t last = 0;
    for (const auto& [begin, end] : hidden) {
      if (begin >= end || begin < last) fail("must be ranges in order that are not empty and do not overlap");
      if (end > rows) fail("go beyond its " + std::to_string(rows) + " rows");
      last = end;
      total_ += end - begin;
      if (!ranges_.empty() && ranges_.back().end == first + begin) ranges_.back().end = first + end;
      else ranges_.push_back({first + begin, first + end});
    }
  }
  void AddMask(std::shared_ptr<const RowMask> mask, uint64_t first, uint64_t rows) {
    if (mask && rows) masks_.push_back({first, first + rows, std::move(mask)});
  }
  void Charge(std::shared_ptr<MemoryLedger> ledger) {
    ranges_.shrink_to_fit();
    masks_.shrink_to_fit();
    charge_.emplace(std::move(ledger),
                    ranges_.capacity() * sizeof(RowRange) + masks_.capacity() * sizeof(FileMask));
  }

  bool empty() const noexcept { return ranges_.empty() && masks_.empty(); }
  bool has_masks() const noexcept { return !masks_.empty(); }
  // Exact total of explicit ranges only (never invokes RowMask callbacks).
  uint64_t range_total() const noexcept { return total_; }

  bool operator==(const HiddenRows& other) const {
    return std::ranges::equal(ranges_, other.ranges_, [](const RowRange& a, const RowRange& b) {
             return a.begin == b.begin && a.end == b.end;
           }) &&
           std::ranges::equal(masks_, other.masks_, [](const FileMask& a, const FileMask& b) {
             return a.first == b.first && a.end == b.end && a.mask.get() == b.mask.get();
           });
  }

  // Where a context starts that reads from `row` on.
  size_t From(uint64_t row) const {
    return std::ranges::upper_bound(ranges_, row, {}, &RowRange::end) - ranges_.begin();
  }

  // Count of explicit ranges in [begin, end) only (lock-safe; zero RowMask callbacks).
  uint64_t RangeCount(uint64_t begin, uint64_t end) const {
    uint64_t rows = 0;
    for (size_t at = From(begin); at < ranges_.size() && ranges_[at].begin < end; ++at)
      rows += std::min(ranges_[at].end, end) - std::max(ranges_[at].begin, begin);
    return rows;
  }

  // Exact union count of ranges and masks in [begin, end). May invoke RowMask::Count / Mark.
  uint64_t Count(uint64_t begin, uint64_t end, CancelCheck cancelled = {}) const {
    if (begin >= end) return 0;
    if (masks_.empty()) return RangeCount(begin, end);
    uint64_t rows = 0;
    uint64_t cursor = begin;
    for (size_t at = From(begin); at < ranges_.size() && ranges_[at].begin < end; ++at) {
      const uint64_t lo = std::max(ranges_[at].begin, begin);
      const uint64_t hi = std::min(ranges_[at].end, end);
      if (cursor < lo) rows += CountMasks(cursor, lo, cancelled);
      rows += hi - lo;
      cursor = hi;
    }
    if (cursor < end) rows += CountMasks(cursor, end, cancelled);
    return rows;
  }

  // Range-only NextVisible (used when !has_masks()).
  uint64_t NextVisible(size_t& at, uint64_t row) const {
    Advance(at, row);
    return at < ranges_.size() && ranges_[at].begin <= row ? ranges_[at].end : row;
  }

  // Full NextVisible bounded by `limit`, using `cursor`'s 4096-row cache when masks are present.
  uint64_t NextVisible(Cursor& cursor, uint64_t row, uint64_t limit, CancelCheck cancelled = {}) const {
    if (masks_.empty()) return std::min(NextVisible(cursor.at, row), limit);
    Advance(cursor.at, row);
    size_t look = cursor.at;
    while (row < limit) {
      row = std::min(NextVisible(look, row), limit);
      if (row >= limit) return limit;
      if (row < cursor.cache_begin || row >= cursor.cache_end) {
        if (cancelled()) throw EngineError(ErrorCode::Cancelled, "query cancelled");
        const auto fm = std::ranges::upper_bound(masks_, row, {}, &FileMask::end);
        if (fm == masks_.end() || fm->first > row) return row;
        FillCache(cursor, row, limit);
      }
      const uint32_t total = static_cast<uint32_t>(std::min(limit, cursor.cache_end) - cursor.cache_begin);
      uint32_t pos = static_cast<uint32_t>(row - cursor.cache_begin);
      while (pos < total) {
        const uint32_t w = pos / 64, off = pos % 64;
        const uint32_t rem = std::min<uint32_t>(64 - off, total - pos);
        const uint64_t valid = rem == 64 ? UINT64_MAX : (uint64_t{1} << rem) - 1;
        const uint64_t vis = (~(cursor.cache[w] >> off)) & valid;
        if (vis) return cursor.cache_begin + pos + static_cast<uint32_t>(std::countr_zero(vis));
        pos += rem;
      }
      row = cursor.cache_begin + total;
    }
    return limit;
  }

  // Single-row visibility check for NestedReader, amortized over 4096-row cached windows.
  bool IsHidden(Cursor& cursor, uint64_t row, uint64_t limit, CancelCheck cancelled = {}) const {
    if (masks_.empty()) return NextVisible(cursor.at, row) != row;
    if (row >= limit) return false;
    if (row < cursor.cache_begin || row >= cursor.cache_end) {
      if (cancelled()) throw EngineError(ErrorCode::Cancelled, "query cancelled");
      FillCache(cursor, row, limit);
    }
    const uint32_t bit = static_cast<uint32_t>(row - cursor.cache_begin);
    return ((cursor.cache[bit / 64] >> (bit % 64)) & 1) != 0;
  }

  // Range-only Any / Clear / Visible (used when !has_masks()).
  bool Any(size_t& at, uint64_t row, uint32_t count) const {
    Advance(at, row);
    return at < ranges_.size() && ranges_[at].begin < row + count;
  }
  void Clear(size_t at, uint64_t row, uint32_t count, std::span<uint64_t> mask) const {
    ForEach(at, row, count, [&](uint32_t begin, uint32_t end) { ClearRange(mask, begin, end); });
  }
  uint32_t Visible(size_t at, uint64_t row, uint32_t count, uint32_t* out) const {
    uint32_t rows = 0, next = 0;
    const auto add = [&](uint32_t end) {
      std::iota(out + rows, out + rows + (end - next), next);
      rows += end - next;
    };
    ForEach(at, row, count, [&](uint32_t begin, uint32_t end) {
      add(begin);
      next = end;
    });
    add(count);
    return rows;
  }

  // For scans with masks: fills `out` with 1-bits for hidden rows in [row, row + count) using `cursor`,
  // returning true if at least one row in the slice is hidden.
  bool FillSlice(Cursor& cursor, uint64_t row, uint32_t count, uint64_t limit,
                 std::pmr::vector<uint64_t>& out) const {
    Advance(cursor.at, row);
    const size_t nwords = (count + 63) / 64;
    out.assign(nwords, 0);
    uint32_t done = 0;
    const uint64_t slice_end = row + count;
    const uint64_t window_limit = std::max(limit, slice_end);
    while (done < count) {
      const uint64_t cur = row + done;
      if (cur < cursor.cache_begin || cur >= cursor.cache_end) FillCache(cursor, cur, window_limit);
      const uint32_t take = static_cast<uint32_t>(std::min<uint64_t>(count - done, cursor.cache_end - cur));
      const uint32_t src_bit = static_cast<uint32_t>(cur - cursor.cache_begin);
      OrBits(cursor.cache, src_bit, take, out, done);
      done += take;
    }
    return std::ranges::any_of(out, [](uint64_t w) { return w != 0; });
  }

  // Enumerate 0-bits (visible rows) from a slice bitmask filled by FillSlice.
  static uint32_t VisibleFromBits(std::span<const uint64_t> hidden_bits, uint32_t count, uint32_t* out) {
    uint32_t rows = 0;
    for (uint32_t base = 0; base < count; base += 64) {
      const uint32_t rem = std::min<uint32_t>(64, count - base);
      const uint64_t valid = rem == 64 ? UINT64_MAX : (uint64_t{1} << rem) - 1;
      uint64_t vis = (~hidden_bits[base / 64]) & valid;
      while (vis) {
        out[rows++] = base + static_cast<uint32_t>(std::countr_zero(vis));
        vis &= vis - 1;
      }
    }
    return rows;
  }

 private:
  struct FileMask {
    uint64_t first, end;
    std::shared_ptr<const RowMask> mask;
  };

  static void ClearRange(std::span<uint64_t> mask, uint32_t begin, uint32_t end) noexcept {
    const auto first = begin / 64, last = (end - 1) / 64;
    const auto from = UINT64_MAX << (begin % 64), to = UINT64_MAX >> (63 - (end - 1) % 64);
    if (first == last) {
      mask[first] &= ~(from & to);
      return;
    }
    mask[first] &= ~from;
    std::fill(mask.begin() + first + 1, mask.begin() + last, 0);
    mask[last] &= ~to;
  }

  static void SetRange(std::span<uint64_t> mask, uint32_t begin, uint32_t end) noexcept {
    const auto first = begin / 64, last = (end - 1) / 64;
    const auto from = UINT64_MAX << (begin % 64), to = UINT64_MAX >> (63 - (end - 1) % 64);
    if (first == last) {
      mask[first] |= from & to;
      return;
    }
    mask[first] |= from;
    std::fill(mask.begin() + first + 1, mask.begin() + last, UINT64_MAX);
    mask[last] |= to;
  }

  // OR `bits` bits from `src` starting at bit `src_bit` into `dst` starting at bit `dst_bit`.
  static void OrBits(std::span<const uint64_t> src, uint32_t src_bit, uint32_t bits,
                     std::span<uint64_t> dst, uint32_t dst_bit) noexcept {
    if (!bits) return;
    if (src_bit == 0 && dst_bit == 0) {
      const uint32_t full = bits / 64;
      for (uint32_t w = 0; w < full; ++w) dst[w] |= src[w];
      if (const uint32_t tail = bits % 64) dst[full] |= src[full] & ((uint64_t{1} << tail) - 1);
      return;
    }
    const uint32_t src_w0 = src_bit / 64, shift = src_bit % 64;
    for (uint32_t w = 0; w * 64 < bits; ++w) {
      uint64_t word = src[src_w0 + w] >> shift;
      if (shift && src_w0 + w + 1 < src.size()) word |= src[src_w0 + w + 1] << (64 - shift);
      const uint32_t rem = std::min<uint32_t>(64, bits - w * 64);
      if (rem < 64) word &= (uint64_t{1} << rem) - 1;
      const uint32_t d = dst_bit + w * 64;
      const uint32_t dw = d / 64, ds = d % 64;
      dst[dw] |= word << ds;
      if (ds && ds + rem > 64) dst[dw + 1] |= word >> (64 - ds);
    }
  }

  void FillCache(Cursor& cursor, uint64_t row, uint64_t limit) const {
    size_t at = (cursor.at == 0 || (cursor.at <= ranges_.size() && ranges_[cursor.at - 1].end <= row))
                    ? cursor.at
                    : From(row);
    Advance(at, row);
    cursor.at = at;
    const uint64_t end = std::min(limit, row + kCacheRows);
    const uint32_t count = static_cast<uint32_t>(end - row);
    cursor.cache.assign((count + 63) / 64, 0);
    ForEach(at, row, count, [&](uint32_t lo, uint32_t hi) { SetRange(cursor.cache, lo, hi); });
    for (auto it = std::ranges::upper_bound(masks_, row, {}, &FileMask::end);
         it != masks_.end() && it->first < end; ++it) {
      const uint64_t g_lo = std::max(row, it->first), g_hi = std::min(end, it->end);
      const uint64_t f_lo = g_lo - it->first, f_hi = g_hi - it->first;
      const uint64_t aligned_lo = f_lo & ~uint64_t{63};
      const size_t nwords = static_cast<size_t>((f_hi - aligned_lo + 63) / 64);
      uint64_t tmp[kCacheRows / 64 + 1];
      std::memset(tmp, 0, nwords * sizeof(uint64_t));
      {
        const ApplicationCall call;
        it->mask->Mark(aligned_lo, f_hi, std::span(tmp, nwords));
      }
      if (const unsigned tail = static_cast<unsigned>((f_hi - aligned_lo) & 63))
        tmp[nwords - 1] &= (uint64_t{1} << tail) - 1;
      OrBits(std::span(tmp, nwords), static_cast<uint32_t>(f_lo - aligned_lo),
             static_cast<uint32_t>(f_hi - f_lo), cursor.cache, static_cast<uint32_t>(g_lo - row));
    }
    cursor.cache_begin = row;
    cursor.cache_end = end;
  }

  // Exact count of hidden rows from `masks_` in a gap [begin, end) disjoint from `ranges_`.
  uint64_t CountMasks(uint64_t begin, uint64_t end, CancelCheck cancelled) const {
    uint64_t total = 0;
    for (auto it = std::ranges::upper_bound(masks_, begin, {}, &FileMask::end);
         it != masks_.end() && it->first < end; ++it) {
      if (cancelled()) throw EngineError(ErrorCode::Cancelled, "query cancelled");
      const uint64_t a = std::max(begin, it->first), b = std::min(end, it->end);
      const uint64_t f_lo = a - it->first, f_hi = b - it->first;
      std::optional<uint64_t> cheap;
      {
        const ApplicationCall call;
        cheap = it->mask->Count(f_lo, f_hi);
      }
      if (cheap) {
        if (*cheap > f_hi - f_lo)
          throw EngineError(ErrorCode::Invalid, "RowMask::Count exceeded range length");
        total += *cheap;
        continue;
      }
      // Fallback: count bits via Mark in bounded 4096-row chunks (no heap allocation).
      for (uint64_t cur = f_lo; cur < f_hi;) {
        if (cancelled()) throw EngineError(ErrorCode::Cancelled, "query cancelled");
        const uint64_t chunk_end = std::min(f_hi, cur + kCacheRows);
        const uint64_t aligned_lo = cur & ~uint64_t{63};
        const size_t nwords = static_cast<size_t>((chunk_end - aligned_lo + 63) / 64);
        uint64_t tmp[kCacheRows / 64 + 1];
        std::memset(tmp, 0, nwords * sizeof(uint64_t));
        {
          const ApplicationCall call;
          it->mask->Mark(aligned_lo, chunk_end, std::span(tmp, nwords));
        }
        if (const unsigned head = static_cast<unsigned>(cur - aligned_lo))
          tmp[0] &= UINT64_MAX << head;
        if (const unsigned tail = static_cast<unsigned>((chunk_end - aligned_lo) & 63))
          tmp[nwords - 1] &= (uint64_t{1} << tail) - 1;
        for (size_t w = 0; w < nwords; ++w) total += static_cast<uint64_t>(std::popcount(tmp[w]));
        cur = chunk_end;
      }
    }
    return total;
  }

  void Advance(size_t& at, uint64_t row) const {
    while (at < ranges_.size() && ranges_[at].end <= row) ++at;
  }
  template <class F> void ForEach(size_t at, uint64_t row, uint32_t count, F&& f) const {
    for (; at < ranges_.size() && ranges_[at].begin < row + count; ++at)
      f(static_cast<uint32_t>(std::max(ranges_[at].begin, row) - row),
        static_cast<uint32_t>(std::min(ranges_[at].end, row + count) - row));
  }
  std::vector<RowRange> ranges_;
  std::vector<FileMask> masks_;
  uint64_t total_ = 0;
  std::optional<MetadataCharge> charge_;
};
}  // namespace quixote::detail::parquet_scan
