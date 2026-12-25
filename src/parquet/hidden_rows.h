// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstdint>
#include <limits>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "memory.h"
#include "quixote/error.h"
#include "quixote/parquet.h"

namespace quixote::detail::parquet_scan {
// The rows that a scan leaves out, as positions in all of its files together. The ranges are sorted, and
// between two of them there is at least one row to see. A context goes through them with an index `at`
// of its own, which only moves forward.
class HiddenRows {
 public:
  explicit HiddenRows(size_t ranges) { ranges_.reserve(ranges); }
  // Adds those of the next file, whose rows start at `first`. Files come in the order of the scan.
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
  void Charge(std::shared_ptr<MemoryLedger> ledger) {
    ranges_.shrink_to_fit();
    charge_.emplace(std::move(ledger), ranges_.capacity() * sizeof(RowRange));
  }

  uint64_t total() const { return total_; }
  bool operator==(const HiddenRows& other) const {
    return std::ranges::equal(ranges_, other.ranges_, [](const RowRange& a, const RowRange& b) {
      return a.begin == b.begin && a.end == b.end;
    });
  }
  // Where a context starts that reads from `row` on.
  size_t From(uint64_t row) const {
    return std::ranges::upper_bound(ranges_, row, {}, &RowRange::end) - ranges_.begin();
  }
  uint64_t Count(uint64_t begin, uint64_t end) const {
    uint64_t rows = 0;
    for (size_t at = From(begin); at < ranges_.size() && ranges_[at].begin < end; ++at)
      rows += std::min(ranges_[at].end, end) - std::max(ranges_[at].begin, begin);
    return rows;
  }
  // The position behind the first `rows` rows to see. It can be behind the last one of the scan.
  uint64_t EndOfFirst(uint64_t rows) const {
    uint64_t end = rows;
    for (auto range = ranges_.begin(); range != ranges_.end() && range->begin < end; ++range) {
      const auto hidden = range->end - range->begin;
      if (end > UINT64_MAX - hidden) return UINT64_MAX;
      end += hidden;
    }
    return end;
  }
  // The first row to see from `row` on. It can be behind the last one of the scan.
  uint64_t NextVisible(size_t& at, uint64_t row) const {
    Advance(at, row);
    return at < ranges_.size() && ranges_[at].begin <= row ? ranges_[at].end : row;
  }
  // Whether one of the `count` rows from `row` on is hidden.
  bool Any(size_t& at, uint64_t row, uint32_t count) const {
    Advance(at, row);
    return at < ranges_.size() && ranges_[at].begin < row + count;
  }
  // After Any: clear the bits of hidden rows.
  void Clear(size_t at, uint64_t row, uint32_t count, std::span<uint64_t> mask) const {
    ForEach(at, row, count, [&](uint32_t begin, uint32_t end) {
      const auto first = begin / 64, last = (end - 1) / 64;
      const auto from = UINT64_MAX << (begin % 64), to = UINT64_MAX >> (63 - (end - 1) % 64);
      if (first == last) {
        mask[first] &= ~(from & to);
        return;
      }
      mask[first] &= ~from;
      std::fill(mask.begin() + first + 1, mask.begin() + last, 0);
      mask[last] &= ~to;
    });
  }
  // After Any: write the visible rows, counted from `row`, and return how many there are.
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

 private:
  void Advance(size_t& at, uint64_t row) const {
    while (at < ranges_.size() && ranges_[at].end <= row) ++at;
  }
  template <class F> void ForEach(size_t at, uint64_t row, uint32_t count, F&& f) const {
    for (; at < ranges_.size() && ranges_[at].begin < row + count; ++at)
      f(static_cast<uint32_t>(std::max(ranges_[at].begin, row) - row),
        static_cast<uint32_t>(std::min(ranges_[at].end, row + count) - row));
  }
  std::vector<RowRange> ranges_;
  uint64_t total_ = 0;
  std::optional<MetadataCharge> charge_;
};
}  // namespace quixote::detail::parquet_scan
