// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <span>
#include <vector>

namespace quixote::detail::parquet_write {
inline void Varint(std::pmr::vector<std::byte>& bytes, uint32_t value) {
  while (value >= 128) { bytes.push_back(std::byte((value & 127) | 128)); value >>= 7; }
  bytes.push_back(std::byte(value));
}

// Writes levels or the numbers of a dictionary, each with `width` bits: equal ones as a run and the others packed, in
// groups of eight. `pack(values, to)` packs up to a number of groups into bytes that are zero.
//
// A run takes up to five bytes, and what follows it a header of its own. So a run has at least 64 bits, unless there is
// nothing else.
constexpr size_t kLeastRunBits = 64;

template <class T, class Pack>
void AppendRuns(std::pmr::vector<std::byte>& out, std::span<const T> values, unsigned width, const Pack& pack) {
  size_t begin = 0;  // Of the values that are not written yet.
  const auto packed = [&](size_t end) {
    if (begin == end) return;
    const auto groups = (end - begin + 7) / 8;
    Varint(out, groups * 2 + 1);
    const auto at = out.size();
    out.resize(at + groups * width, std::byte{});
    pack(values.subspan(begin, end - begin), std::span(out).subspan(at));
  };
  for (size_t i = 0, end; i < values.size(); i = end) {
    for (end = i + 1; end < values.size() && values[end] == values[i];) ++end;
    // Packed values come in groups of eight, so the first ones of the run can belong to those before it.
    const auto from = begin + (i - begin + 7) / 8 * 8;
    if (end > from && ((end - from >= 8 && (end - from) * width >= kLeastRunBits) || (!i && end == values.size()))) {
      packed(from);
      Varint(out, (end - from) * 2);
      for (unsigned shift = 0; shift < width; shift += 8) out.push_back(std::byte(uint32_t{values[i]} >> shift));
      begin = end;
    }
  }
  packed(values.size());
}
}  // namespace quixote::detail::parquet_write
