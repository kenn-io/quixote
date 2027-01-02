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
  const auto equal_to = [&](size_t at) {  // Where the values stop to be equal to this one.
    auto end = at + 1;
    while (end < values.size() && values[end] == values[at]) ++end;
    return end;
  };
  const auto run = [&](size_t at, size_t end) {
    packed(at);
    Varint(out, (end - at) * 2);
    for (unsigned shift = 0; shift < width; shift += 8) out.push_back(std::byte(uint32_t{values[at]} >> shift));
    begin = end;
  };
  // As packed values come in groups of eight, a run starts with the first group that has only equal ones.
  for (size_t at = 0; at + 8 <= values.size();) {
    const auto end = values[at] == values[at + 7] ? equal_to(at) : at;
    if (end >= at + 8 && ((end - at) * width >= kLeastRunBits || end - at == values.size())) {
      run(at, end);
      at = end;
    } else at += std::max<size_t>((end - at) / 8, 1) * 8;
  }
  if (!values.empty() && values.size() < 8 && equal_to(0) == values.size()) run(0, values.size());
  packed(values.size());
}
}  // namespace quixote::detail::parquet_write
