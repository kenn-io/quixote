// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include <cassert>
#include <cstring>
#include <limits>
#include <optional>
#include <string_view>

namespace quixote::detail {
template<class Offset>
inline Offset LoadOffset(const std::byte* offsets, uint64_t index) {
  Offset result;
  std::memcpy(&result, offsets + index * sizeof(result), sizeof(result));
  return result;
}
inline int64_t StringOffset(const std::byte* offsets, uint64_t index, uint8_t width) {
  return width == 8 ? LoadOffset<int64_t>(offsets, index) : LoadOffset<int32_t>(offsets, index);
}
inline int64_t StringOffset(const Column& column, uint64_t index) {
  return StringOffset(column.offsets.data(), index, column.offset_width);
}
using StringValue = std::optional<std::string_view>;
// The entries of a text column whose rows a scan has left as numbers, or null if the column has its text. Then
// `values` has a uint32_t for each row, and any number under a null. Only what reads group keys knows of them.
inline const Column* Dictionary(const Column& column) {
  return column.children && column.children->type.has_byte_offsets() ? &column.children->columns.front() : nullptr;
}
inline StringValue StringAt(const Column& column, uint64_t row) {
  assert(!Dictionary(column));
  const auto index = column.offset + row;
  if (column.validity.size() && !(uint8_t(column.validity.data()[index / 8]) & (1u << (index % 8))))
    return std::nullopt;
  const auto start = StringOffset(column, index);
  const auto length = StringOffset(column, index + 1) - start;
  if (!length) return std::string_view{};
  return std::string_view(reinterpret_cast<const char*>(column.values.data()) + start, length);
}
// Without `most` it throws if the bytes exceed the offsets. With it, it copies nothing if there are more bytes, and
// the column has no offsets then.
template <class Offset, typename Get>
Column MakeStringsWithOffsets(const std::shared_ptr<QueryBudget>& budget, size_t rows, Get get, uint64_t most = UINT64_MAX) {
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, sizeof(Offset)));
  auto* ends = reinterpret_cast<Offset*>(offsets.data());
  ends[0] = 0;
  bool nullable = false;
  for (size_t i = 0; i < rows; ++i) {
    auto value = get(i);
    nullable |= !value;
    auto size = value ? value->size() : 0;
    if (size > static_cast<size_t>(std::numeric_limits<Offset>::max() - ends[i])) {
      if (most <= static_cast<uint64_t>(std::numeric_limits<Offset>::max())) return {};
      throw EngineError(ErrorCode::ResourceLimit, sizeof(Offset) == 4 ? "byte data exceeds 32-bit offsets" : "byte data exceeds 64-bit offsets");
    }
    ends[i+1] = ends[i] + size;
  }
  if (static_cast<uint64_t>(ends[rows]) > most) return {};
  auto values = MutableBuffer::Allocate(budget, ends[rows]);
  MutableBuffer validity;
  if (nullable) {
    validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
    std::memset(validity.data(), 0, validity.size());
  }
  for (size_t i = 0; i < rows; ++i) {
    auto value = get(i);
    if (!value) continue;
    if (nullable) validity.data()[i/8] |= std::byte(1u << (i%8));
    if (!value->empty()) std::memcpy(values.data() + ends[i], value->data(), value->size());
  }
  return {std::move(values).Freeze(), std::move(validity).Freeze(), 0, 0, std::move(offsets).Freeze(), sizeof(Offset)};
}
template <typename Get>
Column MakeStrings(const std::shared_ptr<QueryBudget>& budget, size_t rows, uint8_t width, Get get, uint64_t most = UINT64_MAX) {
  return width == 8 ? MakeStringsWithOffsets<int64_t>(budget, rows, get, most)
                    : MakeStringsWithOffsets<int32_t>(budget, rows, get, most);
}
}
