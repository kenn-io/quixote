// SPDX-License-Identifier: MIT
#pragma once

#include <cstring>
#include <string>

#include "batch.h"
#include "utf8.h"

// Columns of any type as text, for tests that compare rows.
namespace quixote::detail {
inline bool ShownBit(const Buffer& bits, uint64_t index) { return std::to_integer<unsigned>(bits.data()[index / 8]) >> (index % 8) & 1; }

// One value as text.
inline std::string Show(const Column& column, const Type& type, uint64_t row) {
  const auto index = column.offset + row;
  if (column.validity.size() && !ShownBit(column.validity, index)) return "NULL";
  if (type.has_byte_offsets()) return "'" + std::string(*StringAt(column, row)) + "'";
  if (type.id() == TypeId::kStruct || type.has_list_offsets()) {
    const bool list = type.has_list_offsets();
    std::string text = list ? "[" : "{";
    const auto add = [&](size_t child, uint64_t at) {
      text += (text.size() > 1 ? ", " : "") + Show(column.children->columns[child], type.fields()[child].type, at);
    };
    if (list) for (auto at = StringOffset(column, index); at < StringOffset(column, index + 1); ++at) add(0, at);
    else for (size_t child = 0; child < type.fields().size(); ++child) add(child, index);
    return text + (list ? "]" : "}");
  }
  if (type == Type::Boolean) return ShownBit(column.values, index) ? "true" : "false";
  // The number behind the bytes, with a sign. A decimal can have fewer bytes than its type says.
  const size_t width = column.value_width ? column.value_width : ValueBitWidth(type) / 8;
  __int128_t value = 0;
  std::memcpy(&value, column.values.data() + index * width, width);
  value = value << (128 - 8 * width) >> (128 - 8 * width);
  const auto low = static_cast<int64_t>(value);
  return value == low ? std::to_string(low) : std::to_string(static_cast<int64_t>(value >> 64)) + ":" + std::to_string(static_cast<uint64_t>(value));
}

inline std::string ShowRow(const Batch& batch, uint64_t row) {
  std::string text;
  for (size_t c = 0; c < batch.schema().fields.size(); ++c)
    text += (c ? " | " : "") + Show(Columns(batch)[c], batch.schema().fields[c].type, row);
  return text;
}
}  // namespace quixote::detail
