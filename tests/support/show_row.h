// SPDX-License-Identifier: MIT
#pragma once

#include <cstring>
#include <functional>
#include <string>
#include <string_view>
#include <vector>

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

// The rows of many batches as three numbers, for tests that only ask whether two results are the same.
struct RowSums {
  uint64_t rows = 0, sum = 0, ordered = 0;  // `sum` is the same for the same rows in another order.
  static uint64_t Mix(uint64_t hash, uint64_t word) {
    hash = (hash ^ word) * 0x9e3779b97f4a7c15;
    return hash ^ hash >> 32;
  }
  void Add(const Batch& batch) {
    std::vector<uint64_t> hashes(batch.num_rows());
    for (size_t c = 0; c < Columns(batch).size(); ++c) {
      const auto& column = Columns(batch)[c];
      const auto& type = batch.schema().fields[c].type;
      const bool words = !type.has_byte_offsets() && !type.is_nested() && type != Type::Boolean;
      const size_t width = !words ? 0 : column.value_width ? column.value_width : ValueBitWidth(type) / 8;
      for (uint64_t row = 0; row < hashes.size(); ++row) {
        const auto index = column.offset + row;
        auto& hash = hashes[row];
        if (column.validity.size() && !ShownBit(column.validity, index)) hash = Mix(hash, 1);
        else if (type.has_byte_offsets()) hash = Mix(hash, std::hash<std::string_view>()(*StringAt(column, row)) | 2);
        else if (!words) hash = Mix(hash, std::hash<std::string>()(Show(column, type, row)) | 2);
        else {
          __int128_t value = 0;
          std::memcpy(&value, column.values.data() + index * width, width);
          value = value << (128 - 8 * width) >> (128 - 8 * width);
          hash = Mix(Mix(hash, static_cast<uint64_t>(value)), static_cast<uint64_t>(value >> 64) ^ 4);
        }
      }
    }
    rows += hashes.size();
    for (const auto hash : hashes) sum += Mix(hash, 8), ordered = Mix(ordered, hash);
  }
  bool SameRows(const RowSums& other) const { return rows == other.rows && sum == other.sum; }
};
}  // namespace quixote::detail
