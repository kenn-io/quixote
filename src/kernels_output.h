// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"
#include "vendor/arrow/bit_util.h"
#include <cstring>

namespace quixote::detail {
struct OutputColumn {
  OutputColumn(const std::shared_ptr<QueryBudget>& budget, const Field& field, uint64_t rows,
               uint8_t value_width = 0) {
    const auto bitmap_bytes = (rows + 7) / 8;
    const auto value_bytes = field.type == Type::Boolean ? bitmap_bytes :
        CheckedSize(rows, value_width ? value_width : ValueBitWidth(field.type) / 8);
    values = MutableBuffer::Allocate(budget, value_bytes);
    data = values.data();
    if (field.type == Type::Boolean && value_bytes) std::memset(data, 0, value_bytes);
    if (field.nullable) {
      validity = MutableBuffer::Allocate(budget, bitmap_bytes);
      valid = reinterpret_cast<uint8_t*>(validity.data());
      if (bitmap_bytes) std::memset(valid, 0, bitmap_bytes);
    }
  }
  Column Finish() { return {std::move(values).Freeze(), std::move(validity).Freeze(), 0}; }
  MutableBuffer values, validity;
  std::byte* data;
  uint8_t* valid = nullptr;
};

// Keep ownership/allocation outside template dispatch. Only raw loops are
// specialized for input representation, nullability and selection.
template <class GetRow, class GetValue, class IsValid>
void Write(OutputColumn& output, Type type, uint64_t rows,
           GetRow index, GetValue get, IsValid is_valid) {
  if (output.valid) {
    auto* validity = output.valid;
    for (uint64_t row = 0; row < rows; ++row) bits::SetBitTo(validity, row, is_valid(index(row)));
  }
  auto* values = output.data;
  if (type == Type::Boolean) {
    for (uint64_t row = 0; row < rows; ++row) {
      bits::SetBitTo(reinterpret_cast<uint8_t*>(values), row, get(index(row)) != 0);
    }
  } else if (type.integer_bits() == 8) {
    for (uint64_t row = 0; row < rows; ++row) values[row] = std::byte(static_cast<uint8_t>(get(index(row))));
  } else if (type.integer_bits() == 16) {
    for (uint64_t row = 0; row < rows; ++row) {
      const uint16_t value = get(index(row));
      std::memcpy(values + row * 2, &value, 2);
    }
  } else if (type == Type::UInt32 || type == Type::Date32 || type == Type::Int32 || type == Type::Float32 ||
             type.id() == TypeId::kTime32) {
    for (uint64_t row = 0; row < rows; ++row) {
      const int32_t value = get(index(row));
      std::memcpy(values + row * 4, &value, 4);
    }
  } else if (type.id() == TypeId::Decimal128) {
    for (uint64_t row = 0; row < rows; ++row) {
      const auto source = index(row);
      const Int128 value = is_valid(source) ? get(source) : 0;
      std::memcpy(values + row * 16, &value, 16);
    }
  } else {
    for (uint64_t row = 0; row < rows; ++row) {
      const int64_t value = get(index(row));
      std::memcpy(values + row * 8, &value, 8);
    }
  }
}
}  // namespace quixote::detail
