// SPDX-License-Identifier: MIT
#pragma once
#include "utf8.h"
#include "vendor/arrow/bit_util.h"

namespace quixote::detail {
// The calling batch owns the buffers. Physical offsets may be unaligned.
class StringColumnView {
 public:
  explicit StringColumnView(const Column& column)
      : StringColumnView(column, Dictionary(column) ? *Dictionary(column) : column) {}

  StringValue Get(size_t row) const {
    auto index = offset_ + row;
    if (indirect_) {
      if (validity_ && !bits::GetBit(validity_, index)) return {};
      if (numbers_) {
        uint32_t entry;
        std::memcpy(&entry, numbers_ + index * sizeof(entry), sizeof(entry));
        index = entry;
      }
    }
    const auto start = StringOffset(offsets_, index, width_);
    const auto end = StringOffset(offsets_, index + 1, width_);
    if (start == end) return std::string_view{};
    return std::string_view(bytes_ + start, end - start);
  }
  // Whether the buffer has so many bytes from the start of this text on, which Get has given.
  bool HasBytes(std::string_view text, size_t bytes) const { return !text.empty() && static_cast<size_t>(end_ - text.data()) >= bytes; }

 private:
  StringColumnView(const Column& column, const Column& texts)
      : offset_(column.offset), width_(texts.offset_width), offsets_(texts.offsets.data()),
        bytes_(reinterpret_cast<const char*>(texts.values.data())), end_(bytes_ + texts.values.size()),
        validity_(column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr),
        numbers_(&texts == &column ? nullptr : column.values.data()), indirect_(validity_ || numbers_) {}

  uint64_t offset_;
  uint8_t width_;
  const std::byte* offsets_;
  const char *bytes_, *end_;
  const uint8_t* validity_;
  const std::byte* numbers_;  // The entry of each row, if the column has a dictionary.
  bool indirect_;  // One test tells the usual case, neither nulls nor a dictionary.
};
}  // namespace quixote::detail
