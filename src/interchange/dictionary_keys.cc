// SPDX-License-Identifier: MIT
#include "dictionary_keys.h"
#include "interchange/foreign.h"
#include "utf8.h"
#include <cstring>

namespace quixote::detail::interop {
namespace {
template <class Offset>
bool MonotonicOffsets(const std::byte* offsets, int64_t length) {
  using Bits = std::make_unsigned_t<Offset>;
  if (LoadOffset<Offset>(offsets, 0) < 0) return false;
  Bits wrong = 0;
  for (int64_t i = 0; i < length; ++i) {
    const auto next = static_cast<Bits>(LoadOffset<Offset>(offsets, i + 1));
    wrong |= next | (next - static_cast<Bits>(LoadOffset<Offset>(offsets, i)));
  }
  return static_cast<Offset>(wrong) >= 0;
}

auto Borrows(const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<void>& owner) {
  return [&ledger = budget->state()->ledger, &owner](const void* data, size_t bytes) {
    return bytes ? Buffer::Import(ledger, owner, {static_cast<const std::byte*>(data), bytes}) : Buffer{};
  };
}
}  // namespace

bool HasTextEntries(const ArrowSchema& column) {
  if (!column.dictionary || !column.dictionary->format) return false;
  const std::string_view format = column.dictionary->format;
  return format == "u" || format == "U" || format == "z" || format == "Z";
}

std::shared_ptr<const NestedColumns> DescribeDictionary(const ArrowSchema& field, const ArrowArray& entries, const Type& type,
                                                        const std::shared_ptr<void>& owner, const std::shared_ptr<QueryBudget>& budget) {
  const foreign::Source checked(&field, &entries);
  const auto borrow = Borrows(budget, owner);
  const auto width = type.offset_width();
  const auto* offsets = static_cast<const std::byte*>(entries.buffers[1]) + CheckedSize(entries.offset, width);
  const auto end = StringOffset(offsets, entries.length, width);
  Column texts;
  texts.offset_width = width;
  texts.offsets = borrow(offsets, CheckedSize(entries.length + 1, width));
  if (end && entries.buffers[2]) texts.values = borrow(entries.buffers[2], end);
  return NestedColumns::MakeDictionary(budget, type, entries.length, std::move(texts));
}

bool OffsetsAscend(const NestedColumns& dictionary) {
  const auto& texts = dictionary.columns.front();
  const auto entries = static_cast<int64_t>(dictionary.length);
  return texts.offset_width == 8 ? MonotonicOffsets<int64_t>(texts.offsets.data(), entries)
                                 : MonotonicOffsets<int32_t>(texts.offsets.data(), entries);
}

Column ReadKey(const ArrowSchema& field, const ArrowArray& column, const Field& target, int64_t skip, int64_t rows,
               const std::shared_ptr<void>& owner, const std::shared_ptr<QueryBudget>& budget,
               std::shared_ptr<const NestedColumns> dictionary, bool offsets_checked) {
  const foreign::Source indices(&field, &column);
  if (skip > column.length || rows > column.length - skip) foreign::Malformed("dictionary column too short");
  const auto& entries = *column.dictionary;
  const foreign::Source texts(field.dictionary, &entries);
  const auto borrow = Borrows(budget, owner);
  Column out;
  out.children = std::move(dictionary);
  const bool signed32 = indices.Type() == NANOARROW_TYPE_INT32;
  const bool unsigned32 = indices.Type() == NANOARROW_TYPE_UINT32;
  const bool direct = (signed32 || unsigned32) && !texts.has_validity();
  const bool nullable = indices.has_validity() || texts.has_validity();
  MutableBuffer numbers, validity;
  if (direct) {
    out.offset = column.offset + skip;
    out.values = borrow(column.buffers[1], CheckedSize(out.offset + rows, sizeof(uint32_t)));
    if (nullable) out.validity = borrow(column.buffers[0], (out.offset + rows + 7) / 8);
    if (offsets_checked && !nullable) {
      const auto* data = out.values.data() + CheckedSize(out.offset, sizeof(uint32_t));
      const auto limit = static_cast<uint64_t>(entries.length);
      uint32_t bad = 0;
      if (signed32 && limit <= INT32_MAX) {
        const auto cap = static_cast<uint32_t>(limit);
        for (int64_t i = 0; i < rows; ++i) {
          uint32_t v;
          std::memcpy(&v, data + i * sizeof(uint32_t), sizeof(uint32_t));
          bad |= v >= cap;
        }
      } else if (signed32) {
        for (int64_t i = 0; i < rows; ++i) {
          int32_t v;
          std::memcpy(&v, data + i * sizeof(int32_t), sizeof(int32_t));
          bad |= v < 0;
        }
      } else {
        for (int64_t i = 0; i < rows; ++i) {
          uint32_t v;
          std::memcpy(&v, data + i * sizeof(uint32_t), sizeof(uint32_t));
          bad |= uint64_t{v} >= limit;
        }
      }
      if (bad) foreign::Malformed("dictionary index out of range");
      return out;
    }
  } else {
    numbers = MutableBuffer::Allocate(budget, CheckedSize(rows, sizeof(uint32_t)));
    if (nullable) {
      validity = MutableBuffer::Allocate(budget, (rows + 7) / 8);
      std::memset(validity.data(), 0, validity.size());
    }
  }
  for (int64_t i = 0; i < rows; ++i) {
    const int64_t row = skip + i;
    const bool missing = indices.IsNull(row);
    const auto j = missing ? 0 : indices.Integer(row);
    if (j < 0 || j >= entries.length) foreign::Malformed("dictionary index out of range");
    const bool present = !missing && !texts.IsNull(j);
    if (present && !offsets_checked) (void)texts.Bytes(j);  // Check unvalidated dictionary entries as conversion does.
    if (!direct) {
      reinterpret_cast<uint32_t*>(numbers.data())[i] = static_cast<uint32_t>(j);
      if (nullable && present) validity.data()[i / 8] |= std::byte(1u << (i % 8));
    }
    if (!present && !target.nullable) foreign::Malformed("non-nullable field contains nulls");
  }
  if (!direct) {
    out.values = std::move(numbers).Freeze();
    out.validity = std::move(validity).Freeze();
  }
  return out;
}
}  // namespace quixote::detail::interop
