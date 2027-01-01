// SPDX-License-Identifier: MIT
#include "dictionary_keys.h"
#include "interchange/foreign.h"
#include "utf8.h"
#include <algorithm>
#include <cstring>
#include <limits>
#include <type_traits>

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

// Calls `visit` with a number of the type that the rows of a dictionary column have.
template <class Visit>
bool VisitNumbers(ArrowType type, Visit visit) {
  switch (type) {
    case NANOARROW_TYPE_INT8: return visit(int8_t{});
    case NANOARROW_TYPE_UINT8: return visit(uint8_t{});
    case NANOARROW_TYPE_INT16: return visit(int16_t{});
    case NANOARROW_TYPE_UINT16: return visit(uint16_t{});
    case NANOARROW_TYPE_INT32: return visit(int32_t{});
    case NANOARROW_TYPE_UINT32: return visit(uint32_t{});
    case NANOARROW_TYPE_INT64: return visit(int64_t{});
    case NANOARROW_TYPE_UINT64: return visit(uint64_t{});
    default: foreign::Malformed("expected an integer column");
  }
}

// Whether all numbers are below `limit`. A negative one is a very large one without its sign.
template <class Number>
bool NumbersWithin(const std::byte* numbers, int64_t rows, uint64_t limit) {
  using Bits = std::make_unsigned_t<Number>;
  // The largest number that is allowed and has no sign.
  const auto most = static_cast<Bits>(std::min<uint64_t>(limit - 1, static_cast<uint64_t>(std::numeric_limits<Number>::max())));
  Bits wrong = 0;
  for (int64_t i = 0; i < rows; ++i) {
    Bits number;
    std::memcpy(&number, numbers + i * static_cast<int64_t>(sizeof(number)), sizeof(number));
    wrong |= static_cast<Bits>(number > most);
  }
  return !wrong;
}

// The same, and writes them to `out`.
template <class Number>
bool WidenNumbers(const std::byte* numbers, int64_t rows, uint64_t limit, uint32_t* out) {
  for (int64_t i = 0; i < rows; ++i) {
    std::make_unsigned_t<Number> number;
    std::memcpy(&number, numbers + i * static_cast<int64_t>(sizeof(number)), sizeof(number));
    out[i] = static_cast<uint32_t>(number);
  }
  return NumbersWithin<Number>(numbers, rows, limit);
}
}  // namespace

Buffer Lender::operator()(const void* data, size_t bytes) const {
  if (!bytes) return {};
  const std::span span(static_cast<const std::byte*>(data), bytes);
  return copies_small && bytes <= 8192 ? Buffer::Copy(budget, span) : Buffer::Import(budget->state()->ledger, owner, span);
}

bool HasTextEntries(const ArrowSchema& column) {
  if (!column.dictionary || !column.dictionary->format) return false;
  const std::string_view format = column.dictionary->format;
  return format == "u" || format == "U" || format == "z" || format == "Z";
}

std::shared_ptr<const NestedColumns> DescribeDictionary(const ArrowSchema& field, const ArrowArray& entries, const Type& type, const Lender& lend) {
  const foreign::Source checked(&field, &entries);
  const auto width = type.offset_width();
  const auto* offsets = static_cast<const std::byte*>(entries.buffers[1]) + CheckedSize(entries.offset, width);
  const auto end = StringOffset(offsets, entries.length, width);
  Column texts;
  texts.offset_width = width;
  const size_t offset_bytes = CheckedSize(entries.length + 1, width);
  const bool offsets_aligned = (reinterpret_cast<uintptr_t>(offsets) % width) == 0;
  texts.offsets = (!lend.copies_small && !offsets_aligned)
                      ? Buffer::Copy(lend.budget, {offsets, offset_bytes})
                      : lend(offsets, offset_bytes);
  if (end && entries.buffers[2]) texts.values = lend(entries.buffers[2], end);
  return NestedColumns::MakeDictionary(lend.budget, type, entries.length, std::move(texts));
}

bool OffsetsAscend(const NestedColumns& dictionary) {
  const auto& texts = dictionary.columns.front();
  const auto entries = static_cast<int64_t>(dictionary.length);
  return texts.offset_width == 8 ? MonotonicOffsets<int64_t>(texts.offsets.data(), entries)
                                 : MonotonicOffsets<int32_t>(texts.offsets.data(), entries);
}

Column ReadKey(const ArrowSchema& field, const ArrowArray& column, const Field& target, int64_t skip, int64_t rows,
               const Lender& lend, std::shared_ptr<const NestedColumns> dictionary, bool offsets_checked) {
  const foreign::Source indices(&field, &column);
  if (skip > column.length || rows > column.length - skip) foreign::Malformed("dictionary column too short");
  const auto& entries = *column.dictionary;
  const foreign::Source texts(field.dictionary, &entries);
  Column out;
  out.children = std::move(dictionary);
  const bool direct = indices.Type() == NANOARROW_TYPE_INT32 || indices.Type() == NANOARROW_TYPE_UINT32;
  const bool nullable = indices.has_validity() || texts.has_validity();
  // Everything begins at the byte of the bitmap that has the first row.
  const auto first = column.offset + skip, lead = first % 8;
  const auto numbers_as_they_are = [&] {
    return lend(static_cast<const std::byte*>(column.buffers[1]) + CheckedSize(first - lead, sizeof(uint32_t)), CheckedSize(lead + rows, sizeof(uint32_t)));
  };
  const auto bitmap_as_it_is = [&] { return lend(static_cast<const std::byte*>(column.buffers[0]) + (first - lead) / 8, (lead + rows + 7) / 8); };
  // Usually every number is within the dictionary, also those of the rows that are NULL. Then nothing depends on a single row.
  if (entries.length && offsets_checked && !texts.has_validity() && (!nullable || target.nullable)) {
    MutableBuffer numbers;
    if (!direct) numbers = MutableBuffer::Allocate(lend.budget, CheckedSize(lead + rows, sizeof(uint32_t)));
    const auto limit = static_cast<uint64_t>(entries.length);
    const bool within = VisitNumbers(indices.Type(), [&]<class Number>(Number) {
      const auto* from = static_cast<const std::byte*>(column.buffers[1]) + CheckedSize(first, sizeof(Number));
      return direct ? NumbersWithin<Number>(from, rows, limit)
                    : WidenNumbers<Number>(from, rows, limit, reinterpret_cast<uint32_t*>(numbers.data()) + lead);
    });
    if (within) {
      out.offset = lead;
      out.values = direct ? numbers_as_they_are() : std::move(numbers).Freeze();
      if (nullable) out.validity = bitmap_as_it_is();
      return out;
    }
    if (!nullable) foreign::Malformed("dictionary index out of range");
  }
  // Row by row. A number under a NULL can be any.
  const bool as_it_is = direct && !texts.has_validity();
  MutableBuffer numbers, validity;
  if (as_it_is) {
    out.offset = lead;
    out.values = numbers_as_they_are();
    if (nullable) out.validity = bitmap_as_it_is();
  } else {
    numbers = MutableBuffer::Allocate(lend.budget, CheckedSize(rows, sizeof(uint32_t)));
    if (nullable) {
      validity = MutableBuffer::Allocate(lend.budget, (rows + 7) / 8);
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
    if (!as_it_is) {
      reinterpret_cast<uint32_t*>(numbers.data())[i] = static_cast<uint32_t>(j);
      if (nullable && present) validity.data()[i / 8] |= std::byte(1u << (i % 8));
    }
    if (!present && !target.nullable) foreign::Malformed("non-nullable field contains nulls");
  }
  if (!as_it_is) {
    out.values = std::move(numbers).Freeze();
    out.validity = std::move(validity).Freeze();
  }
  return out;
}
}  // namespace quixote::detail::interop
