// SPDX-License-Identifier: MIT
#pragma once
#include "interchange/internal.h"
#include "memory.h"

// Text columns that a grouping reads as the numbers of dictionary entries: see Dictionary() in utf8.h.
namespace quixote::detail::interop {
// How a query gets at buffers of the application, which `owner` keeps.
struct Lender {
  const std::shared_ptr<void>& owner;
  const std::shared_ptr<QueryBudget>& budget;
  // All threads enter what they borrow in one list, under a lock. With thousands of small pieces a copy takes less time. But
  // then the buffer of the application can go, and its address can come back with other content.
  bool copies_small = false;
  Buffer operator()(const void* data, size_t bytes) const;
};

// Whether the texts of a dictionary column with this schema can stay in the dictionary.
bool HasTextEntries(const ArrowSchema& column);

// A dictionary takes some work for each of its entries: a look at the offsets, and a table in every context. Beside few rows
// that takes longer than their texts do.
inline bool WorthADictionary(int64_t entries, uint64_t rows) {
  return entries > 0 && entries <= UINT32_MAX && static_cast<uint64_t>(entries) / 32 <= rows;
}

// The entries as the application has them. It checks the last offset, but no others.
std::shared_ptr<const NestedColumns> DescribeDictionary(const ArrowSchema& field, const ArrowArray& entries, const Type& type, const Lender& lend);
// Whether no text ends before it begins or behind the last one.
bool OffsetsAscend(const NestedColumns& dictionary);

// A grouping reads only the entries named by non-null rows. A producer can supply several numbers for the same
// text, or different dictionaries from one batch to the next. The grouping interns the strings by value.
// Checks the numbers of `rows` rows from `skip`. If the offsets of the dictionary did not pass OffsetsAscend, it also checks
// those of each entry that a row names. With `validated`, an earlier call has checked all numbers of the column already.
Column ReadKey(const ArrowSchema& field, const ArrowArray& column, const Field& target, int64_t skip, int64_t rows,
               const Lender& lend, std::shared_ptr<const NestedColumns> dictionary, bool offsets_checked, bool validated = false);
// Reads only the effective validity (combining index and dictionary-entry validity) without touching dictionary
// offsets or text bytes. When `validated` is true, indices and non-nullability were already checked at registration.
Column ReadKeyValidity(const ArrowSchema& field, const ArrowArray& column, const Field& target, int64_t skip,
                       int64_t rows, const Lender& lend, bool validated);
}  // namespace quixote::detail::interop
