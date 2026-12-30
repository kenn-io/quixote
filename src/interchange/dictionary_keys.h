// SPDX-License-Identifier: MIT
#pragma once
#include "interchange/internal.h"
#include "memory.h"

// Text columns that a grouping reads as the numbers of dictionary entries: see Dictionary() in utf8.h.
namespace quixote::detail::interop {
// Whether the texts of a dictionary column with this schema can stay in the dictionary.
bool HasTextEntries(const ArrowSchema& column);

// A dictionary takes some work for each of its entries: a look at the offsets, and a table in every context. Beside few rows
// that takes longer than their texts do.
inline bool WorthADictionary(int64_t entries, uint64_t rows) {
  return entries > 0 && entries <= UINT32_MAX && static_cast<uint64_t>(entries) / 32 <= rows;
}

// The entries as they are in the application's buffers, which `owner` keeps. It checks the last offset, but no others.
std::shared_ptr<const NestedColumns> DescribeDictionary(const ArrowSchema& field, const ArrowArray& entries, const Type& type,
                                                        const std::shared_ptr<void>& owner, const std::shared_ptr<QueryBudget>&);
// Whether no text ends before it begins or behind the last one.
bool OffsetsAscend(const NestedColumns& dictionary);

// A grouping reads only the entries named by non-null rows. A producer can supply several numbers for the same
// text, or different dictionaries from one batch to the next. The grouping interns the strings by value.
// Checks the numbers of `rows` rows from `skip`. If the offsets of the dictionary did not pass OffsetsAscend, it also checks
// those of each entry that a row names.
Column ReadKey(const ArrowSchema& field, const ArrowArray& column, const Field& target, int64_t skip, int64_t rows,
               const std::shared_ptr<void>& owner, const std::shared_ptr<QueryBudget>&,
               std::shared_ptr<const NestedColumns> dictionary, bool offsets_checked);
}  // namespace quixote::detail::interop
