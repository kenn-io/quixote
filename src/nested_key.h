// SPDX-License-Identifier: MIT
#pragma once
#include "nested.h"

namespace quixote::detail {
// Bytes that compare like a list, struct or map, so that it can be a key wherever bytes can. They compare
// element by element and field by field. A shorter list goes first, a null inside goes last, and equal
// values, such as 0.0 and -0.0 or two NaN, have equal bytes. A map is a list of its entries.
//
//   field, element   01 and the value, or 02 for null
//   list, map        its elements, then 00
//   struct           its fields
//   number           big endian; the sign bit of a signed one is flipped, and all bits of a negative float
//   text, binary     its bytes, where 00 and 01 become 01 01 and 01 02, then 00

// Whether this aggregate of lists, structs or maps compares and keeps their keys, and makes a value from the last one.
inline bool KeepsKey(Op op) { return op == Op::Min || op == Op::Max; }

// A column of such keys for `rows` values, where at(i) is the row of the i-th one. Both functions stop when
// the query, if there is one, is cancelled.
Column EncodeKeys(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& values, size_t rows,
                  const std::function<uint64_t(size_t)>& at, const QueryState* query = nullptr);
// The values of `rows` such keys, where get(i) returns nothing for a null.
Column DecodeKeys(const std::shared_ptr<QueryBudget>& budget, const Type& type, size_t rows,
                  const std::function<StringValue(size_t)>& get, const QueryState* query = nullptr);
}  // namespace quixote::detail
