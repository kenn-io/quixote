// SPDX-License-Identifier: MIT
#pragma once
#include "nested.h"
#include <memory>
#include <memory_resource>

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

// A single-row stored nested value allocated in scratch memory, with the same buffer layout as a Column
// so NestedOrder can compare column rows against it directly.
struct StoredNestedLevel {
  explicit StoredNestedLevel(std::pmr::memory_resource* resource)
      : values(resource), offsets(resource), valid(resource), children(resource) {}
  std::pmr::vector<std::byte> values;
  std::pmr::vector<std::byte> offsets;
  std::pmr::vector<uint8_t> valid;
  std::pmr::vector<StoredNestedLevel> children;
  uint64_t rows = 0;
  uint8_t offset_width = 4;
};

struct NestedSource {
  const Column* column = nullptr;
  const StoredNestedLevel* constant = nullptr;
};

// Compares lists, structs or maps of two columns (or a cached 1-row constant) in the order of their keys,
// without making any. It stops within long values when the query, if there is one, is cancelled.
class NestedOrder {
 public:
  NestedOrder(const Type& type, const Column& a, const Column& b, std::pmr::memory_resource* resource,
              const QueryState* query = nullptr);
  NestedOrder(const Type& type, NestedSource a, NestedSource b, std::pmr::memory_resource* resource,
              const QueryState* query = nullptr);
  NestedOrder(NestedOrder&&) noexcept;
  ~NestedOrder();
  // Which row goes first, as a negative or positive number or zero. Neither is null. Rows count from the start of
  // the buffers.
  int Compare(uint64_t a, uint64_t b) const;
  bool Equal(uint64_t a, uint64_t b) const;

 private:
  struct Levels;
  std::unique_ptr<Levels> levels_;
};
}  // namespace quixote::detail
