// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"

namespace quixote::detail {
// How many elements are done between two looks at whether the query is cancelled. One list can have billions of them.
inline constexpr uint64_t kElementBlock = 1 << 16;
inline constexpr const char* kListsCancelled = "a function over lists cancelled";
// Calls fn(i) for each of so many elements.
template <class Fn>
void ForElements(uint64_t size, StopCheck& stop, const Fn& fn) {
  for (uint64_t i = 0; i < size; ++i) {
    if (i % kElementBlock == 0) stop.Add(std::min(kElementBlock, size - i) * sizeof(int64_t));
    fn(i);
  }
}
// The elements of a list: `size` from `first` on, in the vector that all lists of a batch share.
struct ListRun {
  uint64_t first = 0, size = 0;
};

// The lists of a batch, with all of their elements in one vector.
class FlatLists {
 public:
  FlatLists(KernelScratch& scratch, const BoundExpr& expr, const Vector& lists, uint64_t count, Selection selection)
      : runs(count, scratch.slots.get_allocator().resource()), type_(expr.type), item_(type_.value_field().type), lists_(lists),
        count_(count), selection_(selection), query_(scratch.query) {
    if (lists.nested_column) ReadColumn();
    else if (lists.nested_rows && !ReadPlaces()) Gather(scratch, expr);  // The elements of empty lists have neither.
  }
  Vector elements;
  std::pmr::vector<ListRun> runs;  // for each row, and empty where it has no list

  bool Failed(uint64_t row) const { return lists_.errors && bits::GetBit(lists_.errors, row); }
  bool Has(uint64_t row) const { return !Failed(row) && IsValid(lists_, row); }
  template <class Fn>
  void ForRows(const Fn& fn) const {
    if (selection_) for (const uint64_t row : *selection_) fn(row);
    else for (uint64_t row = 0; row < count_; ++row) fn(row);
  }

 private:
  template <class Fn>
  void ForLists(const Fn& fn) const {
    // The lists in one long list are the rows here too.
    StopCheck stop(query_, kListsCancelled);
    ForRows([&](uint64_t row) {
      stop.Add(sizeof(ListRun));
      if (Has(row)) fn(row);
    });
  }

  void ReadColumn();
  // For lists that are places in one column or in one vector. False if some are not, as those that a group has collected.
  bool ReadPlaces();
  // Puts the elements of all lists into one vector.
  void Gather(KernelScratch& scratch, const BoundExpr& expr);
  const Type& type_;
  const Type& item_;
  const Vector& lists_;
  const uint64_t count_;
  const Selection selection_;
  const QueryState* const query_;
};

// Calls fn(read), where read(i) is a number as its type has it: a double, an integer of 64 bits, or an Int128 for a decimal.
template <class Fn>
void VisitNumbers(const Type& type, const Vector& values, const Fn& fn) {
  const auto stored = [&]<class Stored, class Number>(Stored, Number) {
    fn([data = values.values + values.offset * sizeof(Stored)](uint64_t i) {
      Stored value;
      std::memcpy(&value, data + i * sizeof(Stored), sizeof(Stored));
      return static_cast<Number>(value);
    });
  };
  if (type.id() == TypeId::Decimal128) return VisitDecimals(values, fn);
  if (type.is_floating()) {
    if (type == Type::Float64 && values.kind == Vector::Integers) return stored(double{}, double{});
    if (type == Type::Float32 && values.kind == Vector::Integers32) return stored(float{}, double{});
    return fn([&](uint64_t i) { return FloatValue(ReadLane(values, i), type); });
  }
  if (type == Type::UInt64) {
    if (values.kind == Vector::UInt64) return stored(uint64_t{}, uint64_t{});
    return fn([&](uint64_t i) { return static_cast<uint64_t>(ReadLane(values, i)); });
  }
  if (values.kind == Vector::Integers) return stored(int64_t{}, int64_t{});
  if (values.kind == Vector::Integers32) return stored(int32_t{}, int64_t{});
  fn([&](uint64_t i) { return static_cast<int64_t>(ReadLane(values, i)); });
}
}  // namespace quixote::detail
