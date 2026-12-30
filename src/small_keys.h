// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <span>
#include <vector>
#include "key_runs.h"

namespace quixote::detail {
class GroupState;

// The groups of keys that take few values: texts with a small dictionary, and integers in a small range. Each key gives
// a row a digit, the number of its dictionary entry or its distance from the least value, counted from one, with zero
// for NULL. The digits of all keys make up one place in a table of groups. So only the first row at each place needs to
// be looked up.
struct SmallKeys {
  explicit SmallKeys(std::pmr::memory_resource* r) : groups(r), added(r), first(r), ids(r) {}
  static constexpr size_t kMostKeys = 4;
  struct Digit {
    uint32_t size = 0;  // Values and NULL.
    int64_t least = 0;  // Of integers.
    // The address of a dictionary can be that of an earlier one, but a weak pointer tells them apart.
    std::weak_ptr<const NestedColumns> dictionary;
  };
  std::array<Digit, kMostKeys> digits;
  std::pmr::vector<uint32_t> groups;  // Of each place, from one. Zero for a combination that no row had yet.
  // While the first rows of a batch are looked up: the new places, their first rows, and the groups of these.
  std::pmr::vector<uint32_t> added, first, ids;
  // The first row at a place costs more than this saves for another one. So a table must have had several rows for each
  // place that it used before another one may follow it, and enough of them for the time to clear all places. Else, or
  // after it was given up, the next batches go another way.
  uint64_t rows = 0, first_rows = 0;
  // Of the batch before this one, and the groups that there were when it came. If it brought few new ones, its rows
  // repeated combinations of earlier batches.
  uint64_t last_rows = 0, last_groups = 0;
  RunGauge gauge{64};
  bool Paid() const { return first_rows * 3 < rows && groups.size() <= 4 * rows; }
  void GiveUp() {
    Forget();
    gauge.Miss();
  }
  // Whoever takes the groups away or gives them other numbers has to call this.
  void Forget() noexcept {
    for (auto* v : {&groups, &added, &first, &ids}) std::pmr::vector<uint32_t>(v->get_allocator()).swap(*v);
    rows = first_rows = 0;
  }
};

// Whether a table or list of so many numbers takes little of the memory that a query has left. One that only saves time is
// not made otherwise: a query must not fail because of it, where the groups themselves would still fit.
bool TakesLittle(const KernelScratch&, uint64_t numbers);

// Finds the group of each row for keys that take few values, in the `ids` of the scratch. False if the keys take many,
// or cannot be computed. The caller then looks up all rows. For the first row at each place this does so itself with
// `look_up`, the same function, so every group is found and added in one way.
using LookUpRows = void (*)(KernelScratch&, const BoundPlan&, std::span<const Column> input, uint64_t begin,
                            uint64_t count, Selection, GroupState&);
bool MapSmallKeys(KernelScratch&, const BoundPlan&, std::span<const Column> input, uint64_t begin, uint64_t count,
                  Selection, GroupState&, LookUpRows look_up);
}  // namespace quixote::detail
