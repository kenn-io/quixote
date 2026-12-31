// SPDX-License-Identifier: MIT
#include "flat_lists.h"

#include "list_elements.h"
#include "nested_copy.h"
#include "utf8.h"

#include <algorithm>

namespace quixote::detail {
void FlatLists::ReadColumn() {
  const auto& column = *lists_.nested_column;
  elements = ColumnVector(item_, column.children->columns.front());
  const auto read = [&]<class Offset>() {
    const auto* ends = column.offsets.data();
    ForLists([&](uint64_t row) {
      const auto first = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists_.offset + row));
      runs[row] = {first, static_cast<uint64_t>(LoadOffset<Offset>(ends, lists_.offset + row + 1)) - first};
    });
  };
  if (column.offset_width == 8) read.template operator()<int64_t>();
  else read.template operator()<int32_t>();
}

bool FlatLists::ReadPlaces() {
  const NestedRow* one = nullptr;
  uint64_t shift = 0;
  bool same = true;
  ForLists([&](uint64_t row) {
    const auto& list = lists_.nested_rows[row];
    const auto size = same ? ListSize(list) : 0;
    if (!size) return;
    if (!one) {
      one = &list;
      if (!list.encoded.empty() || list.across || (list.packed_fields && list.map_projection)) return void(same = false);
      const auto* const values = list.packed_fields ? nullptr : &list.column->children->columns.front();
      if (!values) elements = list.packed_fields[0];
      else if (!list.map_projection) elements = ColumnVector(item_, *values);
      else {  // the keys or the values of maps, a field of their entries
        elements = ColumnVector(item_, values->children->columns[list.map_projection->op == Op::MapValues]);
        shift = values->offset;
      }
    }
    same = list.encoded.empty() && !list.across && list.column == one->column && list.packed_fields == one->packed_fields &&
           list.map_projection == one->map_projection;
    if (!same) return;
    const bool counted = list.packed_fields || list.slice;
    runs[row] = {shift + (counted ? list.row : static_cast<uint64_t>(StringOffset(*list.column, list.column->offset + list.row))), size};
  });
  return same;
}

void FlatLists::Gather(KernelScratch& scratch, const BoundExpr& expr) {
  uint64_t total = 0;
  ForLists([&](uint64_t row) {
    runs[row] = {total, ListSize(lists_.nested_rows[row])};
    total += runs[row].size;
  });
  const auto slot = scratch.next++;
  while (slot >= scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  auto& store = scratch.slots[slot];
  if (store.keeps) store.keeps.reset();
  store.validity.assign((total + 7) / 8, 0xff);
  if (item_.is_nested()) {
    auto* resource = scratch.slots.get_allocator().resource();
    if (!store.nested) store.nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
    store.nested->rows.resize(total);
  }
  Elements all(item_, total, item_.is_nested() ? store.nested->rows.data() : nullptr, store.validity.data(), store);
  StopCheck stop(scratch.query, "a function over lists cancelled");
  if (expr.op == Op::ListPack && !item_.is_nested()) {
    // All of these lists point to the same vectors, one for each element.
    const Vector* parts = nullptr;
    ForLists([&](uint64_t row) { parts = lists_.nested_rows[row].packed_fields; });
    for (size_t i = 0; parts && i < expr.fields.size(); ++i) {
      stop.Add(count_ * sizeof(int64_t));
      all.Copy(parts[i], [&](const auto& copy) { ForLists([&](uint64_t row) { copy(runs[row].first + i, row, 1); }); });
    }
  } else ForLists([&](uint64_t row) {
    const auto run = runs[row];
    for (uint64_t i = 0; i < run.size; ++i) {
      if (i % kElementBlock == 0) stop.Add(std::min(kElementBlock, run.size - i) * sizeof(int64_t));
      all.Set(run.first + i, ChildAt(type_, lists_.nested_rows[row], i));
    }
  });
  elements = all.vector();
}
}  // namespace quixote::detail
