// SPDX-License-Identifier: MIT
#include "list_join.h"

#include "kernels_ext.h"
#include "kernels_visit.h"
#include "list_elements.h"
#include "nested.h"
#include "nested_copy.h"
#include "utf8.h"

namespace quixote::detail {
namespace {
// The lists of a column, whose elements lie together.
bool IsStored(const Vector& lists) { return lists.nested_column && !lists.nested_rows && !lists.packed_fields; }

// Calls fn(row, first, size) for the rows of a column of lists, where the elements of a row begin at `first`.
template <class Rows, class Fn>
void VisitStored(const Vector& lists, const Rows& rows, const Fn& fn) {
  const auto* ends = lists.nested_column->offsets.data();
  const auto visit = [&]<class Offset>() {
    rows([&](uint64_t row) {
      const auto first = static_cast<uint64_t>(LoadOffset<Offset>(ends, lists.offset + row));
      fn(row, first, static_cast<uint64_t>(LoadOffset<Offset>(ends, lists.offset + row + 1)) - first);
    });
  };
  if (lists.nested_column->offset_width == 8) visit.template operator()<int64_t>();
  else visit.template operator()<int32_t>();
}
}  // namespace

Vector JoinLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                 uint64_t count, Selection selection) {
  std::pmr::vector<Vector> lists(scratch.slots.get_allocator().resource());
  lists.reserve(expr.fields.size());
  for (const auto& field : expr.fields) lists.push_back(Evaluate(scratch, *field, batch, begin, count, selection));
  // The new lists lie in `nested`, and their elements in `out`.
  auto& out = scratch.slots[slot];
  if (!out.nested) {
    auto* resource = scratch.slots.get_allocator().resource();
    out.nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
  }
  auto& nested = *out.nested;
  StopCheck stop(scratch.query, "join of lists cancelled");
  const auto& item = expr.type.value_field().type;
  const bool skips_nulls = expr.value;
  const auto type_of = [&](size_t part) -> const Type& { return expr.fields[part]->type; };
  const auto all_rows = [&](const auto& fn) {
    if (selection) for (const uint64_t row : *selection) fn(row);
    else for (uint64_t row = 0; row < count; ++row) fn(row);
  };
  nested.fields.assign(1, {});
  nested.rows.assign(count, {});
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  bool errors = false;
  all_rows([&](uint64_t row) {
    const bool failed = std::ranges::any_of(lists, [&](const Vector& list) { return list.errors && bits::GetBit(list.errors, row); });
    if (!failed && !skips_nulls && !std::ranges::all_of(lists, [&](const Vector& list) { return IsValid(list, row); })) return;
    bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    if (failed) bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), errors = true);
    else nested.rows[row].packed_fields = nested.fields.data();
  });
  // The rows that take elements of a part.
  const auto rows_of = [&](const Vector& list) {
    return [&](const auto& fn) { all_rows([&](uint64_t row) { if (nested.rows[row].packed_fields && IsValid(list, row)) fn(row); }); };
  };
  for (size_t part = 0; part < lists.size(); ++part) {
    const auto& list = lists[part];
    if (IsStored(list)) VisitStored(list, rows_of(list), [&](uint64_t row, uint64_t, uint64_t size) { nested.rows[row].size += size; });
    else rows_of(list)([&](uint64_t row) { nested.rows[row].size += ListSize(CellAt(type_of(part), list, row).nested); });
  }
  uint64_t total = 0;
  all_rows([&](uint64_t row) { nested.rows[row].row = total; total += nested.rows[row].size; });

  // The elements stand behind the lists, if both need the same storage.
  const auto validity_bytes = out.validity.size();
  out.validity.resize(validity_bytes + (total + 7) / 8, 0xff);
  if (item.is_nested()) nested.rows.resize(count + total);
  Elements elements(item, total, nested.rows.data() + count, out.validity.data() + validity_bytes, out);
  // While the parts are copied, `row` is the place of the next element.
  for (size_t part = 0; part < lists.size(); ++part) {
    const auto& list = lists[part];
    const auto rows = rows_of(list);
    const auto next = [&](uint64_t row, uint64_t size) { return std::exchange(nested.rows[row].row, nested.rows[row].row + size); };
    // One list can have billions of elements.
    const auto in_blocks = [&](uint64_t size, const auto& fn) {
      constexpr uint64_t kBlock = 1 << 16;
      if (size <= kBlock) [[likely]] {
        stop.Add(size * sizeof(int64_t));
        return fn(0, size);
      }
      for (uint64_t i = 0; i < size; i += kBlock) {
        const auto n = std::min(kBlock, size - i);
        stop.Add(n * sizeof(int64_t));
        fn(i, n);
      }
    };
    if (!item.is_nested() && IsStored(list)) {
      if (!list.nested_column->children->length) continue;
      elements.Copy(ColumnVector(type_of(part).value_field().type, list.nested_column->children->columns.front()), [&](const auto& copy) {
        VisitStored(list, rows, [&](uint64_t row, uint64_t first, uint64_t size) {
          const auto to = next(row, size);
          in_blocks(size, [&](uint64_t i, uint64_t n) { copy(to + i, first + i, n); });
        });
      });
    } else if (!item.is_nested() && expr.fields[part]->op == Op::ListPack) {
      // All rows of such a part point to the same vectors, one for each element.
      const auto size = expr.fields[part]->fields.size();
      const auto* values = count ? list.nested_rows->packed_fields : nullptr;
      for (size_t i = 0; count && i < size; ++i) {
        stop.Add(count * sizeof(int64_t));
        elements.Copy(values[i], [&](const auto& copy) { rows([&](uint64_t row) { copy(next(row, 1), row, 1); }); });
      }
    } else {
      const auto& type = type_of(part);
      rows([&](uint64_t row) {
        const auto from = CellAt(type, list, row).nested;
        const auto size = ListSize(from);
        const auto to = next(row, size);
        in_blocks(size, [&](uint64_t i, uint64_t n) { for (const auto end = i + n; i < end; ++i) elements.Set(to + i, ChildAt(type, from, i)); });
      });
    }
  }
  all_rows([&](uint64_t row) { nested.rows[row].row -= nested.rows[row].size; });
  nested.fields.front() = elements.vector();
  return {.validity = out.validity.data(), .errors = errors ? out.errors.data() : nullptr, .nested_rows = nested.rows.data()};
}
}  // namespace quixote::detail
