// SPDX-License-Identifier: MIT
#include "map_pack.h"

#include <algorithm>
#include <numeric>

#include "list_elements.h"
#include "nested_copy.h"

namespace quixote::detail {
namespace {
enum class Fault { None, NullKey, EqualKeys, Sizes };

// Finds keys that a map cannot have. `order` is storage for the check of many keys.
Fault CheckKeys(const Type& lists, const NestedRow& keys, uint64_t size, std::pmr::vector<uint32_t>& order, StopCheck& stop) {
  const auto& type = lists.fields().front().type;
  const auto key = [&](uint64_t i) { return ChildAt(lists, keys, i); };
  for (uint64_t i = 0; i < size; ++i) {
    stop.Add(64);
    if (!key(i).valid) return Fault::NullKey;
  }
  // Few keys are compared in pairs, and many next to each other in their order.
  constexpr uint64_t kPairs = 12;
  if (size <= kPairs) {
    for (uint64_t i = 1; i < size; ++i)
      for (uint64_t k = 0; k < i; ++k)
        if (CellsEqual(type, key(i), key(k), &stop)) return Fault::EqualKeys;
    return Fault::None;
  }
  order.resize(size);
  std::iota(order.begin(), order.end(), uint32_t{0});
  std::ranges::sort(order, [&](uint32_t a, uint32_t b) { return CompareCells(type, key(a), key(b), &stop) < 0; });
  const auto twice = std::ranges::adjacent_find(order, [&](uint32_t a, uint32_t b) { return CellsEqual(type, key(a), key(b), &stop); });
  return twice == order.end() ? Fault::None : Fault::EqualKeys;
}

NestedScratch& NestedOf(KernelScratch& scratch, size_t slot) {
  auto& nested = scratch.slots[slot].nested;
  if (!nested) {
    auto* resource = scratch.slots.get_allocator().resource();
    nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
  }
  return *nested;
}

bool Failed(const Vector& value, uint64_t row) { return value.errors && bits::GetBit(value.errors, static_cast<int64_t>(row)); }
}  // namespace

Vector MakeMaps(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                uint64_t count, Selection selection) {
  const auto keys = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const auto values = Evaluate(scratch, *expr.right, batch, begin, count, selection);
  const auto &key_lists = expr.left->type, &value_lists = expr.right->type;
  auto* resource = scratch.slots.get_allocator().resource();
  StopCheck stop(scratch.query, "making of maps cancelled");
  std::pmr::vector<uint32_t> order(resource);
  const auto each_row = [&](const auto& fn) {
    if (selection) for (const uint64_t row : *selection) fn(row);
    else for (uint64_t row = 0; row < count; ++row) fn(row);
  };
  auto& nested = NestedOf(scratch, slot);
  nested.rows.assign(count, {});
  auto* const rows = nested.rows.data();
  uint8_t *validity, *errors;
  {
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    validity = out.validity.data(), errors = out.errors.data();
  }
  bool any_errors = false;
  // Checks a row, and calls make(row, keys, values, size) if it gets a map. A NULL list makes the map NULL.
  const auto check = [&](uint64_t row, const auto& faults, const auto& make) {
    bool failed = Failed(keys, row) || Failed(values, row);
    if (!failed && !(IsValid(keys, row) && IsValid(values, row))) return;
    if (!failed) {
      const auto a = CellAt(key_lists, keys, row).nested, b = CellAt(value_lists, values, row).nested;
      const auto size = ListSize(a);
      failed = size != ListSize(b) || faults(a, size);
      if (!failed) make(row, a, b, size);
    }
    bits::SetBitTo(validity, static_cast<int64_t>(row), true);
    if (failed) bits::SetBitTo(errors, static_cast<int64_t>(row), any_errors = true);
  };
  const auto wrong = [&](const NestedRow& list, uint64_t size) { return CheckKeys(key_lists, list, size, order, stop) != Fault::None; };

  if (expr.left->op == Op::ListPack && expr.right->op == Op::ListPack) {
    // Each key and its value are a vector already, and all rows point to the same ones.
    const auto size = expr.left->fields.size();
    const auto entries = std::min(size, expr.right->fields.size());
    nested.fields.assign(3 * entries, {});
    auto* const pairs = nested.fields.data() + entries;
    for (size_t i = 0; count && i < entries; ++i) {
      pairs[2 * i] = keys.nested_rows->packed_fields[i];
      pairs[2 * i + 1] = values.nested_rows->packed_fields[i];
      nested.fields[i].packed_fields = pairs + 2 * i;
    }
    // Constant keys are the same in every row.
    const bool constant = std::ranges::all_of(expr.left->fields, [](const auto& key) { return key->op == Op::Literal; });
    std::optional<bool> known;
    const auto faults = [&](const NestedRow& list, uint64_t n) {
      if (constant && known) return *known;
      known = wrong(list, n);
      return *known;
    };
    each_row([&](uint64_t row) {
      check(row, faults, [&](uint64_t, const NestedRow& list, const NestedRow&, uint64_t n) {
        rows[row] = {.row = list.row, .packed_fields = nested.fields.data(), .size = n, .across = true};
      });
    });
    return {.validity = validity, .errors = any_errors ? errors : nullptr, .nested_rows = rows};
  }

  // The keys of all maps, one after the other, and their values in the same places.
  uint64_t total = 0;
  each_row([&](uint64_t row) {
    check(row, wrong, [&](uint64_t, const NestedRow&, const NestedRow&, uint64_t size) {
      rows[row] = {.row = total, .size = size};
      total += size;
    });
  });
  const auto copy = [&](const Type& lists, const Vector& from) {
    const auto to = scratch.next++;
    if (to == scratch.slots.size()) scratch.slots.emplace_back(resource);
    const auto& type = lists.fields().front().type;
    auto* const cells = type.is_nested() ? (NestedOf(scratch, to).rows.assign(total, {}), NestedOf(scratch, to).rows.data()) : nullptr;
    auto& out = scratch.slots[to];
    out.validity.assign((total + 7) / 8, 0xff);
    Elements elements(type, total, cells, out.validity.data(), out);
    each_row([&](uint64_t row) {
      const auto& map = rows[row];
      if (!map.size) return;
      const auto list = CellAt(lists, from, row).nested;
      for (uint64_t i = 0; i < map.size; ++i) {
        stop.Add(64);
        elements.Set(map.row + i, ChildAt(lists, list, i));
      }
    });
    return elements.vector();
  };
  nested.fields.assign(3, {});
  nested.fields[1] = copy(key_lists, keys);
  nested.fields[2] = copy(value_lists, values);
  nested.fields[0].packed_fields = nested.fields.data() + 1;
  each_row([&](uint64_t row) { rows[row].packed_fields = nested.fields.data(); });
  return {.validity = validity, .errors = any_errors ? errors : nullptr, .nested_rows = rows};
}

std::string MapFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                       uint64_t count, uint64_t row) {
  const uint32_t rows[1] = {static_cast<uint32_t>(row)};
  scratch.next = 0;
  const auto keys = Evaluate(scratch, *expr.left, batch, begin, count, Selection(rows));
  const auto values = Evaluate(scratch, *expr.right, batch, begin, count, Selection(rows));
  const auto list = CellAt(expr.left->type, keys, row).nested;
  const auto size = ListSize(list);
  if (size != ListSize(CellAt(expr.right->type, values, row).nested)) return "MAP requires as many values as keys";
  std::pmr::vector<uint32_t> order(scratch.slots.get_allocator().resource());
  StopCheck stop(scratch.query, "making of maps cancelled");
  return CheckKeys(expr.left->type, list, size, order, stop) == Fault::NullKey ? "a key of a map cannot be NULL" : "the keys of a map must be different";
}
}  // namespace quixote::detail
