// SPDX-License-Identifier: MIT
#include "list_order.h"

#include "flat_lists.h"
#include "list_elements.h"
#include "nested_copy.h"
#include "utf8.h"

#include <algorithm>
#include <type_traits>

namespace quixote::detail {
namespace {
NestedScratch& NestedOf(KernelScratch::Slot& slot, std::pmr::memory_resource* resource) {
  if (!slot.nested) slot.nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
  return *slot.nested;
}

// An element that is a list, struct or map, where it is.
struct NestedElement {
  const Vector* elements;
  uint64_t place;
};

// The values of a list that are not NULL, each with its place among all elements. The first ones are the first in the list.
template <class Key>
struct ListValues {
  struct Entry {
    Key key;
    uint64_t place;
  };
  explicit ListValues(std::pmr::memory_resource* resource) : entries(resource) {}
  std::pmr::vector<Entry> entries;

  void Read(const Type& type, const Vector& elements, ListRun run, StopCheck& stop) {
    entries.clear();
    entries.reserve(run.size);
    const auto each = [&](const auto& key) {
      for (uint64_t i = 0; i < run.size; ++i) {
        if (i % kElementBlock == 0) stop.Add(std::min(kElementBlock, run.size - i) * sizeof(Entry));
        const auto place = run.first + i;
        if (IsValid(elements, place)) entries.push_back({key(place), place});
      }
    };
    if constexpr (std::is_same_v<Key, NestedElement>) each([&](uint64_t place) { return NestedElement{&elements, place}; });
    else if constexpr (std::is_same_v<Key, std::string_view>) each([&](uint64_t place) { return *ReadString(elements, place); });
    else VisitNumbers(type, elements, [&](const auto& read) {
      if constexpr (std::is_same_v<decltype(read(0)), Key>) each(read);
    });
  }
};

// Which of two values goes first, as a negative or positive number or zero. A NaN is the greatest number.
template <class Key>
class KeyOrder {
 public:
  KeyOrder(const Type& type, StopCheck& stop) : type_(type), stop_(stop) {}
  // Call it for each two values that are compared. A long list is sorted in one go, which has to stop for a cancelled query too.
  void Count() {
    if (++compared_ % kElementBlock == 0) stop_.Add(kElementBlock * sizeof(int64_t));
  }
  int operator()(const Key& a, const Key& b) {
    Count();
    if constexpr (std::is_same_v<Key, NestedElement>) {
      return CompareCells(type_, CellAt(type_, *a.elements, a.place), CellAt(type_, *b.elements, b.place), &stop_);
    } else if constexpr (std::is_same_v<Key, std::string_view>) {
      stop_.Add(std::min(a.size(), b.size()));
      return a.compare(b);
    } else if constexpr (std::is_same_v<Key, double>) {
      return FloatCompare(a, b);
    } else {
      return (a > b) - (a < b);
    }
  }

 private:
  const Type& type_;
  StopCheck& stop_;
  uint64_t compared_ = 0;
};

// Calls fn(Key{}) with the type by which the values of this type are compared.
template <class Fn>
void WithKey(const Type& type, const Fn& fn) {
  if (type.is_nested()) fn(NestedElement{});
  else if (type.has_byte_offsets()) fn(std::string_view{});
  else if (type.id() == TypeId::Decimal128) fn(Int128{});
  else if (type.is_floating()) fn(double{});
  else if (type == Type::UInt64) fn(uint64_t{});
  else fn(int64_t{});
}

// Up to so many values are compared with each other. That is faster than to sort them first.
constexpr size_t kFew = 16;

// Copies `total` elements into a vector of their own. `runs(copy)` calls copy(to, at, size) for those that follow each other.
// `gaps(fill)` calls fill(to) for those that are NULL because their list is too short.
template <class Runs, class Gaps>
Vector CopyElements(KernelScratch& scratch, const Type& item, const Vector& elements, uint64_t total, const Runs& runs, const Gaps& gaps) {
  auto* resource = scratch.slots.get_allocator().resource();
  const auto slot = scratch.next++;
  while (slot >= scratch.slots.size()) scratch.slots.emplace_back(resource);
  auto& store = scratch.slots[slot];
  if (store.keeps) store.keeps.reset();
  store.validity.assign((total + 7) / 8, 0xff);
  if (item.is_nested()) NestedOf(store, resource).rows.resize(total);
  Elements all(item, total, item.is_nested() ? store.nested->rows.data() : nullptr, store.validity.data(), store);
  if (!item.is_nested()) all.Copy(elements, runs);
  else runs([&](uint64_t to, uint64_t at, uint64_t size) { for (uint64_t i = 0; i < size; ++i) all.Set(to + i, CellAt(item, elements, at + i)); });
  gaps([&](uint64_t to) { all.Set(to, {}); });
  return all.vector();
}
// Calls copy(to, at, size) for a run, which can have billions of elements, with looks at whether the query is cancelled.
template <class Copy>
void CopyRun(const Copy& copy, uint64_t to, ListRun run, StopCheck& stop) {
  for (uint64_t i = 0; i < run.size; i += kElementBlock) {
    const auto size = std::min(kElementBlock, run.size - i);
    stop.Add(size * sizeof(int64_t));
    copy(to + i, run.first + i, size);
  }
}
constexpr auto kNoGaps = [](const auto&) {};

// New lists of elements that other lists have.
class NewLists {
 public:
  NewLists(KernelScratch& scratch, size_t slot, const Type& type, uint64_t count)
      : places(scratch.slots.get_allocator().resource()), scratch_(scratch), slot_(slot), type_(type) {
    auto* resource = scratch.slots.get_allocator().resource();
    auto& nested = NestedOf(scratch.slots[slot], resource);
    nested.fields.assign(1, {});
    nested.rows.assign(count, {});
    auto& out = scratch.slots[slot];
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
  }

  std::pmr::vector<uint64_t> places;  // Of the elements of all new lists, one after the other.
  // Calls add(row) for each row with a list, or with one in both. It adds the places for the new list.
  template <class Add>
  void ForLists(const FlatLists& lists, const FlatLists* others, const Add& add) {
    ForRuns(lists, others, [&](uint64_t row) {
      const auto first = places.size();
      add(row);
      return ListRun{first, places.size() - first};
    });
  }
  // The same where run(row) says which of the elements given to Finish the new list has.
  template <class Run>
  void ForRuns(const FlatLists& lists, const FlatLists* others, const Run& run) {
    auto& out = scratch_.slots[slot_];
    auto& nested = *out.nested;
    lists.ForRows([&](uint64_t row) {
      const bool failed = lists.Failed(row) || (others && others->Failed(row));
      if (!failed && (!lists.Has(row) || (others && !others->Has(row)))) return;
      bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
      if (failed) return bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), failed_ = true);
      const ListRun list = run(row);
      nested.rows[row] = {.row = list.first, .packed_fields = nested.fields.data(), .size = list.size};
    });
  }

  Vector FinishPlaces(const Vector& elements) {
    StopCheck stop(scratch_.query, kListsCancelled);
    return Finish(CopyElements(scratch_, type_.value_field().type, elements, places.size(), [&](const auto& copy) {
      ForElements(places.size(), stop, [&](uint64_t i) { copy(i, places[i], 1); });
    }, kNoGaps));
  }
  Vector Finish(const Vector& elements) {
    auto& out = scratch_.slots[slot_];
    out.nested->fields.front() = elements;
    return {.validity = out.validity.data(), .errors = failed_ ? out.errors.data() : nullptr, .nested_rows = out.nested->rows.data()};
  }

 private:
  KernelScratch& scratch_;
  const size_t slot_;
  const Type& type_;
  bool failed_ = false;
};

// Leaves each value once, where it comes first.
template <class Key>
void KeepOnce(std::pmr::vector<typename ListValues<Key>::Entry>& entries, KeyOrder<Key>& order) {
  using Entry = typename ListValues<Key>::Entry;
  if (entries.size() <= kFew) {
    size_t kept = 0;
    for (size_t i = 0; i < entries.size(); ++i) {
      bool there = false;
      for (size_t k = 0; !there && k < kept; ++k) there = !order(entries[k].key, entries[i].key);
      if (!there) entries[kept++] = entries[i];
    }
    entries.resize(kept);
    return;
  }
  std::ranges::sort(entries, [&](const Entry& a, const Entry& b) {
    const int by = order(a.key, b.key);
    return by ? by < 0 : a.place < b.place;
  });
  const auto rest = std::ranges::unique(entries, [&](const Entry& a, const Entry& b) { return !order(a.key, b.key); });
  entries.erase(rest.begin(), rest.end());
  std::ranges::sort(entries, [&](const Entry& a, const Entry& b) {
    order.Count();
    return a.place < b.place;
  });
}

// The values of one list, for questions whether it has another one.
template <class Key>
class Lookup {
 public:
  Lookup(std::pmr::vector<typename ListValues<Key>::Entry>& entries, size_t questions, KeyOrder<Key>& order)
      : entries_(entries), order_(order), sorted_(entries.size() > kFew && questions > 4) {
    if (sorted_) std::ranges::sort(entries_, [&](const auto& a, const auto& b) { return order_(a.key, b.key) < 0; });
  }
  bool Has(const Key& key) {
    if (!sorted_) return std::ranges::any_of(entries_, [&](const auto& entry) { return !order_(entry.key, key); });
    const auto at = std::ranges::lower_bound(entries_, key, [&](const Key& a, const Key& b) { return order_(a, b) < 0; }, [](const auto& entry) -> const Key& { return entry.key; });
    return at != entries_.end() && !order_(at->key, key);
  }

 private:
  std::pmr::vector<typename ListValues<Key>::Entry>& entries_;
  KeyOrder<Key>& order_;
  const bool sorted_;
};
}  // namespace

Vector OrderLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                  uint64_t count, Selection selection) {
  const auto values = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const FlatLists lists(scratch, *expr.left, values, count, selection);
  auto* resource = scratch.slots.get_allocator().resource();
  const auto& item = expr.type.value_field().type;
  StopCheck stop(scratch.query, kListsCancelled);
  NewLists out(scratch, slot, expr.type, count);
  auto& places = out.places;
  if (expr.value == kListReverses) {
    out.ForLists(lists, nullptr, [&](uint64_t row) {
      const auto run = lists.runs[row];
      ForElements(run.size, stop, [&](uint64_t i) { places.push_back(run.first + run.size - 1 - i); });
    });
    return out.FinishPlaces(lists.elements);
  }
  WithKey(item, [&]<class Key>(Key) {
    ListValues<Key> list(resource);
    KeyOrder<Key> order(item, stop);
    using Entry = typename ListValues<Key>::Entry;
    const bool descends = expr.value & kListDescends;
    const auto add_values = [&] { ForElements(list.entries.size(), stop, [&](uint64_t i) { places.push_back(list.entries[i].place); }); };
    out.ForLists(lists, nullptr, [&](uint64_t row) {
      const auto run = lists.runs[row];
      list.Read(item, lists.elements, run, stop);
      if (expr.value & kListOnce) {
        KeepOnce<Key>(list.entries, order);
        return add_values();
      }
      const auto add_nulls = [&] {
        if (list.entries.size() == run.size) return;
        ForElements(run.size, stop, [&](uint64_t i) { if (!IsValid(lists.elements, run.first + i)) places.push_back(run.first + i); });
      };
      // Equal values keep their order.
      std::ranges::sort(list.entries, [&](const Entry& a, const Entry& b) {
        const int by = order(a.key, b.key);
        return by ? (by < 0) != descends : a.place < b.place;
      });
      if (expr.value & kListNullsFirst) add_nulls();
      add_values();
      if (!(expr.value & kListNullsFirst)) add_nulls();
    });
  });
  return out.FinishPlaces(lists.elements);
}

Vector MeetLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                 uint64_t count, Selection selection) {
  const auto left = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const auto right = Evaluate(scratch, *expr.right, batch, begin, count, selection);
  const FlatLists first(scratch, *expr.left, left, count, selection), second(scratch, *expr.right, right, count, selection);
  auto* resource = scratch.slots.get_allocator().resource();
  const auto& item = expr.left->type.value_field().type;
  StopCheck stop(scratch.query, kListsCancelled);
  Vector result;
  WithKey(item, [&]<class Key>(Key) {
    ListValues<Key> a(resource), b(resource);
    KeyOrder<Key> order(item, stop);
    const auto read = [&](uint64_t row) {
      a.Read(item, first.elements, first.runs[row], stop);
      b.Read(item, second.elements, second.runs[row], stop);
    };
    if (expr.value == kListsShare) {
      NewLists out(scratch, slot, expr.type, count);
      out.ForLists(first, &second, [&](uint64_t row) {
        read(row);
        KeepOnce<Key>(a.entries, order);
        Lookup<Key> has(b.entries, a.entries.size(), order);
        for (const auto& entry : a.entries) if (has.Has(entry.key)) out.places.push_back(entry.place);
      });
      result = out.FinishPlaces(first.elements);
      return;
    }
    auto& out = scratch.slots[slot];
    out.values.assign(count, 0);
    out.validity.assign((count + 7) / 8, 0);
    out.errors.assign((count + 7) / 8, 0);
    bool failed = false;
    first.ForRows([&](uint64_t row) {
      const bool fails = first.Failed(row) || second.Failed(row);
      if (!fails && !(first.Has(row) && second.Has(row))) return;
      bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
      if (fails) return bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), failed = true);
      read(row);
      // All values of the second list have to be in the first one, or one of them.
      Lookup<Key> has(a.entries, b.entries.size(), order);
      const auto is_there = [&](const auto& entry) { return has.Has(entry.key); };
      out.values[row] = expr.value == kFirstHasAll ? std::ranges::all_of(b.entries, is_there) : std::ranges::any_of(b.entries, is_there);
    });
    result = {.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(out.values.data()), .validity = out.validity.data(),
              .errors = failed ? out.errors.data() : nullptr};
  });
  return result;
}

Vector FlattenLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                    uint64_t count, Selection selection) {
  const auto values = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const FlatLists outer(scratch, *expr.left, values, count, selection);
  StopCheck stop(scratch.query, kListsCancelled);  // One list can have billions of lists.
  // The lists inside are rows of their own, so that their elements get into one vector as well. They count from the first one that
  // the batch reads.
  uint64_t base = UINT64_MAX, end = 0, wanted = 0;
  const auto each_list = [&](const auto& fn) {
    outer.ForRows([&](uint64_t row) { if (outer.Has(row) && outer.runs[row].size) fn(outer.runs[row]); });
  };
  each_list([&](ListRun run) { base = std::min(base, run.first), end = std::max(end, run.first + run.size), wanted += run.size; });
  base = std::min(base, end);
  auto* resource = scratch.slots.get_allocator().resource();
  std::pmr::vector<uint32_t> selected(resource);
  std::pmr::vector<NestedRow> moved(resource);
  std::pmr::vector<uint8_t> there(resource);
  std::pmr::vector<uint64_t> first_inside(count, resource);
  auto lists_inside = outer.elements;
  // Lists that a filter has dropped can lie between them. If these are many more, only the others are looked at.
  const bool scattered = end - base > UINT32_MAX || end - base > 4 * wanted + 1024;
  if (scattered) {
    moved.reserve(wanted);
    there.assign((wanted + 7) / 8, 0xff);
    outer.ForRows([&](uint64_t row) {
      first_inside[row] = moved.size();
      if (outer.Has(row)) ForElements(outer.runs[row].size, stop, [&](uint64_t i) {
        const auto cell = CellAt(expr.type, outer.elements, outer.runs[row].first + i);
        if (!cell.valid) bits::SetBitTo(there.data(), static_cast<int64_t>(moved.size()), false);
        moved.push_back(cell.nested);
      });
    });
    lists_inside = {.validity = there.data(), .nested_rows = moved.data()};
  } else {
    selected.reserve(wanted);
    outer.ForRows([&](uint64_t row) { first_inside[row] = outer.runs[row].first - base; });
    each_list([&](ListRun run) { ForElements(run.size, stop, [&](uint64_t i) { selected.push_back(static_cast<uint32_t>(run.first - base + i)); }); });
    lists_inside.offset += base;
    if (lists_inside.nested_rows) lists_inside.nested_rows += base;
  }
  const BoundExpr element{Op::CastPart, expr.type, true};
  const FlatLists inner(scratch, element, lists_inside, scattered ? wanted : end - base, scattered ? Selection{} : Selection(selected));
  const auto each_run = [&](uint64_t row, const auto& fn) {
    ForElements(outer.runs[row].size, stop, [&](uint64_t i) {
      const auto inside = first_inside[row] + i;
      if (inner.Has(inside) && inner.runs[inside].size) fn(inner.runs[inside]);
    });
  };
  NewLists out(scratch, slot, expr.type, count);
  // The lists in one list of a column mostly follow each other there. Then the new list has the same elements in the same place.
  bool together = true;
  outer.ForRows([&](uint64_t row) {
    uint64_t next = UINT64_MAX;
    if (together && outer.Has(row)) each_run(row, [&](ListRun run) {
      together &= next == UINT64_MAX || next == run.first;
      next = run.first + run.size;
    });
  });
  if (together) {
    out.ForRuns(outer, nullptr, [&](uint64_t row) {
      ListRun all;
      each_run(row, [&](ListRun run) { all = {all.size ? all.first : run.first, all.size + run.size}; });
      return all;
    });
    return out.Finish(inner.elements);
  }
  uint64_t total = 0;
  out.ForRuns(outer, nullptr, [&](uint64_t row) {
    const auto first = total;
    each_run(row, [&](ListRun run) { total += run.size; });
    return ListRun{first, total - first};
  });
  return out.Finish(CopyElements(scratch, expr.type.value_field().type, inner.elements, total, [&](const auto& copy) {
    uint64_t to = 0;
    outer.ForRows([&](uint64_t row) {
      if (outer.Has(row)) each_run(row, [&](ListRun run) {
        CopyRun(copy, to, run, stop);
        to += run.size;
      });
    });
  }, kNoGaps));
}

Vector ZipLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                uint64_t count, Selection selection) {
  auto* resource = scratch.slots.get_allocator().resource();
  std::pmr::vector<Vector> values(resource);
  std::pmr::vector<FlatLists> lists(resource);
  values.reserve(expr.fields.size());
  lists.reserve(expr.fields.size());
  for (const auto& field : expr.fields) values.push_back(Evaluate(scratch, *field, batch, begin, count, selection));
  for (size_t i = 0; i < values.size(); ++i) lists.emplace_back(scratch, *expr.fields[i], values[i], count, selection);

  auto& out = scratch.slots[slot];
  auto& nested = NestedOf(out, resource);
  nested.rows.assign(count, {});
  nested.fields.assign(1 + lists.size(), {});
  // The elements are structs, and here are their fields.
  nested.fields.front().packed_fields = nested.fields.data() + 1;
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  const auto& first = lists.front();
  bool failed = false, together = true;  // The elements of a struct mostly have the same place in all lists already.
  uint64_t total = 0;
  first.ForRows([&](uint64_t row) {
    bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    if (std::ranges::any_of(lists, [&](const FlatLists& list) { return list.Failed(row); }))
      return bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), failed = true);
    auto size = first.runs[row].size;  // A list that is NULL has none.
    for (const auto& list : lists) size = expr.value ? std::min(size, list.runs[row].size) : std::max(size, list.runs[row].size);
    nested.rows[row] = {.row = total, .packed_fields = nested.fields.data(), .size = size};
    total += size;
    together &= !size || std::ranges::all_of(lists, [&](const FlatLists& list) { return list.runs[row].first == first.runs[row].first && list.runs[row].size >= size; });
  });
  if (together) first.ForRows([&](uint64_t row) { nested.rows[row].row = first.runs[row].first; });
  StopCheck stop(scratch.query, kListsCancelled);
  for (size_t i = 0; i < lists.size(); ++i) {
    const auto& list = lists[i];
    const auto part = [&](uint64_t row) { return ListRun{list.runs[row].first, std::min<uint64_t>(list.runs[row].size, nested.rows[row].size)}; };
    nested.fields[1 + i] = together ? list.elements : CopyElements(scratch, expr.fields[i]->type.value_field().type, list.elements, total,
      [&](const auto& copy) { list.ForRows([&](uint64_t row) { CopyRun(copy, nested.rows[row].row, part(row), stop); }); },
      [&](const auto& fill) { list.ForRows([&](uint64_t row) {
        const auto there = part(row).size;
        ForElements(nested.rows[row].size - there, stop, [&](uint64_t e) { fill(nested.rows[row].row + there + e); });
      }); });
  }
  const auto& done = scratch.slots[slot];  // There can be more slots now, and in another place.
  return {.validity = done.validity.data(), .errors = failed ? done.errors.data() : nullptr, .nested_rows = nested.rows.data()};
}
}  // namespace quixote::detail
