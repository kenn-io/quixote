// SPDX-License-Identifier: MIT
#include "list_apply.h"

#include "kernels_ext.h"
#include "kernels_visit.h"
#include "list_elements.h"
#include "nested.h"
#include "nested_copy.h"
#include "utf8.h"

#include <algorithm>
#include <optional>
#include <utility>

namespace quixote::detail {
namespace {
using Slot = KernelScratch::Slot;

bool HasError(const Vector& values, uint64_t row) { return values.errors && bits::GetBit(values.errors, row); }

NestedScratch& NestedOf(Slot& slot, std::pmr::memory_resource* resource) {
  if (!slot.nested)
    slot.nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
  return *slot.nested;
}
Slot& SlotAt(KernelScratch& scratch, size_t slot) {
  while (slot >= scratch.slots.size()) scratch.slots.emplace_back(scratch.slots.get_allocator().resource());
  return scratch.slots[slot];
}

// The elements of the lists in some rows, in pieces, each with everything that the value of an element reads. A long list can be in
// several pieces.
class ElementPieces {
 public:
  // A piece has `most` elements.
  ElementPieces(const BoundExpr& expr, std::span<const Vector> of_rows, uint64_t most, std::pmr::memory_resource* resource, const QueryState* query)
      : expr_(expr), lists_(of_rows.front()), of_rows_(of_rows.subspan(1)), most_(most), runs_(resource), parts_(resource), stop_(query, "a function over lists cancelled") {
    stored_ = lists_.nested_column && !lists_.nested_rows && !lists_.packed_fields;
  }

  // The elements of one list that are in this piece: `size` from number `first` of the list on, at `at` in the piece.
  struct Run {
    uint64_t row, first, size, at;
  };
  std::span<const Run> runs() const { return runs_; }
  const Vector* parts() const { return parts_.data(); }
  uint64_t size() const { return size_; }

  uint64_t SizeOf(uint64_t row) const {
    if (!stored_) return ListSize(CellAt(expr_.left->type, lists_, row).nested);
    return Start(row + 1) - Start(row);
  }

  // Adds the list of a row. Calls `compute` for each piece that is full, and then begins the next one.
  template <class Compute>
  void Add(uint64_t row, const Compute& compute) {
    const auto size = SizeOf(row);
    for (uint64_t first = 0; first < size;) {
      if (size_ == most_) {
        compute();
        runs_.clear();
        size_ = 0;
      }
      const auto n = std::min(size - first, most_ - size_);
      runs_.push_back({row, first, n, size_});
      size_ += n;
      first += n;
    }
  }

  // Makes the parts of what was added, in new slots of `scratch`.
  void Make(KernelScratch& scratch) {
    auto* resource = scratch.slots.get_allocator().resource();
    parts_.assign(2 + of_rows_.size(), {});
    stop_.Add(size_ * sizeof(int64_t));
    const auto& item = expr_.left->type.value_field().type;
    // Mostly the lists follow each other in their column, and then their elements do so as well.
    if (stored_ && FollowEachOther()) {
      parts_[0] = ColumnVector(item, lists_.nested_column->children->columns.front(), Start(runs_.front().row) + runs_.front().first);
    } else {
      parts_[0] = Copy(scratch, resource, item, [&](Elements& elements) {
        if (stored_ && !item.is_nested()) {
          elements.Copy(ColumnVector(item, lists_.nested_column->children->columns.front()), [&](const auto& copy) {
            for (const auto& run : runs_) copy(run.at, Start(run.row) + run.first, run.size);
          });
          return;
        }
        for (const auto& run : runs_) {
          const auto list = CellAt(expr_.left->type, lists_, run.row).nested;
          for (uint64_t i = 0; i < run.size; ++i) elements.Set(run.at + i, ChildAt(expr_.left->type, list, run.first + i));
        }
      });
    }
    if (expr_.length) {
      auto& places = SlotAt(scratch, scratch.next++).values;
      places.resize(size_);
      for (const auto& run : runs_)
        for (uint64_t i = 0; i < run.size; ++i) places[run.at + i] = static_cast<int64_t>(run.first + i + 1);
      parts_[1] = {.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(places.data())};
    }
    for (size_t i = 0; i < of_rows_.size(); ++i) {
      const auto& type = expr_.fields[i]->type;
      const auto& from = of_rows_[i];
      parts_[2 + i] = Copy(scratch, resource, type, [&](Elements& elements) {
        const auto each = [&](const auto& set) { for (const auto& run : runs_) for (uint64_t e = run.at; e < run.at + run.size; ++e) set(e, run.row); };
        if (!type.is_nested()) return elements.Copy(from, [&](const auto& copy) { each([&](uint64_t to, uint64_t row) { copy(to, row, 1); }); });
        for (const auto& run : runs_) {
          const auto value = CellAt(type, from, run.row);
          for (uint64_t e = run.at; e < run.at + run.size; ++e) elements.Set(e, value);
        }
      });
      if (!from.errors) continue;
      auto& errors = scratch.slots[scratch.next - 1].errors;
      errors.assign((size_ + 7) / 8, 0);
      for (const auto& run : runs_)
        if (HasError(from, run.row)) for (uint64_t e = run.at; e < run.at + run.size; ++e) bits::SetBitTo(errors.data(), static_cast<int64_t>(e), true);
      parts_[2 + i].errors = errors.data();
    }
  }

 private:
  uint64_t Start(uint64_t row) const { return static_cast<uint64_t>(StringOffset(*lists_.nested_column, lists_.offset + row)); }
  bool FollowEachOther() const {
    for (size_t i = 1; i < runs_.size(); ++i)
      if (Start(runs_[i].row) != Start(runs_[i - 1].row) + runs_[i - 1].first + runs_[i - 1].size) return false;
    return true;
  }
  template <class Fill>
  Vector Copy(KernelScratch& scratch, std::pmr::memory_resource* resource, const Type& type, const Fill& fill) {
    auto& out = SlotAt(scratch, scratch.next++);
    out.validity.assign((size_ + 7) / 8, 0xff);
    auto& nested = NestedOf(out, resource);
    if (type.is_nested()) nested.rows.resize(size_);
    Elements elements(type, size_, nested.rows.data(), out.validity.data(), out);
    fill(elements);
    return elements.vector();
  }

  const BoundExpr& expr_;
  const Vector& lists_;
  const std::span<const Vector> of_rows_;
  const uint64_t most_;
  bool stored_;
  std::pmr::vector<Run> runs_;
  std::pmr::vector<Vector> parts_;
  uint64_t size_ = 0;
  StopCheck stop_;
};

// While it lives, CastPart reads these.
class PartsScope {
 public:
  PartsScope(KernelScratch& scratch, const Vector* parts) : scratch_(scratch), outer_(std::exchange(scratch.parts, parts)) {}
  ~PartsScope() { scratch_.parts = outer_; }
  PartsScope(const PartsScope&) = delete;
  PartsScope& operator=(const PartsScope&) = delete;

 private:
  KernelScratch& scratch_;
  const Vector* const outer_;
};

// The elements for which the condition is true. An error is one of the row.
template <class Fail>
void SelectElements(const Vector& passes, const ElementPieces& pieces, std::pmr::vector<uint32_t>& kept, const Fail& fail) {
  kept.clear();
  for (const auto& run : pieces.runs())
    for (auto e = run.at; e < run.at + run.size; ++e) {
      if (HasError(passes, e)) fail(run.row);
      else if (IsValid(passes, e) && ReadLane(passes, e)) kept.push_back(static_cast<uint32_t>(e));
    }
}

// The list and what is computed once for each row.
std::pmr::vector<Vector> EvaluateForRows(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                                         uint64_t count, Selection selection, std::pmr::memory_resource* resource) {
  std::pmr::vector<Vector> of_rows(resource);
  of_rows.reserve(1 + expr.fields.size());
  of_rows.push_back(Evaluate(scratch, *expr.left, batch, begin, count, selection));
  for (const auto& field : expr.fields) of_rows.push_back(Evaluate(scratch, *field, batch, begin, count, selection));
  return of_rows;
}

// Whether the value only hands on what is stored somewhere else.
bool OnlyReads(const BoundExpr& value) {
  return value.op == Op::CastPart || (value.op == Op::StructField && OnlyReads(*value.left));
}
}  // namespace

std::atomic<uint64_t>& ElementsAtOnce() {
  static std::atomic<uint64_t> elements{1 << 16};
  return elements;
}

Vector ApplyToLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                    uint64_t count, Selection selection) {
  auto* resource = scratch.slots.get_allocator().resource();
  const auto of_rows = EvaluateForRows(scratch, expr, batch, begin, count, selection, resource);
  const auto& lists = of_rows.front();
  const auto& value = *expr.part_casts.back();
  const auto* condition = expr.part_casts.size() > 1 ? expr.part_casts.front().get() : nullptr;
  const auto& item = expr.type.value_field().type;
  const auto all_rows = [&](const auto& fn) {
    if (selection) for (const uint64_t row : *selection) fn(row);
    else for (uint64_t row = 0; row < count; ++row) fn(row);
  };
  // This slot has the lists, and the next one their elements. Slots move when there are more of them, but not what they hold.
  const auto element_slot = scratch.next++;
  auto& nested = NestedOf(scratch.slots[slot], resource);
  auto& nested_elements = NestedOf(SlotAt(scratch, element_slot), resource);
  nested.fields.assign(1, {});
  nested.rows.assign(count, {});
  std::pmr::vector<uint8_t> failed(resource);  // For each row, once there is an error.
  const auto fail = [&](uint64_t row) {
    if (failed.empty()) failed.assign(count, 0);
    failed[row] = 1;
  };
  // A piece of values can use the memory of the one before it. But nested values refer to what they were made of, and values that
  // are only handed on take no memory. These come in one piece.
  const bool at_once = item.is_nested() || (!condition && OnlyReads(value));
  const auto most = at_once ? UINT64_MAX : ElementsAtOnce().load(std::memory_order_relaxed);
  ElementPieces pieces(expr, of_rows, most, resource, scratch.query);
  uint64_t total = 0;
  all_rows([&](uint64_t row) {
    if (HasError(lists, row)) return fail(row);
    if (!IsValid(lists, row)) return;
    nested.rows[row].packed_fields = nested.fields.data();
    total += pieces.SizeOf(row);
  });
  if (at_once && total > UINT32_MAX) throw EngineError(ErrorCode::ResourceLimit, "a function over lists has too many elements in one batch");
  // Without a condition, the values of a single piece can stay where they are computed.
  const bool in_place = !condition && total && total <= most;
  // Room for so many elements. A condition can drop nearly all of a long list, so the room grows with those that stay.
  const auto elements_of = [&](uint64_t size) {
    auto& out = scratch.slots[element_slot];
    const auto grow = [&](auto& values) {
      if (size > values.capacity()) values.reserve(std::min(total, std::max<uint64_t>(size, 2 * values.capacity())));
    };
    if (item.is_nested()) {
      grow(nested_elements.rows);
      nested_elements.rows.resize(size);
    } else if (item.has_byte_offsets()) grow(out.strings);
    else if (item.id() == TypeId::Decimal128) grow(out.decimals);
    else grow(out.values);
    out.validity.resize((size + 7) / 8, 0xff);
    return Elements(item, size, nested_elements.rows.data(), out.validity.data(), out);
  };
  if (!in_place) {
    scratch.slots[element_slot].ResetBuilt();
    scratch.slots[element_slot].validity.clear();
  }
  const auto first_slot = scratch.next;
  uint64_t made = 0;
  bool nulls = false;
  std::pmr::vector<uint32_t> kept(resource);
  const auto compute = [&] {
    scratch.next = first_slot;
    pieces.Make(scratch);
    const PartsScope scope(scratch, pieces.parts());
    if (condition) SelectElements(Evaluate(scratch, *condition, {}, 0, pieces.size(), {}), pieces, kept, fail);
    const auto values = Evaluate(scratch, value, {}, 0, pieces.size(), condition ? Selection(kept) : Selection());
    if (in_place) nested.fields.front() = values;
    // Calls add(to, at, size) for values that follow each other in one list.
    const auto each = [&](const auto& add) {
      const auto store = [&](uint64_t row, uint64_t at, uint64_t size) {
        auto& list = nested.rows[row];
        if (!list.size) list.row = made;
        list.size += size;
        for (auto e = at; values.errors && e < at + size; ++e) if (HasError(values, e)) fail(row);
        add(std::exchange(made, made + size), at, size);
      };
      size_t next = 0;
      for (const auto& run : pieces.runs()) {
        const auto end = run.at + run.size;
        if (!condition) store(run.row, run.at, run.size);
        else while (next < kept.size() && kept[next] < end) {
          const auto from = next++;
          while (next < kept.size() && kept[next] < end && kept[next] == kept[from] + (next - from)) ++next;
          store(run.row, kept[from], next - from);
        }
      }
    };
    const auto first = made;
    if (in_place) return each([](uint64_t, uint64_t, uint64_t) {});
    auto elements = elements_of(condition ? made + kept.size() : total);
    if (item.is_nested()) each([&](uint64_t to, uint64_t at, uint64_t size) { for (uint64_t i = 0; i < size; ++i) elements.Set(to + i, CellAt(item, values, at + i)); });
    else elements.Copy(values, each);
    nulls = nulls || elements.vector().validity;
    // The next piece builds its texts where this one has them.
    auto& out = scratch.slots[element_slot];
    if (item.has_byte_offsets() && !OnlyReads(value))
      for (auto e = first; e < made; ++e) if (bits::GetBit(out.validity.data(), static_cast<int64_t>(e))) out.strings[e] = out.built.Copy(out.strings[e]);
  };
  all_rows([&](uint64_t row) { if (nested.rows[row].packed_fields) pieces.Add(row, compute); });
  if (pieces.size()) compute();
  if (!in_place) nested.fields.front() = elements_of(made).vector();
  if (nulls) nested.fields.front().validity = scratch.slots[element_slot].validity.data();

  auto& out = scratch.slots[slot];
  out.validity.assign((count + 7) / 8, 0);
  all_rows([&](uint64_t row) { if (nested.rows[row].packed_fields) bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true); });
  Vector result{.validity = out.validity.data(), .nested_rows = nested.rows.data()};
  if (failed.empty()) return result;
  out.errors.assign((count + 7) / 8, 0);
  all_rows([&](uint64_t row) {
    if (!failed[row]) return;
    bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), true);
  });
  result.errors = out.errors.data();
  return result;
}

void ThrowElementFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin, uint64_t count,
                         uint64_t row) {
  auto* resource = scratch.slots.get_allocator().resource();
  // Whoever looks for the reason uses all slots of `scratch` again and again, so the elements lie somewhere else.
  KernelScratch held(resource);
  held.query = scratch.query;
  held.parts = scratch.parts;
  const uint32_t rows[1] = {static_cast<uint32_t>(row)};
  const auto of_rows = EvaluateForRows(held, expr, batch, begin, count, Selection(rows), resource);
  ElementPieces pieces(expr, of_rows, ElementsAtOnce().load(std::memory_order_relaxed), resource, scratch.query);
  const auto first_slot = held.next;
  std::pmr::vector<uint32_t> kept(resource);
  const auto look = [&] {
    held.next = first_slot;
    pieces.Make(held);
    const PartsScope scope(scratch, pieces.parts());
    const auto throw_first = [&](const BoundExpr& part, const Vector& values, Selection selection) {
      if (const auto e = FirstError(values, {}, pieces.size(), selection, false)) ThrowFailure(scratch, part, {}, 0, pieces.size(), *e);
    };
    scratch.next = 0;
    if (expr.part_casts.size() > 1) {
      const auto passes = Evaluate(scratch, *expr.part_casts.front(), {}, 0, pieces.size(), {});
      throw_first(*expr.part_casts.front(), passes, {});
      SelectElements(passes, pieces, kept, [](uint64_t) {});
    }
    const auto chosen = expr.part_casts.size() > 1 ? Selection(kept) : Selection();
    throw_first(*expr.part_casts.back(), Evaluate(scratch, *expr.part_casts.back(), {}, 0, pieces.size(), chosen), chosen);
  };
  if (!IsValid(of_rows.front(), row)) return;
  pieces.Add(row, look);
  if (pieces.size()) look();
}
}  // namespace quixote::detail
