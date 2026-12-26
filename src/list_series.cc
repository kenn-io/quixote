// SPDX-License-Identifier: MIT
#include "list_series.h"

#include "expression_reuse.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"
#include "series.h"

namespace quixote::detail {
namespace {
struct Series {
  int64_t start, stop, step;
  bool operator==(const Series&) const = default;
};

// Adds the values of a series with steps of months. Each depends on the one before it, so nobody knows their number.
void AddMonthly(const Series& series, int64_t months, bool with_stop, std::pmr::vector<int64_t>& out, StopCheck& stop) {
  const bool up = months > 0;
  for (std::optional<int64_t> value = series.start;
       value && ((up ? *value < series.stop : *value > series.stop) || (with_stop && *value == series.stop));
       value = NextInCalendar(*value, {months, series.step})) {
    stop.Add(sizeof(int64_t));
    out.push_back(*value);
  }
}

NestedScratch& NestedOf(KernelScratch& scratch, size_t slot) {
  auto& nested = scratch.slots[slot].nested;
  if (!nested) {
    auto* resource = scratch.slots.get_allocator().resource();
    nested = std::allocate_shared<NestedScratch>(std::pmr::polymorphic_allocator<NestedScratch>(resource), resource);
  }
  return *nested;
}
}  // namespace

Vector ChooseSeriesLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                         uint64_t begin, uint64_t count, Selection selection) {
  const bool decides = expr.op == Op::IfElse;
  const auto first = Evaluate(scratch, *expr.left, batch, begin, count, selection);
  const auto arm = [&](const BoundExpr& value, bool otherwise) {
    const auto rows = RowsThatNeed(scratch, expr.op, value, otherwise, first, begin, count, selection, false);
    const KeptResults::Some some(scratch, selection, rows);
    return Evaluate(scratch, value, batch, begin, count, rows);
  };
  const auto second = arm(*expr.right, false);
  const auto third = decides ? arm(*expr.otherwise, true) : Vector{};
  auto& nested = NestedOf(scratch, slot);
  nested.rows.assign(count, {});
  auto& out = scratch.slots[slot];
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  bool errors = false;
  const auto failed = [](const Vector& value, uint64_t row) { return value.errors && bits::GetBit(value.errors, static_cast<int64_t>(row)); };
  for (uint64_t i = 0; i < (selection ? selection->size() : count); ++i) {
    const uint64_t row = selection ? (*selection)[i] : i;
    const auto& taken = !decides ? (IsValid(first, row) ? first : second) : IsValid(first, row) && ReadLane(first, row) ? second : third;
    const bool fails = failed(first, row) || failed(taken, row);
    const auto value = fails ? CellValue{} : CellAt(expr.type, taken, row);
    if (fails) bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), errors = true);
    if (fails || value.valid) bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    nested.rows[row] = value.nested;
  }
  return {.validity = out.validity.data(), .errors = errors ? out.errors.data() : nullptr, .nested_rows = nested.rows.data()};
}

Vector MakeSeriesLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                       uint64_t begin, uint64_t count, Selection selection) {
  const Vector parts[] = {Evaluate(scratch, *expr.left, batch, begin, count, selection), Evaluate(scratch, *expr.right, batch, begin, count, selection),
                          Evaluate(scratch, *expr.otherwise, batch, begin, count, selection)};
  const bool with_stop = expr.value;
  const auto months = expr.length;
  // The lists lie in `nested`, and their elements in `out`.
  auto& nested = NestedOf(scratch, slot);
  auto& out = scratch.slots[slot];
  StopCheck stop(scratch.query, "list of a series cancelled");
  const auto each_row = [&](const auto& fn) {
    if (selection) for (const uint64_t row : *selection) fn(row);
    else for (uint64_t row = 0; row < count; ++row) fn(row);
  };
  const auto series_of = [&](uint64_t row) {
    return Series{static_cast<int64_t>(ReadLane(parts[0], row)), static_cast<int64_t>(ReadLane(parts[1], row)), static_cast<int64_t>(ReadLane(parts[2], row))};
  };
  nested.fields.assign(1, {});
  nested.rows.assign(count, {});
  out.validity.assign((count + 7) / 8, 0);
  out.errors.assign((count + 7) / 8, 0);
  bool errors = false;

  // First the length of each list, or the list itself in steps of months. Rows with the same series as the one before
  // share its list, as all do for constants.
  out.values.clear();
  std::optional<Series> last;
  NestedRow list{.packed_fields = nested.fields.data()};
  uint64_t total = 0;
  each_row([&](uint64_t row) {
    const bool failed = std::ranges::any_of(parts, [&](const Vector& part) { return part.errors && bits::GetBit(part.errors, row); });
    if (!failed && !std::ranges::all_of(parts, [&](const Vector& part) { return IsValid(part, row); })) return;
    bits::SetBitTo(out.validity.data(), static_cast<int64_t>(row), true);
    if (failed) return bits::SetBitTo(out.errors.data(), static_cast<int64_t>(row), errors = true);
    if (const auto series = series_of(row); last != series) {
      last = series;
      if (months) AddMonthly(series, months, with_stop, out.values, stop);
      const auto size = months ? out.values.size() - total : SeriesLength(series.start, series.stop, series.step, with_stop);
      if (size > INT32_MAX)
        throw EngineError(ErrorCode::ResourceLimit, std::string(with_stop ? "generate_series" : "range") + " makes a list of " + std::to_string(size) +
                                                        " elements, but a list can have at most " + std::to_string(INT32_MAX));
      list.row = total;
      list.size = size;
      total += size;
    }
    nested.rows[row] = list;
  });

  if (!months) {
    // This fails if there is no memory for them, before anything is written.
    out.values.resize(total);
    uint64_t filled = 0;
    each_row([&](uint64_t row) {
      const auto& made = nested.rows[row];
      if (!made.size || made.row != filled) return;
      const auto series = series_of(row);
      auto* to = out.values.data() + filled;
      constexpr uint64_t kBlock = 1 << 16;
      for (uint64_t i = 0; i < made.size; i += kBlock) {
        const auto n = std::min(kBlock, made.size - i);
        stop.Add(n * sizeof(int64_t));
        // Wraps on the way to a value that fits.
        for (uint64_t k = i; k < i + n; ++k) to[k] = static_cast<int64_t>(static_cast<uint64_t>(series.start) + k * static_cast<uint64_t>(series.step));
      }
      filled += made.size;
    });
  }
  nested.fields.front() = {.kind = Vector::Integers, .values = reinterpret_cast<const std::byte*>(out.values.data())};
  return {.validity = out.validity.data(), .errors = errors ? out.errors.data() : nullptr, .nested_rows = nested.rows.data()};
}
}  // namespace quixote::detail
