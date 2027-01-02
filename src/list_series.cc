// SPDX-License-Identifier: MIT
#include "list_series.h"

#include "expression_reuse.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "nested_copy.h"
#include "series.h"

#include <cstring>

namespace quixote::detail {
namespace {
std::string NameOf(const BoundExpr& series) { return series.value & 1 ? "generate_series" : "range"; }

// Fails for a step of zero where the statement does not allow it.
void CheckStep(const BoundExpr& series, int64_t step) {
  if (!step && !series.length && (series.value & ExprAccess::kStrictStep))
    ThrowAt(series.place, ErrorCode::Invalid, NameOf(series) + " requires a step other than zero");
}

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
  const bool with_stop = expr.value & 1;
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
      CheckStep(expr, series.step);
      last = series;
      if (months) AddMonthly(series, months, with_stop, out.values, stop);
      const auto size = months ? out.values.size() - total : SeriesLength(series.start, series.stop, series.step, with_stop);
      if (size > INT32_MAX)
        ThrowAt(expr.place, ErrorCode::ResourceLimit, NameOf(expr) + " makes a list of " + std::to_string(size) +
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

Type SeriesPartsType() { return Type::Struct({{"start", Type::Int64, false}, {"step", Type::Int64, false}}); }

Column PackSeriesParts(KernelScratch& scratch, const std::shared_ptr<QueryBudget>& budget, const BoundExpr& expr,
                       std::span<const Column> batch, uint64_t begin, uint64_t count, Selection selection) {
  scratch.next = 0;
  const BoundExpr* const operands[] = {expr.left.get(), expr.right.get(), expr.otherwise.get()};
  Vector parts[3];
  for (size_t i = 0; i < 3; ++i) parts[i] = Evaluate(scratch, *operands[i], batch, begin, count, selection);
  for (size_t i = 0; i < 3; ++i)
    if (const auto row = FirstError(parts[i], {}, count, selection, false)) ThrowFailure(scratch, *operands[i], batch, begin, count, *row);
  const auto rows = selection ? selection->size() : count;
  const auto numbers = [&](uint64_t size) { return MutableBuffer::Allocate(budget, CheckedSize(size, sizeof(int64_t))); };
  auto starts = numbers(rows), steps = numbers(rows), offsets = numbers(rows + 1);
  auto* const start = reinterpret_cast<int64_t*>(starts.data());
  auto* const step = reinterpret_cast<int64_t*>(steps.data());
  auto* const ends = reinterpret_cast<int64_t*>(offsets.data());
  uint64_t total = 0;
  ends[0] = 0;
  for (uint64_t i = 0; i < rows; ++i) {
    const uint64_t row = selection ? (*selection)[i] : i;
    const bool valid = std::ranges::all_of(parts, [&](const Vector& part) { return IsValid(part, row); });
    start[i] = valid ? static_cast<int64_t>(ReadLane(parts[0], row)) : 0;
    step[i] = valid ? static_cast<int64_t>(ReadLane(parts[2], row)) : 0;
    if (valid) CheckStep(expr, step[i]);
    const auto size = valid ? SeriesLength(start[i], static_cast<int64_t>(ReadLane(parts[1], row)), step[i], expr.value & 1) : 0;
    if (size > INT64_MAX - total)
      ThrowAt(expr.place, ErrorCode::Invalid, NameOf(expr) + " has too many rows");
    ends[i + 1] = static_cast<int64_t>(total += size);
  }
  Column out;
  out.offsets = std::move(offsets).Freeze();
  out.offset_width = 8;
  out.children = NestedColumns::Make(budget, expr.type, rows, [&](size_t i) { return Column(std::move(i ? steps : starts).Freeze()); });
  return out;
}

// Apart from the step that calls it: more code in that file made every other unnest cost up to 13 % more instructions.
Column CountElements(const std::shared_ptr<QueryBudget>& budget, const Column& series, uint64_t begin, std::span<const uint64_t> heights,
                     uint64_t place, uint64_t count) {
  const auto at = series.offset + begin;
  const auto part = [&](size_t i) {
    const auto& column = series.children->columns[i];
    return reinterpret_cast<const int64_t*>(column.values.data()) + column.offset + at;
  };
  const auto *const start = part(0), *const step = part(1), *const ends = reinterpret_cast<const int64_t*>(series.offsets.data()) + at;
  auto values = MutableBuffer::Allocate(budget, CheckedSize(count, sizeof(int64_t)));
  auto* const out = reinterpret_cast<int64_t*>(values.data());
  MutableBuffer validity;
  for (uint64_t row = 0, to = 0; to < count; ++row, place = 0) {
    const auto n = std::min(heights[row] - place, count - to), size = static_cast<uint64_t>(ends[row + 1] - ends[row]);
    const auto present = place < size ? std::min(n, size - place) : 0;
    // Wraps on the way to a value that fits.
    const auto by = static_cast<uint64_t>(step[row]), first = static_cast<uint64_t>(start[row]) + place * by;
    for (uint64_t i = 0; i < present; ++i) out[to + i] = static_cast<int64_t>(first + i * by);
    if (present < n && !validity.size()) {
      validity = MutableBuffer::Allocate(budget, (count + 7) / 8);
      std::memset(validity.data(), 0xff, validity.size());
    }
    for (uint64_t i = present; i < n; ++i) {
      out[to + i] = 0;
      bits::SetBitTo(reinterpret_cast<uint8_t*>(validity.data()), static_cast<int64_t>(to + i), false);
    }
    to += n;
  }
  Column result(std::move(values).Freeze());
  result.validity = std::move(validity).Freeze();
  return result;
}
}  // namespace quixote::detail
