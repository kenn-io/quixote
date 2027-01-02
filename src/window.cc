// SPDX-License-Identifier: MIT
#include "window.h"
#include "window_frame.h"
#include "collected.h"
#include "nested.h"
#include "sort.h"

#include "kernels_ext.h"
#include "vendor/arrow/bit_util.h"
#include <algorithm>
#include <bit>
#include <cstring>

namespace quixote {
Expr RowNumber() { return detail::ExprAccess::Make({detail::Op::RowNumber}); }
Expr Rank() { return detail::ExprAccess::Make({detail::Op::Rank}); }
Expr DenseRank() { return detail::ExprAccess::Make({detail::Op::DenseRank}); }
namespace {
Expr ReadValue(detail::Op op, const std::shared_ptr<const detail::ExprNode>& value, int64_t offset, bool ignore_nulls,
               const std::shared_ptr<const detail::ExprNode>& fallback = {}) {
  detail::ExprNode node{op, {}, offset, Type::Int64, value, fallback};
  node.length = ignore_nulls;
  return detail::ExprAccess::Make(std::move(node));
}
}  // namespace
Expr Expr::FirstValue(bool ignore_nulls) const { return ReadValue(detail::Op::FirstValue, node_, 0, ignore_nulls); }
Expr Expr::LastValue(bool ignore_nulls) const { return ReadValue(detail::Op::LastValue, node_, 0, ignore_nulls); }
Expr Expr::NthValue(int64_t n, bool ignore_nulls) const {
  return ReadValue(detail::Op::NthValue, node_, n, ignore_nulls);
}
Expr Expr::EwmMean(double alpha, bool adjust) const {
  if (!(alpha > 0 && alpha <= 1))
    throw EngineError(ErrorCode::Invalid, "alpha of an exponentially weighted mean must be above 0 and at most 1");
  detail::ExprNode node{detail::Op::EwmMean, {}, adjust, Type::Float64, node_};
  node.decimal = std::bit_cast<int64_t>(alpha);
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::EwmMeanByTime(int64_t count, std::string unit) const {
  if (count <= 0) throw EngineError(ErrorCode::Invalid, "the half-life of an exponentially weighted mean must be positive");
  return detail::ExprAccess::Make({detail::Op::EwmMean, std::move(unit), 1, Type::Float64, node_, Lit(count).node_});
}
Expr Expr::TimeMean() const { return detail::ExprAccess::Make({detail::Op::TimeMean, {}, 0, Type::Float64, node_}); }
Expr Expr::Lag(int64_t offset, std::optional<Expr> fallback, bool ignore_nulls) const {
  return ReadValue(detail::Op::Lag, node_, offset, ignore_nulls, fallback ? fallback->node_ : nullptr);
}
Expr Expr::Lead(int64_t offset, std::optional<Expr> fallback, bool ignore_nulls) const {
  return ReadValue(detail::Op::Lead, node_, offset, ignore_nulls, fallback ? fallback->node_ : nullptr);
}
}  // namespace quixote

namespace quixote::detail {
namespace {
// String views borrow a retained input batch or a bound literal.
struct Cell {
  Int128 value = 0;
  std::string_view text{};
  bool valid = true;
  NestedRow nested;
};

Cell Read(Type type, const Column& col, size_t row) {
  const auto v = ColumnVector(type, col);
  if (v.validity && !bits::GetBit(v.validity, v.offset + row)) return {.valid = false};
  if (type.is_nested()) return {.nested = {&col, row}};
  if (type.has_byte_offsets()) return {.text = *StringAt(col, row)};
  return {ReadLane(v, row)};
}

int Compare(Type type, Cell a, Cell b) {
  if (!a.valid || !b.valid) return int(a.valid) - int(b.valid);
  if (type.has_byte_offsets()) return a.text.compare(b.text);
  if (type.is_floating()) return FloatCompare(FloatValue(a.value, type), FloatValue(b.value, type));
  return (a.value > b.value) - (a.value < b.value);
}

size_t CountValidBits(const uint8_t* bits, size_t offset, size_t count) {
  size_t total = 0, i = 0;
  while (i < count && ((offset + i) & 7)) {
    total += bits::GetBit(bits, offset + i);
    ++i;
  }
  const uint8_t* p = bits + ((offset + i) >> 3);
  size_t rem = count - i;
  while (rem >= 64) {
    uint64_t word;
    std::memcpy(&word, p, sizeof(word));
    total += static_cast<size_t>(std::popcount(word));
    p += 8;
    rem -= 64;
  }
  while (rem >= 8) {
    total += static_cast<size_t>(std::popcount(*p++));
    rem -= 8;
  }
  for (size_t b = 0; b < rem; ++b) total += (*p >> b) & 1u;
  return total;
}

void FillBits(std::byte* bits, size_t pos, size_t count, bool value) {
  size_t i = 0;
  while (i < count && ((pos + i) & 7)) {
    const size_t bit = pos + i;
    if (value) bits[bit >> 3] |= std::byte(1u << (bit & 7));
    else bits[bit >> 3] &= ~std::byte(1u << (bit & 7));
    ++i;
  }
  const size_t whole = (count - i) >> 3;
  if (whole) std::memset(bits + ((pos + i) >> 3), value ? 0xff : 0x00, whole);
  i += whole << 3;
  for (; i < count; ++i) {
    const size_t bit = pos + i;
    if (value) bits[bit >> 3] |= std::byte(1u << (bit & 7));
    else bits[bit >> 3] &= ~std::byte(1u << (bit & 7));
  }
}

void EnsureValidity(const std::shared_ptr<QueryBudget>& budget, MutableBuffer& validity, size_t rows) {
  if (!validity.size()) {
    const size_t bytes = (rows + 7) / 8;
    validity = MutableBuffer::Allocate(budget, bytes);
    std::memset(validity.data(), 0xff, bytes);
  }
}

void FillFixedScalar(std::byte* out, size_t width, size_t pos, size_t count, Int128 value) {
  auto fill = [&]<class T>(T typed) {
    std::byte* dst = out + pos * sizeof(T);
    for (size_t i = 0; i < count; ++i) std::memcpy(dst + i * sizeof(T), &typed, sizeof(T));
  };
  switch (width) {
    case 16: fill(value); break;
    case 8: fill(static_cast<int64_t>(value)); break;
    case 4: fill(static_cast<int32_t>(value)); break;
    case 2: fill(static_cast<uint16_t>(value)); break;
    case 1: std::memset(out + pos, static_cast<uint8_t>(value), count); break;
    default: break;
  }
}

// Marks each row after the first whose value differs from the row before. Two nulls are equal, whatever
// bytes lie under them.
template <class T, class Differs>
void MarkLanes(const Vector& v, size_t rows, uint8_t mark, uint8_t* changed, Differs differs) {
  const auto* values = v.values + v.offset * sizeof(T);
  auto load = [&](size_t row) {
    T value;
    std::memcpy(&value, values + row * sizeof(T), sizeof(T));
    return value;
  };
  if (!v.validity) {
    T prev = load(0);
    for (size_t row = 1; row < rows; ++row) {
      const T cur = load(row);
      changed[row] |= differs(prev, cur) ? mark : 0;
      prev = cur;
    }
    return;
  }
  bool before = bits::GetBit(v.validity, v.offset);
  T prev = before ? load(0) : T{};
  for (size_t row = 1; row < rows; ++row) {
    const bool valid = bits::GetBit(v.validity, v.offset + row);
    const T cur = valid ? load(row) : T{};
    changed[row] |= (valid != before || (valid && differs(prev, cur))) ? mark : 0;
    before = valid;
    prev = cur;
  }
}

// Sets `mark` in `changed` for each row after the first whose value in `col` is not a peer of the row
// before. Sorted input is compared a column at a time, and a value is read once in its own width.
void MarkChanges(Type type, const Column& col, size_t rows, uint8_t mark, uint8_t* changed) {
  if (type.has_byte_offsets()) {
    auto before = StringAt(col, 0);
    for (size_t row = 1; row < rows; ++row) {
      const auto value = StringAt(col, row);
      changed[row] |= value != before ? mark : 0;
      before = value;
    }
    return;
  }
  if (!type.is_nested()) {
    const auto v = ColumnVector(type, col);
    const auto bits_differ = [](const auto& a, const auto& b) { return a != b; };
    // NaNs are peers of each other, and so are the two zeros.
    const auto floats_differ = [](double a, double b) { return FloatCompare(a, b) != 0; };
    if (type == Type::Float32) return MarkLanes<float>(v, rows, mark, changed, floats_differ);
    if (type.is_floating()) return MarkLanes<double>(v, rows, mark, changed, floats_differ);
    switch (v.kind) {
      case Vector::Int8: case Vector::UInt8: return MarkLanes<uint8_t>(v, rows, mark, changed, bits_differ);
      case Vector::Int16: case Vector::UInt16: return MarkLanes<uint16_t>(v, rows, mark, changed, bits_differ);
      case Vector::Integers32: case Vector::Decimal32: case Vector::UInt32:
        return MarkLanes<uint32_t>(v, rows, mark, changed, bits_differ);
      case Vector::Integers: case Vector::Decimal64: case Vector::UInt64:
        return MarkLanes<uint64_t>(v, rows, mark, changed, bits_differ);
      case Vector::Decimal128: return MarkLanes<Int128>(v, rows, mark, changed, bits_differ);
      default: break;
    }
  }
  // Booleans and nested values.
  for (size_t row = 1; row < rows; ++row)
    changed[row] |= Compare(type, Read(type, col, row - 1), Read(type, col, row)) ? mark : 0;
}

struct AggregateState {
  size_t partition = SIZE_MAX, consumed = 0;
  Accumulator acc{};
  DecimalSum wide{};
  Cell extremum{.valid = false};
};

// Accumulate a slice of at most `quantum` (4096) rows of a fixed integer or narrow
// decimal column into a wider scalar subtotal, folding into DecimalSum once per slice.
template <class T, class Acc>
void AccumulateIntSum(const Vector& view, size_t local, size_t count, AggregateState& state) {
  const auto* src = view.values + (view.offset + local) * sizeof(T);
  Acc chunk_sum = 0;
  if (!view.validity) {
    for (size_t i = 0; i < count; ++i) {
      T v;
      std::memcpy(&v, src + i * sizeof(T), sizeof(T));
      chunk_sum += static_cast<Acc>(v);
    }
    state.wide.Add(static_cast<Int128>(chunk_sum));
    state.acc.count += count;
    return;
  }
  uint64_t valid = 0;
  for (size_t i = 0; i < count; ++i) {
    if (!bits::GetBit(view.validity, view.offset + local + i)) continue;
    T v;
    std::memcpy(&v, src + i * sizeof(T), sizeof(T));
    chunk_sum += static_cast<Acc>(v);
    ++valid;
  }
  if (valid) {
    state.wide.Add(static_cast<Int128>(chunk_sum));
    state.acc.count += valid;
  }
}

template <class Float>
void AccumulateFloatSum(const Vector& view, size_t local, size_t count, AggregateState& state) {
  const auto* src = view.values + (view.offset + local) * sizeof(Float);
  double sum = std::bit_cast<double>(state.acc.sum);
  if (!view.validity) {
    for (size_t i = 0; i < count; ++i) {
      Float v;
      std::memcpy(&v, src + i * sizeof(Float), sizeof(Float));
      sum += static_cast<double>(v);
    }
    state.acc.sum = std::bit_cast<uint64_t>(sum);
    state.acc.count += count;
    return;
  }
  uint64_t valid = 0;
  for (size_t i = 0; i < count; ++i) {
    if (!bits::GetBit(view.validity, view.offset + local + i)) continue;
    Float v;
    std::memcpy(&v, src + i * sizeof(Float), sizeof(Float));
    sum += static_cast<double>(v);
    ++valid;
  }
  state.acc.sum = std::bit_cast<uint64_t>(sum);
  state.acc.count += valid;
}

template <class T, bool IsMax>
void AccumulateIntExtremum(const Vector& view, size_t local, size_t count, AggregateState& state) {
  const auto* src = view.values + (view.offset + local) * sizeof(T);
  T best{};
  uint64_t valid = 0;
  if (!view.validity) {
    std::memcpy(&best, src, sizeof(T));
    for (size_t i = 1; i < count; ++i) {
      T v;
      std::memcpy(&v, src + i * sizeof(T), sizeof(T));
      if constexpr (IsMax) {
        if (v > best) best = v;
      } else {
        if (v < best) best = v;
      }
    }
    valid = count;
  } else {
    for (size_t i = 0; i < count; ++i) {
      if (!bits::GetBit(view.validity, view.offset + local + i)) continue;
      T v;
      std::memcpy(&v, src + i * sizeof(T), sizeof(T));
      if (!valid || (IsMax ? (v > best) : (v < best))) best = v;
      ++valid;
    }
  }
  if (!valid) return;
  state.acc.count += valid;
  // The batches of a decimal can differ in width, and what an earlier one had may not fit a T.
  const auto found = static_cast<Int128>(best);
  if (state.extremum.valid && (IsMax ? found <= state.extremum.value : found >= state.extremum.value)) return;
  state.extremum.value = found;
  state.extremum.valid = true;
}

template <class Float, bool IsMax>
void AccumulateFloatExtremum(const Vector& view, size_t local, size_t count, AggregateState& state) {
  using Bits = std::conditional_t<sizeof(Float) == 4, int32_t, int64_t>;
  const auto* src = view.values + (view.offset + local) * sizeof(Float);
  bool has = state.extremum.valid;
  Float best = has ? std::bit_cast<Float>(static_cast<Bits>(state.extremum.value)) : Float{0};
  uint64_t valid = 0;
  for (size_t i = 0; i < count; ++i) {
    if (view.validity && !bits::GetBit(view.validity, view.offset + local + i)) continue;
    Float v;
    std::memcpy(&v, src + i * sizeof(Float), sizeof(Float));
    const int cmp = has ? FloatCompare(static_cast<double>(v), static_cast<double>(best)) : 0;
    if (!has || (IsMax ? (cmp > 0) : (cmp < 0))) {
      best = v;
      has = true;
    }
    ++valid;
  }
  if (has) {
    state.extremum.value = static_cast<Int128>(std::bit_cast<Bits>(best));
    state.extremum.valid = true;
  }
  state.acc.count += valid;
}

template <bool IsMax>
void AccumulateStringExtremum(const Column& col, size_t local, size_t count, AggregateState& state) {
  const auto* validity = col.validity.size() ? reinterpret_cast<const uint8_t*>(col.validity.data()) : nullptr;
  const auto* chars = reinterpret_cast<const char*>(col.values.data());
  const auto* offsets = col.offsets.data();
  const bool wide = col.offset_width == 8;
  const size_t base = col.offset + local;
  auto load_off = [&](size_t idx) -> int64_t {
    if (wide) {
      int64_t v;
      std::memcpy(&v, offsets + idx * 8, 8);
      return v;
    }
    int32_t v;
    std::memcpy(&v, offsets + idx * 4, 4);
    return v;
  };
  bool has = state.extremum.valid;
  std::string_view best = state.extremum.text;
  uint64_t valid = 0;
  int64_t start = load_off(base);
  for (size_t i = 0; i < count; ++i) {
    const int64_t next = load_off(base + i + 1);
    if (!validity || bits::GetBit(validity, base + i)) {
      const std::string_view cur(chars + start, static_cast<size_t>(next - start));
      if (!has || (IsMax ? (cur > best) : (cur < best))) {
        best = cur;
        has = true;
      }
      ++valid;
    }
    start = next;
  }
  if (has) {
    state.extremum.text = best;
    state.extremum.valid = true;
  }
  state.acc.count += valid;
}

// Takes the first or the last value of some rows that follow the others, or the first or last one
// that is not null. The count tells whether there is one.
void AccumulateValue(const WindowFunction& function, Type type, const Column& col, const Vector& view, size_t local,
                     size_t count, AggregateState& state) {
  const bool first = function.op == Op::FirstValue;
  if (first && state.acc.count) return;
  size_t row = first ? 0 : count - 1;
  if (function.ignore_nulls && view.validity) {
    // Goes past the end in either direction if all of them are null.
    while (row < count && !bits::GetBit(view.validity, view.offset + local + row)) row += first ? 1 : -1;
    if (row >= count) return;
  }
  state.acc.count = 1;
  if (type.is_nested() || type.has_byte_offsets()) {
    state.extremum = Read(type, col, local + row);
    return;
  }
  // This can run for every row, so it uses the view that is there and writes no more than the number.
  state.extremum.valid = !view.validity || bits::GetBit(view.validity, view.offset + local + row);
  if (state.extremum.valid) state.extremum.value = ReadLane(view, local + row);
}

void AccumulateSlice(const WindowFunction& function, Type type, const Column& col, const Vector& view,
                     size_t local, size_t count, AggregateState& state) {
  if (!count) return;
  const auto op = function.op;
  if (op == Op::Count) {
    state.acc.count += view.validity ? CountValidBits(view.validity, view.offset + local, count) : count;
    return;
  }
  if (op == Op::Sum || op == Op::Avg) {
    if (type == Type::Float32) return AccumulateFloatSum<float>(view, local, count, state);
    if (type == Type::Float64) return AccumulateFloatSum<double>(view, local, count, state);
    switch (view.kind) {
      case Vector::Int8: return AccumulateIntSum<int8_t, int64_t>(view, local, count, state);
      case Vector::Int16: return AccumulateIntSum<int16_t, int64_t>(view, local, count, state);
      case Vector::Integers32: case Vector::Decimal32:
        return AccumulateIntSum<int32_t, int64_t>(view, local, count, state);
      case Vector::UInt8: return AccumulateIntSum<uint8_t, int64_t>(view, local, count, state);
      case Vector::UInt16: return AccumulateIntSum<uint16_t, int64_t>(view, local, count, state);
      case Vector::UInt32: return AccumulateIntSum<uint32_t, int64_t>(view, local, count, state);
      case Vector::Integers: case Vector::Decimal64:
        return AccumulateIntSum<int64_t, Int128>(view, local, count, state);
      case Vector::UInt64: return AccumulateIntSum<uint64_t, Int128>(view, local, count, state);
      case Vector::Decimal128: {
        const auto* src = view.values + (view.offset + local) * sizeof(Int128);
        uint64_t valid = 0;
        for (size_t i = 0; i < count; ++i) {
          if (view.validity && !bits::GetBit(view.validity, view.offset + local + i)) continue;
          Int128 v;
          std::memcpy(&v, src + i * sizeof(Int128), sizeof(Int128));
          state.wide.Add(v);
          ++valid;
        }
        state.acc.count += valid;
        return;
      }
      case Vector::Bitmap: {
        const auto* data = reinterpret_cast<const uint8_t*>(view.values);
        if (!view.validity) {
          state.wide.Add(static_cast<Int128>(CountValidBits(data, view.offset + local, count)));
          state.acc.count += count;
          return;
        }
        uint64_t valid = 0, ones = 0;
        for (size_t i = 0; i < count; ++i) {
          if (!bits::GetBit(view.validity, view.offset + local + i)) continue;
          ones += bits::GetBit(data, view.offset + local + i);
          ++valid;
        }
        if (valid) {
          state.wide.Add(static_cast<Int128>(ones));
          state.acc.count += valid;
        }
        return;
      }
      default: break;
    }
  }
  if (op == Op::FirstValue || op == Op::LastValue)
    return AccumulateValue(function, type, col, view, local, count, state);
  if (op == Op::Min || op == Op::Max) {
    const bool is_max = op == Op::Max;
    if (type.has_byte_offsets()) {
      return is_max ? AccumulateStringExtremum<true>(col, local, count, state)
                    : AccumulateStringExtremum<false>(col, local, count, state);
    }
    if (!type.is_nested()) {
      if (type == Type::Float32) {
        return is_max ? AccumulateFloatExtremum<float, true>(view, local, count, state)
                      : AccumulateFloatExtremum<float, false>(view, local, count, state);
      }
      if (type == Type::Float64) {
        return is_max ? AccumulateFloatExtremum<double, true>(view, local, count, state)
                      : AccumulateFloatExtremum<double, false>(view, local, count, state);
      }
      auto dispatch_int = [&]<class T>() {
        if (is_max) AccumulateIntExtremum<T, true>(view, local, count, state);
        else AccumulateIntExtremum<T, false>(view, local, count, state);
      };
      switch (view.kind) {
        case Vector::Int8: return dispatch_int.template operator()<int8_t>();
        case Vector::Int16: return dispatch_int.template operator()<int16_t>();
        case Vector::Integers32: case Vector::Decimal32: return dispatch_int.template operator()<int32_t>();
        case Vector::Integers: case Vector::Decimal64: return dispatch_int.template operator()<int64_t>();
        case Vector::UInt8: return dispatch_int.template operator()<uint8_t>();
        case Vector::UInt16: return dispatch_int.template operator()<uint16_t>();
        case Vector::UInt32: return dispatch_int.template operator()<uint32_t>();
        case Vector::UInt64: return dispatch_int.template operator()<uint64_t>();
        case Vector::Decimal128: return dispatch_int.template operator()<Int128>();
        default: break;
      }
    }
  }
  // Fallback for Boolean/Nested Min/Max and any remaining forms.
  for (size_t i = local; i < local + count; ++i) {
    if (view.validity && !bits::GetBit(view.validity, view.offset + i)) continue;
    if (op == Op::Min || op == Op::Max) {
      const auto cell = Read(type, col, i);
      const int cmp = Compare(type, cell, state.extremum);
      if (!state.extremum.valid || (op == Op::Min ? cmp < 0 : cmp > 0)) state.extremum = cell;
    } else {
      auto value = ReadLane(view, i);
      if (type.is_floating()) {
        const double sum = std::bit_cast<double>(state.acc.sum) + FloatValue(value, type);
        state.acc.sum = std::bit_cast<uint64_t>(sum);
      } else {
        state.wide.Add(value);
      }
    }
    ++state.acc.count;
  }
}

// Functions of the position of a row alone. The window's input may have no columns for them.
bool CountsRows(Op op) {
  return op == Op::RowNumber || op == Op::Rank || op == Op::DenseRank || op == Op::CountRows;
}

Type TypeOf(const Schema& input, const WindowFunction& function) {
  return CountsRows(function.op) ? Type::Int64 : input.fields[function.column].type;
}

// Whether the function can write one string of its input many times.
bool RepeatsText(const Schema& input, const WindowFunction& function) {
  if (!TypeOf(input, function).has_byte_offsets()) return false;
  switch (function.op) {
    case Op::Min: case Op::Max: case Op::FirstValue: case Op::LastValue: case Op::NthValue: case Op::FirstKept: case Op::QuantileDisc: return true;
    case Op::Lag: case Op::Lead: return function.ignore_nulls;
    default: return false;
  }
}

// Whether the function goes on, row by row, from what all rows before in its partition gave.
bool Accumulates(const WindowFunction& function) {
  switch (function.op) {
    case Op::Count: case Op::Sum: case Op::Avg: case Op::Min: case Op::Max: case Op::FirstValue: return !function.frame;
    // The last row of a group of peers needs no others.
    case Op::LastValue: return !function.frame && function.ignore_nulls;
    default: return false;
  }
}

// Whether the function gives the first row of the partition.
bool TakesFirstRow(const WindowFunction& function) {
  return function.op == Op::FirstValue && !function.frame && !function.ignore_nulls;
}

// Which rows a function reads whose frame ends with the last row of the partition, if the result
// follows from what all rows and those before the frame add up to. Each of them has to be exact.
enum class Rest : uint8_t {
  None,
  FromHere,  // From the current row on, or from its first peer on.
  All,
};
Rest ReadsRest(const Schema& input, const WindowFunction& function) {
  const auto* frame = function.frame.get();
  if (!frame || frame->end.kind != FrameEdge::Unbounded || frame->start.kind == FrameEdge::Offset ||
      frame->exclude != WindowFrame::Exclude::None)
    return Rest::None;
  const auto rest = frame->start.kind == FrameEdge::Unbounded ? Rest::All : Rest::FromHere;
  switch (function.op) {
    case Op::CountRows: case Op::Count: return rest;
    case Op::Sum: case Op::Avg: return TypeOf(input, function).is_floating() ? Rest::None : rest;
    // Nothing leaves an extremum again. Of two equal zeros the first one in order counts.
    case Op::Min: case Op::Max:
      return rest == Rest::All && !TypeOf(input, function).is_floating() && !TypeOf(input, function).is_nested() &&
                     !RepeatsText(input, function) ? rest : Rest::None;
    default: return Rest::None;
  }
}

// Whether a range needs what the function has added up in all rows before it.
bool NeedsBefore(const Schema& input, const WindowFunction& function) {
  return Accumulates(function) || (function.op != Op::CountRows && ReadsRest(input, function) == Rest::FromHere);
}

// What a number of rows add up to, for each function that accumulates, and their peer groups.
struct RowTotals {
  RowTotals(std::pmr::memory_resource* resource, size_t functions) : states(functions, resource) {}

  // Adds rows that follow these. All of it is exact, so any split of the rows gives the same.
  void Add(const RowTotals& next, const Schema& input, const WindowPlan& window) {
    groups += next.groups;
    for (size_t f = 0; f < states.size(); ++f) {
      const auto& function = window.functions[f];
      if (!NeedsBefore(input, function)) continue;
      auto& state = states[f];
      const auto& other = next.states[f];
      if (function.op == Op::FirstValue || function.op == Op::LastValue) {
        if (other.acc.count && (function.op == Op::LastValue || !state.acc.count)) state = other;
        continue;
      }
      state.acc.count += other.acc.count;
      state.wide.Merge(other.wide);
      if (!other.extremum.valid) continue;
      const int order = state.extremum.valid ? Compare(TypeOf(input, function), other.extremum, state.extremum) : 0;
      if (!state.extremum.valid || (function.op == Op::Min ? order < 0 : order > 0)) state.extremum = other.extremum;
    }
  }

  void Assign(const RowTotals& other) {
    std::ranges::copy(other.states, states.begin());
    groups = other.groups;
  }

  std::pmr::vector<AggregateState> states;
  size_t groups = 0;
};

// What the sort before a window adds up.
class SortedTotals : public WindowTotals {
 public:
  SortedTotals(const Schema& input, std::shared_ptr<const BoundPlan> plan)
      : all(std::pmr::get_default_resource(), plan->window->functions.size()), input_(input), plan_(std::move(plan)) {}

  void Add(const Batch& batch) override {
    const auto columns = Columns(batch);
    const size_t count = batch.num_rows();
    rows += count;
    for (size_t f = 0; f < all.states.size(); ++f) {
      const auto& function = plan_->window->functions[f];
      if (function.op == Op::CountRows || ReadsRest(input_, function) == Rest::None) continue;
      const auto type = TypeOf(input_, function);
      const auto view = ColumnVector(type, columns[function.column]);
      for (size_t row = 0; row < count; row += kSlice)
        AccumulateSlice(function, type, columns[function.column], view, row, std::min(kSlice, count - row), all.states[f]);
    }
  }

  RowTotals all;
  uint64_t rows = 0;

 private:
  static constexpr size_t kSlice = 4096;
  const Schema input_;
  const std::shared_ptr<const BoundPlan> plan_;
};

uint64_t LongestText(const Column& column, size_t rows) {
  int64_t longest = 0;
  for (size_t row = column.offset; row < column.offset + rows; ++row)
    longest = std::max(longest, StringOffset(column, row + 1) - StringOffset(column, row));
  return uint64_t(longest);
}

// The working memory that the query has left.
uint64_t MemoryLeft(const QueryBudget& budget) {
  return budget.state()->Room();
}

class WindowState {
 public:
  WindowState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
              const Input& input, const BoundPlan& plan, unsigned frame_block_bits)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(input), plan_(plan),
        spec_(*plan.window), batches_(resource_.get()), starts_(resource_.get()),
        peers_(resource_.get()), partitions_(resource_.get()), changed_(resource_.get()),
        aggregates_(spec_.functions.size(), resource_.get()), pending_(resource_.get()),
        columns_(resource_.get()), warm_(resource_.get()), result_bytes_(resource_.get()) {
    for (size_t f = plan_.schema.fields.size() - spec_.functions.size(); f < plan_.schema.fields.size(); ++f) {
      const auto type = plan_.schema.fields[f].type;
      result_bytes_.push_back(type.is_nested() ? SIZE_MAX : type.has_byte_offsets() ? type.offset_width() + 1 : ValueBitWidth(type) / 8 + 2);
    }
    if (std::ranges::any_of(spec_.functions, WindowFrames::Handles))
      frames_.emplace(resource_, budget_, input_.schema, spec_, frame_block_bits);
  }

  // Lets a batch have up to `rows` rows, for a range that has room for all of its results. Each batch takes its turn at
  // the locks of the steps after the window, and wakes threads. A text can be long, and a frame much work for each row.
  void AllowBatches(size_t rows) {
    const auto flat = [](const Field& field) { return !field.type.has_byte_offsets() && !field.type.is_nested(); };
    if (!frames_ && std::ranges::all_of(std::span(plan_.schema.fields).last(spec_.functions.size()), flat))
      batch_rows_ = std::max(rows, quantum);
  }

  InvokeResult Invoke(QueryState& query, OutputState& output) {
    if (output.stopped) return InvokeResult::Finished;
    if (!CanEmit() && !sealed_) {
      std::optional<Batch> batch;
      bool eof = false, wake_producer = false;
      {
        auto& channel = *input_.channel;
        std::lock_guard lock(channel.mutex);
        batch = channel.TakeBatch(&wake_producer);
        eof = !batch && channel.finished;
      }
      if (wake_producer) query.Wake();
      if (batch) {
        ProfileScope append(output.op);
        if (output.op) output.op->Input(batch->num_rows());
        if (batch->num_rows()) Append(query, std::move(*batch));
        return InvokeResult::Ready;
      }
      if (!eof) return InvokeResult::Waiting;
      Seal();
    }
    // The thread that returns from here goes on with a batch that it published. If that was the only
    // one, no other thread is woken, and one thread does the window and all that follows in turn.
    // So this publishes what the output has room for. A step evaluates one column of a batch.
    for (size_t batches = 0, steps = 0; batches < kBatchesInOneCall; ++steps) {
      {
        std::lock_guard lock(output.mutex);
        if (output.failed) return InvokeResult::Cancelled;
        if (output.stopped) return InvokeResult::Finished;
        const bool full = output.max_buffered > 1 ? output.Full() : output.batch.has_value();
        if (full) return batches ? InvokeResult::Ready : output.BlockProducer();
        if (sealed_ && position_ == rows_) {
          output.finished = true;
          output.Notify();
        }
      }
      if (sealed_ && position_ == rows_) {
        query.Wake();
        return InvokeResult::Finished;
      }
      if (!CanEmit() || (steps && query.ShouldYield())) return InvokeResult::Ready;
      if (batches && columns_.empty() && !RoomForMore()) return InvokeResult::Ready;
      ProfileScope emit(output.op);
      auto batch = Emit(query);
      if (!batch && in_frame_) return InvokeResult::Ready;  // The next steps may be many.
      if (!batch) continue;
      std::lock_guard lock(output.mutex);
      if (output.failed) return InvokeResult::Cancelled;
      if (output.stopped) return InvokeResult::Finished;
      Publish(output, std::move(*batch));
      ++batches;
    }
    return InvokeResult::Ready;
  }

 private:
  friend class WindowRanges;
  friend class PartitionWindows;
  friend class RowWindows;

  // The rows of the next batch.
  size_t NextRows() const {
    const size_t b = RangeIndex(starts_, position_);
    return std::min({batch_rows_, size_t(batches_[b].num_rows() - (position_ - starts_[b])), ReadyRows() - position_});
  }

  // As many of `rows` as take a quarter of the memory that is left, if each result were as large as the longest string so
  // far allows.
  size_t RowsThatFit(size_t rows) const {
    uint64_t row = 0;
    for (const auto bytes : result_bytes_)
      if (bytes != SIZE_MAX) row += bytes;
    return std::clamp<uint64_t>(MemoryLeft(*budget_) / 4 / std::max<uint64_t>(row, 1), 1, rows);
  }

  // Whether the output may get another batch before the last ones have left. A result can repeat a
  // long string in every row. So all batches of a call together may take an eighth of what is left,
  // if each were as large as the longest string so far allows. The steps that follow need memory
  // too, and so does a longer string that comes later.
  bool RoomForMore() const {
    uint64_t row = 0;
    for (const auto bytes : result_bytes_) {
      if (bytes == SIZE_MAX) return false;
      row += bytes;
    }
    return MemoryLeft(*budget_) / (8 * kBatchesInOneCall) / NextRows() >= row;
  }

  static void Publish(OutputState& output, Batch batch) {
    output.CountOutput(batch.num_rows());
    if (output.max_buffered > 1) output.PushBatch(std::move(batch));
    else output.batch = std::move(batch);
    output.Notify();
  }

  // Where a range of rows lies. Rows are numbered through the input.
  struct Place {
    size_t first = 0, stop = 0;  // The rows of the range.
    size_t start = 0;            // Where the partition of the first row starts, in the range or before it.
    size_t tail = 0;             // Where that of the last row starts, or `first` if that is before the range.
    size_t reach = 0;            // The end of the rows that functions read.
    size_t end = 0;              // The end of the input, or a row beyond the reach.
  };

  // Takes a range of rows with the batches that hold them and what their functions reach around them.
  void Assign(std::span<const Batch> batches, std::span<const size_t> starts, const Place& place,
              const SortedTotals* totals) {
    totals_ = totals;
    batches_.assign(batches.begin(), batches.end());
    starts_.assign(starts.begin(), starts.end());
    peers_.assign({place.start, place.end});
    partitions_.assign({0, 1});
    rows_ = place.end;
    position_ = measured_ = place.first;
    stop_ = place.stop;
    place_ = place;
    sealed_ = true;
    for (const auto& function : spec_.functions) {
      const auto before = place.first - place.start;
      const auto from = WindowFrames::StartFor(function, TypeOf(input_.schema, function), before);
      warm_.push_back(from < before ? place.start + from : SIZE_MAX);
    }
  }

  // Finds the partitions of the range and of the rows after it that functions read, some at a time. With `peers` it finds
  // the peer groups too, and the range must consist of whole ones. If there are `totals`, it adds up the rows of the last
  // partition for the next range. True once all rows are done.
  bool Measure(const QueryState& query, bool peers, RowTotals* totals) {
    CheckCancelled(query);
    const bool begins = measured_ == position_;
    const auto keys = std::span(spec_.keys).first(peers ? spec_.keys.size() : spec_.partition_keys);
    if (begins) {
      if (totals) {
        totals->groups = 0;
        std::ranges::fill(totals->states, AggregateState{});
      }
      peers_.clear();
      partitions_.clear();
      if (place_.start < position_) {  // The rows of the partition before the range.
        partitions_.push_back(0);
        peers_.push_back(place_.start);
      }
    }
    // Without keys that divide the rows there is nothing to find after the range.
    const auto stop = keys.empty() ? stop_ : std::max(stop_, place_.reach);
    const auto b = RangeIndex(starts_, measured_);
    const auto columns = Columns(batches_[b]);
    const auto local = measured_ - starts_[b];
    const auto count = std::min({kMeasuredRows, size_t(batches_[b].num_rows()) - local, stop - measured_});
    changed_.assign(count, 0);
    if (begins) changed_[0] = place_.start == position_ ? kPartition | kPeer : peers ? kPeer : 0;
    for (size_t k = 0; k < keys.size(); ++k) {
      const auto c = keys[k].column;
      const auto type = input_.schema.fields[c].type;
      const uint8_t mark = k < spec_.partition_keys ? kPartition | kPeer : kPeer;
      auto column = columns[c];
      column.offset += local;
      MarkChanges(type, column, count, mark, changed_.data());
      if (begins) continue;
      const auto& previous = batches_[local ? b : b - 1];
      const auto row = local ? local - 1 : previous.num_rows() - 1;
      if (Compare(type, Read(type, Columns(previous)[c], row), Read(type, column, 0))) changed_[0] |= mark;
    }
    if (begins || !keys.empty()) {
      for (size_t i = 0; i < count; ++i) {
        if (!changed_[i]) continue;
        const auto row = measured_ + i;
        if (changed_[i] & kPartition) partitions_.push_back(peers_.size());
        peers_.push_back(row);
        if (totals) totals->groups += row >= place_.tail && row < stop_;
      }
    }
    const auto from = std::max(measured_, place_.tail), to = std::min(measured_ + count, stop_);
    for (size_t f = 0; totals && from < to && f < spec_.functions.size(); ++f) {
      const auto& function = spec_.functions[f];
      if (!NeedsBefore(input_.schema, function)) continue;
      const auto type = TypeOf(input_.schema, function);
      const auto& column = columns[function.column];
      AccumulateSlice(function, type, column, ColumnVector(type, column), from - starts_[b], to - from, totals->states[f]);
    }
    measured_ += count;
    if (measured_ < stop) return false;
    partitions_.push_back(peers_.size());
    peers_.push_back(rows_);
    return true;
  }

  // Takes what the rows of the first partition before the range add up to, and turns it into the
  // same for the next range. `own` is what Measure() has added up.
  void Chain(RowTotals& before, const RowTotals& own) {
    if (place_.start < position_) {
      std::ranges::copy(before.states, aggregates_.begin());
      for (auto& state : aggregates_) {
        state.partition = place_.start;
        state.consumed = position_;
      }
      // Measure() counts the rows before the range as one group.
      groups_before_ = before.groups - 1;
    }
    if (place_.start < position_ && place_.tail == position_) before.Add(own, input_.schema, spec_);
    else before.Assign(own);
  }

  void Seal() {
    sealed_ = true;
    stop_ = rows_;
    partitions_.push_back(peer_base_ + peers_.size());
    peers_.push_back(rows_);
  }

  struct PendingColumn {
    MutableBuffer values;
    MutableBuffer validity;
    std::pmr::vector<std::optional<std::string_view>> strings;
    std::pmr::vector<Cell> cells;
    size_t count = 0;

    explicit PendingColumn(std::pmr::memory_resource* r) : strings(r), cells(r) {}

    void Reset() {
      values = {};
      validity = {};
      strings.clear();
      cells.clear();
      count = 0;
    }
  };

  static void CheckCancelled(const QueryState& query) {
    if (query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "window cancelled");
  }

  static size_t RangeIndex(std::span<const size_t> starts, size_t position) {
    return size_t(std::upper_bound(starts.begin(), starts.end(), position) - starts.begin() - 1);
  }

  size_t ReadyRows() const {
    if (sealed_) return stop_;
    if (spec_.partition_keys && partitions_.size() >= 2)
      return peers_[partitions_.back() - peer_base_];
    return 0;
  }

  bool CanEmit() const {
    if (sealed_) return position_ < stop_;
    if (position_ >= rows_ || batches_.empty()) return false;
    return emit_count_ > 0 || ReadyRows() > position_;
  }

  // All indexes use sorted global row ordinals. A partition starts at a peer boundary.
  void Append(QueryState& query, Batch batch) {
    CheckCancelled(query);
    const size_t index = batches_.size();
    starts_.push_back(rows_);
    batches_.push_back(OwnSharedBuffers(budget_, resource_.get(), std::move(batch)));
    const auto& current = batches_.back();
    const auto columns = Columns(current);
    const size_t count = current.num_rows();
    for (size_t f = 0; f < spec_.functions.size(); ++f) {
      const auto& function = spec_.functions[f];
      const auto type = plan_.schema.fields[plan_.schema.fields.size() - spec_.functions.size() + f].type;
      if (!type.has_byte_offsets()) continue;
      // Such a result is a string of the input, or the default of lag and lead.
      const auto longest = std::max<uint64_t>(LongestText(columns[function.column], count),
                                              function.fallback ? function.fallback->text.size() : 0);
      result_bytes_[f] = std::max(result_bytes_[f], longest + type.offset_width() + 1);
    }
    changed_.assign(count, 0);
    if (!rows_) changed_[0] = kPartition | kPeer;
    for (size_t k = 0; k < spec_.keys.size(); ++k) {
      const auto c = spec_.keys[k].column;
      const auto type = input_.schema.fields[c].type;
      // A row whose partition key changed starts a peer group too.
      const uint8_t mark = k < spec_.partition_keys ? kPartition | kPeer : kPeer;
      if (index) {
        const auto& previous = batches_[index - 1];
        if (Compare(type, Read(type, Columns(previous)[c], previous.num_rows() - 1), Read(type, columns[c], 0)))
          changed_[0] |= mark;
      }
      MarkChanges(type, columns[c], count, mark, changed_.data());
    }
    for (size_t row = 0; row < count; ++row, ++rows_) {
      if (changed_[row] & kPartition) partitions_.push_back(peer_base_ + peers_.size());
      if (changed_[row]) peers_.push_back(rows_);
    }
  }

  void RetireConsumed() {
    if (sealed_ || !spec_.partition_keys || batches_.empty()) return;
    const size_t live_peer = RangeIndex(peers_, position_);
    const size_t live_part = RangeIndex(partitions_, peer_base_ + live_peer);
    const size_t live_row = peers_[partitions_[live_part] - peer_base_];
    size_t drop_batches = 0;
    // Always keep batches_.back() so Append can compare its final row against the next batch.
    while (drop_batches + 1 < batches_.size() && starts_[drop_batches + 1] <= live_row) ++drop_batches;
    if (drop_batches) {
      // Clear finished partition extrema before releasing batches they may borrow from.
      for (auto& agg : aggregates_) {
        if (agg.partition < live_row) agg = {};
      }
      batches_.erase(batches_.begin(), batches_.begin() + drop_batches);
      starts_.erase(starts_.begin(), starts_.begin() + drop_batches);
    }
    const size_t drop_peers = partitions_[live_part] - peer_base_;
    if (live_part >= 1024 || drop_peers >= 4096) {
      partitions_.erase(partitions_.begin(), partitions_.begin() + live_part);
      peers_.erase(peers_.begin(), peers_.begin() + drop_peers);
      peer_base_ += drop_peers;
    }
  }

  [[gnu::always_inline]] bool AccumulateFrame(const WindowFunction& fn, Type type, AggregateState& state,
                       size_t start, size_t end, size_t& remaining,
                       size_t cur_batch, size_t cur_batch_start, size_t cur_batch_end,
                       const Column& cur_col, const Vector& cur_view) {
    if (state.partition != start) {
      state = {};
      state.partition = state.consumed = start;
    }
    if (state.consumed >= end) return true;
    // Fast path: entire needed range lies inside the current emit batch (no binary search or ColumnVector rebuild).
    if (state.consumed >= cur_batch_start && end <= cur_batch_end) {
      const size_t need = end - state.consumed;
      if (need <= remaining) {
        AccumulateSlice(fn, type, cur_col, cur_view, state.consumed - cur_batch_start, need, state);
        state.consumed = end;
        remaining -= need;
        return true;
      }
      if (!remaining) return false;
      AccumulateSlice(fn, type, cur_col, cur_view, state.consumed - cur_batch_start, remaining, state);
      state.consumed += remaining;
      remaining = 0;
      return false;
    }
    size_t b = (state.consumed >= cur_batch_start && state.consumed < cur_batch_end)
        ? cur_batch : RangeIndex(starts_, state.consumed);
    while (state.consumed < end) {
      if (!remaining) return false;
      const auto& batch = batches_[b];
      const auto& col = (b == cur_batch) ? cur_col : Columns(batch)[fn.column];
      const auto local = state.consumed - starts_[b];
      const auto count = std::min({remaining, end - state.consumed, size_t(batch.num_rows() - local)});
      const auto view = (b == cur_batch) ? cur_view : ColumnVector(type, col);
      AccumulateSlice(fn, type, col, view, local, count, state);
      state.consumed += count;
      remaining -= count;
      if (local + count == batch.num_rows()) ++b;
    }
    return true;
  }

  // Always inline, as AccumulateFrame: it runs for every peer group.
  [[gnu::always_inline]] Cell FrameValue(const WindowFunction& fn, Type output, const AggregateState& state) const {
    if (fn.op == Op::Count) return {state.acc.count};
    if (fn.op == Op::Min || fn.op == Op::Max || fn.op == Op::FirstValue || fn.op == Op::LastValue)
      return state.extremum;
    if (!state.acc.count) return {.valid = false};
    if (fn.op == Op::Avg || output == Type::Float64)
      return {FinishExtended(*fn.aggregate, state.acc, &state.wide, {})};
    Int128 sum;
    if (!state.wide.Get(output, sum)) ThrowWindowSum(fn, output);
    return {sum};
  }

  // The sum or the average of all rows without those `before` a frame that goes on to the end.
  [[gnu::always_inline]] Cell RestValue(const WindowFunction& fn, Type output, const AggregateState& all,
                                        const AggregateState& before) const {
    const auto count = all.acc.count - before.acc.count;
    if (!count) return {.valid = false};
    auto wide = all.wide;
    wide.Subtract(before.wide);
    if (fn.op == Op::Avg || output == Type::Float64) {
      auto acc = all.acc;
      acc.count = count;
      return {FinishExtended(*fn.aggregate, acc, &wide, {})};
    }
    Int128 sum;
    if (!wide.Get(output, sum)) ThrowWindowSum(fn, output);
    return {sum};
  }

  Column EmitInt64Rank(Op op, size_t count, size_t peer, size_t partition) const {
    auto values = MutableBuffer::Allocate(budget_, count * sizeof(int64_t));
    auto* out = values.data();
    size_t i = 0;
    if (op == Op::RowNumber) {
      while (i < count) {
        const size_t row = position_ + i;
        while (partition + 1 < partitions_.size() &&
               row >= peers_[partitions_[partition + 1] - peer_base_]) {
          ++partition;
        }
        const size_t start = peers_[partitions_[partition] - peer_base_];
        const size_t part_end = peers_[partitions_[partition + 1] - peer_base_];
        const size_t run = std::min(count - i, part_end - row);
        int64_t v = static_cast<int64_t>(row - start + 1);
        for (size_t k = 0; k < run; ++k, ++v) std::memcpy(out + (i + k) * sizeof(int64_t), &v, sizeof(int64_t));
        i += run;
      }
      return {std::move(values).Freeze(), {}};
    }
    while (i < count) {
      const size_t row = position_ + i;
      if (row == peers_[peer + 1]) ++peer;
      if (peer_base_ + peer == partitions_[partition + 1]) ++partition;
      const size_t start = peers_[partitions_[partition] - peer_base_];
      const size_t peer_end = peers_[peer + 1];
      const size_t run = std::min(count - i, peer_end - row);
      int64_t v = 0;
      if (op == Op::Rank) v = static_cast<int64_t>(peers_[peer] - start + 1);
      else if (op == Op::DenseRank)
        v = static_cast<int64_t>((partition ? 0 : groups_before_) + (peer_base_ + peer) - partitions_[partition] + 1);
      else v = static_cast<int64_t>(peer_end - start);
      for (size_t k = 0; k < run; ++k) std::memcpy(out + (i + k) * sizeof(int64_t), &v, sizeof(int64_t));
      i += run;
    }
    return {std::move(values).Freeze(), {}};
  }

  Column EmitNavigation(const WindowFunction& fn, Type type, size_t count, size_t partition) const {
    const bool lag = fn.op == Op::Lag;
    if (type.is_nested()) {
      size_t cur_part = partition;
      return PackCells(budget_, type, count, [&](size_t i) -> CellValue {
        const size_t row = position_ + i;
        if (i == 0 || row < peers_[partitions_[cur_part] - peer_base_]) cur_part = partition;
        while (cur_part + 1 < partitions_.size() &&
               row >= peers_[partitions_[cur_part + 1] - peer_base_]) {
          ++cur_part;
        }
        const size_t start = peers_[partitions_[cur_part] - peer_base_];
        const size_t part_end = peers_[partitions_[cur_part + 1] - peer_base_];
        if (fn.offset > (lag ? row - start : part_end - 1 - row)) return {.valid = false};
        const size_t target = static_cast<size_t>(lag ? row - fn.offset : row + fn.offset);
        const size_t b = RangeIndex(starts_, target);
        const auto& col = Columns(batches_[b])[fn.column];
        const auto local = target - starts_[b];
        if (col.validity.size() && !bits::GetBit(reinterpret_cast<const uint8_t*>(col.validity.data()),
                                                 col.offset + local)) {
          return {.valid = false};
        }
        return {.valid = true, .nested = {&col, local}};
      });
    }
    if (type.has_byte_offsets()) {
      const StringValue fallback = fn.fallback ? StringValue(fn.fallback->text) : std::nullopt;
      size_t cur_part = partition;
      size_t sb = SIZE_MAX;
      size_t sb_start = 0, sb_end = 0;
      const uint8_t* sv = nullptr;
      const char* chars = nullptr;
      const std::byte* offsets = nullptr;
      size_t col_offset = 0;
      bool wide = false;
      auto load_batch = [&](size_t target) {
        sb = RangeIndex(starts_, target);
        sb_start = starts_[sb];
        sb_end = sb_start + batches_[sb].num_rows();
        const auto& scol = Columns(batches_[sb])[fn.column];
        sv = scol.validity.size() ? reinterpret_cast<const uint8_t*>(scol.validity.data()) : nullptr;
        chars = reinterpret_cast<const char*>(scol.values.data());
        offsets = scol.offsets.data();
        col_offset = scol.offset;
        wide = scol.offset_width == 8;
      };
      auto read_off = [&](size_t idx) -> int64_t {
        if (wide) {
          int64_t v;
          std::memcpy(&v, offsets + idx * 8, 8);
          return v;
        }
        int32_t v;
        std::memcpy(&v, offsets + idx * 4, 4);
        return v;
      };
      return MakeStrings(budget_, count, type.offset_width(), [&](size_t i) -> StringValue {
        const size_t row = position_ + i;
        if (i == 0 || row < peers_[partitions_[cur_part] - peer_base_]) cur_part = partition;
        while (cur_part + 1 < partitions_.size() &&
               row >= peers_[partitions_[cur_part + 1] - peer_base_]) {
          ++cur_part;
        }
        const size_t start = peers_[partitions_[cur_part] - peer_base_];
        const size_t part_end = peers_[partitions_[cur_part + 1] - peer_base_];
        if (fn.offset > (lag ? row - start : part_end - 1 - row)) return fallback;
        const size_t target = static_cast<size_t>(lag ? row - fn.offset : row + fn.offset);
        if (sb == SIZE_MAX || target < sb_start || target >= sb_end) load_batch(target);
        const size_t idx = col_offset + (target - sb_start);
        if (sv && !bits::GetBit(sv, idx)) return std::nullopt;
        const int64_t a = read_off(idx), b = read_off(idx + 1);
        return std::string_view(chars + a, static_cast<size_t>(b - a));
      });
    }
    const size_t width = ValueBitWidth(type) / 8;
    const bool has_fallback = fn.fallback != nullptr;
    const Int128 fallback_val = has_fallback ? LiteralNumber(*fn.fallback) : 0;
    if (width == 0) {
      // Boolean navigation.
      const size_t bytes = (count + 7) / 8;
      auto values = MutableBuffer::Allocate(budget_, bytes);
      std::memset(values.data(), 0, bytes);
      MutableBuffer validity;
      size_t cur_part = partition;
      size_t sb = 0;
      for (size_t i = 0; i < count; ++i) {
        const size_t row = position_ + i;
        while (cur_part + 1 < partitions_.size() &&
               row >= peers_[partitions_[cur_part + 1] - peer_base_]) {
          ++cur_part;
        }
        const size_t start = peers_[partitions_[cur_part] - peer_base_];
        const size_t part_end = peers_[partitions_[cur_part + 1] - peer_base_];
        if (fn.offset > (lag ? row - start : part_end - 1 - row)) {
          if (!has_fallback) {
            EnsureValidity(budget_, validity, count);
            validity.data()[i >> 3] &= ~std::byte(1u << (i & 7));
          } else if (fallback_val) {
            values.data()[i >> 3] |= std::byte(1u << (i & 7));
          }
          continue;
        }
        const size_t target = static_cast<size_t>(lag ? row - fn.offset : row + fn.offset);
        if (sb >= batches_.size() || target < starts_[sb] ||
            target >= starts_[sb] + batches_[sb].num_rows()) {
          sb = RangeIndex(starts_, target);
        }
        const auto& scol = Columns(batches_[sb])[fn.column];
        const size_t local = target - starts_[sb];
        if (scol.validity.size() && !bits::GetBit(reinterpret_cast<const uint8_t*>(scol.validity.data()),
                                                  scol.offset + local)) {
          EnsureValidity(budget_, validity, count);
          validity.data()[i >> 3] &= ~std::byte(1u << (i & 7));
        } else if (bits::GetBit(reinterpret_cast<const uint8_t*>(scol.values.data()), scol.offset + local)) {
          values.data()[i >> 3] |= std::byte(1u << (i & 7));
        }
      }
      return {std::move(values).Freeze(), std::move(validity).Freeze()};
    }

    // Fixed-width scalar navigation: copy contiguous shifted runs directly from source batches.
    auto values = MutableBuffer::Allocate(budget_, count * width);
    MutableBuffer validity;
    auto fill_oob = [&](size_t dst_pos, size_t n) {
      if (!n) return;
      if (has_fallback) {
        FillFixedScalar(values.data(), width, dst_pos, n, fallback_val);
      } else {
        EnsureValidity(budget_, validity, count);
        FillBits(validity.data(), dst_pos, n, false);
        std::memset(values.data() + dst_pos * width, 0, n * width);
      }
    };
    auto copy_range = [&](size_t dst_pos, size_t t_begin, size_t n) {
      if (!n) return;
      size_t sb = RangeIndex(starts_, t_begin);
      size_t rem = n;
      size_t dst_cur = dst_pos;
      size_t t_cur = t_begin;
      while (rem) {
        const auto& batch = batches_[sb];
        const auto& scol = Columns(batch)[fn.column];
        const size_t src_local = t_cur - starts_[sb];
        const size_t sub = std::min(rem, size_t(batch.num_rows() - src_local));
        if (type.id() == TypeId::Decimal128 && scol.value_width == 4) {
          const auto* src = scol.values.data() + (scol.offset + src_local) * 4;
          auto* dst = values.data() + dst_cur * 16;
          for (size_t k = 0; k < sub; ++k) {
            int32_t v;
            std::memcpy(&v, src + k * 4, 4);
            const Int128 wide = v;
            std::memcpy(dst + k * 16, &wide, 16);
          }
        } else if (type.id() == TypeId::Decimal128 && scol.value_width == 8) {
          const auto* src = scol.values.data() + (scol.offset + src_local) * 8;
          auto* dst = values.data() + dst_cur * 16;
          for (size_t k = 0; k < sub; ++k) {
            int64_t v;
            std::memcpy(&v, src + k * 8, 8);
            const Int128 wide = v;
            std::memcpy(dst + k * 16, &wide, 16);
          }
        } else {
          std::memcpy(values.data() + dst_cur * width,
                      scol.values.data() + (scol.offset + src_local) * width, sub * width);
        }
        if (scol.validity.size()) {
          const auto* sv = reinterpret_cast<const uint8_t*>(scol.validity.data());
          const size_t sbase = scol.offset + src_local;
          for (size_t k = 0; k < sub; ++k) {
            if (!bits::GetBit(sv, sbase + k)) {
              EnsureValidity(budget_, validity, count);
              const size_t bit = dst_cur + k;
              validity.data()[bit >> 3] &= ~std::byte(1u << (bit & 7));
            }
          }
        }
        dst_cur += sub;
        t_cur += sub;
        rem -= sub;
        ++sb;
      }
    };
    size_t i = 0;
    while (i < count) {
      const size_t row = position_ + i;
      while (partition + 1 < partitions_.size() &&
             row >= peers_[partitions_[partition + 1] - peer_base_]) {
        ++partition;
      }
      const size_t start = peers_[partitions_[partition] - peer_base_];
      const size_t part_end = peers_[partitions_[partition + 1] - peer_base_];
      const size_t run = std::min(count - i, part_end - row);
      if (lag) {
        const size_t oob = (row - start < fn.offset)
            ? static_cast<size_t>(std::min<uint64_t>(run, fn.offset - (row - start))) : 0;
        fill_oob(i, oob);
        copy_range(i + oob, static_cast<size_t>(row + oob - fn.offset), run - oob);
      } else {
        const size_t in_cnt = (fn.offset < part_end - row)
            ? static_cast<size_t>(std::min<uint64_t>(run, (part_end - row) - fn.offset)) : 0;
        copy_range(i, static_cast<size_t>(row + fn.offset), in_cnt);
        fill_oob(i + in_cnt, run - in_cnt);
      }
      i += run;
    }
    return {std::move(values).Freeze(), std::move(validity).Freeze()};
  }

  void InitPending(Type type, size_t count) {
    pending_.Reset();
    pending_.count = count;
    if (type.is_nested()) {
      pending_.cells.resize(count);
    } else if (type.has_byte_offsets()) {
      pending_.strings.resize(count);
    } else {
      const size_t width = ValueBitWidth(type) / 8;
      const size_t bytes = width ? count * width : (count + 7) / 8;
      pending_.values = MutableBuffer::Allocate(budget_, bytes);
      if (!width) std::memset(pending_.values.data(), 0, bytes);
    }
  }

  // Always inline, as AccumulateFrame: it runs for every peer group.
  [[gnu::always_inline]] void FillPending(Type type, size_t pos, size_t n, const Cell& val) {
    if (type.is_nested()) {
      std::fill_n(pending_.cells.begin() + pos, n, val);
      return;
    }
    if (type.has_byte_offsets()) {
      std::fill_n(pending_.strings.begin() + pos, n, val.valid ? std::optional(val.text) : std::nullopt);
      return;
    }
    const size_t width = ValueBitWidth(type) / 8;
    if (!val.valid) {
      EnsureValidity(budget_, pending_.validity, pending_.count);
      FillBits(pending_.validity.data(), pos, n, false);
      if (width) std::memset(pending_.values.data() + pos * width, 0, n * width);
      return;
    }
    if (!width) {
      if (val.value) FillBits(pending_.values.data(), pos, n, true);
      return;
    }
    FillFixedScalar(pending_.values.data(), width, pos, n, val.value);
  }

  Column FinishPending(Type type, const QueryState& query) {
    Column result;
    if (type.is_nested()) {
      result = PackCells(budget_, type, pending_.count, [&](size_t i) {
        return CellValue{.valid = pending_.cells[i].valid, .nested = pending_.cells[i].nested};
      }, &query);
    } else if (type.has_byte_offsets()) {
      result = MakeStrings(budget_, pending_.count, type.offset_width(), [&](size_t i) -> StringValue {
        return pending_.strings[i];
      });
    } else {
      result = {std::move(pending_.values).Freeze(), std::move(pending_.validity).Freeze()};
    }
    pending_.Reset();
    return result;
  }

  // Writes how many values there are from each row or peer group on. This is EmitTotals() without its general steps for
  // each group, because most groups are one row and a count is little work.
  bool EmitCountsToEnd(const WindowFunction& fn, size_t f, size_t count, size_t b, size_t peer) {
    size_t remaining = quantum;
    auto& state = aggregates_[f];
    const auto& column = Columns(batches_[b])[fn.column];
    const auto type = input_.schema.fields[fn.column].type;
    const auto view = ColumnVector(type, column);
    const size_t begin = starts_[b], end = begin + batches_[b].num_rows();
    const auto* valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
    const auto has_value = [&](size_t row) { return !valid || bits::GetBit(valid, column.offset + row - begin); };
    const bool by_row = fn.frame->unit == WindowFrame::Unit::Rows;
    auto* out = pending_.values.data();
    while (next_cell_ < count) {
      // The group of the first row can start in an earlier batch.
      if (!AccumulateFrame(fn, type, state, 0, by_row ? position_ + next_cell_ : peers_[peer], remaining, b, begin, end, column, view))
        return false;
      auto left = static_cast<int64_t>(totals_->all.states[f].acc.count - state.acc.count);
      const auto before = left;
      while (next_cell_ < count) {
        const auto stop = by_row ? next_cell_ + 1 : std::min(count, peers_[peer + 1] - position_);
        for (; next_cell_ < stop; ++next_cell_) std::memcpy(out + next_cell_ * sizeof(left), &left, sizeof(left));
        const auto next = position_ + next_cell_;
        if (!by_row) {
          if (next < peers_[peer + 1]) break;  // The rest of the group is in the next batch.
          ++peer;
          if (state.consumed < begin) break;
        }
        for (; state.consumed < next; ++state.consumed) left -= has_value(state.consumed);
      }
      state.acc.count += static_cast<uint64_t>(before - left);
    }
    return true;
  }

  // Writes what the rows of a partition add up to until here, or with `from_here` what is left of
  // all rows from here on. False if there is more to do for the same column.
  template <bool from_here>
  bool EmitTotals(const WindowFunction& fn, size_t f, Type type, size_t count, size_t b, size_t peer, size_t partition) {
    size_t remaining = quantum;
    auto& state = aggregates_[f];
    const auto& batch = batches_[b];
    const Type in_type = input_.schema.fields[fn.column].type;
    const auto& cur_col = Columns(batch)[fn.column];
    const auto cur_view = ColumnVector(in_type, cur_col);
    const size_t cur_batch_start = starts_[b];
    const size_t cur_batch_end = cur_batch_start + batch.num_rows();
    const bool first_row = TakesFirstRow(fn);
    const bool by_row = from_here ? fn.frame->unit == WindowFrame::Unit::Rows : fn.by_row;
    while (next_cell_ < count) {
      const size_t row = position_ + next_cell_;
      if (row == peers_[peer + 1]) ++peer;
      if (peer_base_ + peer == partitions_[partition + 1]) ++partition;
      const size_t start = peers_[partitions_[partition] - peer_base_];
      // One value for all rows of the partition.
      if (first_row) peer = partitions_[partition + 1] - peer_base_ - 1;
      const size_t next = by_row ? row + 1 : peers_[peer + 1];
      const size_t end = from_here ? (by_row ? row : peers_[peer]) : first_row ? start + 1 : next;
      const auto same_frame = std::min(count - next_cell_, next - row);
      if (from_here && fn.op == Op::CountRows) {
        FillPending(type, next_cell_, same_frame, Cell{totals_->rows - end});
        next_cell_ += same_frame;
        continue;
      }
      if (!AccumulateFrame(fn, in_type, state, start, end, remaining,
                           b, cur_batch_start, cur_batch_end, cur_col, cur_view))
        return false;
      if constexpr (from_here)
        FillPending(type, next_cell_, same_frame, RestValue(fn, type, totals_->all.states[f], state));
      else
        FillPending(type, next_cell_, same_frame, FrameValue(fn, type, state));
      next_cell_ += same_frame;
    }
    return true;
  }

  std::optional<Batch> Emit(const QueryState& query) {
    in_frame_ = false;
    const size_t b = RangeIndex(starts_, position_);
    const auto& batch = batches_[b];
    const auto offset = position_ - starts_[b];
    if (emit_count_ == 0) emit_count_ = RowsThatFit(NextRows());
    const auto count = emit_count_;
    const size_t original = plan_.schema.fields.size() - spec_.functions.size();
    if (columns_.empty() && next_cell_ == 0) {
      if (spec_.pass_through.empty()) {
        auto source = Columns(batch).first(original);
        columns_.assign(source.begin(), source.end());
      } else {
        const auto source = Columns(batch);
        columns_.reserve(original);
        for (auto c : spec_.pass_through) columns_.push_back(source[c]);
      }
      for (auto& col : columns_) col.offset += offset;
    }
    // Finish at most one output column and scan at most one input quantum.
    // Earlier packed columns stay private while a frame is incomplete.
    const size_t f = columns_.size() - original;
    const auto& fn = spec_.functions[f];
    const auto type = plan_.schema.fields[original + f].type;
    const auto rest = totals_ ? ReadsRest(input_.schema, fn) : Rest::None;
    if (rest == Rest::All) {
      InitPending(type, count);
      FillPending(type, 0, count, fn.op == Op::CountRows ? Cell{totals_->rows} : FrameValue(fn, type, totals_->all.states[f]));
      columns_.push_back(FinishPending(type, query));
      return Finish(count);
    }
    if (rest == Rest::None && WindowFrames::Handles(fn)) {
      const SortedInput rows{batches_, starts_, peers_, partitions_, peer_base_};
      if (!warm_.empty() && warm_[f] < position_) {
        const auto before = std::min(quantum, position_ - warm_[f]);
        frames_->Evaluate(f, type, rows, warm_[f], before, query);
        warm_[f] = warm_[f] + before == position_ ? SIZE_MAX : warm_[f] + before;
        return {};
      }
      columns_.push_back(frames_->Evaluate(f, type, rows, position_, count, query));
      return Finish(count);
    }
    size_t peer = RangeIndex(peers_, position_ + next_cell_);
    size_t partition = RangeIndex(partitions_, peer_base_ + peer);
    if (CountsRows(fn.op) && rest == Rest::None) {
      columns_.push_back(EmitInt64Rank(fn.op, count, peer, partition));
    } else if (fn.op == Op::Lag || fn.op == Op::Lead) {
      columns_.push_back(EmitNavigation(fn, type, count, partition));
    } else {
      if (next_cell_ == 0) InitPending(type, count);
      const bool complete = rest == Rest::None    ? EmitTotals<false>(fn, f, type, count, b, peer, partition)
                            : fn.op == Op::Count ? EmitCountsToEnd(fn, f, count, b, peer)
                                                 : EmitTotals<true>(fn, f, type, count, b, peer, partition);
      if (!complete) {
        in_frame_ = true;
        return {};
      }
      columns_.push_back(FinishPending(type, query));
      next_cell_ = 0;
    }
    return Finish(count);
  }

  // A batch once every column has its next `count` rows.
  std::optional<Batch> Finish(size_t count) {
    if (columns_.size() < plan_.schema.fields.size()) return {};
    auto result = MakeSinkBatch(budget_, plan_.schema, count, columns_);
    columns_.clear();
    emit_count_ = 0;
    position_ += count;
    RetireConsumed();
    return result;
  }

  static constexpr size_t quantum = 4096;
  size_t batch_rows_ = quantum;
  static constexpr size_t kMeasuredRows = 32768;  // In one step of Measure().
  static constexpr size_t kBatchesInOneCall = 32;  // Of `quantum` rows, by Invoke().
  // Bits of changed_: the row starts a peer group, and it starts a partition.
  static constexpr uint8_t kPeer = 1, kPartition = 2;
  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  const Input& input_;
  const BoundPlan& plan_;
  const WindowPlan& spec_;
  std::pmr::vector<Batch> batches_;
  std::pmr::vector<size_t> starts_, peers_, partitions_;
  size_t peer_base_ = 0;
  // For a range of rows, how far Measure() is, and the peer groups before it that it does not know.
  size_t measured_ = 0, groups_before_ = 0;
  Place place_;
  const SortedTotals* totals_ = nullptr;  // Of all rows, for a range of a window without partitions.
  std::pmr::vector<uint8_t> changed_;
  std::pmr::vector<AggregateState> aggregates_;
  std::optional<WindowFrames> frames_;
  PendingColumn pending_;
  std::pmr::vector<Column> columns_;
  std::pmr::vector<size_t> warm_;  // For a range of rows, where each function starts before it.
  // For each function, the most that one row of its result takes. SIZE_MAX if that is not known.
  std::pmr::vector<uint64_t> result_bytes_;
  size_t rows_ = 0, position_ = 0, next_cell_ = 0, emit_count_ = 0;
  size_t stop_ = 0;  // Where the output ends, once that is known.
  bool sealed_ = false;
  bool in_frame_ = false;  // Whether Emit() used up its rows before it had added up a frame.
};

// Contexts evaluate ranges of a window's input at the same time, and the results leave in order.
class WindowRanges {
 public:
  WindowRanges(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const Input& input,
               const BoundPlan& plan, size_t contexts, size_t chunk, unsigned frame_block_bits, uint64_t range_bytes,
               const char* span)
      : resource_(std::move(resource)), budget_(std::move(budget)), input_(input), plan_(plan),
        chunk_(chunk), frame_block_bits_(frame_block_bits), range_bytes_(range_bytes), span_(span),
        jobs_(resource_.get()), done_(resource_.get()) {
    jobs_.reserve(contexts);
    done_.reserve(contexts);
    for (size_t i = 0; i < contexts; ++i) {
      jobs_.emplace_back(resource_.get());
      done_.emplace_back(resource_.get());
    }
  }
  virtual ~WindowRanges() = default;

  // The working memory for one range, without its text.
  static uint64_t RangeBytes(uint64_t limit, const Input& input, const BoundPlan& plan, size_t chunk) {
    // Leave room for each context to retain two input chunks and their
    // results, plus growing peer and partition indexes. In particular a
    // narrow sort input can feed many wide window columns.
    WorkingBound range(limit);
    for (const auto* schema : {&input.schema, &plan.schema}) {
      for (const auto& field : schema->fields) {
        range.Add(chunk, 2 * ((field.type.has_byte_offsets() ? field.type.offset_width() : ValueBitWidth(field.type) / 8) + 1));
        range.Add(2 * (chunk / WindowState::quantum + 2), sizeof(Column));
      }
    }
    range.Add(chunk, 2 * (8 * sizeof(size_t) + 1));
    range.Add(plan.window->functions.size(), sizeof(AggregateState));
    WindowFrames::AddWorking(range, *plan.window);
    return std::max<uint64_t>(32U << 20, range.bytes());
  }

  virtual InvokeResult Invoke(QueryState& query, OutputState& output, size_t index) {
    if (output.stopped) return InvokeResult::Finished;
    auto& job = jobs_[index];
    if (job.leaving) return HandOver(query, output, job);
    if (!job.state) {
      if (const auto ended = PublishBlocked(query, output)) return *ended;
      return Claim(query, output, job);
    }
    if (Prepare(query, job)) return InvokeResult::Ready;
    if (job.at_once && blocked_.load()) {
      const auto published = PublishDone(query, output);
      if (published != InvokeResult::Ready) return published;
    }
    {
      ProfileScope work(output.op, span_);
      if (job.state->CanEmit())
        if (auto batch = job.state->Emit(query)) {
          job.ready_rows += batch->num_rows();
          job.ready.push_back(std::move(*batch));
        }
      if (!job.state->CanEmit()) job.state.reset();
      else if (!job.at_once && job.ready_rows < job.rows) return InvokeResult::Ready;
    }
    return HandOver(query, output, job);
  }

 protected:
  // The range that a context works on. Only that context touches it.
  struct Job {
    explicit Job(BudgetResource* resource) : input(resource), ready(resource) {}
    std::pmr::vector<Batch> input;  // What the state has not got yet, from `taken` on.
    size_t taken = 0;
    uint64_t promised = 0;
    std::optional<WindowState> state;
    std::pmr::vector<Batch> ready;
    size_t ordinal = 0;
    // Results leave batch by batch, not after the whole range. That is for short memory: it needs
    // less, and wakes the consumer more often.
    bool at_once = false;
    // Otherwise they leave after so many rows. The consumer of a large range need not wait for its end.
    size_t rows = SIZE_MAX, ready_rows = 0;
    bool prepared = false, serial = false, last = false;
    // Whether the results are on their way out, and the next one. Only for output that needs no order.
    bool leaving = false;
    size_t next = 0;
  };

  uint64_t Room() const { return MemoryLeft(*budget_); }

  // The text that a batch brings to a range of `rows` rows: its own, and what functions write
  // from it. Some can repeat its longest string in every row.
  uint64_t TextBytes(const Batch& batch, size_t rows) const {
    WorkingBound bytes(budget_->state()->limit);
    const auto columns = Columns(batch);
    const auto all = [&](const Column& c) {
      return uint64_t(StringOffset(c, c.offset + batch.num_rows()) - StringOffset(c, c.offset));
    };
    for (size_t c = 0; c < columns.size(); ++c)
      if (input_.schema.fields[c].type.has_byte_offsets()) bytes.Add(all(columns[c]));
    for (const auto& function : plan_.window->functions) {
      if (!TypeOf(input_.schema, function).has_byte_offsets()) continue;
      const auto& column = columns[function.column];
      if (RepeatsText(input_.schema, function)) {
        bytes.Add(rows, LongestText(column, batch.num_rows()));
      } else if (function.op == Op::Lag || function.op == Op::Lead) {
        bytes.Add(all(column));
      }
      if (function.fallback) bytes.Add(rows, function.fallback->text.size());
    }
    return bytes.bytes();
  }

  // Takes input for a context that has no range.
  virtual InvokeResult Claim(QueryState& query, OutputState& output, Job& job) = 0;

  // Does one step of the work on a range that comes before its functions. False if all is done.
  virtual bool Prepare(QueryState&, Job&) { return false; }

  // Any context without a range can publish what waited for room. Null if it can go on after that.
  std::optional<InvokeResult> PublishBlocked(QueryState& query, OutputState& output) {
    if (!blocked_.load()) return {};
    const auto published = PublishDone(query, output);
    if (published == InvokeResult::Ready || published == InvokeResult::OutputBlocked) return {};
    return published;
  }

  // Hands over the results so far. The range is complete once it has no state.
  InvokeResult HandOver(QueryState& query, OutputState& output, Job& job) {
    if (!output.ordered_output) return PublishAtOnce(query, output, job);
    {
      std::lock_guard lock(publish_mutex_);
      auto& done = done_[job.ordinal % done_.size()];
      if (done.ready.empty()) done.ready.swap(job.ready);
      else std::ranges::move(job.ready, std::back_inserter(done.ready));
      job.ready.clear();
      job.ready_rows = 0;
      if (!job.state) {
        done.last = std::exchange(job.last, false);
        done.complete = true;
      }
    }
    const auto published = PublishDone(query, output);
    return published == InvokeResult::OutputBlocked ? InvokeResult::Ready : published;
  }

  // If nobody needs the rows in order, a range does not wait for those before it. What the output has no room for stays
  // with its context.
  InvokeResult PublishAtOnce(QueryState& query, OutputState& output, Job& job) {
    {
      std::lock_guard lock(output.mutex);
      if (output.failed) return InvokeResult::Cancelled;
      if (output.stopped) return InvokeResult::Finished;
      while (job.next < job.ready.size() && !output.Full()) WindowState::Publish(output, std::move(job.ready[job.next++]));
      job.leaving = job.next < job.ready.size();
      if (job.leaving) return output.BlockProducer();
    }
    job.ready.clear();
    job.next = job.ready_rows = 0;
    if (job.state) return InvokeResult::Ready;
    {
      std::lock_guard lock(publish_mutex_);
      if (std::exchange(job.last, false)) ranges_ = job.ordinal + 1;
      if (published_.fetch_add(1) + 1 == ranges_) {
        std::lock_guard output_lock(output.mutex);
        output.finished = true;
        output.Notify();
      }
    }
    if (waiting_.exchange(false)) query.Wake();
    return InvokeResult::Ready;
  }

  // The output of a range until all earlier output is visible. The context that finished a range
  // goes on with another one.
  struct Done {
    explicit Done(BudgetResource* resource) : ready(resource) {}
    std::pmr::vector<Batch> ready;
    size_t next = 0;
    bool complete = false, last = false;
  };

  // Publishes the finished ranges that are next in order, as far as the output has room.
  InvokeResult PublishDone(QueryState& query, OutputState& output) {
    bool advanced = false, full = false;
    {
      std::lock_guard lock(publish_mutex_);
      for (auto range = published_.load(std::memory_order_relaxed); !full; ++range) {
        auto& done = done_[range % done_.size()];
        if (!done.complete && done.ready.empty()) break;
        {
          std::lock_guard output_lock(output.mutex);
          if (output.failed) return InvokeResult::Cancelled;
          if (output.stopped) return InvokeResult::Finished;
          while (done.next < done.ready.size() && !output.Full())
            WindowState::Publish(output, std::move(done.ready[done.next++]));
          if (done.next < done.ready.size()) {
            // First the flag: the consumer can take a batch and wake a context right after this.
            blocked_.store(true);
            output.BlockProducer();
            full = true;
            break;
          }
          if (done.last) {
            output.finished = true;
            output.Notify();
          }
        }
        done.ready.clear();
        done.next = 0;
        if (!done.complete) break;
        done.complete = false;
        published_.store(range + 1);
        advanced = true;
      }
      if (!full) blocked_.store(false);
    }
    if (advanced && waiting_.exchange(false)) query.Wake();
    return full ? InvokeResult::OutputBlocked : InvokeResult::Ready;
  }

  // Whether `ranges` ranges are published. If not, the context that publishes the next one
  // wakes the query. Each side writes its value before it reads the other's, so one of them
  // sees the other.
  bool WaitFor(size_t ranges) {
    if (published_.load() >= ranges) return true;
    waiting_.store(true);
    return published_.load() >= ranges;
  }

  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  const Input& input_;
  const BoundPlan& plan_;
  const size_t chunk_;
  const unsigned frame_block_bits_;
  const uint64_t range_bytes_;
  const char* const span_;  // What the profile calls the work on a range.
  std::pmr::vector<Job> jobs_;
  // The input channel's mutex protects these flags. Only the context that claimed the
  // splitter touches what is kept between ranges.
  bool splitting_ = false, closed_ = false;
  size_t issued_ = 0;

  std::atomic<size_t> published_{0};  // How many ranges are complete. In order, unless the output needs none.

 private:
  std::mutex publish_mutex_;
  std::pmr::vector<Done> done_;  // By ordinal. The mutex protects them.
  size_t ranges_ = 0;            // How many there are, once the last one is complete.
  // Set while finished output waits for room, and while a context waits for `published_`.
  std::atomic<bool> blocked_{false}, waiting_{false};
};

// A sorted batch can end partway through a partition. Keep that suffix
// for the next range. Every other partition in the range is complete, so
// the usual evaluator can run independently, even for lag and lead. A
// partition that fills several batches makes a large range.
class PartitionWindows : public WindowRanges {
 public:
  PartitionWindows(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const Input& input,
                   const BoundPlan& plan, size_t contexts, size_t chunk, unsigned frame_block_bits, uint64_t range_bytes)
      : WindowRanges(std::move(resource), std::move(budget), input, plan, contexts, chunk, frame_block_bits, range_bytes,
                     "Window.Partition"),
        tail_(resource_.get()), row_bytes_(RowBytes(plan)), state_bytes_(StateBytes(plan)),
        repeats_(std::ranges::any_of(plan.window->functions,
                                     [&](const auto& function) { return RepeatsText(input.schema, function); })) {}

  // Whether the ranges of all contexts fit. Nothing is allocated before that is known. A query
  // that can spill has other operators that take memory until little is left, so the ranges may
  // use an eighth of the limit there.
  static bool Fits(uint64_t limit, bool spill, size_t contexts, uint64_t range_bytes) {
    const auto share = limit / contexts;
    return share >= OfDefaultLimit(64 << 20) && !(spill && range_bytes > share / 8);
  }

  InvokeResult Invoke(QueryState& query, OutputState& output, size_t index) override {
    auto& job = jobs_[index];
    if (!job.serial || output.stopped) return WindowRanges::Invoke(query, output, index);
    if (!job.state) {
      if (const auto ended = PublishBlocked(query, output)) return *ended;
      if (!WaitFor(job.ordinal)) return InvokeResult::Waiting;
      ProfileScope work(output.op);
      job.state.emplace(resource_, budget_, input_, plan_, frame_block_bits_);
      return InvokeResult::Ready;
    }
    if (Prepare(query, job)) return InvokeResult::Ready;
    const auto result = job.state->Invoke(query, output);
    if (result == InvokeResult::Finished) {
      job.state.reset();
      job.serial = false;
    }
    return result;
  }

 private:
  size_t LastPartition(const Batch& batch) const {
    const auto columns = Columns(batch);
    const auto& spec = *plan_.window;
    const size_t last = batch.num_rows() - 1;
    size_t low = 0, high = last;
    while (low < high) {
      const size_t mid = low + (high - low) / 2;
      bool equal = true;
      for (size_t k = 0; k < spec.partition_keys; ++k) {
        const auto c = spec.keys[k].column;
        const auto type = input_.schema.fields[c].type;
        if (Compare(type, Read(type, columns[c], mid), Read(type, columns[c], last))) {
          equal = false;
          break;
        }
      }
      if (equal) high = mid;
      else low = mid + 1;
    }
    return low;
  }

  // Whether the last row of `before` is in the partition of the first row of `batch`.
  bool GoesOn(const Batch& before, const Batch& batch) const {
    const auto keys = std::span(plan_.window->keys).first(plan_.window->partition_keys);
    return std::ranges::none_of(keys, [&](const auto& key) {
      const auto type = input_.schema.fields[key.column].type;
      return Compare(type, Read(type, Columns(before)[key.column], before.num_rows() - 1),
                     Read(type, Columns(batch)[key.column], 0));
    });
  }

  InvokeResult Claim(QueryState& query, OutputState& output, Job& job) override {
    promised_ -= std::exchange(job.promised, 0);
    auto& source = *input_.channel;
    if (source.internal_sink && !source.has_batch.load(std::memory_order_acquire) && !source.finished)
      return InvokeResult::Waiting;
    std::optional<Batch> batch;
    bool wake = false;
    {
      std::lock_guard lock(source.mutex);
      if (splitting_ || closed_) return InvokeResult::Waiting;
      // At most one range for each context is unpublished, so that memory stays bounded.
      if (issued_ >= jobs_.size() && !WaitFor(issued_ - jobs_.size() + 1)) return InvokeResult::Waiting;
      batch = source.TakeBatch(&wake);
      if (!batch && !source.finished) return InvokeResult::Waiting;
      splitting_ = true;
    }
    ProfileScope work(output.op);
    if (batch && output.op) output.op->Input(batch->num_rows());
    bool issued = !batch;
    if (batch && batch->num_rows()) {
      const auto promise = Promise(*batch);
      const auto last = promise ? LastPartition(*batch) : 0;
      // A range has some rows, and only whole partitions. Until then it takes the next batch too.
      const bool more = tail_rows_ + last < std::max<size_t>(1, chunk_ / 4) ||
          (!last && GoesOn(tail_.back(), *batch));
      if (!promise || (more && repeats_ && !tail_.empty())) {
        // If a function can write a long string for each row, nobody knows what more rows need.
        // That, or too little memory, hands this and all remaining input to one context.
        job.serial = issued = true;
        Collect(std::move(*batch));
        TakeTail(job);
      } else if (more) {
        Collect(std::move(*batch));
      } else {
        issued = true;
        if (last) {
          const auto columns = Columns(*batch);
          std::pmr::vector<Column> suffix(columns.begin(), columns.end(), resource_.get());
          for (auto& column : suffix) column.offset += last;
          auto next = MakeSinkBatch(budget_, input_.schema, batch->num_rows() - last, suffix);
          tail_.push_back(MakeSinkBatch(budget_, input_.schema, last, columns));
          tail_rows_ += last;
          batch.emplace(std::move(next));
        }
        promised_ += job.promised = *promise;
        job.rows = tail_rows_ > 2 * chunk_ ? kRows : SIZE_MAX;
        TakeTail(job);
        Collect(std::move(*batch));
      }
    } else if (issued) {
      job.last = true;
      job.rows = kRows;
      TakeTail(job);
    }
    if (issued) job.ordinal = issued_++;
    {
      std::lock_guard lock(source.mutex);
      closed_ = job.serial || job.last;
      splitting_ = false;
      wake |= issued && !closed_ && (source.batch.has_value() || source.finished);
    }
    if (wake) query.Wake();
    if (!issued || job.serial) return InvokeResult::Ready;
    // Input without rows still has to end.
    if (job.input.empty()) return HandOver(query, output, job);
    job.state.emplace(resource_, budget_, input_, plan_, frame_block_bits_);
    job.state->AllowBatches(chunk_);
    (void)Prepare(query, job);
    return InvokeResult::Ready;
  }

  // Gives a range its input, a batch at a time.
  bool Prepare(QueryState& query, Job& job) override {
    if (job.input.empty()) return false;
    do {
      job.state->Append(query, std::move(job.input[job.taken]));
      if (++job.taken < job.input.size()) continue;
      job.input.clear();
      job.taken = 0;
      if (!job.serial) job.state->Seal();
      break;
    } while (!query.ShouldYield());
    return true;
  }

  // Of a range with a large partition. Each time they leave, all threads wake, although a cheap step after the window is
  // done with them in microseconds.
  static constexpr size_t kRows = 262144;

  // What a range with this batch and those before it needs beyond what each range has anyway. Null
  // if that is not there, or not enough for the ranges of all contexts besides it.
  std::optional<uint64_t> Promise(const Batch& batch) const {
    const size_t rows = tail_rows_ + batch.num_rows(), usual = 2 * chunk_;
    auto text = TextBytes(batch, repeats_ ? rows : batch.num_rows());
    text += repeats_ && !tail_.empty() ? TextBytes(tail_.back(), rows) : tail_text_;
    uint64_t more = 0;
    if (rows > usual) {
      const auto extra = uint64_t(double(text) * double(rows - usual) / double(rows));
      more = (rows - usual) * row_bytes_ + rows * state_bytes_ + extra;
      text -= extra;
    }
    const auto taken = promised_.load(std::memory_order_relaxed) + more, room = Room();
    if (room < taken || (room - taken) / jobs_.size() < range_bytes_ + text) return {};
    return more;
  }

  void Collect(Batch batch) {
    tail_rows_ += batch.num_rows();
    if (!repeats_) tail_text_ += TextBytes(batch, batch.num_rows());
    tail_.push_back(std::move(batch));
  }

  void TakeTail(Job& job) {
    job.input.swap(tail_);
    tail_rows_ = tail_text_ = 0;
  }

  // The results of a row, and its share of the indexes of partitions and peers while they grow.
  static uint64_t RowBytes(const BoundPlan& plan) {
    uint64_t bytes = 4 * sizeof(size_t);
    for (const auto& field : std::span(plan.schema.fields).last(plan.window->functions.size()))
      bytes += (field.type.has_byte_offsets() ? field.type.offset_width() : ValueBitWidth(field.type) / 8) + 1;
    return bytes;
  }

  // What the functions keep for each row of a partition until its last result.
  static uint64_t StateBytes(const BoundPlan& plan) {
    uint64_t bytes = 0;
    for (const auto& function : plan.window->functions) bytes += WindowFrames::BytesPerRow(function);
    return bytes;
  }

  // The rows that are in no range yet, and the text that they bring to one.
  std::pmr::vector<Batch> tail_;
  size_t tail_rows_ = 0;
  uint64_t tail_text_ = 0;
  const uint64_t row_bytes_, state_bytes_;
  const bool repeats_;
  std::atomic<uint64_t> promised_{0};
};

// Ranges of rows, wherever partitions start. The rows before and after a range that its functions
// reach come with it, as references to the batches that hold them.
//
// A running total also needs what the rows before the range add up to that are in the partition of
// its first row. Each context first adds up the last partition of its own range, as far as it goes,
// and then the totals pass from range to range in order. A range whose turn has not come is parked,
// so that its context can go on with another one.
class RowWindows : public WindowRanges {
 public:
  // What the functions of a window need besides the rows of a range.
  struct Needs {
    RowReach reach;
    bool totals = false;  // Of the rows before it in its first partition, or the number of their groups.
    bool peers = false;   // Whole groups of rows with equal keys, so ranges end where a group does.
  };

  RowWindows(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const Input& input,
             const BoundPlan& plan, size_t contexts, size_t chunk, unsigned frame_block_bits, uint64_t range_bytes,
             Needs needs)
      : WindowRanges(std::move(resource), std::move(budget), input, plan, contexts, chunk, frame_block_bits, range_bytes,
                     "Window.Rows"),
        needs_(needs), partitioned_(plan.window->partition_keys > 0),
        reach_{needs.reach.before, std::max<size_t>(needs.reach.after, needs.peers)}, rows_(chunk),
        need_(range_bytes), held_(resource_.get()), starts_(resource_.get()),
        before_(resource_.get(), plan.window->functions.size()), chain_(resource_.get()) {
    if (!needs_.totals) return;
    chain_.reserve(contexts);
    for (size_t i = 0; i < contexts; ++i) chain_.emplace_back(resource_.get(), plan.window->functions.size());
  }

  // How many contexts get a range. More of them could never be open at once within the limit, and
  // even the empty slots of many contexts would not fit a small one.
  static size_t Slots(uint64_t limit, size_t contexts, uint64_t range_bytes) {
    return std::clamp<uint64_t>(limit / range_bytes, 1, contexts);
  }

  InvokeResult Invoke(QueryState& query, OutputState& output, size_t index) override {
    if (index < jobs_.size()) return WindowRanges::Invoke(query, output, index);
    if (output.stopped) return InvokeResult::Finished;
    // Without a slot a context can still publish what waited for room.
    return PublishBlocked(query, output).value_or(InvokeResult::Waiting);
  }

  // The rows of a range. Where functions start far before it, it has more rows, so that they do
  // not evaluate most of them twice.
  static size_t RangeRows(RowReach reach, size_t chunk) { return chunk * (1 + reach.before / chunk); }

  // Null if a function needs all rows, or more than `limit` rows on one side of a range. Those
  // would have to be evaluated or read again for every range.
  static std::optional<Needs> Find(const Schema& input, const WindowPlan& window, size_t limit, bool totals_known) {
    Needs all;
    for (const auto& function : window.functions) {
      const auto type = TypeOf(input, function);
      // This class cannot hand over to one thread when a range turns out to repeat a long string.
      // Nested values never get here: MakeWindowPipeline() lets only flat columns run on ranges, so
      // totals hold no value that points into a batch.
      if (RepeatsText(input, function)) return {};
      if (function.op == Op::Rank || function.op == Op::DenseRank || (function.op == Op::CountRows && !function.frame)) {
        all.peers = true;
        all.totals |= function.op == Op::DenseRank;
      } else if (Accumulates(function)) {
        // The order of additions decides the last bits of a floating-point sum.
        if (type.is_floating() && (function.op == Op::Sum || function.op == Op::Avg)) return {};
        all.totals = true;
        all.peers |= !function.by_row && !TakesFirstRow(function);
      } else if (const auto rest = totals_known ? ReadsRest(input, function) : Rest::None; rest != Rest::None) {
        all.totals |= NeedsBefore(input, function);
        all.peers |= rest == Rest::FromHere && function.frame->unit != WindowFrame::Unit::Rows;
      } else if (function.op == Op::LastValue && !function.frame) {
        all.peers = true;
      } else {
        const auto reach = WindowFrames::Reach(function, type, limit);
        if (!reach) return {};
        all.reach = {std::max(all.reach.before, reach->before), std::max(all.reach.after, reach->after)};
      }
    }
    // Without an order all rows of a partition are one group.
    if (all.peers && window.keys.size() == window.partition_keys) return {};
    return all;
  }

 private:
  // A place in the chain of totals, by ordinal. Without running totals there is no chain.
  struct Link {
    Link(BudgetResource* resource, size_t functions) : totals(resource, functions) {}
    RowTotals totals;
    bool known = false;
    std::optional<WindowState> parked;
    size_t ordinal = 0;  // Of the parked range.
    bool last = false, at_once = false;
  };

  InvokeResult Claim(QueryState& query, OutputState& output, Job& job) override {
    if (Unpark(job)) return InvokeResult::Ready;
    auto& source = *input_.channel;
    std::optional<Batch> batch;
    bool wake = false;
    {
      std::lock_guard lock(source.mutex);
      if (splitting_ || closed_) return InvokeResult::Waiting;
      // At most one range for each context is unpublished, and only one while memory is short.
      const auto most = std::clamp<size_t>(Room() / need_, 1, jobs_.size());
      if (issued_ >= most && !WaitFor(issued_ - most + 1)) return InvokeResult::Waiting;
      // A parked range that has its totals now goes first, if the next one needs its place.
      if (Occupied(issued_)) return InvokeResult::Ready;
      if (!Arrived()) {
        batch = source.TakeBatch(&wake);
        if (!batch && !source.finished) return InvokeResult::Waiting;
        ended_ = !batch;
      }
      splitting_ = true;
    }
    ProfileScope work(output.op);
    if (batch && batch->num_rows()) {
      if (output.op) output.op->Input(batch->num_rows());
      starts_.push_back(received_);
      received_ += batch->num_rows();
      held_.push_back(OwnSharedBuffers(budget_, resource_.get(), std::move(*batch)));
      Wait(held_.back());
    }
    Settle();
    const auto first = next_;
    if (Arrived()) {
      const auto want = Wanted();
      auto stop = std::min(first + want, settled_);
      const auto& keys = plan_.window->keys;
      if (needs_.peers && stop < received_) stop = GroupStart(first, stop, keys);
      if (stop == first && stop < received_) {
        // One group fills the range, so it needs more rows, perhaps of those that are there.
        least_ = first + want < settled_ ? 2 * want : settled_ + 1 - first;
        if (rows_ <= least_) rows_ += chunk_;
      } else {
        next_ = stop;
        job.ordinal = issued_++;
        job.last = ended_ && next_ == received_;
        if (first < next_) {
          WindowState::Place place{.first = first, .stop = next_, .start = 0, .tail = first,
                                   .reach = std::min(next_ + reach_.after, received_), .end = received_};
          if (partitioned_) {
            const auto parts = std::span(keys).first(plan_.window->partition_keys);
            // The batch with the row before the range is still there: Release() went up to an earlier one.
            place.start = first && GroupStart(first - 1, first, parts) < first ? partition_ : first;
            place.tail = GroupStart(first, next_ - 1, parts);
            partition_ = place.tail > first ? place.tail : place.start;
          }
          Release(std::max(place.start, first - std::min(first, reach_.before)));
          const auto held = size_t(std::ranges::lower_bound(starts_, next_ + reach_.after) - starts_.begin());
          job.state.emplace(resource_, budget_, input_, plan_, frame_block_bits_);
          job.state->Assign(std::span(held_).first(held), std::span(starts_).first(held), place,
                            static_cast<const SortedTotals*>(input_.channel->totals.get()));
          uint64_t bytes = range_bytes_ * (rows_ / chunk_);
          for (const auto& one : std::span(held_).first(held)) bytes += TextBytes(one, one.num_rows());
          need_ = std::max(need_, bytes);
          job.at_once = Room() / 2 < need_;
          if (!job.at_once) job.state->AllowBatches(chunk_);
          job.prepared = !needs_.totals && !needs_.peers && !partitioned_;
        }
        rows_ = chunk_;
        least_ = 1;
        waiting_bytes_ = waiting_rows_ = 0;
        for (size_t b = 0; b < held_.size(); ++b)
          if (starts_[b] + held_[b].num_rows() > next_) Wait(held_[b]);
        if (job.last) Release(received_);
      }
    }
    const bool issued = job.state || job.last;
    {
      std::lock_guard lock(source.mutex);
      closed_ = job.last;
      splitting_ = false;
      wake |= !closed_ && (source.batch.has_value() || source.finished || Arrived());
    }
    if (wake) query.Wake();
    // Input without rows still has to end.
    return issued && !job.state ? HandOver(query, output, job) : InvokeResult::Ready;
  }

  bool Prepare(QueryState& query, Job& job) override {
    if (job.prepared) return false;
    // No other range uses this place yet. The ranges after this one cannot leave without its totals, and each context has
    // at most one range. So the next one with this place is only taken when this one has been measured.
    auto* totals = needs_.totals ? &chain_[job.ordinal % chain_.size()].totals : nullptr;
    job.prepared = job.state->Measure(query, needs_.peers, totals);
    if (job.prepared && totals) Chain(query, job);
    return true;
  }

  // Whether the next range has all rows that it needs.
  bool Arrived() const { return ended_ || settled_ >= next_ + (Heavy() ? least_ : rows_); }

  // Finds the rows for which all rows after them that functions read are there. Those can be many, such as for
  // lead(x, 1000), but they end with the partition.
  void Settle() {
    settled_ = ended_ ? received_ : std::max(settled_, received_ - std::min(received_, reach_.after));
    if (partitioned_ && settled_ < received_)
      settled_ = GroupStart(settled_, received_ - 1, std::span(plan_.window->keys).first(plan_.window->partition_keys));
  }

  // Whether the rows that are in no range yet take much of the memory. Then a range goes ahead with
  // some of those that are there. Its functions can write as much text again as it has. The sort
  // before the window can have left little, and it fails if no other row of its output fits.
  bool Heavy() const { return waiting_bytes_ > HeavyBytes(); }
  uint64_t HeavyBytes() const { return std::min(budget_->state()->limit / 16, Room() / 4); }
  size_t Wanted() const {
    if (!Heavy()) return rows_;
    return std::clamp<size_t>(size_t(double(waiting_rows_) * double(HeavyBytes()) / double(waiting_bytes_)), least_,
                              std::max(least_, rows_));
  }

  void Wait(const Batch& batch) {
    uint64_t row = 0;
    for (const auto& field : input_.schema.fields)
      row += field.type.has_byte_offsets() ? field.type.offset_width() : (ValueBitWidth(field.type) + 7) / 8;
    waiting_rows_ += batch.num_rows();
    waiting_bytes_ += batch.num_rows() * row + TextBytes(batch, batch.num_rows());
  }

  // Where the rows with the same keys as `row` start, or `first` if that is before it. They are sorted.
  size_t GroupStart(size_t first, size_t row, std::span<const BoundPlan::OrderKey> keys) const {
    const auto same = [&](size_t other) {
      const auto place = [&](size_t r) {
        const auto b = size_t(std::ranges::upper_bound(starts_, r) - starts_.begin()) - 1;
        return std::pair{Columns(held_[b]), r - starts_[b]};
      };
      const auto [columns, at] = place(row);
      const auto [others, there] = place(other);
      return std::ranges::none_of(keys, [&](const auto& key) {
        const auto type = input_.schema.fields[key.column].type;
        return Compare(type, Read(type, others[key.column], there), Read(type, columns[key.column], at));
      });
    };
    size_t low = first, high = row;
    while (low < high) {
      const auto middle = low + (high - low) / 2;
      if (same(middle)) high = middle;
      else low = middle + 1;
    }
    return low;
  }

  // Passes the totals of a range on, as far as those before it are known. The range gets the
  // totals before it, or is parked.
  void Chain(QueryState& query, Job& job) {
    auto& own = chain_[job.ordinal % chain_.size()];
    size_t others = 0;
    {
      std::lock_guard lock(chain_mutex_);
      own.known = true;
      while (chain_[chained_ % chain_.size()].known) {
        auto& link = chain_[chained_ % chain_.size()];
        const bool mine = chained_ == job.ordinal;
        (mine ? *job.state : *link.parked).Chain(before_, link.totals);
        link.known = false;
        others += !mine;
        ++chained_;
      }
      if (chained_ <= job.ordinal) {
        own.parked.emplace(std::move(*job.state));
        own.ordinal = job.ordinal;
        own.last = std::exchange(job.last, false);
        own.at_once = job.at_once;
        job.state.reset();
      }
      ready_.fetch_add(others, std::memory_order_relaxed);
    }
    // This context gets to them itself, but others may have nothing to do.
    if (others) query.Wake();
  }

  // Ranges can finish in any order. So one that is still parked can be further behind than there are places.
  bool Occupied(size_t ordinal) {
    if (chain_.empty()) return false;
    std::lock_guard lock(chain_mutex_);
    return chain_[ordinal % chain_.size()].parked.has_value();
  }

  // Takes the first parked range that has its totals.
  bool Unpark(Job& job) {
    if (!ready_.load(std::memory_order_relaxed)) return false;
    std::lock_guard lock(chain_mutex_);
    Link* next = nullptr;
    for (auto& link : chain_)
      if (link.parked && link.ordinal < chained_ && (!next || link.ordinal < next->ordinal)) next = &link;
    if (!next) return false;
    job.state.emplace(std::move(*next->parked));
    next->parked.reset();
    job.ordinal = next->ordinal;
    job.last = next->last;
    job.at_once = next->at_once;
    job.prepared = true;
    ready_.fetch_sub(1, std::memory_order_relaxed);
    return true;
  }

  // Drops the batches that end before `row`.
  void Release(size_t row) {
    size_t drop = 0;
    while (drop < held_.size() && starts_[drop] + held_[drop].num_rows() <= row) ++drop;
    held_.erase(held_.begin(), held_.begin() + drop);
    starts_.erase(starts_.begin(), starts_.begin() + drop);
  }

  const Needs needs_;
  const bool partitioned_;
  const RowReach reach_;
  size_t rows_;                      // The rows of the next range, if no group of peers is in the way.
  size_t least_ = 1;                 // Fewer than that cannot be a range, as far as is known.
  uint64_t waiting_rows_ = 0, waiting_bytes_ = 0;  // Of the batches with rows that are in no range yet.
  uint64_t need_;                    // The most memory for a range so far, with its text.
  std::pmr::vector<Batch> held_;
  std::pmr::vector<size_t> starts_;  // The first row of each held batch.
  size_t received_ = 0, next_ = 0;   // Rows taken from the input, and the start of the next range.
  size_t settled_ = 0;               // The rows whose functions read nothing that is not there yet.
  size_t partition_ = 0;             // Where the partition of the row before the next range starts.
  bool ended_ = false;

  // The mutex protects all of this, apart from the totals of a range that are not known yet.
  std::mutex chain_mutex_;
  RowTotals before_;  // Of the first `chained_` ranges, for the next one.
  std::pmr::vector<Link> chain_;
  size_t chained_ = 0;
  std::atomic<size_t> ready_{0};  // Parked ranges that have their totals.
};

// Nested values cannot pass through ranges of a window.
bool HasFlatColumns(const Schema& input, const BoundPlan& plan) {
  const auto flat = [](const Field& f) { return !f.type.is_nested(); };
  return std::ranges::all_of(input.fields, flat) && std::ranges::all_of(plan.schema.fields, flat);
}
}  // namespace

bool HasSecondColumn(Op op) { return op == Op::FirstKept || IsPairStatistic(op); }

bool IgnoresOrder(const Schema& input, const WindowFunction& function) {
  switch (function.op) {
    case Op::CountRows: case Op::Count: case Op::CountDistinct: return true;
    // Additions of floating-point numbers round, and of two equal zeros the first one counts.
    case Op::Sum: case Op::Avg: case Op::SumDistinct: case Op::AvgDistinct: case Op::Min: case Op::Max:
      return !TypeOf(input, function).is_floating() && !TypeOf(input, function).is_nested();
    default: return false;
  }
}

bool IsTotalOfSort(const Schema& input, WindowFunction function) {
  function.frame = std::make_shared<BoundFrame>(BoundFrame{.end = {FrameEdge::Unbounded}});
  return ReadsRest(input, function) == Rest::All && !TypeOf(input, function).is_nested();
}

std::shared_ptr<WindowTotals> WindowTotals::For(const Schema& input, std::shared_ptr<const BoundPlan> plan) {
  const auto reads = [&](const auto& function) { return ReadsRest(input, function) != Rest::None; };
  if (plan->window->partition_keys || std::ranges::none_of(plan->window->functions, reads)) return {};
  if (!HasFlatColumns(input, *plan) || !RunsOnRanges(input, *plan->window, true)) return {};
  return std::make_shared<SortedTotals>(input, std::move(plan));
}

bool RunsOnRanges(const Schema& input, const WindowPlan& window, bool totals) {
  const auto nested = [&](const WindowFunction& f) { return TypeOf(input, f).is_nested(); };
  return std::ranges::none_of(window.functions, nested) &&
         RowWindows::Find(input, window, sort_step_rows.output, totals && !window.partition_keys && !window.keys.empty());
}

Invocation MakeWindowPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                              std::shared_ptr<OutputState> output, size_t contexts) {
  const auto chunk = sort_step_rows.output;
  const auto& totals = input->channel->totals;
  const auto needs = RowWindows::Find(input->schema, *plan->window, chunk, totals && totals->expected);
  // With one context, too, a function that needs a few rows at most gets no more of them. WindowState would keep each partition as a whole.
  const bool eligible = (needs || (plan->window->partition_keys && contexts > 1)) && HasFlatColumns(input->schema, *plan);
  struct Lazy {
    std::once_flag init;
    std::shared_ptr<WindowRanges> parallel;
    std::shared_ptr<WindowState> serial;
  };
  return [input = std::move(input), plan = std::move(plan), output = std::move(output),
          contexts, eligible, chunk, needs, block_bits = window_frame_block_bits,
          lazy = std::make_shared<Lazy>()](QueryState& query, size_t index) {
    if (!eligible && index) return InvokeResult::Waiting;
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    std::call_once(lazy->init, [&] {
      ProfileScope init(output->op);
      auto budget = query.budget();
      auto resource = std::make_shared<BudgetResource>(budget);
      const uint64_t limit = budget->state()->limit;
      const auto rows = needs ? RowWindows::RangeRows(needs->reach, chunk) : chunk;
      const auto bytes = eligible ? WindowRanges::RangeBytes(limit, *input, *plan, rows) : 0;
      if (eligible && needs)
        lazy->parallel = std::allocate_shared<RowWindows>(ResourceAllocator<RowWindows>(resource),
            resource, budget, *input, *plan, RowWindows::Slots(limit, contexts, bytes), rows, block_bits, bytes, *needs);
      else if (eligible && PartitionWindows::Fits(limit, resource->ledger()->spill != nullptr, contexts, bytes))
        lazy->parallel = std::allocate_shared<PartitionWindows>(ResourceAllocator<PartitionWindows>(resource),
            resource, budget, *input, *plan, contexts, rows, block_bits, bytes);
      else
        lazy->serial = std::allocate_shared<WindowState>(ResourceAllocator<WindowState>(resource),
            resource, budget, *input, *plan, block_bits);
    });
    if (lazy->parallel) return lazy->parallel->Invoke(query, *output, index);
    if (index || !lazy->serial) return InvokeResult::Waiting;
    const auto result = lazy->serial->Invoke(query, *output);
    if (result == InvokeResult::Finished) lazy->serial.reset();
    return result;
  };
}
}  // namespace quixote::detail
