// SPDX-License-Identifier: MIT
#include "window_frame.h"
#include "collected.h"
#include "nested.h"
#include "quantile.h"
#include "sort.h"
#include "temporal.h"
#include "weighted_mean.h"

#include <algorithm>
#include <bit>
#include <cmath>
#include <limits>

namespace quixote::detail {
namespace {
Int128 SaturatingMultiply(Int128 a, Int128 b) {
  Int128 result;
  if (!__builtin_mul_overflow(a, b, &result)) return result;
  return (a < 0) == (b < 0) ? kInt128Max : kInt128Min;
}

Int128 SaturatingAdd(Int128 a, Int128 b) {
  Int128 result;
  if (!__builtin_add_overflow(a, b, &result)) return result;
  return a < 0 ? kInt128Min : kInt128Max;
}

Int128 DivideRounding(Int128 value, Int128 divisor, bool up) {
  const Int128 quotient = value / divisor, remainder = value % divisor;
  if (!remainder || (remainder > 0) != up) return quotient;
  return quotient + (up ? 1 : -1);
}

// Far past any date a key can hold, and small enough for the calendar arithmetic.
constexpr int64_t kMonthLimit = 10'000'000'000'000;

// The nanoseconds between two neighbouring values of a date or of a type with a unit.
Int128 TickNanos(const Type& key) {
  return key.is_date() ? Int128(86'400'000'000'000) / TicksPerDay(key) : Int128(1'000'000'000 / TicksPerSecond(key.unit()));
}

// The months or the nanoseconds of an interval beside an order key of this type.
struct Interval { Int128 months, nanos; };
Interval ReadInterval(int64_t count, const std::string& unit, const Type& key) {
  struct Unit { std::string_view name; int64_t months, nanos; };
  constexpr int64_t kDay = 86'400'000'000'000;
  constexpr Unit units[]{{"year", 12, 0}, {"quarter", 3, 0}, {"month", 1, 0}, {"week", 0, 7 * kDay},
                         {"day", 0, kDay}, {"hour", 0, kDay / 24}, {"minute", 0, 60'000'000'000},
                         {"second", 0, 1'000'000'000}, {"millisecond", 0, 1'000'000}, {"microsecond", 0, 1000}, {"nanosecond", 0, 1}};
  const auto it = std::ranges::find(units, unit, &Unit::name);
  if (it == std::end(units)) throw EngineError(ErrorCode::Invalid, "invalid interval unit: " + unit);
  if (!key.is_date() && !key.has_unit())
    throw EngineError(ErrorCode::Type, "an interval frame offset requires an order key of dates, timestamps, times or lengths of time");
  if (it->months) {
    if (key.is_time() || key.is_duration())
      throw EngineError(ErrorCode::Type, "a frame over " + std::string(key.is_time() ? "times of day" : "lengths of time") + " has no offset in units of a " + unit);
    return {SaturatingMultiply(count, it->months), 0};
  }
  return {0, Int128(count) * it->nanos};
}

FrameEdge BindInterval(int64_t count, const std::string& unit, const Type& key, bool start) {
  const auto [months, nanos] = ReadInterval(count, unit, key);
  if (months)
    return {.kind = FrameEdge::Offset,
            .months = static_cast<int64_t>(std::clamp<Int128>(months, -kMonthLimit, kMonthLimit))};
  return {FrameEdge::Offset, DivideRounding(nanos, TickNanos(key), start)};
}

Int128 IntegerOffset(const ExprNode& literal) {
  return literal.type == Type::UInt64 ? Int128(static_cast<uint64_t>(literal.value)) : Int128(literal.value);
}

// A distance between keys that are whole numbers of `key`'s units. The frame holds the
// keys at least as far as its start and at most as far as its end, so a distance that
// falls between two keys rounds up for a start and down for an end.
FrameEdge ExactDistance(const ExprNode& literal, const Type& key, bool start) {
  const bool decimal = literal.type.id() == TypeId::Decimal128;
  const Int128 value = decimal ? literal.decimal : IntegerOffset(literal);
  const int shift = (key.id() == TypeId::Decimal128 ? key.scale() : 0) - (decimal ? literal.type.scale() : 0);
  if (shift < 0) return {FrameEdge::Offset, DivideRounding(value, DecimalPower(-shift), start)};
  const auto units = DecimalPower(shift);
  if (Int128 distance; !__builtin_mul_overflow(value, units, &distance)) return {FrameEdge::Offset, distance};
  return {FrameEdge::Offset, SaturatingMultiply(value / 2, units), SaturatingMultiply(value - value / 2, units)};
}

FrameEdge BindEdge(const FrameBound& bound, WindowFrame::Unit unit, std::span<const Type> order, bool start) {
  if (!bound.offset) return {FrameEdge::Unbounded};
  const auto& literal = ExprAccess::Get(*bound.offset);
  if (literal.op != Op::Literal) throw EngineError(ErrorCode::Type, "a frame offset must be a literal");
  const bool integer = literal.type.integer_bits() != 0;
  if (unit != WindowFrame::Unit::Range) {
    if (!integer || !bound.unit.empty())
      throw EngineError(ErrorCode::Type, "a ROWS or GROUPS frame offset must be an integer");
    if (!literal.value) return {FrameEdge::CurrentRow};
    return {FrameEdge::Offset, IntegerOffset(literal)};
  }
  // Peers of the current row need no arithmetic on the key.
  if (integer && !literal.value && bound.unit.empty()) return {FrameEdge::CurrentRow};
  if (order.size() != 1)
    throw EngineError(ErrorCode::Invalid, "a RANGE frame with an offset requires exactly one order key");
  const auto& key = order.front();
  if (!bound.unit.empty()) {
    if (!integer) throw EngineError(ErrorCode::Type, "an interval frame offset must be a whole number of units");
    return BindInterval(literal.value, bound.unit, key, start);
  }
  if (!integer && !literal.type.is_floating() && literal.type.id() != TypeId::Decimal128)
    throw EngineError(ErrorCode::Type, "a RANGE frame offset must be a number or an interval");
  if (literal.type.is_floating() && !std::isfinite(FloatValue(literal.value, literal.type)))
    throw EngineError(ErrorCode::Invalid, "a frame offset must be finite");
  if (key.is_floating()) {
    const double real = literal.type.is_floating() ? FloatValue(literal.value, literal.type)
        : literal.type.id() == TypeId::Decimal128
            ? DecimalToFloat64(literal.decimal, literal.type.scale())
            : static_cast<double>(IntegerOffset(literal));
    return {.kind = FrameEdge::Offset, .real = real};
  }
  if (key.is_date() && integer) return {FrameEdge::Offset, SaturatingMultiply(IntegerOffset(literal), TicksPerDay(key))};
  if (!key.integer_bits() && key.id() != TypeId::Decimal128)
    throw EngineError(ErrorCode::Type, "a RANGE frame offset of this type does not fit an order key of type " +
                                       key.ToString());
  if (literal.type.is_floating())
    throw EngineError(ErrorCode::Type, "an order key of type " + key.ToString() +
                                       " requires an integer or decimal RANGE frame offset");
  return ExactDistance(literal, key, start);
}
}  // namespace

std::shared_ptr<const BoundFrame> BindFrame(const WindowFrame& frame, std::span<const Type> order) {
  BoundFrame bound{frame.unit, BindEdge(frame.start, frame.unit, order, true),
                   BindEdge(frame.end, frame.unit, order, false), frame.exclude};
  // With no order keys every row of the partition is a peer of the current one.
  const bool peers = frame.unit != WindowFrame::Unit::Rows;
  if (bound.start.kind == FrameEdge::Unbounded && bound.exclude == WindowFrame::Exclude::None &&
      (order.empty() ? bound.end.kind == FrameEdge::Unbounded || (peers && bound.end.kind == FrameEdge::CurrentRow)
                     : peers && bound.end.kind == FrameEdge::CurrentRow))
    return {};
  return std::make_shared<const BoundFrame>(bound);
}

Int128 ExactBounds::Up(Int128 distance) const { return DivideRounding(distance, unit, true); }

ExactBounds ReadExactly(std::initializer_list<const FrameBound*> bounds, const Type& time) {
  // Two of these can be subtracted. No time lies as far away.
  constexpr auto limit = kInt128Max / 4;
  const bool number = time.integer_bits() || time.id() == TypeId::Decimal128;
  int scale = time.id() == TypeId::Decimal128 ? time.scale() : 0;
  if (number)
    for (const auto* bound : bounds)
      if (bound->offset)
        if (const auto& type = ExprAccess::Get(*bound->offset).type; type.id() == TypeId::Decimal128) scale = std::max(scale, type.scale());
  ExactBounds out{{}, number ? DecimalPower(scale - (time.id() == TypeId::Decimal128 ? time.scale() : 0)) : TickNanos(time)};
  for (const auto* bound : bounds) {
    if (!bound->offset) {
      out.distances.emplace_back();
      continue;
    }
    const auto& literal = ExprAccess::Get(*bound->offset);
    const bool decimal = literal.type.id() == TypeId::Decimal128;
    const Int128 value = decimal ? literal.decimal : IntegerOffset(literal);
    const auto distance = !bound->unit.empty() ? ReadInterval(literal.value, bound->unit, time).nanos
        : number ? SaturatingMultiply(value, DecimalPower(scale - (decimal ? literal.type.scale() : 0)))
                 : SaturatingMultiply(value, Int128{86'400'000'000'000});  // Of dates.
    out.distances.push_back(std::clamp(distance, -limit, limit));
  }
  return out;
}

std::shared_ptr<const Decay> BindDecay(const ExprNode& mean, std::span<const Type> order) {
  Decay decay{std::bit_cast<double>(static_cast<int64_t>(mean.decimal)), mean.value != 0, {}};
  if (mean.right) {
    if (order.size() != 1)
      throw EngineError(ErrorCode::Invalid, "a mean that is weighted by time requires one order key");
    const auto& key = order.front();
    if (key.id() == TypeId::Decimal128)
      throw EngineError(ErrorCode::Type, "a mean that is weighted by time requires an integer, floating-point, date or time order key");
    if (mean.name.empty()) {
      WindowFrame frame;
      frame.end.offset = ExprAccess::Make(*mean.right);
      const auto edge = BindFrame(frame, order)->end;
      decay.half_life = key.is_floating() ? edge.real : static_cast<double>(edge.distance);
    } else {
      const auto [months, nanos] = ReadInterval(mean.right->value, mean.name, key);
      if (months) throw EngineError(ErrorCode::Invalid, "a half-life must have a fixed length, not months");
      // It can lie between two values of the key, such as 1.5 seconds.
      decay.half_life = static_cast<double>(nanos) / static_cast<double>(TickNanos(key));
    }
  }
  return std::make_shared<const Decay>(decay);
}

bool RunsByRow(const BoundFrame& frame, Op function, Type input) {
  if (frame.unit != WindowFrame::Unit::Rows || frame.start.kind != FrameEdge::Unbounded ||
      frame.end.kind != FrameEdge::CurrentRow || frame.exclude != WindowFrame::Exclude::None)
    return false;
  switch (function) {
    case Op::CountRows:
    case Op::Count: return true;
    case Op::Sum:
    case Op::Avg: return !input.is_floating();
    case Op::Min:
    case Op::Max: return !input.is_nested() && !input.has_byte_offsets();
    // SimplifyFrame() leaves those that pass over nulls.
    case Op::FirstValue:
    case Op::LastValue: return true;
    default: return false;
  }
}

void ThrowWindowSum(const WindowFunction& function, Type type) {
  if (type.integer_bits()) ThrowSumOverflow(function.place);
  ThrowAt(function.place, ErrorCode::Invalid, "window sum overflow");
}

void SimplifyFrame(WindowFunction& function) {
  const auto* frame = function.frame.get();
  if (!frame || frame->exclude != WindowFrame::Exclude::None || function.ignore_nulls) return;
  const bool rows = frame->unit == WindowFrame::Unit::Rows;
  if (function.op == Op::FirstValue) {
    // The first row of the partition, if the frame ends at the current row or after it.
    const bool ends_after = frame->end.kind != FrameEdge::Offset || (rows && frame->end.distance >= 0);
    if (frame->start.kind == FrameEdge::Unbounded && ends_after) function.frame.reset();
  } else if (function.op == Op::LastValue && rows && frame->end.kind == FrameEdge::CurrentRow) {
    // The current row, if the frame does not start after it.
    if (frame->start.kind == FrameEdge::Offset && frame->start.distance > 0) return;
    function.op = Op::Lag;
    function.offset = 0;
    function.frame.reset();
  }
}

namespace {
constexpr size_t kNoRow = SIZE_MAX;
constexpr size_t kInterruptRows = 4096;

struct Interrupt {
  const QueryState& query;
  void Check() const {
    if (query.IsTerminal()) throw EngineError(ErrorCode::Cancelled, "window cancelled");
  }
};

size_t LastStart(std::span<const size_t> starts, size_t position) {
  return size_t(std::upper_bound(starts.begin(), starts.end(), position) - starts.begin()) - 1;
}

// Reads one column by row number. The batch last read stays at hand, because
// consecutive reads are nearly always neighbours.
class ColumnCursor {
 public:
  ColumnCursor(const SortedInput& input, Type type, size_t column) : input_(input), type_(type), column_(column) {}

  bool Valid(size_t row) {
    Seek(row);
    return !vector_.validity || bits::GetBit(vector_.validity, vector_.offset + row - begin_);
  }
  // The value of a row that has one.
  template <class T>
  T Get(size_t row) {
    Seek(row);
    const auto local = row - begin_;
    if constexpr (std::is_same_v<T, std::string_view>) {
      return *StringAt(*source_, local);
    } else if constexpr (std::is_same_v<T, double>) {
      return FloatValue(ReadLane(vector_, local), type_);
    } else {
      return static_cast<T>(ReadLane(vector_, local));
    }
  }
  CellValue Cell(size_t row) {
    Seek(row);
    return CellAt(type_, vector_, row - begin_);
  }
  // How many of the rows hold a value.
  size_t CountValid(size_t begin, size_t end, const Interrupt& interrupt) {
    size_t total = 0;
    for (const auto first = begin; begin < end;) {
      if (begin != first) interrupt.Check();
      Seek(begin);
      const auto stop = std::min(end, begin_ + rows_);
      if (!vector_.validity) {
        total += stop - begin;
      } else {
        for (auto row = begin; row < stop; ++row)
          total += bits::GetBit(vector_.validity, vector_.offset + row - begin_);
      }
      begin = stop;
    }
    return total;
  }
  const Type& type() const { return type_; }

 private:
  void Seek(size_t row) {
    if (row - begin_ < rows_) return;
    const auto batch = LastStart(input_.starts, row);
    begin_ = input_.starts[batch];
    rows_ = input_.batches[batch].num_rows();
    source_ = &Columns(input_.batches[batch])[column_];
    vector_ = ColumnVector(type_, *source_);
  }
  const SortedInput& input_;
  Type type_;
  size_t column_;
  size_t begin_ = 0, rows_ = 0;
  const Column* source_ = nullptr;
  Vector vector_;
};

// The frames of consecutive output rows. A frame is one range of rows, or three
// around the rows it excludes: those before them, the current row if it stays,
// and those after them. Empty ranges sit where the next frame can go on from.
struct FrameRows {
  explicit FrameRows(std::pmr::memory_resource* resource)
      : partitions(resource),
        ranges{std::pmr::vector<RowRange>(resource), std::pmr::vector<RowRange>(resource),
               std::pmr::vector<RowRange>(resource)} {}
  struct Partition {
    size_t first, count;  // Output rows.
    RowRange rows;
  };
  std::pmr::vector<Partition> partitions;
  std::array<std::pmr::vector<RowRange>, 3> ranges;
  size_t parts = 1;
  // Whether frames can lie anywhere in a large partition, a few at a time. The frames of a window go
  // through all of it.
  bool scattered = false;
  size_t first = kNoRow;  // The input row of the first output row.
};

class FrameBounds {
 public:
  FrameBounds(std::pmr::memory_resource* resource, std::shared_ptr<const BoundFrame> frame, const Schema& schema,
              const WindowPlan& window)
      : source_(std::move(frame)), rows_(resource) {
    if (source_) frame_ = *source_;
    one_side_ = frame_.exclude == WindowFrame::Exclude::Following || frame_.exclude == WindowFrame::Exclude::Preceding;
    if (frame_.exclude != WindowFrame::Exclude::None && !one_side_) rows_.parts = 3;
    if (frame_.unit == WindowFrame::Unit::Range &&
        (frame_.start.kind == FrameEdge::Offset || frame_.end.kind == FrameEdge::Offset)) {
      key_ = window.keys[window.partition_keys];
      type_ = schema.fields[key_->column].type;
    }
  }
  const BoundFrame* source() const { return source_.get(); }

  const FrameRows& Compute(const SortedInput& input, size_t first, size_t count, const Interrupt& interrupt) {
    if (rows_.first == first) return rows_;
    rows_.first = first;
    rows_.partitions.clear();
    for (size_t part = 0; part < rows_.parts; ++part) rows_.ranges[part].resize(count);
    std::optional<ColumnCursor> keys;
    if (key_) keys.emplace(input, type_, key_->column);
    const auto peers = input.peers;
    size_t peer = LastStart(peers, first);
    size_t partition = LastStart(input.partitions, input.peer_base + peer);
    for (size_t row = first; row < first + count; ++partition) {
      const RowRange groups{input.partitions[partition] - input.peer_base,
                            input.partitions[partition + 1] - input.peer_base};
      const RowRange all{peers[groups.begin], peers[groups.end]};
      const auto stop = std::min(first + count, all.end);
      rows_.partitions.push_back({row - first, stop - row, all});
      if (key_ && partition_ != all.begin) {
        // Nulls form the first or last peer group, which no distance reaches.
        valued_ = {input.peer_base + groups.begin, input.peer_base + groups.end};
        if (!keys->Valid(all.begin)) ++valued_.begin;
        else if (!keys->Valid(all.end - 1)) --valued_.end;
        start_ = end_ = valued_.begin;
      }
      partition_ = all.begin;
      for (; row < stop; ++peer) {
        const RowRange group{peers[peer], peers[peer + 1]};
        const auto last = std::min(stop, group.end);
        RowRange shared;
        if (frame_.unit != WindowFrame::Unit::Rows)
          shared = {Start(input, keys, all, groups, group, peer, interrupt),
                    End(input, keys, all, groups, group, peer, interrupt)};
        for (; row < last; ++row) Store(row - first, row, shared, all, group);
      }
    }
    return rows_;
  }

 private:
  // The index `distance` places from `index`, kept inside `range`.
  static size_t Shift(size_t index, Int128 distance, RowRange range) {
    if (distance < 0) return -distance > Int128(index - range.begin) ? range.begin : index - size_t(-distance);
    return distance > Int128(range.end - index) ? range.end : index + size_t(distance);
  }
  // One past the index `distance` places from `index`.
  static size_t ShiftPast(size_t index, Int128 distance, RowRange range) {
    if (distance < 0 && -distance > Int128(index - range.begin)) return range.begin;
    return Shift(index, distance + (distance < kInt128Max), range);
  }

  void Store(size_t output, size_t row, RowRange frame, RowRange all, RowRange group) {
    if (frame_.unit == WindowFrame::Unit::Rows) {
      const auto& start = frame_.start;
      const auto& end = frame_.end;
      frame.begin = start.kind == FrameEdge::Unbounded ? all.begin
                  : start.kind == FrameEdge::CurrentRow ? row : Shift(row, start.distance, all);
      frame.end = end.kind == FrameEdge::Unbounded ? all.end
                : end.kind == FrameEdge::CurrentRow ? row + 1 : ShiftPast(row, end.distance, all);
    }
    if (one_side_) {
      if (frame_.exclude == WindowFrame::Exclude::Following) frame.end = std::min(frame.end, row + 1);
      else frame.begin = std::max(frame.begin, row + 1);
    }
    frame.end = std::max(frame.begin, frame.end);
    if (rows_.parts == 1) {
      rows_.ranges[0][output] = frame;
      return;
    }
    const RowRange excluded = frame_.exclude == WindowFrame::Exclude::CurrentRow ? RowRange{row, row + 1} : group;
    rows_.ranges[0][output] = {frame.begin, std::clamp(excluded.begin, frame.begin, frame.end)};
    rows_.ranges[2][output] = {std::clamp(excluded.end, frame.begin, frame.end), frame.end};
    const bool kept = frame_.exclude == WindowFrame::Exclude::Ties && frame.begin <= row && row < frame.end;
    rows_.ranges[1][output] = {row, row + kept};
  }

  size_t Start(const SortedInput& input, std::optional<ColumnCursor>& keys, RowRange all, RowRange groups,
               RowRange group, size_t peer, const Interrupt& interrupt) {
    const auto& edge = frame_.start;
    if (edge.kind == FrameEdge::Unbounded) return all.begin;
    if (edge.kind == FrameEdge::CurrentRow) return group.begin;
    if (frame_.unit == WindowFrame::Unit::Groups) return input.peers[Shift(peer, edge.distance, groups)];
    return input.peer_base + peer - valued_.begin < valued_.end - valued_.begin
        ? Reach(input, *keys, group.begin, edge, false, start_, interrupt) : group.begin;
  }
  size_t End(const SortedInput& input, std::optional<ColumnCursor>& keys, RowRange all, RowRange groups,
             RowRange group, size_t peer, const Interrupt& interrupt) {
    const auto& edge = frame_.end;
    if (edge.kind == FrameEdge::Unbounded) return all.end;
    if (edge.kind == FrameEdge::CurrentRow) return group.end;
    if (frame_.unit == WindowFrame::Unit::Groups) return input.peers[ShiftPast(peer, edge.distance, groups)];
    return input.peer_base + peer - valued_.begin < valued_.end - valued_.begin
        ? Reach(input, *keys, group.begin, edge, true, end_, interrupt) : group.end;
  }

  // The first row whose key lies at the edge's distance from the key of `row`, or, for the
  // end of a frame, beyond it. `group` remembers the answer for the row before.
  size_t Reach(const SortedInput& input, ColumnCursor& keys, size_t row, const FrameEdge& edge, bool past,
               size_t& group, const Interrupt& interrupt) const {
    const int direction = key_->descending ? -1 : 1;
    const auto walk = [&](auto compare) {
      const auto before = [&](size_t candidate) {
        const int order = direction * compare(input.peers[candidate - input.peer_base]);
        return order < 0 || (past && order == 0);
      };
      while (group > valued_.begin && !before(group - 1)) --group;
      for (size_t passed = 1; group < valued_.end && before(group); ++group, ++passed)
        if (passed % kInterruptRows == 0) interrupt.Check();
      return input.peers[group - input.peer_base];
    };
    if (type_.is_floating()) {
      const double target = keys.Get<double>(row) + direction * edge.real;
      return walk([&](size_t at) { return FloatCompare(keys.Get<double>(at), target); });
    }
    const auto key = keys.Get<Int128>(row);
    const auto step = [&](Int128 from, Int128 distance) {
      return SaturatingAdd(from, direction < 0 ? SaturatingMultiply(distance, -1) : distance);
    };
    const auto target = edge.months ? AddMonths(static_cast<int64_t>(key), direction * edge.months, TicksPerDay(type_))
                                    : step(step(key, edge.distance), edge.beyond);
    return walk([&](size_t at) {
      const auto value = keys.Get<Int128>(at);
      return (value > target) - (value < target);
    });
  }

  std::shared_ptr<const BoundFrame> source_;
  BoundFrame frame_;
  bool one_side_ = false;  // Whether it leaves out all rows before or after the current one.
  FrameRows rows_;
  // Only for a range frame with a distance.
  std::optional<BoundPlan::OrderKey> key_;
  Type type_ = Type::Int64;
  size_t partition_ = kNoRow;
  RowRange valued_;                // The peer groups of the partition that have a key.
  size_t start_ = 0, end_ = 0;     // The peer groups where the last frame began and ended.
};

template <class Visit>
void ForEachIn(RowRange rows, const Interrupt& interrupt, Visit visit) {
  while (rows.begin < rows.end) {
    const auto stop = std::min(rows.end, rows.begin + kInterruptRows);
    for (; rows.begin < stop; ++rows.begin) visit(rows.begin);
    if (stop < rows.end) interrupt.Check();
  }
}

void CountMoved(size_t rows) {
  if (window_rows_moved) [[unlikely]] window_rows_moved->fetch_add(rows, std::memory_order_relaxed);
}

// Reports the rows by which each frame differs from the one before it. Either end can step back. A row that leaves has entered before, so all steps
// together are at most twice the rows of all frames.
class MovingFrame {
 public:
  void Restart(size_t row) { rows_ = {row, row}; }
  template <class Enter, class Leave>
  void Move(RowRange next, const Interrupt& interrupt, Enter enter, Leave leave) {
    if (next.begin >= rows_.end || next.end <= rows_.begin) {
      CountMoved(rows_.end - rows_.begin);
      ForEachIn(std::exchange(rows_, {next.begin, next.begin}), interrupt, leave);
    }
    const auto apart = [](size_t a, size_t b) { return a < b ? b - a : a - b; };
    CountMoved(apart(rows_.begin, next.begin) + apart(rows_.end, next.end));
    ForEachIn({next.begin, rows_.begin}, interrupt, enter);
    ForEachIn({rows_.end, next.end}, interrupt, enter);
    ForEachIn({rows_.begin, next.begin}, interrupt, leave);
    ForEachIn({next.end, rows_.end}, interrupt, leave);
    rows_ = next;
  }

 private:
  RowRange rows_;
};

class CountWindow {
 public:
  void Restart(size_t row) {
    rows_ = {row, row};
    count_ = 0;
  }
  uint64_t Move(RowRange next, const Interrupt& interrupt, ColumnCursor& entering, ColumnCursor& leaving) {
    if (next.begin >= rows_.end || next.end <= rows_.begin) Restart(next.begin);
    count_ += leaving.CountValid(next.begin, rows_.begin, interrupt) + entering.CountValid(rows_.end, next.end, interrupt);
    count_ -= leaving.CountValid(rows_.begin, next.begin, interrupt) + entering.CountValid(next.end, rows_.end, interrupt);
    rows_ = next;
    return count_;
  }

 private:
  RowRange rows_;
  uint64_t count_ = 0;
};

// Folds the rows of a frame whose ends move forward, without undoing a step. That
// matters where a step has no inverse: a minimum, or a floating-point sum that has
// seen a NaN, an infinity or a much larger number. Rows from `split_` on are folded
// from the left as they enter. Rows before it are folded from the right, which gives
// the result for every later start at once. When the frame has left them all behind,
// the rows that entered since become the new right-to-left part. Each row takes part
// in at most four folds.
//
// Results for every start are kept for one block of rows only. `seeds_` holds the
// result at each block boundary, to go on from when the frame's start gets there.
// `tails_` does the same for the rows that entered. From these a frame that steps back
// picks up at most a block away, so a side without a bound is not folded again.
template <class Op>
class FoldWindow {
 public:
  using Value = typename Op::Value;
  FoldWindow(std::pmr::memory_resource* resource, unsigned block_bits)
      : block_bits_(block_bits), seeds_(resource), suffix_(resource), tails_(resource) {}

  void Restart(size_t row) {
    rows_ = {row, row};
    seeded_ = row;
    StartTail();
  }
  template <class Load>
  Value Move(RowRange next, const Interrupt& interrupt, Load load) {
    if (next.begin == next.end || next.begin >= rows_.end || next.begin < seeded_ || next.end < split_)
      Restart(next.begin);
    if (next.begin > split_) {
      // None of the rows that entered since stay in the part from the left, so it is not needed for this frame, wherever that ends.
      rows_ = next;
      StartTail();
      Seed(interrupt, load);
    }
    if (next.end < rows_.end) {
      const auto block = (next.end - split_) >> block_bits_;
      rows_.end = split_ + (block << block_bits_);
      tail_ = tails_[block];
      tails_.resize(block, Op::Identity());
    }
    if (rows_.end < next.end) CountMoved(next.end - rows_.end);
    ForEachIn({rows_.end, next.end}, interrupt, [&](size_t row) {
      if (!((row - split_) & (BlockRows() - 1))) tails_.push_back(tail_);
      tail_ = Op::Fold(tail_, load(row));
    });
    rows_.end = next.end;
    // The block at hand may have been filled only as far as the start of a later frame.
    if (next.begin < rows_.begin) block_ = kNoRow;
    rows_.begin = next.begin;
    if (rows_.begin == split_) return tail_;
    const auto distance = split_ - 1 - rows_.begin;
    if (distance >> block_bits_ != block_) FillBlock(distance >> block_bits_, load);
    return Op::Fold(suffix_[distance & (BlockRows() - 1)], tail_);
  }

 private:
  size_t BlockRows() const { return size_t{1} << block_bits_; }

  void StartTail() {
    split_ = rows_.end;
    tail_ = Op::Identity();
    tails_.clear();
  }

  // Block 0 ends at split_, and the others precede it.
  template <class Load>
  void Seed(const Interrupt& interrupt, Load& load) {
    seeded_ = rows_.begin;
    seeds_.clear();
    seeds_.push_back(Op::Identity());
    const auto last = (split_ - 1 - rows_.begin) >> block_bits_;
    CountMoved(last << block_bits_);
    auto row = split_;
    for (size_t block = 0; block < last; ++block) {
      auto value = seeds_.back();
      for (const auto stop = row - BlockRows(); row > stop;) value = Op::Fold(load(--row), value);
      seeds_.push_back(value);
      interrupt.Check();
    }
    FillBlock(last, load);
  }
  template <class Load>
  void FillBlock(size_t block, Load& load) {
    block_ = block;
    const auto end = split_ - (block << block_bits_);
    const auto count = std::min(end - rows_.begin, BlockRows());
    CountMoved(count);
    if (suffix_.size() < count) suffix_.resize(count, Op::Identity());
    auto value = seeds_[block];
    for (size_t i = 0; i < count; ++i) suffix_[i] = value = Op::Fold(load(end - 1 - i), value);
  }

  unsigned block_bits_;
  RowRange rows_;
  size_t seeded_ = 0;  // The first row of the part before split_.
  size_t split_ = 0, block_ = 0;
  Value tail_ = Op::Identity();
  std::pmr::vector<Value> seeds_, suffix_, tails_;
};

class FixedOutput {
 public:
  FixedOutput(const std::shared_ptr<QueryBudget>& budget, Type type, size_t rows)
      : budget_(budget), rows_(rows), width_(ValueBitWidth(type) / 8),
        values_(MutableBuffer::Allocate(budget, width_ ? CheckedSize(rows, width_) : (rows + 7) / 8)) {
    if (!width_ && rows) std::memset(values_.data(), 0, values_.size());
  }
  template <class T>
  void Set(size_t row, T value) {
    if constexpr (std::is_same_v<T, double>) {
      if (width_ == 4) return Store(row, static_cast<float>(value));
      return Store(row, value);
    } else {
      switch (width_) {
        case 0:
          if (value) values_.data()[row >> 3] |= std::byte(1u << (row & 7));
          return;
        case 1: return Store(row, static_cast<uint8_t>(value));
        case 2: return Store(row, static_cast<uint16_t>(value));
        case 4: return Store(row, static_cast<uint32_t>(value));
        case 8: return Store(row, static_cast<uint64_t>(value));
        default: return Store(row, static_cast<Int128>(value));
      }
    }
  }
  void SetNull(size_t row) {
    if (!validity_.size()) {
      validity_ = MutableBuffer::Allocate(budget_, (rows_ + 7) / 8);
      std::memset(validity_.data(), 0xff, validity_.size());
    }
    validity_.data()[row >> 3] &= ~std::byte(1u << (row & 7));
    if (width_) std::memset(values_.data() + row * width_, 0, width_);
  }
  Column Finish() { return {std::move(values_).Freeze(), std::move(validity_).Freeze()}; }

 private:
  template <class T>
  void Store(size_t row, T value) {
    std::memcpy(values_.data() + row * width_, &value, width_);
  }
  const std::shared_ptr<QueryBudget>& budget_;
  size_t rows_, width_;
  MutableBuffer values_, validity_;
};

struct FunctionContext {
  std::shared_ptr<BudgetResource> resource;
  std::shared_ptr<QueryBudget> budget;
  const WindowFunction& function;
  Type input = Type::Int64, by = Type::Int64;
  unsigned block_bits = 0;
  // The first order key, for a mean that is weighted by it.
  size_t order_column = 0;
  Type order = Type::Int64;
};

struct FunctionInput {
  const SortedInput& rows;
  const FrameRows& frames;
  size_t first, count;
  Type output;
  Interrupt interrupt;
  const TimeSpans* spans = nullptr;
};

class FrameFunction {
 public:
  explicit FrameFunction(FunctionContext context) : context_(std::move(context)) {}
  virtual ~FrameFunction() = default;
  virtual Column Evaluate(const FunctionInput& input) = 0;

 protected:
  // Calls restart(rows) at each new partition and row(output row) in order.
  template <class Restart, class Row>
  void ForEachRow(const FunctionInput& input, Restart restart, Row row) {
    for (const auto& partition : input.frames.partitions) {
      if (partition_ != partition.rows.begin) {
        restart(partition.rows);
        partition_ = partition.rows.begin;
      }
      for (size_t i = partition.first; i < partition.first + partition.count; ++i) row(i);
    }
  }
  // The same for a function that looks at all rows that frames can have before it computes the first one.
  // prepare(rows) gets the partition. If frames are scattered it gets the rows that they need, and is
  // called again when others need more. Then it gets three times as many rows as before, so that frames
  // that go through a whole partition cost little more than if it had been prepared at once.
  template <class Prepare, class Row>
  void ForEachPreparedRow(const FunctionInput& input, Prepare prepare, Row row) {
    for (const auto& partition : input.frames.partitions) {
      const auto& all = partition.rows;
      const bool begins = std::exchange(partition_, all.begin) != all.begin;
      if (begins) prepared_ = {all.begin, all.begin};
      const auto needed = input.frames.scattered ? Hull(input.frames, partition) : all;
      if (begins || needed.begin < prepared_.begin || needed.end > prepared_.end) {
        const auto more = prepared_.end - prepared_.begin;
        prepared_ = {needed.begin - std::min(more, needed.begin - all.begin), needed.end + std::min(more, all.end - needed.end)};
        if (window_rows_prepared) *window_rows_prepared += prepared_.end - prepared_.begin;
        prepare(prepared_);
      }
      for (size_t i = partition.first; i < partition.first + partition.count; ++i) row(i);
    }
  }
  ColumnCursor Cursor(const FunctionInput& input) const {
    return {input.rows, context_.input, context_.function.column};
  }
  ColumnCursor SecondCursor(const FunctionInput& input) const { return {input.rows, context_.by, context_.function.by}; }
  FunctionContext context_;

 private:
  // The rows from the first to the last one of the partition's frames, or none that are not prepared.
  RowRange Hull(const FrameRows& frames, const FrameRows::Partition& partition) const {
    RowRange hull{kNoRow, 0};
    for (size_t part = 0; part < frames.parts; ++part)
      for (size_t i = partition.first; i < partition.first + partition.count; ++i)
        if (const auto& range = frames.ranges[part][i]; range.begin < range.end)
          hull = {std::min(hull.begin, range.begin), std::max(hull.end, range.end)};
    return hull.begin < hull.end ? hull : RowRange{prepared_.begin, prepared_.begin};
  }

  size_t partition_ = kNoRow;
  RowRange prepared_{};
};

class CountRowsInFrame : public FrameFunction {
 public:
  using FrameFunction::FrameFunction;
  Column Evaluate(const FunctionInput& input) override {
    FixedOutput output(context_.budget, input.output, input.count);
    for (size_t i = 0; i < input.count; ++i) {
      size_t rows = 0;
      for (size_t part = 0; part < input.frames.parts; ++part) {
        const auto range = input.frames.ranges[part][i];
        rows += range.end - range.begin;
      }
      output.Set(i, rows);
    }
    return output.Finish();
  }
};

class CountInFrame : public FrameFunction {
 public:
  using FrameFunction::FrameFunction;
  Column Evaluate(const FunctionInput& input) override {
    FixedOutput output(context_.budget, input.output, input.count);
    auto entering = Cursor(input), leaving = Cursor(input);
    ForEachRow(input,
        [&](RowRange rows) { for (auto& count : counts_) count.Restart(rows.begin); },
        [&](size_t i) {
          uint64_t count = 0;
          for (size_t part = 0; part < input.frames.parts; ++part)
            count += counts_[part].Move(input.frames.ranges[part][i], input.interrupt, entering, leaving);
          output.Set(i, count);
        });
    return output.Finish();
  }

 private:
  std::array<CountWindow, 3> counts_;
};

void SetExact(FixedOutput& output, size_t row, const WindowFunction& function, Type type, const DecimalSum& sum,
              uint64_t count) {
  if (!count) return output.SetNull(row);
  if (BaseAggregateOp(function.op) == Op::Avg || type == Type::Float64)
    return output.Set(row, static_cast<int64_t>(FinishExtended(*function.aggregate, {0, count}, &sum, {})));
  Int128 value;
  if (!sum.Get(type, value)) ThrowWindowSum(function, type);
  output.Set(row, value);
}

// Sums and averages of integers, decimals and booleans. Their totals are exact, so a
// value that leaves the frame is simply subtracted.
class ExactSumInFrame : public FrameFunction {
 public:
  using FrameFunction::FrameFunction;
  Column Evaluate(const FunctionInput& input) override {
    FixedOutput output(context_.budget, input.output, input.count);
    auto entering = Cursor(input), leaving = Cursor(input);
    ForEachRow(input,
        [&](RowRange rows) {
          for (auto& frame : frames_) frame.Restart(rows.begin);
          sum_ = {};
          count_ = 0;
        },
        [&](size_t i) {
          for (size_t part = 0; part < input.frames.parts; ++part) {
            frames_[part].Move(input.frames.ranges[part][i], input.interrupt,
                [&](size_t row) {
                  if (!entering.Valid(row)) return;
                  sum_.Add(entering.Get<Int128>(row));
                  ++count_;
                },
                [&](size_t row) {
                  if (!leaving.Valid(row)) return;
                  sum_.Add(-leaving.Get<Int128>(row));
                  --count_;
                });
          }
          SetExact(output, i, context_.function, input.output, sum_, count_);
        });
    return output.Finish();
  }

 private:
  std::array<MovingFrame, 3> frames_;
  DecimalSum sum_;
  uint64_t count_ = 0;
};

struct SumFold {
  using Value = double;
  using Lane = double;
  static Value Identity() { return 0; }
  static Value Fold(Value a, Value b) { return a + b; }
  static Value Lift(Lane lane) { return lane; }
};

// The identity stands in for nulls, so a fold needs no test for them.
template <class T, bool max>
struct ExtremumFold {
  using Value = T;
  using Lane = T;
  static Value Identity() {
    if constexpr (std::is_same_v<T, double>) {
      // NaN is the greatest number.
      return max ? -std::numeric_limits<double>::infinity() : std::numeric_limits<double>::quiet_NaN();
    } else if constexpr (std::is_same_v<T, Int128>) {
      return max ? kInt128Min : kInt128Max;
    } else {
      return max ? std::numeric_limits<T>::min() : std::numeric_limits<T>::max();
    }
  }
  static Value Fold(Value a, Value b) {
    if constexpr (std::is_same_v<T, double>) {
      return (max ? FloatCompare(b, a) > 0 : FloatCompare(b, a) < 0) ? b : a;
    } else {
      return (max ? b > a : b < a) ? b : a;
    }
  }
  static Value Lift(Lane lane) { return lane; }
};

template <bool max>
struct TextExtremumFold {
  using Value = StringValue;
  using Lane = std::string_view;
  static Value Identity() { return std::nullopt; }
  static Value Fold(const Value& a, const Value& b) {
    if (!a || !b) return a ? a : b;
    return (max ? *b > *a : *b < *a) ? b : a;
  }
  static Value Lift(Lane lane) { return lane; }
};

struct MomentsFold {
  struct Value {
    Moments moments{};
    uint64_t count = 0;
  };
  using Lane = double;
  static Value Identity() { return {}; }
  static Value Fold(const Value& a, const Value& b) {
    if (!a.count || !b.count) return a.count ? a : b;
    return {MergeMoments(a.moments, a.count, b.moments, b.count), a.count + b.count};
  }
  static Value Lift(Lane lane) { return {{lane, 0}, 1}; }
};

// The row with the least or the greatest key, and the first one where some have the same.
template <class Key, bool max>
struct ExtremeRowFold {
  struct Value {
    Key key{};
    size_t row = kNoRow;
  };
  static Value Identity() { return {}; }
  static Value Fold(const Value& a, const Value& b) {
    if (a.row == kNoRow || b.row == kNoRow) return a.row == kNoRow ? b : a;
    return (max ? Less(a.key, b.key) : Less(b.key, a.key)) ? b : a;
  }

 private:
  static bool Less(const Key& a, const Key& b) {
    if constexpr (std::is_same_v<Key, double>) return FloatCompare(a, b) < 0;
    else return a < b;
  }
};

struct PairFold {
  using Value = PairMoments;
  static Value Identity() { return {}; }
  static Value Fold(const Value& a, const Value& b) {
    if (!a.count || !b.count) return a.count ? a : b;
    auto both = a;
    both.Merge(b);
    return both;
  }
};

template <class Fold>
class FoldInFrame : public FrameFunction {
 public:
  using Value = typename Fold::Value;
  using Lane = typename Fold::Lane;
  explicit FoldInFrame(FunctionContext context)
      : FrameFunction(std::move(context)), storage_(context_.resource.get()),
        folds_{Make(), Make(), Make()} {}

  Column Evaluate(const FunctionInput& input) override {
    if constexpr (std::is_same_v<Lane, std::string_view>) {
      std::pmr::vector<Value> values(input.count, context_.resource.get());
      Follow(input, [&](size_t i, const Value& value, uint64_t) { values[i] = value; });
      return MakeStrings(context_.budget, input.count, input.output.offset_width(), [&](size_t i) { return values[i]; });
    } else {
      FixedOutput output(context_.budget, input.output, input.count);
      Follow(input, [&](size_t i, const Value& value, uint64_t count) {
        if constexpr (std::is_same_v<Fold, MomentsFold>) {
          if (!AggregateValid(context_.function.op, {0, value.count})) return output.SetNull(i);
          storage_.numbers.assign(1, {.moments = value.moments});
          output.Set(i, static_cast<int64_t>(
              FinishExtended(*context_.function.aggregate, {0, value.count}, nullptr, &storage_)));
        } else {
          if (!count) return output.SetNull(i);
          if constexpr (std::is_same_v<Fold, SumFold>) {
            if (context_.function.op == Op::Avg) return output.Set(i, value / static_cast<double>(count));
          }
          output.Set(i, value);
        }
      });
      return output.Finish();
    }
  }

 private:
  // A fold that counts, or that knows an empty frame, needs no separate count of values.
  static constexpr bool kCounts = !std::is_same_v<Lane, std::string_view> && !std::is_same_v<Fold, MomentsFold>;

  FoldWindow<Fold> Make() const { return {context_.resource.get(), context_.block_bits}; }

  template <class Emit>
  void Follow(const FunctionInput& input, Emit emit) {
    auto entering = Cursor(input), leaving = Cursor(input), values = Cursor(input);
    const auto load = [&](size_t row) {
      if (!values.Valid(row)) return Fold::Identity();
      if constexpr (std::is_same_v<Fold, MomentsFold>)
        return Fold::Lift(NumericValue(values.template Get<Int128>(row), values.type()));
      else
        return Fold::Lift(values.template Get<Lane>(row));
    };
    ForEachRow(input,
        [&](RowRange rows) {
          for (auto& fold : folds_) fold.Restart(rows.begin);
          for (auto& count : counts_) count.Restart(rows.begin);
        },
        [&](size_t i) {
          auto value = Fold::Identity();
          uint64_t count = 0;
          for (size_t part = 0; part < input.frames.parts; ++part) {
            const auto range = input.frames.ranges[part][i];
            const auto folded = folds_[part].Move(range, input.interrupt, load);
            value = part ? Fold::Fold(value, folded) : folded;
            if constexpr (kCounts) count += counts_[part].Move(range, input.interrupt, entering, leaving);
          }
          emit(i, value, count);
        });
  }

  AggregateStorage storage_;
  std::array<FoldWindow<Fold>, 3> folds_;
  std::array<CountWindow, 3> counts_;
};

// Folds two columns: `load` gives what a row adds.
template <class Fold>
class TwoColumnFold {
 public:
  explicit TwoColumnFold(const FunctionContext& context) : folds_{Make(context), Make(context), Make(context)} {}
  void Restart(size_t row) { for (auto& fold : folds_) fold.Restart(row); }
  template <class Load>
  typename Fold::Value At(const FunctionInput& input, size_t i, Load load) {
    auto value = folds_[0].Move(input.frames.ranges[0][i], input.interrupt, load);
    for (size_t part = 1; part < input.frames.parts; ++part)
      value = Fold::Fold(value, folds_[part].Move(input.frames.ranges[part][i], input.interrupt, load));
    return value;
  }

 private:
  static FoldWindow<Fold> Make(const FunctionContext& context) { return {context.resource.get(), context.block_bits}; }
  std::array<FoldWindow<Fold>, 3> folds_;
};

// corr, covar_pop, covar_samp and regr_slope over the rows where both numbers are there.
class PairsInFrame : public FrameFunction {
 public:
  explicit PairsInFrame(FunctionContext context) : FrameFunction(std::move(context)), fold_(context_) {}

  Column Evaluate(const FunctionInput& input) override {
    FixedOutput output(context_.budget, input.output, input.count);
    auto y = Cursor(input), x = SecondCursor(input);
    const auto load = [&](size_t row) {
      if (!y.Valid(row) || !x.Valid(row)) return PairMoments{};
      return PairMoments::Of(NumericValue(y.Get<Int128>(row), y.type()), NumericValue(x.Get<Int128>(row), x.type()));
    };
    ForEachRow(input, [&](RowRange rows) { fold_.Restart(rows.begin); }, [&](size_t i) {
      const auto moments = fold_.At(input, i, load);
      const auto value = moments.count ? Statistic(*context_.function.aggregate, moments) : std::nullopt;
      if (value) output.Set(i, *value);
      else output.SetNull(i);
    });
    return output.Finish();
  }

 private:
  TwoColumnFold<PairFold> fold_;
};

// Functions that pick a row for each frame. The picked rows are then copied together.
class PickedRow : public FrameFunction {
 public:
  explicit PickedRow(FunctionContext context) : FrameFunction(std::move(context)), picked_(context_.resource.get()) {}

 protected:
  Column Copy(const FunctionInput& input, ColumnCursor& column) const;
  std::pmr::vector<size_t> picked_;
};

// Rows outside the frame or partition take the function's default, or null.
Column PickedRow::Copy(const FunctionInput& input, ColumnCursor& column) const {
  const auto type = context_.input;
  const auto* fallback = context_.function.fallback.get();
  if (type.is_nested()) {
    return PackCells(context_.budget, type, input.count, [&](size_t i) {
      return picked_[i] == kNoRow ? CellValue{} : column.Cell(picked_[i]);
    }, &input.interrupt.query);
  }
  if (type.has_byte_offsets()) {
    const StringValue missing = fallback ? StringValue(fallback->text) : std::nullopt;
    return MakeStrings(context_.budget, input.count, type.offset_width(), [&](size_t i) -> StringValue {
      if (picked_[i] == kNoRow) return missing;
      if (!column.Valid(picked_[i])) return std::nullopt;
      return column.Get<std::string_view>(picked_[i]);
    });
  }
  FixedOutput output(context_.budget, type, input.count);
  for (size_t i = 0; i < input.count; ++i) {
    if (picked_[i] == kNoRow && fallback) output.Set(i, LiteralNumber(*fallback));
    else if (picked_[i] == kNoRow || !column.Valid(picked_[i])) output.SetNull(i);
    else output.Set(i, column.Get<Int128>(picked_[i]));
  }
  return output.Finish();
}

// arg_min and arg_max. Rows where the key or the value is null do not count.
template <class Key, bool max>
class ExtremeRowInFrame : public PickedRow {
 public:
  explicit ExtremeRowInFrame(FunctionContext context) : PickedRow(std::move(context)), fold_(context_) {}

  Column Evaluate(const FunctionInput& input) override {
    picked_.resize(input.count);
    auto values = Cursor(input), keys = SecondCursor(input);
    const auto load = [&](size_t row) -> typename Fold::Value {
      if (!values.Valid(row) || !keys.Valid(row)) return {};
      return {keys.template Get<Key>(row), row};
    };
    ForEachRow(input, [&](RowRange rows) { fold_.Restart(rows.begin); }, [&](size_t i) { picked_[i] = fold_.At(input, i, load).row; });
    return Copy(input, values);
  }

 private:
  using Fold = ExtremeRowFold<Key, max>;
  TwoColumnFold<Fold> fold_;
};

// first_value, last_value and nth_value, and lag and lead where they pass over nulls.
class ValueInFrame : public PickedRow {
 public:
  explicit ValueInFrame(FunctionContext context) : PickedRow(std::move(context)), present_(context_.resource.get()) {}

  Column Evaluate(const FunctionInput& input) override {
    const auto& function = context_.function;
    picked_.resize(input.count);
    auto column = Cursor(input);
    ForEachPreparedRow(input,
        [&](RowRange rows) {
          if (!function.ignore_nulls) return;
          present_.clear();
          ranks_ = {};
          for (auto row = rows.begin; row < rows.end; ++row) {
            if (column.Valid(row)) present_.push_back(row);
            if ((row - rows.begin) % kInterruptRows == kInterruptRows - 1) input.interrupt.Check();
          }
        },
        [&](size_t i) { picked_[i] = Pick(input, i); });
    return Copy(input, column);
  }

 private:
  // How many of the rows before `row` hold a value. `rank` has the answer for a nearby row.
  size_t Rank(size_t& rank, size_t row) const {
    while (rank && present_[rank - 1] >= row) --rank;
    while (rank < present_.size() && present_[rank] < row) ++rank;
    return rank;
  }

  size_t Pick(const FunctionInput& input, size_t i) {
    const auto& function = context_.function;
    const auto row = input.first + i;
    if (function.op == Op::Lag || function.op == Op::Lead) {
      if (!function.offset) return row;
      const bool lag = function.op == Op::Lag;
      const auto rank = Rank(ranks_[0], lag ? row : row + 1);
      if (function.offset > (lag ? rank : present_.size() - rank)) return kNoRow;
      return present_[lag ? rank - function.offset : rank + function.offset - 1];
    }
    // Positions among the partition's rows, or among those with a value.
    std::array<RowRange, 3> ranges;
    for (size_t part = 0; part < input.frames.parts; ++part) {
      ranges[part] = input.frames.ranges[part][i];
      if (function.ignore_nulls)
        ranges[part] = {Rank(ranks_[2 * part], ranges[part].begin), Rank(ranks_[2 * part + 1], ranges[part].end)};
    }
    size_t at = kNoRow;
    if (function.op == Op::LastValue) {
      for (size_t part = 0; part < input.frames.parts; ++part)
        if (ranges[part].begin < ranges[part].end) at = ranges[part].end - 1;
    } else {
      auto skip = function.op == Op::NthValue ? function.offset - 1 : 0;
      for (size_t part = 0; part < input.frames.parts && at == kNoRow; ++part) {
        const auto rows = ranges[part].end - ranges[part].begin;
        if (skip < rows) at = ranges[part].begin + size_t(skip);
        else skip -= rows;
      }
    }
    return at != kNoRow && function.ignore_nulls ? present_[at] : at;
  }

  std::pmr::vector<size_t> present_;  // The prepared rows with a value, to pass over nulls.
  std::array<size_t, 6> ranks_{};
};

// Keeps the mean of the rows so far and the weight that it has beside the next one.
class DecayedMean : public FrameFunction {
 public:
  using FrameFunction::FrameFunction;
  Column Evaluate(const FunctionInput& input) override {
    const auto& decay = *context_.function.decay;
    const double kept = 1 - decay.alpha, added = decay.adjust ? 1 : decay.alpha;
    FixedOutput output(context_.budget, input.output, input.count);
    auto values = Cursor(input);
    std::optional<ColumnCursor> times;
    if (decay.half_life) times.emplace(input.rows, context_.order, context_.order_column);
    ForEachRow(input, [&](RowRange) { seen_ = false; weight_ = 0; },
        [&](size_t i) {
          const auto row = input.first + i;
          if (times) {
            // Nulls come first or last in the order and have no distance to other rows.
            if (!times->Valid(row)) return output.SetNull(i);
            const auto distance = Distance(*times, row);
            if (weight_) weight_ *= std::exp2(-std::abs(distance) / *decay.half_life);
          } else {
            weight_ *= kept;
          }
          if (values.Valid(row)) {
            const auto value = values.Get<double>(row);
            if (!seen_) {
              mean_ = value;
              weight_ = 1;
            } else {
              const auto total = weight_ + added;
              // Not by the difference of the two, which can lose the smaller one or be too large. After an
              // infinity the shares have no meaning. The sum keeps it, or gives NaN.
              if (!std::isfinite(mean_)) mean_ += value;
              else if (value != mean_) mean_ = mean_ * (weight_ / total) + value * (added / total);
              weight_ = decay.adjust ? total : 1;
            }
            seen_ = true;
          }
          if (seen_) output.Set(i, mean_);
          else output.SetNull(i);
        });
    return output.Finish();
  }

 private:
  // From the time of the last call. Whole numbers are subtracted exactly: two timestamps in nanoseconds are
  // too large for a double, but their distance is not.
  double Distance(ColumnCursor& times, size_t row) {
    if (context_.order.is_floating()) {
      const auto time = times.Get<double>(row), last = std::exchange(real_time_, time);
      // Infinities and NaNs have no difference. Two of them are peers in the order.
      if (time == last || (std::isnan(time) && std::isnan(last))) return 0;
      return std::isnan(time) || std::isnan(last) ? std::numeric_limits<double>::infinity() : time - last;
    }
    const auto time = times.Get<Int128>(row);
    return static_cast<double>(time - std::exchange(time_, time));
  }
  double mean_ = 0, weight_ = 0;
  Int128 time_ = 0;
  double real_time_ = 0;
  bool seen_ = false;
};

struct TextKey {
  size_t hash;
  std::string_view text;
  auto operator<=>(const TextKey&) const = default;
};

// Numbers the values of the prepared rows in the order of their keys. Equal ones have the same number.
template <class Key>
class ValueNumbers {
 public:
  static constexpr uint32_t kNull = UINT32_MAX;
  struct Entry {
    Key key;
    size_t row;
  };
  explicit ValueNumbers(std::pmr::memory_resource* resource) : entries_(resource), ids_(resource) {}

  uint32_t operator[](size_t row) const { return ids_[row - base_]; }
  // Returns how many different values there are. key_at(row) gives the key of a row that has a value.
  template <class KeyAt>
  size_t Assign(RowRange rows, ColumnCursor& column, const Interrupt& interrupt, KeyAt key_at) {
    const auto count = rows.end - rows.begin;
    if (count >= kNull) throw EngineError(ErrorCode::ResourceLimit, "too many rows in a partition for DISTINCT or a quantile");
    base_ = rows.begin;
    ids_.assign(count, kNull);
    // Reserving memory writes to counters that every thread shares. With a buffer of its own for
    // each of a million small partitions, the threads mostly waited for those counters.
    auto& entries = entries_;
    entries.clear();
    entries.reserve(count);
    ForEachIn(rows, interrupt, [&](size_t row) {
      if (column.Valid(row)) entries.push_back({key_at(row), row});
    });
    size_t compared = 0;
    std::sort(entries.begin(), entries.end(), [&](const Entry& a, const Entry& b) {
      if (!(++compared % (16 * kInterruptRows))) interrupt.Check();
      return a.key < b.key;
    });
    uint32_t id = 0;
    for (size_t i = 0; i < entries.size(); ++i) {
      id += i && entries[i].key != entries[i - 1].key;
      ids_[entries[i].row - base_] = id;
    }
    const size_t values = entries.empty() ? 0 : size_t(id) + 1;
    if (entries.capacity() > kKeptEntries)
      std::pmr::vector<Entry>(entries.get_allocator()).swap(entries);  // Make room for what the caller counts.
    return values;
  }

 private:
  static constexpr size_t kKeptEntries = 4096;
  size_t base_ = 0;
  std::pmr::vector<Entry> entries_;
  std::pmr::vector<uint32_t> ids_;  // For each row.
};

// Aggregates over the different values in a frame. A count for each value tells when the first of its rows enters
// the frame and when the last one leaves it.
template <class Key>
class DistinctInFrame : public FrameFunction {
 public:
  explicit DistinctInFrame(FunctionContext context)
      : FrameFunction(std::move(context)), numbers_(context_.resource.get()), rows_of_(context_.resource.get()),
        tree_(context_.resource.get()) {}

  Column Evaluate(const FunctionInput& input) override {
    const auto& function = context_.function;
    const bool floating = context_.input.is_floating();
    FixedOutput output(context_.budget, input.output, input.count);
    auto column = Cursor(input);
    const auto change = [&](uint32_t id, size_t row, bool enter) {
      distinct_ += enter ? 1 : -1;
      if (function.op == Op::CountDistinct) return;
      if (floating) {
        SetLeaf(id, enter ? column.template Get<double>(row) : 0.);
      } else {
        const auto value = column.template Get<Int128>(row);
        sum_.Add(enter ? value : -value);
      }
    };
    ForEachPreparedRow(input,
        [&](RowRange rows) { Number(rows, column, input.interrupt); },
        [&](size_t i) {
          for (size_t part = 0; part < input.frames.parts; ++part) {
            frames_[part].Move(input.frames.ranges[part][i], input.interrupt,
                [&](size_t row) {
                  const auto id = numbers_[row];
                  if (id != kNull && !rows_of_[id]++) change(id, row, true);
                },
                [&](size_t row) {
                  const auto id = numbers_[row];
                  if (id != kNull && !--rows_of_[id]) change(id, row, false);
                });
          }
          if (function.op == Op::CountDistinct) output.Set(i, distinct_);
          else if (!floating) SetExact(output, i, function, input.output, sum_, distinct_);
          else if (!distinct_) output.SetNull(i);
          else output.Set(i, function.op == Op::AvgDistinct ? tree_[1] / double(distinct_) : tree_[1]);
        });
    return output.Finish();
  }

 private:
  static constexpr uint32_t kNull = ValueNumbers<Key>::kNull;

  void Number(RowRange rows, ColumnCursor& column, const Interrupt& interrupt) {
    const auto values = numbers_.Assign(rows, column, interrupt, [&](size_t row) { return KeyAt(column, row); });
    rows_of_.assign(values, 0);
    distinct_ = 0;
    sum_ = {};
    if (context_.input.is_floating() && context_.function.op != Op::CountDistinct)
      tree_.assign(std::max<size_t>(2, 2 * values), 0.);
    for (auto& frame : frames_) frame.Restart(rows.begin);
  }
  static Key KeyAt(ColumnCursor& column, size_t row) {
    if constexpr (std::is_same_v<Key, TextKey>) {
      const auto text = column.Get<std::string_view>(row);
      return {HashText(text), text};
    } else {
      // NaNs count as one value, and so do the two zeros.
      if (column.type().is_floating()) return FloatKey(column.Get<double>(row));
      return column.Get<Key>(row);
    }
  }
  // tree_[1] is the sum of the leaves, which start in the middle. Replacing one adds up
  // the sums above it again, so nothing is ever subtracted.
  void SetLeaf(size_t id, double value) {
    auto node = tree_.size() / 2 + id;
    for (tree_[node] = value; node > 1; node /= 2) tree_[node / 2] = tree_[node] + tree_[node ^ 1];
  }

  ValueNumbers<Key> numbers_;
  std::pmr::vector<uint32_t> rows_of_;  // How many rows of the frame hold each value.
  std::pmr::vector<double> tree_;
  std::array<MovingFrame, 3> frames_;
  DecimalSum sum_;
  uint64_t distinct_ = 0;
};

// The median and other quantiles. Every value of the frame counts at its number, in a tree of sums that finds the
// n-th one in as many steps as the number of values has bits.
template <class Key>
class QuantileInFrame : public PickedRow {
 public:
  explicit QuantileInFrame(FunctionContext context)
      : PickedRow(std::move(context)), numbers_(context_.resource.get()), row_of_(context_.resource.get()), counts_(context_.resource.get()) {}

  Column Evaluate(const FunctionInput& input) override {
    const auto& quantile = *context_.function.aggregate;
    // A discrete one is the value of a row, of any type.
    const bool discrete = quantile.op == Op::QuantileDisc;
    std::optional<FixedOutput> output;
    if (discrete) picked_.resize(input.count);
    else output.emplace(context_.budget, input.output, input.count);
    auto column = Cursor(input);
    ForEachPreparedRow(input,
        [&](RowRange rows) { Number(rows, column, input.interrupt); },
        [&](size_t i) {
          for (size_t part = 0; part < input.frames.parts; ++part)
            frames_[part].Move(input.frames.ranges[part][i], input.interrupt, [&](size_t row) { Count(row, 1); }, [&](size_t row) { Count(row, UINT32_MAX); });
          if (!present_) {
            if (discrete) picked_[i] = kNoRow;
            else output->SetNull(i);
            return;
          }
          const auto place = LocateQuantile(quantile, present_);
          const auto lower = RowAt(place.lower);
          if (discrete) {
            picked_[i] = lower;
            return;
          }
          const auto value = column.template Get<Int128>(lower);
          output->Set(i, Interpolate(quantile, context_.input, place, value, place.part ? column.template Get<Int128>(RowAt(place.upper)) : value));
        });
    return discrete ? Copy(input, column) : output->Finish();
  }

 private:
  void Number(RowRange rows, ColumnCursor& column, const Interrupt& interrupt) {
    const auto values = numbers_.Assign(rows, column, interrupt, [&](size_t row) -> Key {
      if constexpr (std::is_same_v<Key, uint64_t>) {
        // The word before that of 0.0 is free, and -0.0 has to be a value of its own: another row can be outside of the frame.
        const auto value = column.Get<double>(row);
        return FloatWord(value) - (value == 0 && std::signbit(value));
      } else {
        return column.Get<Key>(row);
      }
    });
    base_ = rows.begin;
    row_of_.assign(values, 0);
    for (auto row = rows.begin; row < rows.end; ++row)
      if (const auto id = numbers_[row]; id != ValueNumbers<Key>::kNull) row_of_[id] = static_cast<uint32_t>(row - base_);
    counts_.assign(values + 1, 0);
    present_ = 0;
    for (auto& frame : frames_) frame.Restart(rows.begin);
  }
  // One row more or less with the value of this row. counts_[n] has those of the last values up to the n-th, as many as
  // the lowest bit of n says.
  void Count(size_t row, uint32_t change) {
    const auto id = numbers_[row];
    if (id == ValueNumbers<Key>::kNull) return;
    present_ += static_cast<int32_t>(change);
    for (size_t n = size_t{id} + 1; n < counts_.size(); n += n & (~n + 1)) counts_[n] += change;
  }
  // A row with the value that has this many before it.
  size_t RowAt(uint64_t before) const {
    size_t n = 0;
    for (auto step = std::bit_floor(counts_.size() - 1); step; step /= 2)
      if (n + step < counts_.size() && counts_[n + step] <= before) before -= counts_[n += step];
    return base_ + row_of_[n];
  }

  ValueNumbers<Key> numbers_;
  std::pmr::vector<uint32_t> row_of_;  // For each value a row that has it, counted from `base_`.
  std::pmr::vector<uint32_t> counts_;
  std::array<MovingFrame, 3> frames_;
  size_t base_ = 0;
  uint64_t present_ = 0;
};

struct WeightedFold {
  using Value = WeightedMean;
  static Value Identity() { return {}; }
  static Value Fold(Value a, const Value& b) {
    a.Add(b);
    return a;
  }
};

// Each row counts from its own time to that of the next one. The parts of the rows inside of a range are the same for all ranges, and are folded. Its
// first row can have begun before the range, and its last one holds until the range ends: what comes after that is not read.
class TimeMeanInRange : public FrameFunction {
 public:
  explicit TimeMeanInRange(FunctionContext context) : FrameFunction(std::move(context)), fold_(context_.resource.get(), context_.block_bits) {}

  Column Evaluate(const FunctionInput& input) override {
    const auto& all = *input.spans;
    FixedOutput output(context_.budget, input.output, input.count);
    auto inside = Cursor(input), ends = Cursor(input);
    const auto time = [&](size_t row) { return Int128{all.times[row]} * all.unit; };
    // From `start` or the time of the row to `end`, or until its value is too old.
    const auto part = [&](ColumnCursor& values, size_t row, Int128 start, Int128 end, double factor) {
      const auto begin = time(row);
      if (all.valid_for) end = std::min(end, begin + *all.valid_for);
      start = std::max(start, begin);
      return end > start && values.Valid(row) ? WeightedMean(values.Get<double>(row), end - start, factor) : WeightedMean();
    };
    const auto until_next = [&](size_t row) { return part(inside, row, time(row), time(row + 1), 1); };
    ForEachRow(input, [&](RowRange rows) { fold_.Restart(rows.begin); }, [&](size_t i) {
      const auto [first, end] = input.frames.ranges[0][i];
      if (first == end) return output.SetNull(i);
      const auto last = end - 1;
      const auto& span = all.spans[i];
      const auto total = [&](double factor, auto rows_between) {
        auto sum = first == last ? WeightedMean() : part(ends, first, span.start, time(first + 1), factor);
        if (first + 1 < last) sum.Add(rows_between());
        sum.Add(part(ends, last, span.start, span.end, factor));
        return sum;
      };
      auto mean = total(1, [&] { return fold_.Move({first + 1, last}, input.interrupt, until_next); });
      double factor = 1;
      if (mean.NeedsFactor()) {
        factor = WeightedMean::kFactor;
        mean = total(factor, [&] {
          WeightedMean sum;
          ForEachIn({first + 1, last}, input.interrupt, [&](size_t row) { sum.Add(part(inside, row, time(row), time(row + 1), factor)); });
          return sum;
        });
      }
      if (!mean.empty()) output.Set(i, mean.Mean() / factor);
      // No time counts. The result is that of a range which ends a moment later.
      else if (ends.Valid(last) && (!all.valid_for || time(last) + *all.valid_for >= span.end)) output.Set(i, ends.Get<double>(last));
      else output.SetNull(i);
    });
    return output.Finish();
  }

 private:
  FoldWindow<WeightedFold> fold_;
};

template <bool max>
std::unique_ptr<FrameFunction> MakeExtremum(FunctionContext context) {
  const auto type = context.input;
  if (type.has_byte_offsets()) return std::make_unique<FoldInFrame<TextExtremumFold<max>>>(std::move(context));
  if (type.is_floating()) return std::make_unique<FoldInFrame<ExtremumFold<double, max>>>(std::move(context));
  if (type.id() == TypeId::Decimal128 || type == Type::UInt64)
    return std::make_unique<FoldInFrame<ExtremumFold<Int128, max>>>(std::move(context));
  return std::make_unique<FoldInFrame<ExtremumFold<int64_t, max>>>(std::move(context));
}

template <bool max>
std::unique_ptr<FrameFunction> MakeExtremeRow(FunctionContext context) {
  const auto type = context.by;
  if (type.has_byte_offsets()) return std::make_unique<ExtremeRowInFrame<std::string_view, max>>(std::move(context));
  if (type.is_floating()) return std::make_unique<ExtremeRowInFrame<double, max>>(std::move(context));
  if (type.id() == TypeId::Decimal128 || type == Type::UInt64) return std::make_unique<ExtremeRowInFrame<Int128, max>>(std::move(context));
  return std::make_unique<ExtremeRowInFrame<int64_t, max>>(std::move(context));
}

std::unique_ptr<FrameFunction> MakeFunction(FunctionContext context) {
  const auto type = context.input;
  switch (context.function.op) {
    case Op::CountRows: return std::make_unique<CountRowsInFrame>(std::move(context));
    case Op::Count: return std::make_unique<CountInFrame>(std::move(context));
    case Op::Sum:
    case Op::Avg:
      if (type.is_floating()) return std::make_unique<FoldInFrame<SumFold>>(std::move(context));
      return std::make_unique<ExactSumInFrame>(std::move(context));
    case Op::Min: return MakeExtremum<false>(std::move(context));
    case Op::Max: return MakeExtremum<true>(std::move(context));
    case Op::StddevSamp:
    case Op::StddevPop:
    case Op::VarSamp:
    case Op::VarPop: return std::make_unique<FoldInFrame<MomentsFold>>(std::move(context));
    case Op::Corr:
    case Op::CovarPop:
    case Op::CovarSamp:
    case Op::RegrSlope: return std::make_unique<PairsInFrame>(std::move(context));
    case Op::FirstKept:
      // The order of its key, see collected.h.
      return context.function.aggregate->decimal & 1 ? MakeExtremeRow<true>(std::move(context)) : MakeExtremeRow<false>(std::move(context));
    case Op::CountDistinct:
    case Op::SumDistinct:
    case Op::AvgDistinct:
      if (type.has_byte_offsets()) return std::make_unique<DistinctInFrame<TextKey>>(std::move(context));
      if (type.id() == TypeId::Decimal128) return std::make_unique<DistinctInFrame<Int128>>(std::move(context));
      return std::make_unique<DistinctInFrame<int64_t>>(std::move(context));
    case Op::QuantileCont:
    case Op::QuantileDisc:
      if (type.has_byte_offsets()) return std::make_unique<QuantileInFrame<std::string_view>>(std::move(context));
      if (type.is_floating()) return std::make_unique<QuantileInFrame<uint64_t>>(std::move(context));
      if (type.id() == TypeId::Decimal128 || type == Type::UInt64) return std::make_unique<QuantileInFrame<Int128>>(std::move(context));
      return std::make_unique<QuantileInFrame<int64_t>>(std::move(context));
    case Op::Lag:
    case Op::Lead:
    case Op::FirstValue:
    case Op::LastValue:
    case Op::NthValue: return std::make_unique<ValueInFrame>(std::move(context));
    case Op::EwmMean: return std::make_unique<DecayedMean>(std::move(context));
    case Op::TimeMean: return std::make_unique<TimeMeanInRange>(std::move(context));
    default: throw EngineError(ErrorCode::Internal, "no such window function");
  }
}
}  // namespace

class FramedFunctions {
 public:
  FramedFunctions(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const Schema& schema,
                  const WindowPlan& window, unsigned block_bits) {
    for (const auto& function : window.functions) {
      auto& slot = slots_.emplace_back();
      if (!WindowFrames::Handles(function)) continue;
      const auto known = std::ranges::find(bounds_, function.frame.get(), [](const auto& b) { return b->source(); });
      slot.bounds = size_t(known - bounds_.begin());
      if (known == bounds_.end())
        bounds_.push_back(std::make_unique<FrameBounds>(resource.get(), function.frame, schema, window));
      FunctionContext context{resource, budget, function,
          function.op == Op::CountRows ? Type::Int64 : schema.fields[function.column].type,
          HasSecondColumn(function.op) ? schema.fields[function.by].type : Type::Int64, block_bits};
      if (window.keys.size() > window.partition_keys) {
        context.order_column = window.keys[window.partition_keys].column;
        context.order = schema.fields[context.order_column].type;
      }
      slot.function = MakeFunction(std::move(context));
    }
  }
  Column Evaluate(size_t function, Type output, const SortedInput& input, size_t first, size_t count,
                  const QueryState& query) {
    auto& slot = slots_[function];
    const Interrupt interrupt{query};
    const auto& frames = bounds_[slot.bounds]->Compute(input, first, count, interrupt);
    return slot.function->Evaluate({input, frames, first, count, output, interrupt});
  }

 private:
  struct Slot {
    std::unique_ptr<FrameFunction> function;
    size_t bounds = 0;
  };
  std::vector<Slot> slots_;
  std::vector<std::unique_ptr<FrameBounds>> bounds_;
};

struct RangeFunctions::State {
  explicit State(std::pmr::memory_resource* resource) : frames(resource) { frames.scattered = true; }
  std::vector<std::unique_ptr<FrameFunction>> functions;
  FrameRows frames;
};
RangeFunctions::RangeFunctions(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
                               const Schema& input, std::span<const WindowFunction> functions, unsigned block_bits)
    : state_(std::make_unique<State>(resource.get())) {
  for (const auto& function : functions)
    state_->functions.push_back(MakeFunction({resource, budget, function,
        function.op == Op::CountRows ? Type::Int64 : input.fields[function.column].type,
        HasSecondColumn(function.op) ? input.fields[function.by].type : Type::Int64, block_bits}));
}
RangeFunctions::RangeFunctions(RangeFunctions&&) noexcept = default;
RangeFunctions::~RangeFunctions() = default;
Column RangeFunctions::Evaluate(size_t function, Type output, std::span<const Batch> batches,
                                std::span<const size_t> starts, std::span<const Stretch> stretches,
                                std::span<const RowRange> ranges, const QueryState& query, const TimeSpans* spans) {
  auto& frames = state_->frames;
  frames.partitions.clear();
  for (const auto& stretch : stretches) frames.partitions.push_back({stretch.first, stretch.count, stretch.rows});
  frames.ranges[0].assign(ranges.begin(), ranges.end());
  const SortedInput rows{batches, starts, {}, {}};
  return state_->functions[function]->Evaluate({rows, frames, 0, ranges.size(), output, Interrupt{query}, spans});
}

WindowFrames::WindowFrames(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget,
                           const Schema& input, const WindowPlan& window, unsigned block_bits)
    : functions_(std::make_unique<FramedFunctions>(std::move(resource), std::move(budget), input, window, block_bits)) {}
WindowFrames::WindowFrames(WindowFrames&&) noexcept = default;
WindowFrames::~WindowFrames() = default;

bool WindowFrames::Handles(const WindowFunction& function) {
  switch (function.op) {
    case Op::RowNumber:
    case Op::Rank:
    case Op::DenseRank: return false;
    case Op::Lag:
    case Op::Lead: return function.ignore_nulls;
    case Op::LastValue: return function.frame || !function.ignore_nulls;
    case Op::FirstValue:
    case Op::CountRows:
    case Op::Count:
    case Op::Sum:
    case Op::Avg:
    case Op::Min:
    case Op::Max: return function.frame != nullptr;
    default: return true;
  }
}

namespace {
// The rows of a frame relative to the current row, if both ends lie at a fixed number of rows.
struct FixedFrame {
  int64_t begin, end;  // The end is not part of the frame.
};
std::optional<FixedFrame> FixedRows(const WindowFunction& function, size_t limit) {
  const auto* frame = function.frame.get();
  if (!frame || frame->unit != WindowFrame::Unit::Rows || frame->exclude != WindowFrame::Exclude::None) return {};
  const auto distance = [&](const FrameEdge& edge) -> std::optional<int64_t> {
    if (edge.kind == FrameEdge::CurrentRow) return 0;
    if (edge.kind != FrameEdge::Offset || edge.distance > Int128(limit) || edge.distance < -Int128(limit)) return {};
    return static_cast<int64_t>(edge.distance);
  };
  const auto begin = distance(frame->start), last = distance(frame->end);
  if (!begin || !last) return {};
  return FixedFrame{*begin, *last + 1};
}
// Whether the bits of a result depend on where a fold of the frame was split.
bool SplitMatters(Op op, Type input) { return IsVariance(op) || IsPairStatistic(op) || (input.is_floating() && op != Op::FirstKept); }
}  // namespace

std::optional<RowReach> WindowFrames::Reach(const WindowFunction& function, Type input, size_t limit) {
  switch (function.op) {
    case Op::RowNumber: return RowReach{};
    case Op::Lag:
    case Op::Lead:
      if (function.ignore_nulls || function.offset > limit) return {};
      return function.op == Op::Lag ? RowReach{size_t(function.offset), 0} : RowReach{0, size_t(function.offset)};
    case Op::FirstValue:
    case Op::LastValue:
    case Op::NthValue:
      if (function.ignore_nulls) return {};
      break;
    case Op::CountRows:
    case Op::Count:
    case Op::Sum:
    case Op::Avg:
    case Op::Min:
    case Op::Max:
    case Op::StddevSamp:
    case Op::StddevPop:
    case Op::VarSamp:
    case Op::VarPop:
    case Op::Corr:
    case Op::CovarPop:
    case Op::CovarSamp:
    case Op::RegrSlope:
    case Op::FirstKept: break;
    default: return {};
  }
  const auto frame = FixedRows(function, limit);
  if (!frame) return {};
  // StartFor goes back by less than one row more than the frame has.
  const auto back = SplitMatters(function.op, input) ? std::max<int64_t>(0, frame->end - frame->begin) : 0;
  return RowReach{size_t(std::max<int64_t>(0, back - frame->begin)), size_t(std::max<int64_t>(0, frame->end - 1))};
}

// A FoldWindow splits a frame at `split_`. The first split is where the first frame begins. It
// moves when a frame begins after it, to the end of that frame. The frames here move by one row
// at a time, so each split lies one row more than the length of a frame after the last. A new
// FoldWindow splits at the start of its first frame. So it goes on like one that saw all rows
// if that start is one of these splits.
size_t WindowFrames::StartFor(const WindowFunction& function, Type input, size_t first) {
  if (!Handles(function) || !SplitMatters(function.op, input)) return first;
  const auto frame = FixedRows(function, SIZE_MAX >> 2);
  if (!frame || frame->end - frame->begin <= 1) return first;
  const auto split = std::max<int64_t>(0, frame->begin), begin = static_cast<int64_t>(first) + frame->begin;
  if (begin <= split) return 0;
  return first - size_t(begin - split) % size_t(frame->end - frame->begin + 1);
}

void WindowFrames::AddWorking(WorkingBound& bound, const WindowPlan& window) {
  for (const auto& function : window.functions) {
    if (!Handles(function)) continue;
    // Frame bounds of the rows being evaluated, and a block of partial results.
    const auto result = IsPairStatistic(function.op) ? sizeof(PairFold::Value) : sizeof(MomentsFold::Value);
    bound.Add(kInterruptRows, 3 * sizeof(RowRange) + 3 * 2 * std::max(result, function.op == Op::FirstKept ? sizeof(ExtremeRowFold<Int128, true>::Value) : 0));
  }
}

size_t WindowFrames::BytesPerRow(const WindowFunction& function) {
  switch (function.op) {
    // The number of the row's value. Then either an entry to sort or, for each value, a count and two sums.
    case Op::CountDistinct: case Op::SumDistinct: case Op::AvgDistinct:
      return sizeof(uint32_t) + std::max({sizeof(ValueNumbers<Int128>::Entry), sizeof(ValueNumbers<TextKey>::Entry),
                                          sizeof(uint32_t) + 2 * sizeof(double)});
    // The same number and an entry to sort. Then a row and a count for each value take less.
    case Op::QuantileCont: case Op::QuantileDisc:
      return sizeof(uint32_t) + std::max(sizeof(ValueNumbers<Int128>::Entry), sizeof(ValueNumbers<std::string_view>::Entry));
    // Its place, in a list that is copied when it grows to twice the size.
    default: return function.ignore_nulls ? 3 * sizeof(size_t) : 0;
  }
}

Column WindowFrames::Evaluate(size_t function, Type output, const SortedInput& input, size_t first, size_t count,
                              const QueryState& query) {
  return functions_->Evaluate(function, output, input, first, count, query);
}
}  // namespace quixote::detail
