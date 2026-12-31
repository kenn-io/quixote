// SPDX-License-Identifier: MIT
#include "temporal.h"
#include "kernels_ext.h"
#include "kernels_visit.h"
#include "nested.h"
#include "collected.h"
#include "string_ops.h"
#include "text_hash.h"
#include "vendor/arrow/bit_util.h"
#include <cassert>
#include <cmath>
#include <limits>

namespace quixote::detail {
namespace {
double Number(Int128 v, Type t) {
  return t.is_floating() ? FloatValue(v, t) : DecimalToFloat64(v, t.scale());
}

constexpr double kNaN = std::numeric_limits<double>::quiet_NaN();
constexpr Moments kUndefinedMoments{kNaN, kNaN};

bool FiniteMoments(const Moments& m) {
  return std::isfinite(m.mean) && std::isfinite(m.m2);
}

}  // namespace

// Chan's merge for two nonempty partials. A singleton infinity has zero m2
// until a second observation makes both moments undefined.
Moments MergeMoments(Moments left, uint64_t left_count, const Moments& right, uint64_t right_count) {
  if (!FiniteMoments(left) || !FiniteMoments(right)) return kUndefinedMoments;
  const double delta = right.mean - left.mean;
  if (!std::isfinite(delta)) return kUndefinedMoments;
  const double weight = double(right_count) / (left_count + right_count);
  left.mean += delta * weight;
  left.m2 += right.m2 + delta * (delta * weight) * left_count;
  return FiniteMoments(left) ? left : kUndefinedMoments;
}

double NumericValue(Int128 lane, Type type) { return Number(lane, type); }

bool GatherStringOffsets(const std::byte* offsets, std::span<const uint32_t> selection, int32_t* ends, uint64_t most) {
  ends[0] = 0;
  for (size_t i = 0; i < selection.size(); ++i) {
    int32_t pair[2];
    std::memcpy(pair, offsets + 4 * size_t(selection[i]), 8);
    const auto length = pair[1] - pair[0];
    if (length > std::numeric_limits<int32_t>::max() - ends[i]) {
      if (most <= static_cast<uint64_t>(std::numeric_limits<int32_t>::max())) return false;
      throw EngineError(ErrorCode::ResourceLimit, "UTF-8 data exceeds 32-bit offsets");
    }
    ends[i + 1] = ends[i] + length;
  }
  return static_cast<uint64_t>(ends[selection.size()]) <= most;
}

Column GatherStrings(const std::shared_ptr<QueryBudget>& budget, const Column& column,
                     std::span<const uint32_t> selection, uint64_t most) {
  assert(!Dictionary(column));
  if (column.offset_width == 8 || selection.empty() || column.validity.size())
    return MakeStrings(budget, selection.size(), column.offset_width, [&](size_t i) { return StringAt(column, selection[i]); }, most);
  const auto* src = column.values.data();
  const auto* offsets = column.offsets.data() + 4 * column.offset;
  auto out_offsets = MutableBuffer::Allocate(budget, CheckedSize(selection.size() + 1, 4));
  auto* ends = reinterpret_cast<int32_t*>(out_offsets.data());
  if (!GatherStringOffsets(offsets, selection, ends, most)) return {};
  auto values = MutableBuffer::Allocate(budget, ends[selection.size()]);
  auto* dest = values.data();
  for (size_t i = 0; i < selection.size(); ++i) {
    int32_t start;
    std::memcpy(&start, offsets + 4 * size_t(selection[i]), 4);
    auto length = ends[i + 1] - ends[i];
    if (length == 1) dest[ends[i]] = src[start];
    else if (length) std::memcpy(dest + ends[i], src + start, length);
  }
  return {std::move(values).Freeze(), {}, 0, 0, std::move(out_offsets).Freeze()};
}

void ThrowTooLarge(const Type& decimal) {
  throw EngineError(ErrorCode::Invalid, "a value has more digits than its type " + decimal.ToString() +
                                        " allows; cast the column to a decimal type with 38 digits");
}

bool ConvertNumeric(Int128 input, Type from, Type to, Int128& result, bool round) {
  if ((from.id() == TypeId::Timestamp && to.id() == TypeId::Timestamp) || (from.is_time() && to.is_time())) {
    int64_t ticks;
    if (!ConvertTicks(static_cast<int64_t>(input), from.unit(), to.unit(), ticks)) return false;
    result = ticks;
    return to.id() != TypeId::kTime32 || (ticks >= INT32_MIN && ticks <= INT32_MAX);
  }
  if ((from.is_duration() || from.is_time()) && to.is_duration()) {
    int64_t ticks;
    const auto part = TicksPerSecond(from.unit()) / TicksPerSecond(to.unit());
    if (part > 1) ticks = static_cast<int64_t>(input) / part;  // toward zero, so that a length and its negative stay equally long
    else if (!ConvertTicks(static_cast<int64_t>(input), from.unit(), to.unit(), ticks)) return false;
    result = ticks;
    return true;
  }
  if (from.is_duration() && to == kSecondsToCompare) {
    result = input * (TicksPerSecond(TimeUnit::Nano) / TicksPerSecond(from.unit()));
    return true;
  }
  if (from == Type::Date32 && to.id() == TypeId::Timestamp) {
    int64_t ticks;
    if (__builtin_mul_overflow(static_cast<int64_t>(input), 86400LL * TicksPerSecond(to.unit()), &ticks)) return false;
    result = ticks;
    return true;
  }
  if (from.id() == TypeId::Timestamp && to == Type::Date32) {
    const int64_t days = FloorQuotient(static_cast<int64_t>(input), 86400LL * TicksPerSecond(from.unit()));
    if (days < INT32_MIN || days > INT32_MAX) return false;
    result = days;
    return true;
  }
  if (from.id() == TypeId::Timestamp && to.is_time()) {
    const int64_t tpd = 86400LL * TicksPerSecond(from.unit());
    int64_t tod = static_cast<int64_t>(input) % tpd;
    if (tod < 0) tod += tpd;
    int64_t ticks;
    if (!ConvertTicks(tod, from.unit(), to.unit(), ticks)) return false;
    result = ticks;
    return to.id() != TypeId::kTime32 || (ticks >= INT32_MIN && ticks <= INT32_MAX);
  }
  if (from == Type::Date64() || to == Type::Date64()) {
    constexpr int64_t day_ms = 86400000;
    const auto value = static_cast<int64_t>(input);
    if (to == Type::Date32) {
      result = FloorQuotient(value, day_ms);
      return result >= INT32_MIN && result <= INT32_MAX;
    }
    if (to.id() == TypeId::Timestamp) {
      int64_t ticks;
      if (!ConvertTicks(value, TimeUnit::Milli, to.unit(), ticks)) return false;
      result = ticks;
      return true;
    }
    if (to != Type::Date64()) { result = value; return true; }
    // A date has whole days, also one that counts milliseconds. A time in seconds can be too late for these and its day not.
    const int64_t ticks_per_day = from == Type::Date32 ? 1 : from.id() == TypeId::Timestamp ? 86400LL * TicksPerSecond(from.unit()) : day_ms;
    result = Int128(FloorQuotient(value, ticks_per_day)) * day_ms;
    return result >= INT64_MIN && result <= INT64_MAX;
  }
  if (to == Type::Float32) {
    float value;
    if (from.is_floating()) {
      const auto x = FloatValue(input, from);
      value = static_cast<float>(x);
      if (std::isfinite(x) && !std::isfinite(value)) return false;
    } else if (from.scale()) {
      value = DecimalToFloat32(input, from.scale());
    } else {
      value = static_cast<float>(input);
    }
    result = std::bit_cast<int32_t>(value);
    return true;
  }
  if (to == Type::Boolean) { result = from.is_floating() ? FloatValue(input, from) != 0. : input != 0; return true; }
  if (to == Type::Float64) {
    result = std::bit_cast<int64_t>(Number(input, from));
    return true;
  }
  if (from.is_floating()) {
    const double x = FloatValue(input, from);
    if (!std::isfinite(x)) return false;
    if (to.id() == TypeId::Decimal128) return FloatToDecimal(x, to, round, result);
    if (round) {
      const double r = RoundHalfToEven(x);
      if (to == Type::UInt64) {
        if (r < 0.0 || r >= std::ldexp(1.0, 64)) return false;
        result = static_cast<uint64_t>(r);
        return true;
      }
      if (r < -std::ldexp(1.0, 63) || r >= std::ldexp(1.0, 63)) return false;
      result = static_cast<int64_t>(r);
      return to.integer_bits() ? FitsInteger(result, to) : true;
    }
    if (std::fabs(x) >= 0x1p127) return false;
    result = static_cast<Int128>(x);
  } else if (from.scale() > to.scale()) {
    const auto divisor = DecimalPower(from.scale() - to.scale());
    result = input / divisor;
    if (round) {
      const auto remainder = input % divisor;
      const auto half = divisor / 2;
      result += (remainder >= half) - (remainder <= -half);
    }
  } else if (__builtin_mul_overflow(input, DecimalPower(to.scale() - from.scale()), &result)) {
    return false;
  }
  if (to.id() == TypeId::Decimal128) return FitsDecimal(result, to);
  if (to.integer_bits()) return FitsInteger(result, to);
  return result >= INT64_MIN && result <= INT64_MAX;
}

namespace {
bool CompareResult(Op op, int cmp) {
  if (op == Op::Less) return cmp < 0;
  if (op == Op::LessEqual) return cmp <= 0;
  if (op == Op::NotEqual) return cmp != 0;
  return cmp == 0;
}
bool Extreme(const BoundExpr& e, Int128 candidate, Int128 current) {
  const auto cmp = e.type.is_floating()
                       ? FloatCompare(Number(candidate, e.type), Number(current, e.type))
                       : (candidate > current) - (candidate < current);
  return e.op == Op::Min ? cmp < 0 : cmp > 0;
}
Int128 Stored(const BoundExpr& e, const Accumulator& a, const DecimalSum* d) {
  if (e.type == Type::UInt64) return a.sum;
  return e.type.id() == TypeId::Decimal128 ? std::bit_cast<Int128>(d->low)
                                           : std::bit_cast<int64_t>(a.sum);
}
void Store(const BoundExpr& e, Int128 v, Accumulator& a, DecimalSum* d) {
  if (e.type.id() == TypeId::Decimal128)
    d->low = v;
  else
    a.sum = static_cast<uint64_t>(v);
}
void UpdateStringExtremum(const BoundExpr& e, std::string_view candidate, Accumulator& state,
                          AggregateStorage& aggregate_storage, KeptStrings* kept) {
  const auto op = e.op;
  if (!state.count) {
    if (op == Op::AnyValue && kept) {
      state.sum = kept->Keep(aggregate_storage.strings, candidate, &e);
      return;
    }
    // MIN and MAX replace their string in place, so each group owns its own.
    state.sum = aggregate_storage.strings.size();
    aggregate_storage.strings.emplace_back(candidate);
    return;
  }
  if (op == Op::AnyValue) return;
  auto& winner = aggregate_storage.strings[state.sum];
  if (op == Op::Min ? candidate < winner : candidate > winner) winner.assign(candidate);
}
// A lane is sign-extended, or zero-extended for an unsigned type, and so are its combinations.
void CombineBits(Op op, uint64_t lane, Accumulator& a) {
  if (!a.count) a.sum = lane;
  else if (op == Op::BitAnd) a.sum &= lane;
  else if (op == Op::BitOr) a.sum |= lane;
  else a.sum ^= lane;
}
void AddDouble(Accumulator& a, double value) {
  a.sum = std::bit_cast<uint64_t>(std::bit_cast<double>(a.sum) + value);
}
Int128 AverageTotal(const Accumulator& a, const AggregateStorage& storage, const Type& input) {
  if (a.count > kInlineAverageRows) return storage.numbers[a.sum].total;
  return input.is_unsigned_integer() ? Int128{a.sum} : Int128{std::bit_cast<int64_t>(a.sum)};
}
}  // namespace

void AddLargeAverage(Accumulator& a, AggregateStorage& storage, const Type& input, Int128 sum, uint64_t count) {
  if (count > UINT64_MAX - a.count) throw EngineError(ErrorCode::Invalid, "average row count overflow");
  if (a.count <= kInlineAverageRows) {
    a.sum = storage.Keep({.total = AverageTotal(a, storage, input)});
  }
  storage.numbers[a.sum].total += sum;
  a.count += count;
}

size_t KeptStrings::Keep(std::pmr::vector<std::pmr::string>& strings, std::string_view text, const void* column) {
  // At least twice as many slots as kinds keeps a lookup to a probe or two,
  // and the largest table, of 128 KiB, fits the second-level cache.
  constexpr size_t kFewestSlots = 64, kMostKinds = 16384;
  auto found = std::ranges::find(columns, column, &Column::id);
  if (found == columns.end()) {
    columns.push_back({column, std::pmr::vector<uint32_t>(kFewestSlots, 0, columns.get_allocator())});
    found = columns.end() - 1;
  }
  auto& [_, slots, kinds] = *found;
  const auto index = strings.size();
  // An index past 32 bits cannot be recorded; nor can anything once the table is gone.
  if (slots.empty() || index >= UINT32_MAX) {
    strings.emplace_back(text);
    return index;
  }
  auto place = [&](std::string_view value) -> uint32_t& {
    const auto mask = slots.size() - 1;
    auto at = HashText(value) & mask;
    while (slots[at] && strings[slots[at] - 1] != value) at = (at + 1) & mask;
    return slots[at];
  };
  auto& slot = place(text);
  if (slot) return slot - 1;
  strings.emplace_back(text);
  slot = static_cast<uint32_t>(index + 1);
  if (++kinds == kMostKinds) {
    std::pmr::vector<uint32_t>(columns.get_allocator()).swap(slots);
    return index;
  }
  if (kinds * 2 <= slots.size()) return index;
  std::pmr::vector<uint32_t> old(std::min(slots.size() * 4, kMostKinds * 2), 0, columns.get_allocator());
  old.swap(slots);
  for (const auto entry : old)
    if (entry) place(strings[entry - 1]) = entry;
  return index;
}
bool ExtendedOp(const BoundExpr& e) {
  return e.op == Op::Cast || e.op == Op::Modulo || e.op == Op::IntDivide || e.op == Op::Divide || e.op == Op::Negate ||
         (e.right &&
          (e.left->type.is_nested() || e.left->type.has_byte_offsets() || e.left->type.is_floating() || (e.left->type.integer_bits() && e.left->type != Type::Int64)));
}
void EvaluateExtended(const BoundExpr& e, const Vector& left, const Vector& right, uint64_t count,
                      Selection selected, KernelScratch::Slot& out, uint8_t* validity, uint8_t* errors,
                      bool& failed) {
  if (e.op == Op::Divide && e.value == kAverageOfSum) {
    const int scale = e.left->type.id() == TypeId::Decimal128 ? e.left->type.scale() : 0;
    for (uint64_t j = 0; j < (selected ? selected->size() : count); ++j) {
      const auto i = selected ? (*selected)[j] : j;
      const bool valid = IsValid(left, i) && IsValid(right, i);
      if (validity) bits::SetBitTo(validity, i, valid);
      if (!valid) continue;
      DecimalSum sum;
      sum.Add(ReadLane(left, i));
      const auto rows = static_cast<uint64_t>(ReadLane(right, i));
      out.values[i] = e.type == Type::Int64 ? sum.WholeAverage(rows) : std::bit_cast<int64_t>(sum.Average(rows, scale));
    }
    return;
  }
  if (EvaluateNumbers(e, left, right, count, selected, out.values.data(), validity, errors, failed)) return;
  auto type = e.left->type;
  if (e.op == Op::Cast && e.type == Type::Float64 && type.id() == TypeId::Decimal128) {
    // This cast always works, so a row needs nothing but its number.
    const int scale = type.scale();
    for (uint64_t j = 0; j < (selected ? selected->size() : count); ++j) {
      const auto i = selected ? (*selected)[j] : j;
      const bool valid = !left.validity || bits::GetBit(left.validity, left.offset + i);
      if (validity) bits::SetBitTo(validity, i, valid);
      if (valid && !(left.errors && bits::GetBit(left.errors, i)))
        out.values[i] = std::bit_cast<int64_t>(DecimalToFloat64(ReadLane(left, i), scale));
    }
    return;
  }
  for (uint64_t j = 0; j < (selected ? selected->size() : count); ++j) {
    const auto i = selected ? (*selected)[j] : j;
    const bool valid = (!left.validity || bits::GetBit(left.validity, left.offset + i)) &&
                       (!right.validity || bits::GetBit(right.validity, right.offset + i));
    if (validity) bits::SetBitTo(validity, i, valid);
    // Evaluate propagates child errors after combining operand validity.
    if (!valid || (left.errors && bits::GetBit(left.errors, i)) ||
        (right.errors && bits::GetBit(right.errors, i))) continue;
    auto a = ReadLane(left, i), b = ReadLane(right, i);
    Int128 v = 0;
    bool ok = true;
    if (e.op == Op::Cast) {
      ok = ConvertNumeric(a, type, e.type, v, !(e.value & kCastTruncates));
      if (!ok && (e.value & kCastTries)) {
        ok = true;
        v = 0;
        if (validity) bits::SetBitTo(validity, i, false);
      }
    } else if (e.op == Op::Modulo) {
      if (type == Type::Float32)
        v = std::bit_cast<int32_t>(std::fmod(Float32Value(a), Float32Value(b)));
      else if (type == Type::Float64)
        v = std::bit_cast<int64_t>(std::fmod(FloatValue(a, type), FloatValue(b, type)));
      else if (b == 0) ok = false;
      else if (type.id() == TypeId::Decimal128) v = a % b;
      else if (b != -1) v = a % b;
    } else if (e.op == Op::IntDivide) {
      if (type == Type::Float32) {
        const float y = Float32Value(b);
        if (y == 0.0f) ok = false;
        else v = std::bit_cast<int32_t>(Float32Value(a) / y);
      } else if (type == Type::Float64) {
        const double y = FloatValue(b, type);
        if (y == 0.0) ok = false;
        else v = std::bit_cast<int64_t>(FloatValue(a, type) / y);
      } else if (b == 0 || (b == -1 && type.integer_bits() && a == IntegerMinimum(type))) {
        ok = false;
      } else {
        v = a / b;
      }
    } else if (type == Type::Float32) {
      float x = Float32Value(a), y = Float32Value(b);
      if (e.type == Type::Boolean)
        v = CompareResult(e.op, FloatCompare(x, y));
      else
        v = std::bit_cast<int32_t>(e.op == Op::Negate ? -x : e.op == Op::Add ? x + y :
                                   e.op == Op::Subtract ? x - y : e.op == Op::Divide ? x / y : x * y);
    } else if (e.op == Op::Divide) {
      v = std::bit_cast<int64_t>(Number(a, type) / Number(b, e.right->type));
    } else if (type.has_byte_offsets()) {
      v = CompareResult(e.op, ReadString(left, i)->compare(*ReadString(right, i)));
    } else if (type == Type::Float64) {
      double x = Number(a, type), y = Number(b, type);
      if (e.type == Type::Boolean)
        v = CompareResult(e.op, FloatCompare(x, y));
      else
        v = std::bit_cast<int64_t>(e.op == Op::Negate     ? -x
                                   : e.op == Op::Add      ? x + y
                                   : e.op == Op::Subtract ? x - y
                                                          : x * y);
    } else if (type.id() == TypeId::Decimal128) {
      ok = !__builtin_sub_overflow(Int128{0}, a, &v) && FitsDecimal(v, type);
    } else if (e.type == Type::Boolean) {
      v = CompareResult(e.op, (a > b) - (a < b));
    } else {
      const UInt128 x = a, y = b;
      const auto word = e.op == Op::Negate     ? -x
                        : e.op == Op::Add      ? x + y
                        : e.op == Op::Subtract ? x - y
                                               : x * y;
      const int width = type.integer_bits();
      const uint64_t mask = UINT64_MAX >> (64 - width);
      const uint64_t low = static_cast<uint64_t>(word) & mask;
      v = low;
      if (!type.is_unsigned_integer() && (low >> (width - 1))) v -= Int128{1} << width;
      if (e.can_overflow) {
        Int128 exact;
        ok = !(e.op == Op::Multiply ? __builtin_mul_overflow(a, b, &exact) : e.op == Op::Add ? __builtin_add_overflow(a, b, &exact)
               : e.op == Op::Subtract ? __builtin_sub_overflow(a, b, &exact) : __builtin_sub_overflow(Int128{0}, a, &exact)) && exact == v;
      }
    }
    if (!ok) {
      failed = true;
      bits::SetBitTo(errors, i, true);
    }
    if (e.type.id() == TypeId::Decimal128)
      out.decimals[i] = v;
    else
      out.values[i] = static_cast<int64_t>(v);
  }
}
void MergeCollected(const BoundExpr& e, Accumulator& state, AggregateStorage& storage, std::string_view bytes,
                    uint64_t count) {
  if (!count) return;
  MergeStored(e, bytes, CollectedBytes(state, storage));
  state.count += count;
}
void AccumulateExtended(const BoundExpr& e, const Vector& v, uint64_t row, Accumulator& a,
                        DecimalSum* wide, AggregateStorage& aggregate_storage, KeptStrings* kept) {
  if (v.validity && !bits::GetBit(v.validity, v.offset + row)) return;
  if (e.op == Op::KeepNumber) {
    const RankedNumbers numbers(e, v);
    if (RankedNumbers::Key key; numbers.Read(row, key)) {
      Int128 value;
      const bool valid = numbers.Value(row, value);
      KeepNumber(a, *wide, {numbers.Rank(row, key), value, valid});
    }
    return;
  }
  if (StoresBytes(e.op)) {
    if (!Collects(v, row)) return;
    AddToStored(e, v, row, CollectedBytes(a, aggregate_storage));
    ++a.count;
    return;
  }
  if (e.type.is_nested() && e.op == Op::AnyValue) {
    if (!a.count) {
      a.sum = aggregate_storage.strings.size();
      auto& saved = aggregate_storage.strings.emplace_back();
      AppendCell(saved, e.type, CellAt(e.type, v, row));
    }
  } else if (e.type.has_byte_offsets() || e.type.is_nested()) {  // the least or greatest list has the least or greatest key
    UpdateStringExtremum(e, *ReadString(v, row), a, aggregate_storage, kept);
  } else {
    auto value = ReadLane(v, row);
    if (IsVariance(e.op)) {
      const auto x = Number(value, e.left->type);
      if (!a.count) {
        a.sum = aggregate_storage.Keep({.moments = {x, 0.}});
      } else {
        auto& m = aggregate_storage.numbers[a.sum].moments;
        const auto delta = x - m.mean;
        m.mean += delta / (a.count + 1);
        m.m2 += delta * (x - m.mean);
        if (!FiniteMoments(m)) m = kUndefinedMoments;
      }
    } else if (IsBitwiseAggregate(e.op)) {
      CombineBits(e.op, static_cast<uint64_t>(value), a);
    } else if (e.op == Op::AnyValue) {
      if (!a.count) Store(e, value, a, wide);
    } else if (e.op == Op::Min || e.op == Op::Max) {
      if (!a.count || Extreme(e, value, Stored(e, a, wide))) Store(e, value, a, wide);
    } else if (e.left->type.is_floating())
      AddDouble(a, Number(value, e.left->type));
    else if (!wide)
      return AddNarrowAverage(a, aggregate_storage, e.left->type, value, 1);
    else
      wide->Add(value);
  }
  ++a.count;
}
namespace {
// One step of Welford's method for a state that has `count` values.
inline void AddToMoments(double& mean, double& m2, uint64_t count, double x) {
  const double delta = x - mean, next = mean + delta / static_cast<double>(count + 1), sum = m2 + delta * (x - next);
  const bool finite = std::isfinite(next) && std::isfinite(sum);
  // Two stores and no copy of a Moments. A load of both halves at once would wait for the stores of the row before.
  mean = finite ? next : kNaN;
  m2 = finite ? sum : kNaN;
}

void AccumulateMoments(const Type& type, const Vector& v, uint64_t rows, Selection selection, const RowStates& to) {
  auto& numbers = to.storage.numbers;
  const auto valid = [bits = v.validity, offset = v.offset](uint64_t row) { return !bits || bits::GetBit(bits, offset + row); };
  Doubles values;
  for (uint64_t at = 0; at < rows; at += kLaneBlock) {
    const LaneRows block{at, std::min(kLaneBlock, rows - at), selection ? selection->data() + at : nullptr};
    LoadDoubles(v, type, block, values);
    if (!to.ids) {
      // All rows wait for the row before them, so the state stays in registers.
      auto& state = *to.states;
      uint64_t i = 0;
      while (!state.count && i < block.count) {
        if (valid(block[i])) {
          state.sum = to.storage.Keep({.moments = {values[i], 0.}});
          state.count = 1;
        }
        ++i;
      }
      if (i == block.count) continue;
      auto& kept = numbers[state.sum].moments;
      double mean = kept.mean, m2 = kept.m2;
      uint64_t count = state.count;
      for (; i < block.count; ++i)
        if (valid(block[i])) AddToMoments(mean, m2, count++, values[i]);
      kept = {mean, m2};
      state.count = count;
      continue;
    }
    const bool prefetch = numbers.size() >= kLargeGrouping;
    const auto of = [&](uint64_t row) -> Accumulator& { return to.states[size_t{to.ids[std::min(row, rows - 1)]} * to.stride]; };
    for (uint64_t i = 0; i < block.count; ++i) {
      if (prefetch) {
        // As in PrefetchStored, but the numbers are two loads away.
        __builtin_prefetch(&of(at + i + 16), 1, 1);
        if (const auto& later = of(at + i + 8); later.count) __builtin_prefetch(&numbers[later.sum], 1, 1);
      }
      if (!valid(block[i])) continue;
      auto& state = of(at + i);
      if (state.count) {
        auto& kept = numbers[state.sum].moments;
        AddToMoments(kept.mean, kept.m2, state.count, values[i]);
      } else {
        state.sum = to.storage.Keep({.moments = {values[i], 0.}});
      }
      ++state.count;
    }
  }
}
}  // namespace

bool AccumulateLanes(const BoundExpr& e, const Vector& v, uint64_t rows, Selection selection, const RowStates& to) {
  if (e.op == Op::Collect) return CollectNumbers(e.left->type, v, rows, selection, to);
  if (e.op == Op::CoMoments) return AddPairs(e, v, rows, selection, to), true;
  if (IsVariance(e.op)) return AccumulateMoments(e.left->type, v, rows, selection, to), true;
  // By value, here and below: the loops write to memory that a compiler cannot tell from what is behind a reference.
  const auto type = e.left->type;
  const auto* ids = to.ids;
  auto* states = to.states;
  auto* wide = to.wide;
  const auto stride = to.stride, wide_stride = to.wide_stride;
  const bool minimum = e.op == Op::Min, extreme = minimum || e.op == Op::Max;
  const auto valid = [bits = v.validity, offset = v.offset](uint64_t row) { return !bits || bits::GetBit(bits, offset + row); };
  if (type.id() == TypeId::Decimal128) {
    if (!extreme) return false;
    VisitDecimals(v, [&](auto get) {
      for (uint64_t r = 0; r < rows; ++r) {
        const auto row = selection ? (*selection)[r] : r;
        if (!valid(row)) continue;
        const size_t id = ids ? ids[r] : 0;
        auto& state = states[id * stride];
        auto& best = wide[id * wide_stride].low;
        const Int128 value = get(row), current = std::bit_cast<Int128>(best);
        if (!state.count || (minimum ? value < current : value > current)) best = std::bit_cast<UInt128>(value);
        ++state.count;
      }
    });
    return true;
  }
  if (!type.integer_bits() && !type.is_floating() && !type.is_date() && !type.has_unit())
    return false;
  const auto each = [&](auto add) {
    static constexpr std::array<uint32_t, kLaneBlock> kFirst{};
    LaneBlock lanes;
    for (uint64_t at = 0; at < rows; at += kLaneBlock) {
      const LaneRows block{at, std::min(kLaneBlock, rows - at), selection ? selection->data() + at : nullptr};
      const auto* own = ids ? ids + at : kFirst.data();
      LoadLanes(v, block, lanes);
      for (uint64_t i = 0; i < block.count; ++i)
        if (valid(block[i])) add(states[size_t{own[i]} * stride], lanes[i], own[i]);
    }
    return true;
  };
  if (extreme) {
    // The first of equal values stays, as 0.0 and -0.0 are.
    const auto keep = [&](auto better) {
      return each([better](Accumulator& state, int64_t value, size_t) {
        if (!state.count || better(value, static_cast<int64_t>(state.sum))) state.sum = static_cast<uint64_t>(value);
        ++state.count;
      });
    };
    if (type.is_floating()) {
      return keep([type, order = minimum ? -1 : 1](int64_t a, int64_t b) {
        return FloatCompare(FloatValue(a, type), FloatValue(b, type)) == order;
      });
    }
    // Turning all bits around turns the order around, and turning the first one moves the unsigned
    // numbers from 2^63 on above the others.
    const int64_t turn = (minimum ? 0 : -1) ^ (type == Type::UInt64 ? INT64_MIN : 0);
    return keep([turn](int64_t a, int64_t b) { return (a ^ turn) < (b ^ turn); });
  }
  if (e.op != Op::Avg && !(e.op == Op::Sum && type.is_floating())) return false;
  if (type.is_floating()) return each([type](Accumulator& state, int64_t value, size_t) {
    AddDouble(state, FloatValue(value, type));
    ++state.count;
  });
  if (NarrowAverage(e)) return each([type, &storage = to.storage](Accumulator& state, int64_t value, size_t) {
    AddNarrowAverage(state, storage, type, value, 1);
  });
  if (!type.integer_bits()) return false;
  return each([wide, wide_stride, whole = type.is_unsigned_integer()](Accumulator& state, int64_t value, size_t id) {
    wide[id * wide_stride].Add(whole ? Int128{static_cast<uint64_t>(value)} : Int128{value});
    ++state.count;
  });
}
void MergeExtended(const BoundExpr& e, Accumulator& a, DecimalSum* wide, AggregateStorage& aggregate_storage,
                   const Accumulator& b, const DecimalSum* other, const AggregateStorage& source, KeptStrings* kept) {
  if (!b.count) return;
  if (StoresBytes(e.op)) return MergeCollected(e, a, aggregate_storage, source.strings[b.sum], b.count);
  if (e.op == Op::KeepNumber)
    return KeepNumber(a, *wide, {other->high, static_cast<Int128>(other->low), b.sum != 0}, b.count);
  if (e.type.has_byte_offsets() || e.type.is_nested()) {
    UpdateStringExtremum(e, source.strings[b.sum], a, aggregate_storage, kept);
  } else if (IsVariance(e.op)) {
    const auto& from = source.numbers[b.sum].moments;
    if (!a.count) {
      a.sum = aggregate_storage.Keep({.moments = from});
    } else {
      auto& m = aggregate_storage.numbers[a.sum].moments;
      m = MergeMoments(m, a.count, from, b.count);
    }
  } else if (IsBitwiseAggregate(e.op)) {
    CombineBits(e.op, b.sum, a);
  } else if (e.op == Op::AnyValue) {
    if (!a.count) Store(e, Stored(e, b, other), a, wide);
  } else if (e.op == Op::Min || e.op == Op::Max) {
    auto value = Stored(e, b, other);
    if (!a.count || Extreme(e, value, Stored(e, a, wide))) Store(e, value, a, wide);
  } else if (e.left->type.is_floating())
    AddDouble(a, std::bit_cast<double>(b.sum));
  else if (!wide)
    return AddNarrowAverage(a, aggregate_storage, e.left->type, AverageTotal(b, source, e.left->type), b.count);
  else
    wide->Merge(*other);
  a.count += b.count;
}
Int128 FinishExtended(const BoundExpr& e, const Accumulator& a, const DecimalSum* wide,
                      const AggregateStorage* storage) {
  if (!AggregateValid(e.op, a)) return 0;
  if (IsVariance(e.op)) {
    const auto m2 = storage->numbers[a.sum].moments.m2;
    const bool sample = e.op == Op::VarSamp || e.op == Op::StddevSamp;
    double variance = m2 / (a.count - sample);
    if (e.op == Op::StddevSamp || e.op == Op::StddevPop) {
      if (variance < 0 && std::isfinite(variance)) variance = 0.;
      variance = std::sqrt(variance);
    }
    return std::bit_cast<int64_t>(variance);
  }
  if (e.op == Op::KeepNumber) return static_cast<Int128>(wide->low);
  if (e.op != Op::Avg) return Stored(e, a, wide);
  if (e.left->type.is_floating()) return std::bit_cast<int64_t>(std::bit_cast<double>(a.sum) / a.count);
  DecimalSum sum;
  if (!wide) sum.Add(AverageTotal(a, *storage, e.left->type));
  if (e.type == Type::Int64) return (wide ? *wide : sum).WholeAverage(a.count);
  return std::bit_cast<int64_t>((wide ? *wide : sum).Average(a.count, e.left->type.scale()));
}

void ThrowSumOverflow(const Place& sum) {
  ThrowAt(sum, ErrorCode::Invalid, kIntegerSumOverflow);
}
}  // namespace quixote::detail
