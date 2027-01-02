// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include "string_ops_view.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"
#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <limits>

namespace quixote::detail {
// Views refer to the invocation's columns, literal nodes, or kernel scratch.
struct NestedRow;
struct Vector {
  enum Kind { Scalar, Integers, Bitmap, Integers32, DecimalScalar, Decimal32, Decimal64, Decimal128,
              Int8, Int16, UInt8, UInt16, UInt32, UInt64 } kind = Scalar;
  const std::byte* values = nullptr;
  const uint8_t* validity = nullptr;
  uint64_t offset = 0;
  int64_t scalar = 0;
  const uint8_t* errors = nullptr;
  Int128 decimal = 0;
  const Column* string_column = nullptr;
  std::string_view string_literal;
  const std::string_view* strings = nullptr;
  const Column* nested_column = nullptr;
  const NestedRow* nested_rows = nullptr;
  const Vector* packed_fields = nullptr;
  // For a struct with packed_fields, the place of its first row (see KernelScratch). It is where numbers have a
  // constant, because some windows make a vector for each row, and every byte more costs them.
  uint64_t place() const { return static_cast<uint64_t>(scalar); }
};
Vector ColumnVector(const Type&, const Column&, uint64_t begin = 0);
// The bits of a bitmap from `first` on, at most 64. No byte after the last of them is read.
inline uint64_t BitsAt(const uint8_t* bitmap, uint64_t first, uint64_t count) {
  // They can lie in nine bytes.
  const auto shift = first % 8, bytes = (shift + count + 7) / 8;
  uint64_t word = 0;
  if (bytes >= 8) std::memcpy(&word, bitmap + first / 8, 8);
  else std::memcpy(&word, bitmap + first / 8, bytes);
  word >>= shift;
  if (bytes == 9) word |= uint64_t{bitmap[first / 8 + 8]} << (64 - shift);
  return count < 64 ? word & ((uint64_t{1} << count) - 1) : word;
}
inline float Float32Value(Int128 lane) { return std::bit_cast<float>(static_cast<int32_t>(lane)); }
inline double FloatValue(Int128 lane, Type type) {
  return type == Type::Float32 ? Float32Value(lane) : std::bit_cast<double>(static_cast<int64_t>(lane));
}
template<typename Float>
int64_t FloatKey(Float value) {
  using Bits = std::conditional_t<sizeof(Float) == 4, int32_t, int64_t>;
  return std::bit_cast<Bits>(std::isnan(value) ? std::numeric_limits<Float>::quiet_NaN() :
                             value == 0 ? Float{0} : value);
}
Vector EvaluateExprOp(const BoundExpr&, const Vector&, const Vector&, const Vector&, uint64_t,
                      Selection, KernelScratch::Slot&, const QueryState* query = nullptr);
// CASE, COALESCE, GREATEST, LEAST and NULLIF, or false for an operator or types that EvaluateExprOp has to do.
// Whether the operator computes blocks of rows, and not one row after the other, which takes many times as long.
bool RunsInBlocks(Op op);
bool EvaluateChoice(const BoundExpr&, const Vector& left, const Vector& right, const Vector& other, uint64_t count,
                    Selection, KernelScratch::Slot&, Vector& result);
// The rows for which to compute an operand of CASE, COALESCE, AND or OR once `decides`, the first one, is known:
// those that need it, if it is expensive and enough others do not, or else all that are selected. The error of
// a value that is not needed is dropped anyway. AND and OR report every error, so the operand must have none.
// `otherwise` is the last operand of a CASE.
Selection RowsThatNeed(KernelScratch&, Op, const BoundExpr& operand, bool otherwise, const Vector& decides, uint64_t begin,
                       uint64_t count, Selection, bool narrow_decimals);
// Whether a cast changes the type of a time only, and none of the stored numbers.
bool KeepsLanes(const BoundExpr& cast);
// Whether the operator computes many rows at once. All others go row by row.
bool RunsInBlocks(Op);
// Whether AND or OR should compute its second operand first, because only the first one is expensive.
bool SecondGoesFirst(const KernelScratch&, const BoundExpr& expr, uint64_t begin, uint64_t count, Selection, bool narrow_decimals);
// The rows where a simple condition is true, as bits. An unknown one is not. False if it is not that simple.
bool EvaluateCondition(KernelScratch&, const BoundExpr& condition, std::span<const Column>, uint64_t begin, uint64_t count,
                       Selection, Vector& result);
// CASE with several arms whose conditions are simple. Its result lies in `slot`. False if they are not that simple.
bool EvaluateArms(KernelScratch&, size_t slot, const BoundExpr& expr, std::span<const Column>, uint64_t begin, uint64_t count,
                  Selection, bool narrow_decimals, Vector& result);
// A numeric lane as a floating-point number.
double NumericValue(Int128 lane, Type type);
Moments MergeMoments(Moments left, uint64_t left_count, const Moments& right, uint64_t right_count);
inline int FloatCompare(double a, double b) {
  if (std::isnan(a) || std::isnan(b)) return int(std::isnan(a)) - int(std::isnan(b));
  return (a > b) - (a < b);
}
inline Int128 IntegerMinimum(Type type) {
  return type.is_unsigned_integer() ? 0 : -(Int128{1} << (type.integer_bits() - 1));
}
inline bool FitsInteger(Int128 value, Type type) {
  const auto minimum = IntegerMinimum(type);
  return value >= minimum && value <= minimum + (Int128{1} << type.integer_bits()) - 1;
}
inline double RoundHalfToEven(double x) noexcept {
  // |x| >= 2^52 has no fractional part in IEEE-754 binary64.
  if (!std::isfinite(x) || std::fabs(x) >= 0x1p52) return x;
  const double lo = std::floor(x);
  const double frac = x - lo;
  if (frac > 0.5) return lo + 1.0;
  if (frac < 0.5) return lo;
  return std::fmod(lo, 2.0) == 0.0 ? lo : lo + 1.0;
}
bool ConvertNumeric(Int128 input, Type from, Type to, Int128& result, bool round = false);
// Parts of dates and timestamps, their truncation to years, quarters and months, intervals added to them, and their
// differences. False for all others.
bool EvaluateDates(const BoundExpr&, const Vector& left, const Vector& right, uint64_t count, Selection, KernelScratch::Slot&,
                   Vector& result);
// Numbers, dates and timestamps as text, also with a time format. False for all others.
bool EvaluateFormat(const BoundExpr&, const Vector& from, uint64_t count, Selection, KernelScratch::Slot&, Vector& result);
// The characters or bytes of texts. False for all others.
bool EvaluateLengths(const BoundExpr&, const Vector& from, uint64_t count, Selection, KernelScratch::Slot&, Vector& result);
// The days of a date since 1970, or false if there is no such date or it is out of the range of a Date32.
bool MakeDate(Int128 year, Int128 month, Int128 day, int64_t& days);
// ABS and rounding of decimals and floating-point numbers, and functions of one or two numbers that give a
// DOUBLE. False for all others.
bool EvaluateMath(const BoundExpr&, const Vector& left, const Vector& right, uint64_t count, Selection, KernelScratch::Slot&,
                  Vector& result);
// With `most` it copies nothing if there are more bytes, and the column has no offsets then.
Column GatherStrings(const std::shared_ptr<QueryBudget>&, const Column&, std::span<const uint32_t>, uint64_t most = UINT64_MAX);
// The result of +, - or * for decimals in `values` of the slot, if all numbers fit in 64 bits. If an operand has a bitmap
// for NULLs, that of the result is `validity` of the slot, and what stands in the place of a NULL does not matter.
bool TryDecimal64(const BoundExpr&, const Vector&, const Vector&, size_t, KernelScratch::Slot&);
bool ExtendedOp(const BoundExpr&);
// BETWEEN in blocks, for numbers, dates and times of up to 64 bits. Returns false, and leaves the rows to a slower loop, for
// all else.
bool EvaluateBetween(const BoundExpr&, const Vector& value, const Vector& low, const Vector& high, uint64_t count, Selection,
                     KernelScratch::Slot& out, Vector& result);
// Evaluates an operator on integers or floating-point numbers, or returns false if number_ops.cc does not have it.
// `validity` has a bit for each row, or is null if no operand has nulls. So has `errors`, where bits are only
// set, or it is null for an operator that cannot fail.
bool EvaluateNumbers(const BoundExpr&, const Vector& left, const Vector& right, uint64_t count, Selection,
                      int64_t* values, uint8_t* validity, uint8_t* errors, bool& failed);
void EvaluateExtended(const BoundExpr&, const Vector&, const Vector&, uint64_t, Selection,
                      KernelScratch::Slot&, uint8_t* validity, uint8_t* errors, bool& failed);
template <class T>
T LoadLane(const Vector& v, uint64_t i) {
  T value;
  std::memcpy(&value, v.values + (v.offset + i) * sizeof(T), sizeof(T));
  return value;
}

inline Int128 ReadLane(const Vector& v, uint64_t i) {
  switch (v.kind) {
    case Vector::Scalar:
      return v.scalar;
    case Vector::DecimalScalar:
      return v.decimal;
    case Vector::Int8: return LoadLane<int8_t>(v, i);
    case Vector::Int16: return LoadLane<int16_t>(v, i);
    case Vector::UInt8: return LoadLane<uint8_t>(v, i);
    case Vector::UInt16: return LoadLane<uint16_t>(v, i);
    case Vector::UInt32: return LoadLane<uint32_t>(v, i);
    case Vector::UInt64: return LoadLane<uint64_t>(v, i);
    case Vector::Bitmap:
      return bits::GetBit(reinterpret_cast<const uint8_t*>(v.values), v.offset + i);
    case Vector::Integers32:
    case Vector::Decimal32:
      return LoadLane<int32_t>(v, i);
    case Vector::Decimal128:
      return LoadLane<Int128>(v, i);
    default:
      return LoadLane<int64_t>(v, i);
  }
}
[[noreturn]] void ThrowTooLarge(const Type& decimal);
// The 64 bits that a number of up to 64 bits, or a decimal of up to 18 digits, is stored in. Use this
// wherever a lane of such a type is cut to 64 bits. A decimal column from Arrow is taken without a look at
// its values, so one of them can be larger than its type allows, and its low bits are another number.
inline int64_t Lane64(Int128 lane, const Type& type) {
  const auto low = static_cast<int64_t>(lane);
  if (low != lane && type.id() == TypeId::Decimal128) [[unlikely]] ThrowTooLarge(type);
  return low;
}
inline bool IsValid(const Vector& value, uint64_t row) noexcept {
  return !value.validity || bits::GetBit(value.validity, value.offset + row);
}
// The rows of one block of a batch: `count` from `begin` on, or those in `selected`.
struct LaneRows {
  uint64_t begin, count;
  const uint32_t* selected;
  uint64_t operator[](uint64_t i) const { return selected ? selected[i] : begin + i; }
};
// Small, because blocks lie on the stack, under expressions that can be nested deeply; see stack_guard.h.
inline constexpr uint64_t kLaneBlock = 256;
using LaneBlock = std::array<int64_t, kLaneBlock>;
// Loads what ReadLane has for each row, for a vector of any type but Boolean, DECIMAL, text and nested ones.
// A lane of a UInt64 has its bits.
void LoadLanes(const Vector&, const LaneRows&, LaneBlock& to);
// The same for a decimal, if all of these rows fit 64 bits.
bool LoadDecimals(const Vector&, const LaneRows&, LaneBlock& to);
// The same lanes, where they are in memory if possible, and otherwise in `space`.
inline const int64_t* LanesOf(const Vector& from, const LaneRows& rows, LaneBlock& space) {
  // A constant has no memory to compute an address in.
  if (from.kind == Vector::Integers && !rows.selected) {
    const auto* values = from.values + (from.offset + rows.begin) * sizeof(int64_t);
    if (reinterpret_cast<uintptr_t>(values) % alignof(int64_t) == 0) return reinterpret_cast<const int64_t*>(values);
  }
  LoadLanes(from, rows, space);
  return space.data();
}
using Doubles = std::array<double, kLaneBlock>;
// Loads numbers of any type as DOUBLEs.
void LoadDoubles(const Vector&, const Type&, const LaneRows&, Doubles& to);
inline StringValue ReadString(const Vector& v, uint64_t i) {
  if (v.strings) return v.strings[i];
  if (!v.string_column) return StringValue(v.string_literal);
  const uint64_t row = v.offset - v.string_column->offset + i;
  return Dictionary(*v.string_column) ? StringColumnView(*v.string_column).Get(row)
                                      : StringAt(*v.string_column, row);
}
inline bool NarrowAverage(const BoundExpr& e) {
  if (e.op != Op::Avg) return false;
  const auto bits = e.left->type.integer_bits();
  return bits && bits <= 32;
}
inline bool WideAggregate(const BoundExpr& e) {
  return (e.type.id() == TypeId::Decimal128 && !e.exact_sum) || e.op == Op::KeepNumber ||
         (e.op == Op::Avg && !e.left->type.is_floating() && !NarrowAverage(e));
}

// The total of a sum with `exact_sum`, in 128 bits, so neither the order of the rows nor a part of them can overflow. Only
// the end result must fit. `sum` has the low 64 bits. A sum needs its count only to tell whether there was a value, so
// `count` has the high bits, and that in its lowest one. No state is longer than for other aggregates.
inline Int128 ExactTotal(const Accumulator& a) {
  return static_cast<Int128>((static_cast<UInt128>(static_cast<uint64_t>(static_cast<int64_t>(a.count) >> 1)) << 64) | a.sum);
}
inline void AddExact(Accumulator& a, uint64_t low, uint64_t high) {
  const auto sum = a.sum + low;
  a.count = (a.count + ((high + (sum < low)) << 1)) | 1;
  a.sum = sum;
}
inline void AddExact(Accumulator& a, int64_t value) { AddExact(a, static_cast<uint64_t>(value), static_cast<uint64_t>(value >> 63)); }
inline void AddExact(Accumulator& a, Int128 total, bool any) {
  if (any) AddExact(a, static_cast<uint64_t>(total), static_cast<uint64_t>(total >> 64));
}
inline void MergeExact(Accumulator& a, const Accumulator& b) {
  if (b.count) AddExact(a, b.sum, static_cast<uint64_t>(static_cast<int64_t>(b.count) >> 1));
}
// An operand of such a sum. The bits of a UInt64 are not a negative number.
inline void AddExactLane(Accumulator& a, int64_t lane, bool is_unsigned) {
  AddExact(a, static_cast<uint64_t>(lane), is_unsigned ? 0 : static_cast<uint64_t>(lane >> 63));
}
inline bool FitsResult(const Accumulator& a, const Type& type) {
  if (type.id() == TypeId::Decimal128) return true;  // 2^46 rows of 64 bits have at most 34 digits.
  const auto high = static_cast<int64_t>(a.count) >> 1;
  return high == (type == Type::UInt64 ? 0 : static_cast<int64_t>(a.sum) >> 63);
}
// What can still go wrong when a group has all its rows and nobody has looked at its result yet. A query then has to fail, also if
// the group is not in the answer. So whoever leaves out groups goes by this: GroupState::KeepTopK, which looks at their totals, and
// RadixGroupState::GroupTheBest, which never makes them. This is all of it:
// - A sum of integers whose result has 64 bits. What is added up can have 128 bits, as in the second step of a count of distinct
//   values. If the result has 128 bits, the total fits always.
// - A sum of decimals, whose result has 38 digits. If the values have 18 digits at most, it fits always.
// Averages are a DOUBLE, or a whole number between the smallest and the largest value. Variances are a DOUBLE. Counts have 64 bits.
// Extremes, kept values and distinct ones are values of the input. Texts and lists that are added up do not wait for the end.
enum class TotalLimit : uint8_t { None, Bits64, Digits38 };
inline TotalLimit LimitOfTotal(const BoundExpr& e) {
  if (e.op != Op::Sum) return TotalLimit::None;
  const bool decimal = e.type.id() == TypeId::Decimal128;
  if (e.exact_sum) return decimal ? TotalLimit::None : TotalLimit::Bits64;
  return decimal ? TotalLimit::Digits38 : TotalLimit::None;
}
inline constexpr const char* kIntegerSumOverflow = "a sum of integers does not fit into 64 bits; cast the values to a decimal type to get it. "
                                                   "For lengths of time, add up their seconds, as in sum(epoch(x))";
[[noreturn]] void ThrowSumOverflow(const Place& sum);

// The first row, or with `errors` all rows, where an operator with `can_overflow` leaves its type.
std::optional<uint64_t> FindOverflow(const BoundExpr&, const Vector& left, const Vector& right, uint64_t count, Selection,
                                     uint8_t* errors);

// Up to 2^32 signed or unsigned 32-bit values fit in a matching 64-bit
// total. Above that count, sum indexes an exact 128-bit total in the arena.
inline constexpr uint64_t kInlineAverageRows = uint64_t{1} << 32;
void AddLargeAverage(Accumulator&, AggregateStorage&, const Type&, Int128 sum, uint64_t count);
inline void AddNarrowAverage(Accumulator& a, AggregateStorage& storage, const Type& input, Int128 sum, uint64_t count) {
  if (count <= kInlineAverageRows && a.count <= kInlineAverageRows - count) {
    a.sum += static_cast<uint64_t>(sum);
    a.count += count;
  } else {
    AddLargeAverage(a, storage, input, sum, count);
  }
}
inline bool ExtendedAggregate(const BoundExpr& e) {
  return IsVariance(e.op) || IsBitwiseAggregate(e.op) || e.op == Op::AnyValue || e.op == Op::Collect ||
         e.op == Op::KeepFirst || e.op == Op::KeepNumber || e.op == Op::CoMoments || e.op == Op::Avg || e.op == Op::Min || e.op == Op::Max ||
         (e.op == Op::Sum && e.type == Type::Float64);
}
// Adds a partial state of an aggregate that stores bytes, for `count` rows.
void MergeCollected(const BoundExpr&, Accumulator& state, AggregateStorage& storage, std::string_view bytes,
                    uint64_t count);
// `kept`, where a caller has one for the storage, lets ANY_VALUE share strings.
void AccumulateExtended(const BoundExpr&, const Vector&, uint64_t, Accumulator&, DecimalSum*, AggregateStorage&,
                        KeptStrings* kept = nullptr);
// From this many groups on, a grouping no longer fits the nearest caches.
inline constexpr size_t kLargeGrouping = 4096;
// The states of the rows of a batch: that of row r is states[ids[r] * stride], and its wide part, for a
// WideAggregate, wide[ids[r] * wide_stride]. Without `ids`, all rows have the first.
struct RowStates {
  const uint32_t* ids;
  Accumulator* states;
  size_t stride;
  DecimalSum* wide;
  size_t wide_stride;
  AggregateStorage& storage;
};
// AccumulateExtended for all rows of a batch, or of a selection, in one loop for the operator. Returns false,
// and has done nothing, for an operator or a type that has no such loop.
bool AccumulateLanes(const BoundExpr&, const Vector&, uint64_t rows, Selection, const RowStates&);
void MergeExtended(const BoundExpr&, Accumulator&, DecimalSum*, AggregateStorage&, const Accumulator&,
                   const DecimalSum*, const AggregateStorage&, KeptStrings* kept = nullptr);
inline bool AggregateValid(Op op, const Accumulator& a) {
  if (op == Op::KeepNumber) return a.count && a.sum;
  return a.count > static_cast<uint64_t>(op == Op::VarSamp || op == Op::StddevSamp);
}
Int128 FinishExtended(const BoundExpr&, const Accumulator&, const DecimalSum*, const AggregateStorage*);
}
