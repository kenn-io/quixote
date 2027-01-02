// SPDX-License-Identifier: MIT
#pragma once
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <vector>
#include "quixote/batch.h"

namespace quixote {
namespace detail { struct ExprNode; struct ExprAccess; }
// std::monostate denotes SQL NULL in a membership list.
struct DateValue { int64_t millis; };
struct BinaryValue { std::string bytes; };
struct TimestampValue { int64_t micros; bool utc = false; };
struct InValue : std::variant<std::monostate, int64_t, uint64_t, std::string, BinaryValue, TimestampValue, DateValue> {
  using variant::variant;
  // A narrow unsigned integer fits both 64-bit alternatives.
  template <std::unsigned_integral T>
    requires (sizeof(T) < sizeof(uint64_t))
  InValue(T value) : variant(std::in_place_type<uint64_t>, value) {}
};
struct SortKey {
  std::string name;
  bool descending = false;
  bool nulls_first = false;
};
// What a cast does with digits that the type does not keep. To a decimal, Nearest takes a half away from zero. A
// floating-point number becomes the nearest integer, and a half the even one.
enum class Rounding : uint8_t { Nearest, Truncate };
class QUIXOTE_EXPORT Expr {
 public:
  Expr Add(Expr other) const;
  Expr Subtract(Expr other) const;
  Expr Divide(Expr other) const;
  Expr IntDivide(Expr other) const;
  Expr Modulo(Expr other) const;
  Expr Negate() const;
  Expr Cast(Type type, Rounding rounding = Rounding::Nearest) const;
  // Null in place of an error.
  Expr TryCast(Type type, Rounding rounding = Rounding::Nearest) const;
  Expr Min() const;
  Expr Max() const;
  // Combine the bits of a group's non-null integers.
  Expr BitAnd() const;
  Expr BitOr() const;
  Expr BitXor() const;
  Expr Avg() const;
  Expr StddevSamp() const;
  Expr StddevPop() const;
  Expr VarSamp() const;
  Expr VarPop() const;
  // One of the values of a group. It is only null if all are.
  Expr AnyValue() const;
  // The middle value, or halfway between the two middle ones where the type allows it.
  Expr Median() const;
  // The value below which `fraction` of the values lie, from 0 to 1. The continuous
  // form interpolates between two values, the discrete one returns a value of the input.
  Expr QuantileCont(double fraction) const;
  Expr QuantileDisc(double fraction) const;
  // The non-null strings of a group joined into one, or all values of a group as a list.
  // Without an order the values can come in any.
  Expr StringAgg(std::string separator = ",", std::vector<SortKey> order_by = {}) const;
  Expr ListAgg(std::vector<SortKey> order_by = {}) const;
  // The value in the first or last row of a group in an order. It can be null.
  Expr First(std::vector<SortKey> order_by) const;  // It needs an order. AnyValue() gives any one of the values.
  Expr Last(std::vector<SortKey> order_by) const;
  // The value in the row where `by` is least or greatest. Rows where either is null do not count.
  Expr ArgMin(Expr by) const;
  Expr ArgMax(Expr by) const;
  // Statistics of the pairs where this value, y, and `x` are both present.
  Expr Corr(Expr x) const;
  Expr CovarPop(Expr x) const;
  Expr CovarSamp(Expr x) const;
  Expr RegrSlope(Expr x) const;
  Expr Greater(Expr other) const;
  Expr GreaterEqual(Expr other) const;
  Expr Multiply(Expr other) const;
  Expr Less(Expr other) const;
  Expr LessEqual(Expr other) const;
  Expr Equal(Expr other) const;
  Expr NotEqual(Expr other) const;
  Expr And(Expr other) const;
  Expr Or(Expr other) const;
  Expr Not() const;
  Expr IsNull() const;
  Expr IsNotNull() const;
  Expr Year() const;
  Expr Abs() const;
  Expr Floor() const;
  Expr Ceil() const;
  Expr Round(int32_t digits = 0) const;
  Expr Trunc(int32_t digits = 0) const;
  Expr Sqrt() const;
  Expr Power(Expr exponent) const;
  Expr Ln() const;
  Expr Log10() const;
  Expr Log2() const;
  Expr Exp() const;
  Expr Sign() const;
  // Of any number, as a Float64. NaN outside the domain.
  Expr Sin() const;
  Expr Cos() const;
  Expr Tan() const;
  Expr Cot() const;
  Expr Asin() const;
  Expr Acos() const;
  Expr Atan() const;
  Expr Atan2(Expr x) const;
  Expr Sinh() const;
  Expr Cosh() const;
  Expr Tanh() const;
  Expr Asinh() const;
  Expr Acosh() const;
  Expr Atanh() const;
  Expr Cbrt() const;
  Expr Degrees() const;
  Expr Radians() const;
  Expr IsNan() const;
  Expr IsInfinite() const;
  Expr IsFinite() const;
  // Of integers, as an Int64.
  Expr Gcd(Expr other) const;
  Expr Lcm(Expr other) const;
  // Of integers, in their common type. ShiftLeft fails when bits are lost or the value or
  // the count is negative. ShiftRight keeps the sign.
  Expr BitwiseAnd(Expr other) const;
  Expr BitwiseOr(Expr other) const;
  Expr BitwiseXor(Expr other) const;
  Expr BitwiseNot() const;
  Expr ShiftLeft(Expr count) const;
  Expr ShiftRight(Expr count) const;
  Expr Hour() const;
  Expr Minute() const;
  Expr Second() const;
  Expr DateTrunc(std::string unit) const;
  // The start of the bucket that a date or timestamp lies in, such as {15, "minute"}. Buckets of months count from
  // January 2000 and all others from Monday, 3 January 2000.
  Expr TimeBucket(int64_t count, std::string unit) const;
  Expr DayOfWeek() const;
  Expr IsoDayOfWeek() const;
  Expr DayOfYear() const;
  Expr Week() const;
  Expr Quarter() const;
  Expr Epoch() const;
  Expr Month() const;
  Expr Day() const;
  Expr DateAddDays(Expr days) const;
  Expr DateDiffDays(Expr start) const;
  Expr DateAddInterval(std::string unit, Expr count) const;
  Expr DateDiff(std::string unit, Expr start) const;
  // Formats a date or timestamp, and parses text into a timestamp. A format has strftime
  // specifiers such as "%Y-%m-%d"; docs/user/semantics.md lists them.
  Expr Strftime(std::string format) const;
  Expr Strptime(std::string format) const;
  Expr TryStrptime(std::string format) const;  // null where Strptime fails
  Expr StructField(std::string name) const;
  Expr MapKeys() const;
  Expr MapValues() const;
  Expr MapGet(Expr key) const;
  Expr MapGet(std::nullopt_t) const;
  Expr ListLength() const;
  Expr ListElement(int64_t index) const;
  Expr ListContains(Expr needle) const;
  Expr ListContains(std::nullopt_t) const;
  Expr Length() const;
  Expr ByteLength() const;
  Expr Lower() const;
  Expr Upper() const;
  // Remove spaces, or any of the characters in `characters`, from both ends or one.
  Expr Trim(std::optional<Expr> characters = {}) const;
  Expr LTrim(std::optional<Expr> characters = {}) const;
  Expr RTrim(std::optional<Expr> characters = {}) const;
  Expr Concat(Expr other) const;
  Expr IsIn(std::vector<InValue> values) const;
  Expr StartsWith(std::string prefix) const;
  Expr EndsWith(std::string suffix) const;
  Expr Contains(std::string needle) const;
  Expr Like(std::string pattern) const;
  Expr Like(Expr pattern, std::string escape = "") const;
  Expr ILike(Expr pattern, std::string escape = "") const;
  Expr Replace(std::string from, std::string to) const;
  Expr RegexpLike(std::string pattern) const;
  Expr RegexpExtract(std::string pattern, int64_t group = 0) const;
  Expr RegexpReplace(std::string pattern, std::string replacement, bool replace_all = false) const;
  Expr SplitPart(std::string delimiter, int64_t part_number) const;
  // Characters from a position that counts from one, or from the end when it is negative.
  Expr Substr(int64_t start_1based, int64_t length) const;
  Expr Substr(Expr start_1based, std::optional<Expr> length = {}) const;
  // The characters of a string, or the elements of a list, from `begin` up to but not including `end`, or all that
  // follow. Positions count from zero, and negative ones from the end, as in Python: SliceRange(0, 2) has the first two
  // and SliceRange(-2) the last two.
  Expr SliceRange(int64_t begin, std::optional<int64_t> end = {}) const;
  Expr SliceRange(Expr begin, std::optional<Expr> end = {}) const;
  Expr Slice(Expr first, std::optional<Expr> last = {}) const = delete;  // Slice(2, 3) is SliceRange(1, 3) now.
  Expr Left(Expr count) const;
  Expr Right(Expr count) const;
  Expr LPad(Expr length, std::optional<Expr> pad = {}) const;
  Expr RPad(Expr length, std::optional<Expr> pad = {}) const;
  Expr Repeat(Expr count) const;
  Expr Reverse() const;
  Expr Strpos(Expr needle) const;
  Expr InitCap() const;
  Expr Ascii() const;
  Expr Chr() const;
  // Upper-case hexadecimal digits of a string's bytes, or of an integer as 64 bits.
  Expr Hex() const;
  // MD5 digest of a string's bytes, as 32 lower-case hexadecimal digits.
  Expr Md5() const;
  Expr Translate(Expr from, Expr to) const;
  Expr Sum() const;
  Expr Count() const;
  Expr CountDistinct() const;
  // The value at the first, last or nth row of the window frame, counted from one.
  // With `ignore_nulls` only the rows with a value count.
  Expr FirstValue(bool ignore_nulls = false) const;
  Expr LastValue(bool ignore_nulls = false) const;
  Expr NthValue(int64_t n, bool ignore_nulls = false) const;
  // The exponentially weighted mean of the rows of the partition up to the current one, a Float64. The row
  // k rows back has the weight (1 - alpha)^k, with 0 < alpha <= 1. The mean divides by the sum of the
  // weights if `adjust` is set. Otherwise each row takes part with alpha and the mean before it with
  // 1 - alpha. Nulls take no part, but the rows count.
  Expr EwmMean(double alpha, bool adjust = true) const;
  // The same with weights that halve for every `count` of `unit`, such as {5, "minute"}, between the row's
  // order key and that of the current row. For an integer key, leave out the unit.
  Expr EwmMeanByTime(int64_t count, std::string unit = {}) const;
  // The mean over time, a Float64: each value counts for as long as it holds, which is until the next row of its series. Only in a window
  // join whose range has an end. It begins with the row that was valid at the start, also without TimeRange::valid_at_start. The time of a
  // null does not count. If no time counts at all, the result is the value that holds at the end.
  Expr TimeMean() const;
  Expr Lag(int64_t offset = 1, std::optional<Expr> fallback = {}, bool ignore_nulls = false) const;
  Expr Lead(int64_t offset = 1, std::optional<Expr> fallback = {}, bool ignore_nulls = false) const;
  Expr Alias(std::string name) const;
 private:
  friend QUIXOTE_EXPORT Expr IfElse(Expr, Expr, Expr);
  friend QUIXOTE_EXPORT Expr NullIf(Expr, Expr);
  friend QUIXOTE_EXPORT Expr Coalesce(std::vector<Expr>);
  friend QUIXOTE_EXPORT Expr Greatest(std::vector<Expr>);
  friend QUIXOTE_EXPORT Expr Least(std::vector<Expr>);
  friend QUIXOTE_EXPORT Expr MakeDate(Expr, Expr, Expr);
  friend QUIXOTE_EXPORT Expr MakeTime(Expr, Expr, Expr);
  friend QUIXOTE_EXPORT Expr MakeTimestamp(Expr, Expr, Expr, Expr, Expr, Expr);
  friend struct detail::ExprAccess;
  explicit Expr(std::shared_ptr<const detail::ExprNode> node);
  std::shared_ptr<const detail::ExprNode> node_;
};
QUIXOTE_EXPORT Expr StructPack(std::vector<std::pair<std::string, Expr>> fields);
// A list of these values in each row. No values give an empty list of Int32, which a cast makes any other.
QUIXOTE_EXPORT Expr ListPack(std::vector<Expr> values);
QUIXOTE_EXPORT Expr Col(std::string name);
QUIXOTE_EXPORT Expr Lit(int64_t value);
QUIXOTE_EXPORT Expr Lit(double value);
QUIXOTE_EXPORT Expr LitInt8(int8_t value);
QUIXOTE_EXPORT Expr LitInt16(int16_t value);
QUIXOTE_EXPORT Expr LitUInt8(uint8_t value);
QUIXOTE_EXPORT Expr LitUInt16(uint16_t value);
QUIXOTE_EXPORT Expr LitUInt32(uint32_t value);
QUIXOTE_EXPORT Expr LitUInt64(uint64_t value);
QUIXOTE_EXPORT Expr LitFloat32(float value);
QUIXOTE_EXPORT Expr LitBinary(std::string_view bytes);
QUIXOTE_EXPORT Expr LitTimestamp(TimestampValue value);
// A Timestamp (any unit or zone) or time-of-day literal holding `ticks` of the type's unit.
QUIXOTE_EXPORT Expr LitTicks(int64_t ticks, Type type);
QUIXOTE_EXPORT Expr LitUtf8(std::string_view value);
QUIXOTE_EXPORT Expr Lit(bool value);
// Text, the same as LitUtf8. Any other pointer would turn into a bool, so it does not compile.
inline Expr Lit(std::string_view value) { return LitUtf8(value); }
inline Expr Lit(const std::string& value) { return LitUtf8(value); }
inline Expr Lit(const char* value) { return LitUtf8(value); }
Expr Lit(const volatile void*) = delete;
Expr Lit(std::nullptr_t) = delete;
QUIXOTE_EXPORT Expr Lit(std::chrono::sys_days value);
QUIXOTE_EXPORT Expr LitDecimal(std::string_view value);
QUIXOTE_EXPORT Expr LitNull(Type type);
QUIXOTE_EXPORT Expr IfElse(Expr condition, Expr then_expr, Expr else_expr);
QUIXOTE_EXPORT Expr NullIf(Expr a, Expr b);
QUIXOTE_EXPORT Expr CountRows();
QUIXOTE_EXPORT Expr Coalesce(std::vector<Expr> expressions);
QUIXOTE_EXPORT Expr Greatest(std::vector<Expr> expressions);
QUIXOTE_EXPORT Expr Least(std::vector<Expr> expressions);
// Integers, and seconds that may have a fraction. A row out of range is an error.
QUIXOTE_EXPORT Expr MakeDate(Expr year, Expr month, Expr day);
QUIXOTE_EXPORT Expr MakeTime(Expr hour, Expr minute, Expr second);
QUIXOTE_EXPORT Expr MakeTimestamp(Expr year, Expr month, Expr day, Expr hour, Expr minute, Expr second);
QUIXOTE_EXPORT Expr RowNumber();
QUIXOTE_EXPORT Expr Rank();
QUIXOTE_EXPORT Expr DenseRank();
}  // namespace quixote
