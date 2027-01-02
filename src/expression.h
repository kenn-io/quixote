// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <optional>
#include <span>
#include <unordered_map>
#include "quixote/batch.h"
#include "quixote/expression.h"
#include "quixote/query.h"
#include "decimal.h"
#include "place.h"
#include "stack_guard.h"

namespace quixote::detail {
enum class Op {
  Column,
  Literal,
  TypedNull,
  Add,
  Multiply,
  Less,
  Equal,
  Sum,
  Count,
  CountRows,
  Alias,
  LessEqual,
  Divide,
  Modulo,
  IntDivide,
  Negate,
  Cast,
  CastPart,  // a part of the nested value in a cast, or an element of the list in a ListApply. Both are computed for all of them at once
  Avg,
  Min,
  Max,
  BitAnd,
  BitOr,
  BitXor,
  Subtract,
  NotEqual,
  And,
  Or,
  Not,
  IsNull,
  IsNotNull,
  IfElse,
  NullIf,
  Between,
  InExprs,
  Assert,
  OrNull, Fails,  // the operand, which is null on a row on which it fails, and whether it fails there
  // A column that the files have and that cannot be read. The query fails if it computes this. Until then nothing can go
  // wrong with it, so it is pruned like any other column, and filters pass it.
  Unreadable,
  ConcatWs,
  IsDistinctFrom,
  SimpleCase,
  Year,
  Month,
  Day,
  DateAddDays,
  DateDiffDays,
  IsIn,
  StartsWith,
  EndsWith,
  Contains,
  Like,
  Substr,
  Slice,
  Length,
  ByteLength,
  Lower,
  Upper,
  Trim,
  LTrim,
  RTrim,
  Replace,
  RegexpLike,
  RegexpExtract,
  RegexpReplace,
  SplitPart,
  Left,
  Right,
  LPad,
  RPad,
  Repeat,
  Reverse,
  Strpos,
  FindText,  // whether a text contains, begins or ends with that in `right`, by the TextPlace in `value`
  LikeExpr,
  InitCap,
  Ascii,
  Translate,
  Concat,
  Coalesce,
  Greatest,
  Least,
  LookUpKey,  // the key of an equality, which is NULL if + - * or a minus gives an integer that does not fit. See ExprAccess::LookUpKey
  Abs,
  Floor,
  Ceil,
  Round,
  RoundEven,  // as Round, but a number exactly in the middle goes to the even digit
  Trunc,
  Sqrt,
  Power,
  Ln,
  Log10,
  Log2,
  Exp,
  Sign,
  MathFunction,
  Atan2,
  IsNan,
  IsInfinite,
  IsFinite,
  Gcd,
  Lcm,
  BitwiseAnd,
  BitwiseOr,
  BitwiseXor,
  BitwiseNot,
  ShiftLeft,
  ShiftRight,
  Hour,
  Minute,
  Second,
  DateTrunc,
  TimeBucket,  // of `value` ticks, or days for a Date32. A negative one counts months, two or more, from January 2000.
  LastDay,     // of the month of a Date32
  DayOfWeek,
  IsoDayOfWeek,
  DayOfYear,
  Week,
  Quarter,
  Epoch,
  // An instant as the local time in the zone `name`, or a timestamp without a zone as the instant with that local time, by the
  // InstantRule in `value`.
  AtTimeZone,
  DateAddInterval,
  DateDiff,
  // The arithmetic operator `value` for times and lengths of time that is computed in more than 64 bits, as only the result has to
  // fit into its type: for two units, which are those of the operands, or for a length and a number, a UInt64 or a Decimal128.
  WideTicks,
  Strftime,
  Strptime,
  MakeDate,
  MakeTime,
  Chr,
  Hex,
  Md5,
  ParseFloat32,
  FormatFloat32,
  ParseInteger,
  FormatInteger,
  ParseTemporal,
  FormatTemporal,
  ParseDecimal,
  FormatDecimal,
  // BLOB as SQL writes it in text, and bytes that are text.
  ParseBlob,
  FormatBlob,
  DecodeUtf8,
  FormatNested,  // a list, struct or map as text
  ParseBoolean,
  CountDistinct,
  SumDistinct,
  AvgDistinct,
  StddevSamp,
  StddevPop,
  VarSamp,
  VarPop,
  AnyValue,
  // All values of a group as one binary value, and the aggregates that read it; see collected.h.
  Collect,
  // The one row of a group that comes first in an order, and its value.
  KeepFirst,
  KeepNumber,
  FirstKept,
  // Means and sums of products of a group's number pairs, and the statistics they give.
  CoMoments,
  Corr,
  CovarPop,
  CovarSamp,
  RegrSlope,
  QuantileCont,
  QuantileDisc,
  StringAgg,
  ListAgg,
  CallAggregate,  // of a function of the host. Only as a whole value of a grouping.
  RowNumber,
  Rank,
  DenseRank,
  // The ones from here on read a value. ExprNode::length is 1 where they pass over nulls.
  FirstValue,
  LastValue,
  NthValue,
  TimeMean,  // `value` is 1 inside of a window join, the only place where it can be computed.
  EwmMean,  // `decimal` holds the bits of alpha. Or `right` and `name` are the half-life as a count and a unit.
  Lag,
  Lead,
  StructPack,
  ListPack,
  Split,
  Series,  // the list of the values between two ends, see ExprAccess::Series
  ListConcat,  // the elements of both lists; `value` is 1 if a NULL is as good as no elements
  ListApply,   // a new list with a value for each element, or for some of them, see ExprAccess::ListApply
  MapPack,  // of a list of keys and a list of values
  StructField,
  ListLength,
  ListElement,
  ListContains,
  ListPosition,  // of a value in a list, from 1, or of a NULL
  ListAny,       // whether a value and any element of a list are in one of the orders in `value`, see ExprAccess::ListAny
  ListReduce,    // one value of a list, by the aggregate in `value`, see ExprAccess::ListReduce
  ListOrder,     // the same elements in another order, or each value once, as the ListOrders in `value` say
  ListFlatten,   // the elements of the lists in a list
  ListMeet,      // of two lists: whether they share a value and the like, see ListsMeet
  ListVector,    // inner product, distance, cosine similarity/distance, or L2 norm on numeric lists, see ListVectorOp
  ListZip,       // the first elements of all lists in one struct, then the second ones; to the end of the shortest list if `value` is 1
  MapEntries,    // a map as a list of structs
  // A list, struct or map as bytes that can be a key, and back; see nested_key.h. Both are only the
  // whole value of a column in a projection, never a part of another expression.
  EncodeKey,
  DecodeKey,
  // Of a Series that only an unnest reads: no list, but what it takes to count. Also a whole column, see PackSeriesParts.
  SeriesParts,
  MapKeys,
  MapValues,
  MapGet,
};

// The value of an Op::Cast, any of these together.
constexpr int64_t kCastOfSql = 1;      // reads and writes text and BLOBs as SQL does
constexpr int64_t kCastTries = 2;      // gives null in place of an error
constexpr int64_t kCastTruncates = 4;  // drops the digits that the type does not keep
constexpr int64_t kCastOnlyNulls = 8;  // a part of a list, struct or map that has no cast to its type is NULL in every row

// The value of an Op::ListOrder: kListReverses or kListOnce alone, or the others together.
enum ListOrders : int64_t { kListSorts = 1, kListDescends = 2, kListNullsFirst = 4, kListOnce = 8, kListReverses = 16 };
// The value of an Op::ListMeet. A NULL in a list counts for nothing.
enum ListsMeet : int64_t {
  kFirstHasAny,  // whether the first list has any value of the second one
  kFirstHasAll,  // or all of them
  kListsShare,   // the values that both have, once each, in the order of the first one
};
// The value of an Op::ListVector.
enum ListVectorOp : int64_t {
  kVecInnerProduct,
  kVecNegativeInnerProduct,
  kVecCosineSimilarity,
  kVecCosineDistance,
  kVecDistance,
  kVecNorm,
};
inline bool IsLeaf(Op op) { return op <= Op::TypedNull; }
// Whether the value is a number of digits after the point, to which it rounds. A negative one counts those before it.
inline bool TakesDigits(Op op) { return op == Op::Round || op == Op::RoundEven || op == Op::Trunc; }
// The value of an Op::Slice. Without any, its positions are those of SQL: they count from one, and the last is included.
constexpr int64_t kSliceFromZero = 1;  // they count from zero, and the last is not included
constexpr int64_t kSliceToEnd = 2;     // there is no last one, and the slice goes on to the end
// The positions of an Op::Slice as SQL counts them: from one, or from the end if negative, with `last` included. `value`
// is that of the operation, and `last` that of `first` for a slice of one position.
inline std::pair<Int128, Int128> SlicePositions(int64_t value, Int128 first, Int128 last) {
  if (value & kSliceFromZero) first += first >= 0, last -= last < 0;
  if (value & kSliceToEnd) last = Int128{1} << 100;
  return {first, last};
}

inline bool IsDistinctAggregate(Op op) {
  return op == Op::CountDistinct || op == Op::SumDistinct || op == Op::AvgDistinct;
}
// Whether the result of a window function comes from the rows of its frame alone, whatever row it is for.
bool ReadsFrame(Op op);
// Whether a window join has this function: all that read a frame, and a mean over time.
bool ReadsRange(Op op);
// What window() takes.
bool IsWindowFunction(Op op);
// What agg() takes: an aggregate, also one of the host.
bool IsReduction(Op op);
// The reduction that a distinct aggregate applies to each distinct value.
inline Op BaseAggregateOp(Op op) {
  switch (op) {
    case Op::CountDistinct: return Op::Count;
    case Op::SumDistinct: return Op::Sum;
    case Op::AvgDistinct: return Op::Avg;
    default: return op;
  }
}
inline bool IsVariance(Op op) {
  return op == Op::StddevSamp || op == Op::StddevPop || op == Op::VarSamp || op == Op::VarPop;
}
inline bool IsBitwiseAggregate(Op op) { return op == Op::BitAnd || op == Op::BitOr || op == Op::BitXor; }
// Of a count, sum, average or variance of values of this type, or of one of them.
Type AggregateType(Op op, const Type& value);
// A map as a list of structs with the fields `key` and `value`, whatever a file or Arrow calls them.
Type MapEntriesType(const Type& map);
inline bool OwnsStringBytes(Op op) {
  switch (op) {
    case Op::Replace:
    case Op::RegexpReplace:
    case Op::FormatInteger:
    case Op::FormatFloat32:
    case Op::FormatTemporal:
    case Op::Strftime:
    case Op::FormatDecimal:
    case Op::ParseBlob:
    case Op::FormatBlob:
    case Op::FormatNested:
    case Op::Lower:
    case Op::Upper:
    case Op::LPad:
    case Op::RPad:
    case Op::Repeat:
    case Op::Reverse:
    case Op::InitCap:
    case Op::Translate:
    case Op::Chr:
    case Op::Hex:
    case Op::Md5:
    case Op::Concat:
    case Op::ConcatWs:
    case Op::StringAgg:
      return true;
    default:
      return false;
  }
}
// Operations that can fail on one row, and so need an error bitmap of their own.
inline bool CanFailOnARow(Op op) {
  switch (op) {
    case Op::ParseInteger:
    case Op::ParseFloat32:
    case Op::ParseTemporal:
    case Op::ParseDecimal:
    case Op::ParseBoolean:
    case Op::ParseBlob:
    case Op::FormatBlob:
    case Op::FormatNested:
    case Op::DecodeUtf8:
    case Op::DateAddDays:
    case Op::DateTrunc:
    case Op::TimeBucket:
    case Op::LastDay:
    case Op::AtTimeZone:
    case Op::DateAddInterval:
    case Op::DateDiff:
    case Op::WideTicks:
    case Op::Strptime:
    case Op::MakeDate:
    case Op::MakeTime:
    case Op::Abs:
    case Op::Round:
    case Op::RoundEven:
    case Op::Gcd:
    case Op::Lcm:
    case Op::ShiftLeft:
    case Op::RegexpReplace:
    case Op::LPad:
    case Op::RPad:
    case Op::Repeat:
    case Op::LikeExpr:
    case Op::Chr:
    case Op::Hex:
    case Op::Translate:
      return true;
    default:
      return false;
  }
}
// The `value` of an Avg whose result is an Int64: the nearest integer to the exact average, and the even one of two that are as near.
constexpr int64_t kWholeAverage = 1;
// The `value` of a Divide of an exact sum by the number of its values: the average that an Avg over these values gives, which is
// rounded once. `left` is a whole number or a decimal with the scale of the values.
constexpr int64_t kAverageOfSum = 1;
// The `value` of a FindText node.
enum class TextPlace { Anywhere, Begin, End };
// The `value` of a MathFunction node.
enum class MathFunction {
  Sin, Cos, Tan, Cot, Asin, Acos, Atan, Sinh, Cosh,
  Tanh, Asinh, Acosh, Atanh, Cbrt, Degrees, Radians
};
enum class DateUnit { Year, Quarter, Month, Week, Day, Hour, Minute, Second };
enum class IntervalUnit { Year, Quarter, Month, Week, Day, Hour, Minute, Second, Millisecond, Microsecond };
// How to find the bucket of a date or timestamp of a type.
struct BucketSteps {
  Type from;                     // First cast the value to this type.
  std::optional<DateUnit> unit;  // Then DateTrunc to this unit,
  int64_t width = 0;             // or Op::TimeBucket with this width. Without either it is the value.
  Type type;                     // Then cast it to this type.
};
// Fails if the width is not positive or too large. It is one of months or one of microseconds, and the other is zero.
BucketSteps StepsToBucket(const Type& type, Int128 months, Int128 micros);
struct InList {
  std::optional<Type> element_type;
  std::vector<Int128> integers;
  std::vector<std::string> strings;
  bool has_null = false;
  // If the numbers lie close together: bit i tells whether `integers.front() + i` is one.
  std::vector<uint64_t> bits{};
  void SetBits();  // Once the numbers are complete and sorted.
  bool operator==(const InList&) const = default;
};
struct HostAggregate;
struct ExprNode {
  Op op;
  std::string name;
  int64_t value = 0;
  Type type = Type::Int64;
  TreePtr<const ExprNode> left, right;
  Int128 decimal = 0;
  TreePtr<const ExprNode> otherwise;
  std::shared_ptr<const InList> membership;
  int64_t length = 0;
  std::vector<std::pair<std::string, TreePtr<const ExprNode>>> fields;
  std::shared_ptr<const HostAggregate> host;
  Place place{};
};
enum class InstantRule : int64_t;
struct ExprAccess {
  static Expr Make(ExprNode node) {
    if (!IsLeaf(node.op) && node.op != Op::Alias && !node.place.text) node.place = current_place;
    return Expr(std::make_shared<ExprNode>(std::move(node)));
  }
  static Expr Share(const TreePtr<const ExprNode>& node) { return Expr(node); }
  static void AddField(ExprNode& node, std::string name, Expr value) {
    node.fields.emplace_back(std::move(name), std::move(value.node_));
  }
  static const ExprNode& Get(const Expr& expr) { return *expr.node_; }
  static TreePtr<const ExprNode> Node(const Expr& expr) { return expr.node_; }
  // The column in this place of the input, also one that is hidden. A column by name has the value 0.
  static Expr ColumnAt(size_t place) { return Make({Op::Column, {}, static_cast<int64_t>(place) + 1}); }
  static Expr Between(Expr probe, Expr low, Expr high, bool symmetric = false);
  static Expr In(Expr probe, std::shared_ptr<const InList> list);  // Its values are sorted.
  static Expr InExprs(Expr probe, std::vector<Expr> values);
  // NULLIF as in SQL: the result has the type of `a`, and the two are compared by their values, whatever their types are.
  static Expr NullIfEqual(Expr a, Expr b);
  // What a join looks up for an ordinary equality. An integer outside of the type that both sides have is equal to none of the other side,
  // so the row has no partner, and that is no error. Only the last step that gives the key may do so: what comes after one that does not
  // fit could fit again. That is decided when the key is computed, because passes over the plan put expressions in the place of columns. Not for a key that takes NULL for equal to NULL, and not for NOT IN. And not if the other side can leave the type
  // as well, because two such numbers can be equal. See sql::LookUpKeys.
  static Expr LookUpKey(Expr key);
  // The same for a list, struct or map `a` of the type `type`. `b` has the type to compare in. With `only_nulls`, a part
  // of `a` that has no cast to that one is NULL in every row: see kCastOnlyNulls.
  static Expr NullIfNested(Expr a, Type type, Expr b, bool only_nulls);
  // Notes a type at a node that needs none, for the SQL planner: that of the values that greatest() and the like compare,
  // or of the struct that a field is taken from.
  static Expr WithType(const Expr& expr, Type type);
  // Whether the other text is at this place in `text`. For a constant it is Expr::Contains, StartsWith or EndsWith.
  static Expr FindText(Expr text, Expr other, TextPlace place);
  // Expr::Replace, with texts of each row.
  static Expr Replace(Expr text, Expr from, Expr to);
  // The list of the parts between the separators. An empty separator gives the characters, and a null one the whole string.
  static Expr Split(Expr text, Expr separator);
  // The list of the values from `start` to `stop`, both integers or both timestamps, or without `stop` itself. Each is
  // `step` more than the one before it, or for timestamps that many months and then `step` microseconds. A step of zero
  // gives no values. `months` and `step` may not point in different directions.
  static Expr Series(Expr start, Expr stop, Expr step, int64_t months, bool with_stop);
  // The same series, where a step of zero is an error, as it is for the table functions. In the value of the node this is
  // kStrictStep, beside 1 for `with_stop`.
  static Expr WithStrictStep(const Expr& series);
  static constexpr int64_t kStrictStep = 2;
  // The elements of the first list and then those of the second. If one is NULL, so is the result, or else a NULL list
  // has no elements.
  static Expr ListConcat(Expr first, Expr second, bool skips_nulls);
  // `value` for each element of the list for which `condition` is true, if there is one. In both, Element(id) stands for the
  // element and ElementPlace(id) for its place, from 1. The id tells it apart from those of a ListApply around this one.
  static Expr ListApply(Expr list, int64_t id, Expr value, std::optional<Expr> condition = {});
  static Expr Element(int64_t id) { return Make({Op::CastPart, {}, 2 * id}); }
  static Expr ElementPlace(int64_t id) { return Make({Op::CastPart, {}, 2 * id + 1}); }
  // A map of the keys in one list and the values in the other. It is NULL if a list is. A key that is NULL or there twice
  // fails, as do lists of different lengths.
  static Expr MapPack(Expr keys, Expr values) { return Make({.op = Op::MapPack, .left = keys.node_, .right = values.node_}); }
  // The character at a position, as text, or a list of the element there: Slice(position, position).
  static Expr SliceAt(Expr value, Expr position);
  // The same from position `first` to `last` as in SQL: they count from one, and both are included.
  static Expr SqlSlice(Expr value, Expr first, Expr last);
  // Expr::Round, where a number exactly in the middle goes to the even digit.
  static Expr RoundEven(const Expr& value, int32_t digits) { return Make({Op::RoundEven, {}, digits, Type::Int64, value.node_}); }
  static Expr Assert(Expr condition, std::string message);
  static Expr OrNull(Expr value) { return Make({.op = Op::OrNull, .left = value.node_}); }
  static Expr Fails(Expr value) { return Make({.op = Op::Fails, .type = Type::Boolean, .left = value.node_}); }
  static Expr Unreadable(Type type, std::string message) { return Make({Op::Unreadable, std::move(message), 0, std::move(type)}); }
  static Expr ConcatWs(Expr separator, std::vector<Expr> values);
  // One of the operators that take any number of values, as a balanced tree of two each.
  static Expr Fold(Op op, const char* name, std::vector<Expr> expressions);
  static Expr IsDistinctFrom(Expr left, Expr right, bool negated = false);
  // IntDivide() for whole numbers in decimals of one type without a scale. SQL has them where 64 bits do not hold a
  // number, or both of a UBIGINT and a BIGINT. Other decimals divide as Float64.
  static Expr WholeQuotient(Expr left, Expr right) {
    return Make({Op::IntDivide, {}, 0, Type::Decimal128(38, 0), std::move(left.node_), std::move(right.node_)});
  }
  static Expr SimpleCase(Expr operand, std::vector<Expr> when_then, Expr else_expr);
  // A CAST of SQL. It also reads and writes text and BLOBs in the way of SQL.
  static Expr SqlCast(Expr expr, Type type, bool try_cast = false);
  static Expr LastDay(Expr date);
  static Expr AtTimeZone(Expr timestamp, std::string zone);  // See Op::AtTimeZone.
  static Expr InstantOf(Expr local_time, std::string zone, InstantRule rule);
  static Expr TimeBucket(Expr value, int64_t width);  // See Op::TimeBucket. Expr::TimeBucket takes any width.
  // Expr::ListContains and Expr::MapGet for a number, or a point in time, of another type than the elements or the keys.
  // One that has no equal of their type, such as 2.5 among integers, is not found.
  static Expr FindValue(Op list_contains_or_map_get, Expr in, Expr value);
  // The place of a value in a list, from 1, or that of a NULL. The value has the type of the elements, here and below,
  // but decimals can differ in their precision and scale.
  static Expr ListPosition(Expr list, Expr value);
  // `value < ANY(list)` and the like: true if the value and an element are in one of these orders, NULL if one is
  // NULL and that could be, and else false, also for no list.
  enum Order : int64_t { kBefore = 1, kSame = 2, kAfter = 4 };
  static Expr ListAny(Expr list, Expr value, int64_t orders);
  // Count, Sum, Avg, Min, Max, AnyValue or StringAgg of the elements, with the type and the value that this aggregate has for a
  // group of rows. `separator` stands between two texts. With `empty_text`, the text of a list without elements is empty and not NULL.
  static Expr ListReduce(Expr list, Op aggregate, std::string separator = {}, bool empty_text = false);
  static Expr ListOrder(Expr list, int64_t orders) { return Make({Op::ListOrder, {}, orders, {}, list.node_}); }
  static Expr ListFlatten(Expr lists) { return Make({Op::ListFlatten, {}, 0, {}, lists.node_}); }
  static Expr ListMeet(Expr first, Expr second, ListsMeet how) { return Make({Op::ListMeet, {}, how, {}, first.node_, second.node_}); }
  static Expr ListVector(Expr first, Expr second, ListVectorOp how) { return Make({Op::ListVector, {}, how, {}, first.node_, second.node_}); }
  static Expr ListVector(Expr first, ListVectorOp how) { return Make({Op::ListVector, {}, how, {}, first.node_}); }
  // Each list has the name that its elements get as a field.
  static Expr ListZip(std::vector<std::pair<std::string, Expr>> lists, bool to_shortest);
  static Expr MapEntries(Expr map) { return Make({Op::MapEntries, {}, 0, {}, map.node_}); }
  // The seconds of the minute of a timestamp or time, where each second counts as 1,000 or 1,000,000 `parts`.
  static Expr PartsOfMinute(Expr value, int64_t parts);
  static Expr SumDistinct(Expr value);
  static Expr AvgDistinct(Expr value);
  static Expr Quantile(Expr value, Op op, Int128 numerator, int scale, int64_t flags);
  // In `decimal` of FirstKept, KeepFirst and KeepNumber, above two bits for each of up to 32 keys. See `latest` below.
  static constexpr Int128 kLatestPlace = Int128{1} << 64;
  // An aggregate of collected.h over the struct that it stores. `order` is that of the keys KeepFirst and
  // KeepNumber compare, and `required` how many fields of a KeepNumber must not be null.
  static Expr Store(Op op, Expr operand, Int128 order, int64_t required = 0);
  struct OrderKey { Expr value; bool descending = false, nulls_first = false; };
  // string_agg, list or the first `value` over the rows where `condition`, if any, is true. `option` is
  // whether to take each value once, or for FirstKept how many of the value and keys must not be null.
  // `latest` is for FirstKept: of rows with equal keys, the last one in the input counts, and not the first.
  static Expr OrderedAggregate(Op op, Expr value, std::vector<OrderKey> order, std::string separator = {},
                               int64_t option = 0, std::optional<Expr> condition = {}, bool latest = false);
  // The value at the least or greatest `by`, over rows where both are present. `ties` orders equal ones.
  static Expr ArgExtreme(Expr value, Expr by, bool max, std::optional<Expr> condition = {},
                         std::vector<OrderKey> ties = {});
  // A statistic of the rows where `y`, `x` and any condition are present and true.
  static Expr PairAggregate(Op op, Expr y, Expr x, std::optional<Expr> condition = {});
  // As Corr, but null and not NaN where a side never changes, also with one row, and never beyond -1 or 1.
  static Expr CorrIfVaried(Expr y, Expr x);
  // A call of an aggregate function of the host, over the rows where `condition`, if any, is true.
  static Expr CallAggregate(std::shared_ptr<const HostAggregate> aggregate, std::vector<Expr> arguments,
                            std::optional<Expr> condition = {});
};
struct RegexProgram;
class TimeFormat;
class TimeZone;
struct BoundExpr {
  Op op;
  Type type;
  bool nullable;
  std::size_t column = 0;
  int64_t value = 0;
  TreePtr<const BoundExpr> left, right;
  Int128 decimal = 0;
  std::string text;
  TreePtr<const BoundExpr> otherwise;
  std::shared_ptr<const InList> membership;
  int64_t length = 0;
  std::shared_ptr<const TimeFormat> time_format;  // what `text` says
  std::shared_ptr<const TimeZone> time_zone;  // the one with the name `text`
  std::shared_ptr<const RegexProgram> regex;
  std::vector<TreePtr<const BoundExpr>> fields;
  // A cast to a nested type: how to convert the elements of a list, the keys and values
  // of a map, or what goes into each field of a struct. These read a part of the value
  // (CastPart) and no column, so they are not among the fields. For ListApply these are the condition, if there is
  // one, and the value. They read the element, its place, and the `fields`, which are computed once for each row.
  // `length` says whether they read the place.
  std::vector<TreePtr<const BoundExpr>> part_casts;
  // Of a sum of integers: the operand is so wide that 64 bits may not hold every total, so it is kept in 128. See AddExact.
  // DistinctInTwoSteps makes some whose result, or whose operand, is such a total itself, as a DECIMAL(38, 0).
  bool exact_sum = false;
  // Of +, -, * and unary minus on integers: a result can leave the type, by the types and literals below it. Then it fails.
  bool can_overflow = false;
  Place place{};  // Without one, that of the nearest operator above which has one.
};
// An integer that overflows in +, -, * or unary minus is an error, but only if the query needs the result. So whoever
// computes such an operator later, for fewer rows or not at all, can ask whether anything else in it fails: Overflow::MayHide.
// Whoever computes it earlier or for more rows must not: an error on a row that a WHERE or a CASE leaves out is wrong.
// The same can hold for a time to which a constant interval is added, as it only leaves its type far outside of the times that data has. But
// whoever gives a condition to an earlier step has to say so: TimesMayHide for these alone, and AllMayHide for both.
// With MayHide and AllMayHide, it also does not count that the texts that || makes can take more than 2 GiB.
// Accepted also leaves out decimals that become too large. It is for whoever takes that error for a much faster plan.
enum class Overflow { Fails, TimesMayHide, MayHide, AllMayHide, Accepted };
template <typename Visit>
void VisitColumnRefs(const BoundExpr& expr, const Visit& visit) {
  CheckStack();
  if (expr.op == Op::Column) visit(expr.column);
  if (expr.left) VisitColumnRefs(*expr.left, visit);
  if (expr.right) VisitColumnRefs(*expr.right, visit);
  if (expr.otherwise) VisitColumnRefs(*expr.otherwise, visit);
  for (const auto& field : expr.fields) VisitColumnRefs(*field, visit);
}
inline bool ReadsColumns(const BoundExpr& expr) {
  CheckStack();
  if (expr.op == Op::Column || expr.op == Op::Unreadable) return true;
  if (expr.left && ReadsColumns(*expr.left)) return true;
  if (expr.right && ReadsColumns(*expr.right)) return true;
  if (expr.otherwise && ReadsColumns(*expr.otherwise)) return true;
  for (const auto& field : expr.fields) if (ReadsColumns(*field)) return true;
  return false;
}
// What a column of a subquery is computed from can occur many times in an expression that uses the
// column. These are one node, and stay one in the copy: `copies` has those that anybody else holds.
using ExprCopies = std::unordered_map<const BoundExpr*, std::shared_ptr<const BoundExpr>>;
// `map` gets the number of a column, or the whole node if it takes that, and returns the new number.
template <typename Map>
std::shared_ptr<const BoundExpr> RemapColumns(const std::shared_ptr<const BoundExpr>& expr, const Map& map,
                                              ExprCopies& copies) {
  CheckStack();
  if (!expr) return {};
  const bool shared = expr.use_count() > 1;
  if (shared) if (const auto known = copies.find(expr.get()); known != copies.end()) return known->second;
  auto copy = std::make_shared<BoundExpr>(*expr);
  if (expr->op == Op::Column) {
    if constexpr (std::is_invocable_v<const Map&, decltype(expr)>) copy->column = map(expr);
    else copy->column = map(expr->column);
  }
  copy->left = RemapColumns(expr->left, map, copies);
  copy->right = RemapColumns(expr->right, map, copies);
  copy->otherwise = RemapColumns(expr->otherwise, map, copies);
  for (auto& field : copy->fields) field = RemapColumns(field, map, copies);
  if (shared) copies.emplace(expr.get(), copy);
  return copy;
}
template <typename Map>
std::shared_ptr<const BoundExpr> RemapColumns(const std::shared_ptr<const BoundExpr>& expr, const Map& map) {
  ExprCopies copies;
  return RemapColumns(expr, map, copies);
}
// The expression with others in the place of its columns. `nullable` says that these can be null where the columns were not.
std::shared_ptr<const BoundExpr> ReplaceColumns(const std::shared_ptr<const BoundExpr>& expr,
    const std::vector<std::shared_ptr<const BoundExpr>>& columns, bool nullable, ExprCopies& copies);
inline Int128 LiteralNumber(const BoundExpr& literal) {
  if (literal.type.id() == TypeId::Decimal128) return literal.decimal;
  if (literal.type == Type::UInt64) return static_cast<uint64_t>(literal.value);
  return literal.value;
}
struct WindowPlan;
struct CallPlan;
struct UnnestPlan;
struct HostGroupPlan;
struct GroupLook;
struct BoundPlan {
  Schema schema;
  std::vector<std::shared_ptr<const BoundExpr>> values, predicates;
  bool aggregate = false;
  enum class Distinct { None, Rows };
  Distinct distinct = Distinct::None;
  std::vector<std::shared_ptr<const BoundExpr>> keys;
  // The statistics of a file promise very many groups. That is no more than a hint: it can be wrong, or get lost.
  bool many_groups = false;
  // How many rows of a file the planner has seen for an estimate, and how many of them passed the predicates.
  std::pair<uint32_t, uint32_t> seen{};
  // If there is one, the query looks at some rows and goes by that instead.
  std::shared_ptr<const GroupLook> look;
  TreePtr<const BoundPlan> upstream;
  std::optional<uint64_t> row_limit;
  uint64_t row_offset = 0;
  bool single_row = false;
  Place single_row_place{};  // for the error if there is a second one
  struct OrderKey { std::size_t column; bool descending, nulls_first; };
  std::vector<OrderKey> order;
  std::shared_ptr<const WindowPlan> window;
  std::shared_ptr<const CallPlan> call;
  std::shared_ptr<const HostGroupPlan> host_groups;  // The stage groups its rows, but `aggregate` is not set.
  std::shared_ptr<const UnnestPlan> unnest;
  // Questions about the kind of the stage. A new kind has to be in each that is true for it.
  // Whether a second run over the same rows can give other ones: a window numbers tied rows as they arrive, and the
  // host can answer in another way.
  bool CanAnswerDifferently() const { return window || call || host_groups; }
  // Whether every row of the input stays one row, with its columns in front of the new ones.
  bool AddsColumns() const { return window || call; }
  // Whether the stage computes columns that depend on more than an expression: on the other rows,
  // on the host, or on the number of rows it makes of one. Nothing may move across it.
  bool ExtendsRows() const { return CanAnswerDifferently() || unnest; }
  // Append a trailing UInt64 source-position column to each projected scan batch.
  bool emit_row_position = false;
  // How many of the last columns no expression finds by their name.
  size_t hidden = 0;
};
// Fails if the expressions of a call have far more nodes as trees than parts of their own, as after `e = e + e` in a loop. Each step of
// that is kept once, but binding goes to a part as often as it stands there, and so does nearly every walk over the plan. Call it before
// any of them. A statement has PlanWork instead.
void CheckRepeats(std::initializer_list<std::span<const Expr>> lists);
inline void CheckRepeats(std::span<const Expr> expressions) { CheckRepeats({expressions}); }
inline std::span<const Expr> ListOf(const std::optional<Expr>& expression) { return expression ? std::span(&*expression, 1) : std::span<const Expr>(); }
BoundPlan BindInput(const Schema& schema);
// Says that `fields` has no `name`. For the second copy of a key, which a join by a shared key does not give, it says what to write.
[[noreturn]] void ThrowUnknown(std::string message, std::span<const Field> fields, const std::string& name);
// Whether an expression has an aggregate, such as a sum, in it.
bool ContainsReduction(const ExprNode& node);
BoundPlan BindFilter(const BoundPlan& input, std::span<const Expr> predicates);
inline BoundPlan BindFilter(const BoundPlan& input, const Expr& predicate) { return BindFilter(input, std::span(&predicate, 1)); }
BoundPlan BindSelect(const BoundPlan& input, const std::vector<Expr>& expressions);
// Whether a cast of SQL writes a list, a struct or a map as a text, also one inside of another value.
bool CastWritesNested(const Type& from, const Type& to);
// Whether two bound expressions compute the same value. Membership lists and
// regular expressions compare by identity, so equal ones can compare unequal.
bool BoundExprEqual(const std::shared_ptr<const BoundExpr>&, const std::shared_ptr<const BoundExpr>&);
// Whether one of two aggregates of one operand can stand for the other. The average of a length of time and that of its number are both
// an Avg of the same column, and differ in how they round and in their type.
inline bool SameReduction(const BoundExpr& a, const BoundExpr& b) {
  return a.op == b.op && a.type == b.type && a.value == b.value && BoundExprEqual(a.left, b.left);
}
// A plan that counts, sums or averages distinct values keeps those aggregates as
// CountDistinct, SumDistinct and AvgDistinct. This is the same plan with each
// one as its base reduction, which is how its result is stored, merged and
// emitted once the distinct values have been reduced.
std::shared_ptr<const BoundPlan> DistinctStoragePlan(const std::shared_ptr<const BoundPlan>&);
BoundPlan BindDistinct(const BoundPlan&);
// The types of the columns of a plan that hold the key of a list, struct or map; see nested_key.h.
using NestedKeys = std::vector<std::optional<Type>>;
NestedKeys NestedTypes(const Schema& schema);
// The input with keys for its nested columns, and the plan with values again for such keys.
BoundPlan BindNestedKeys(const BoundPlan& input);
// The sum or average of lengths of time is a number until then, and `types` has its Duration.
BoundPlan BindNestedValues(const BoundPlan& keys, const NestedKeys& types);
std::shared_ptr<const BoundExpr> LengthFromTicks(std::shared_ptr<const BoundExpr> number, const Type& type);
BoundPlan BindLimit(const BoundPlan& input, uint64_t rows, uint64_t offset = 0);
BoundPlan BindSingleRow(const BoundPlan& input);
BoundPlan BindSort(const BoundPlan& input, const std::vector<SortKey>& keys);
BoundPlan BindWindow(const BoundPlan&, const std::vector<std::string>& partitions,
                     const std::vector<SortKey>& order, const std::vector<Expr>& expressions,
                     const WindowFrame& frame = {});
// The same for expressions with different frames over the same partitions and order.
struct FramedExpressions {
  std::vector<Expr> expressions;
  WindowFrame frame;
};
BoundPlan BindWindow(const BoundPlan&, const std::vector<std::string>& partitions,
                     const std::vector<SortKey>& order, std::span<const FramedExpressions> calls);
BoundPlan BindGroupBy(const BoundPlan&, const std::vector<Expr>& keys,
                      const std::vector<Expr>& aggregates);
// Whether computing the expression can fail on a row. It does not tell that Concat and Replace refuse a text of more than
// 2 GiB, see CanMakeLongText. Who computes an expression for fewer rows than the query says need not know: then an error
// can only stay away.
bool CanFailOnAnyRow(const BoundExpr&, Overflow overflow = Overflow::Fails);
// The largest value, without its sign, that an integer expression can have by its types and literals.
Int128 LargestInteger(const BoundExpr&);
// Whether only a whole column can be computed this way: what makes or reads the key of a list, struct or map, and the parts of a
// series. It can be no part of another expression, so it must not take the place of a column in one.
bool IsWholeColumn(const BoundExpr&);
// Whether the expression has no more than `room` nodes, where a shared one counts each time. A pass that puts expressions
// in place of columns needs a limit: each of some nested selects can use a column twice.
bool IsShort(const BoundExpr&, int& room);
// Whether an integer can overflow in the expression, and whether that is all that can go wrong.
bool MayOverflow(const BoundExpr&);
// The least and the greatest value that a column has, or nothing if that is not known for sure.
using ColumnBounds = std::function<std::optional<std::pair<int64_t, int64_t>>(size_t column)>;
// The same if the columns have such bounds, and those of an integer that the expression gives. Not for unsigned ones.
bool MayOverflow(const BoundExpr&, const ColumnBounds&);
std::optional<std::pair<int64_t, int64_t>> BoundsOf(const BoundExpr&, const ColumnBounds&);
inline bool OnlyOverflows(const BoundExpr& e) { return MayOverflow(e) && !CanFailOnAnyRow(e, Overflow::MayHide); }
// Whether a part of the expression makes the list of a series. Such a list can need any amount of memory, so a CASE has it
// computed only for the rows that take it.
bool MakesSeries(const BoundExpr&);
bool MakesSeries(const ExprNode&);
// Whether a Concat or Replace in the expression could make a text too long for the offsets of its type. Who computes it
// for more rows has to ask this as well.
bool CanMakeLongText(const BoundExpr&);
// Whether the value of one row can fail a grouping, as in SUM(CAST(x AS TINYINT)). A result that is too large
// for its type does not count.
bool GroupingCanFail(const BoundPlan& grouping);
// Whether the operator can fail on a row although its operands did not, or could if its result
// were stored: text can outgrow the offsets of a batch.
bool OperatorCanFail(const BoundExpr& expr, Overflow overflow = Overflow::Fails);
// 1 if `expr` reads one column and nowhere falls as its values rise, and -1 if it nowhere rises. It cannot fail then, and a
// NULL gives a NULL. 0 if that is not certain.
int Direction(const BoundExpr& expr);
class TopKCutoff;
// What an aggregate without groups needs to know of a column.
struct SummaryNeed {
  bool extremes = false;  // The least and the greatest value.
  bool count = false;     // How many values are not NULL.
};
struct ScanProjection {
  bool filtering;
  std::vector<std::size_t> filters, outputs;
  bool preserve_storage = false;
  // Require exact source row positions in ScanResult::ordinal + selection.
  bool require_positions = false;
  // Reductions consume a slice before requesting the next. Group keys and
  // aggregate state own any values they retain.
  bool scalar_reduction = false;
  bool grouped_reduction = false;
  std::span<const std::shared_ptr<const BoundExpr>> predicates{};
  // Each is a condition on one physical column that all rows pass which the consumer needs. The scan may leave out others if it knows them
  // without a look at each row, and hands on the rest.
  std::vector<std::shared_ptr<const BoundExpr>> hints;
  // Physical columns whose output slots receive Int64 byte lengths or UTF-8 character lengths.
  // Filter slots continue to see the original column.
  std::vector<size_t> byte_lengths;
  std::vector<size_t> char_lengths;
  // Physical text columns whose output slots may have the numbers of dictionary entries: see Dictionary in
  // utf8.h. A scan decides that for each batch.
  std::vector<size_t> coded_text;
  // Bitmask of stage output columns whose downstream consumer accepts dictionary-encoded text.
  uint64_t accepts_coded_text = 0;
  // See OutputState::gathers_text. And the physical columns of those which no other slot needs as text.
  std::vector<bool> gathers_text;
  bool sorts_all = false;  // See OutputState::sorts_all.
  std::vector<size_t> gathered_text;
  // Those of them whose filter slots may have the numbers too, because all conditions on them can do with these.
  std::vector<size_t> coded_filters;
  // Physical columns whose output slots only COUNT reads. It needs to know where they are NULL, and not their values. A
  // scan may deliver any other values for them.
  std::vector<size_t> counted;
  // Physical columns whose output or filter slots only read validity (COUNT(col), col IS NULL, col IS NOT NULL).
  std::vector<size_t> validity_only;
  std::vector<size_t> validity_filters;
  // Set when a top-K consumes this scan directly. The scan may drop rows that
  // sort after its bound and visit its ranges in any order.
  const TopKCutoff* cutoff = nullptr;
  // One for each output if nothing else is needed of any. The scan may then skip rows that pass all predicates and say
  // this about them instead.
  std::optional<std::vector<SummaryNeed>> summaries;
  // What one context may read ahead of an ordered consumer, or 0. A scan splits row
  // groups that take more, as if all rows passed its filter.
  uint64_t part_bytes = 0;
  // That consumer keeps all rows. So a context never waits because it is too far ahead.
  bool keeps_rows = false;
  // Each context can keep a batch beside the one that it works on, until the rows before it are out.
  bool batch_waits = false;
  // What the consumer makes for each row, beside the columns that it passes on.
  uint64_t made_row_bytes = 0;
  // So many of the rows are in memory at once in the next stage, and it cannot do with fewer. To work on them it takes as much
  // again, and so many bytes.
  uint64_t consumer_rows = 0, consumer_bytes = 0;
  // Each batch goes to another stage on its own, which costs a few microseconds and wakes threads. So a scan can copy small ones
  // into one. If that stage can keep them, this is how many tables of the query share the memory for such copies, or 0.
  bool hands_on = false;
  uint32_t kept_tables = 0;
  // The consumer takes the rows before this one, in the order of the file.
  uint64_t end_row = UINT64_MAX;
  // The consumer takes no more than this many of the rows that pass the filter, the first ones in the order of the file. The
  // scan may skip those behind them.
  uint64_t wanted_rows = UINT64_MAX;
  bool stops_early = false;  // A limit follows, and nobody knows how many rows of the file it needs, as behind a join.
};
// Predicates and values are remapped to their respective input column lists.
// A column named as `first_filter` takes the first filter slot if a predicate reads it.
ScanProjection PruneInput(BoundPlan& plan, std::optional<size_t> first_filter = {});
// Turn each ByteLength (and optionally Length on dictionary text columns) of a string/binary column that
// nothing else reads into an Int64 column, and list the columns whose output slots must then receive lengths.
void ProjectByteLengths(BoundPlan& plan, ScanProjection& projection, bool all_byte_types = false,
                        std::span<const uint8_t> char_length_columns = {});
// List the text columns that a grouping uses as keys and for nothing else in `coded_text`. With `distinct` also those whose
// different values an aggregate counts, with or without keys.
void ProjectCodedText(const BoundPlan& plan, ScanProjection& projection, bool distinct = false);
// The column of CASE WHEN c THEN column END, if it is a text, or null for any other expression. If the scan has left that column as
// numbers of dictionary entries, a projection hands these on and only says which rows are NULL.
inline const BoundExpr* ChosenText(const BoundExpr& e) {
  const bool chosen = e.op == Op::IfElse && e.type.has_byte_offsets() && e.otherwise->op == Op::TypedNull && e.right->op == Op::Column && e.right->type == e.type;
  return chosen ? e.right.get() : nullptr;
}
// List the columns that nothing but COUNT reads in `counted`.
void ProjectCounts(const BoundPlan& plan, ScanProjection& projection);

}  // namespace quixote::detail
