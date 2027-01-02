// SPDX-License-Identifier: MIT
#include "column_range.h"
#include "composed_reductions.h"
#include "expression.h"
#include "plan_work.h"
#include "time_format.h"
#include "time_zone.h"
#include "regex_engine.h"
#include "window_frame.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "collected.h"
#include "kernels_ext.h"
#include "nested_key.h"
#include "query.h"
#include "string_search_block.h"
#include "temporal.h"

#include <algorithm>
#include <functional>
#include <limits>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include "quixote/error.h"

namespace quixote {
Expr::Expr(std::shared_ptr<const detail::ExprNode> node) : node_(std::move(node)) {}
Expr StructPack(std::vector<std::pair<std::string, Expr>> fields) {
  detail::ExprNode node{detail::Op::StructPack};
  node.fields.reserve(fields.size());
  for (auto& [name, value] : fields) detail::ExprAccess::AddField(node, std::move(name), std::move(value));
  return detail::ExprAccess::Make(std::move(node));
}
Expr ListPack(std::vector<Expr> values) {
  detail::ExprNode node{detail::Op::ListPack};
  node.fields.reserve(values.size());
  for (auto& value : values) detail::ExprAccess::AddField(node, {}, std::move(value));
  return detail::ExprAccess::Make(std::move(node));
}
Expr detail::ExprAccess::ListZip(std::vector<std::pair<std::string, Expr>> lists, bool to_shortest) {
  ExprNode node{Op::ListZip};
  node.value = to_shortest;
  node.fields.reserve(lists.size());
  for (auto& [name, list] : lists) AddField(node, std::move(name), std::move(list));
  return Make(std::move(node));
}
Expr detail::ExprAccess::Series(Expr start, Expr stop, Expr step, int64_t months, bool with_stop) {
  return Make({.op = Op::Series, .value = with_stop, .left = start.node_, .right = stop.node_, .otherwise = step.node_, .length = months});
}
Expr detail::ExprAccess::WithStrictStep(const Expr& series) {
  auto node = Get(series);
  if (node.op == Op::Series) node.value |= kStrictStep;
  return Make(std::move(node));
}
Expr detail::ExprAccess::ListApply(Expr list, int64_t id, Expr value, std::optional<Expr> condition) {
  ExprNode node{.op = Op::ListApply, .value = id, .left = list.node_, .right = value.node_};
  if (condition) node.otherwise = condition->node_;
  return Make(std::move(node));
}
Expr detail::ExprAccess::Split(Expr text, Expr separator) { return Make({Op::Split, {}, 0, {}, text.node_, separator.node_}); }
Expr detail::ExprAccess::ListConcat(Expr first, Expr second, bool skips_nulls) {
  return Make({Op::ListConcat, {}, skips_nulls, {}, first.node_, second.node_});
}
Expr Expr::StructField(std::string name) const {
  return detail::ExprAccess::Make({detail::Op::StructField, std::move(name), 0, {}, node_});
}
Expr Expr::MapKeys() const { return detail::ExprAccess::Make({detail::Op::MapKeys, {}, 0, {}, node_}); }
Expr Expr::MapValues() const { return detail::ExprAccess::Make({detail::Op::MapValues, {}, 0, {}, node_}); }
Expr Expr::MapGet(Expr key) const { return detail::ExprAccess::Make({detail::Op::MapGet, {}, 0, {}, node_, key.node_}); }
Expr Expr::MapGet(std::nullopt_t) const { return detail::ExprAccess::Make({detail::Op::MapGet, {}, 0, {}, node_}); }
Expr Expr::ListLength() const { return detail::ExprAccess::Make({detail::Op::ListLength, {}, 0, {}, node_}); }
Expr Expr::ListElement(int64_t i) const { return detail::ExprAccess::Make({detail::Op::ListElement, {}, i, {}, node_}); }
Expr Expr::ListContains(std::nullopt_t) const {
  return detail::ExprAccess::Make({detail::Op::ListContains, {}, 0, {}, node_});
}
Expr Expr::ListContains(Expr value) const {
  return detail::ExprAccess::Make({detail::Op::ListContains, {}, 0, {}, node_, value.node_});
}
Expr Col(std::string name) { return detail::ExprAccess::Make({detail::Op::Column, std::move(name)}); }
Expr Lit(int64_t value) { return detail::ExprAccess::Make({detail::Op::Literal, {}, value}); }
Expr Lit(double value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, std::bit_cast<int64_t>(value), Type::Float64});
}
Expr LitInt8(int8_t value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(value), Type::Int8});
}
Expr LitInt16(int16_t value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(value), Type::Int16});
}
Expr LitUInt8(uint8_t value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(value), Type::UInt8});
}
Expr LitUInt16(uint16_t value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(value), Type::UInt16});
}
Expr LitUInt32(uint32_t value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(value), Type::UInt32});
}
Expr LitUInt64(uint64_t value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, static_cast<int64_t>(value), Type::UInt64});
}
Expr LitFloat32(float value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, std::bit_cast<int32_t>(value), Type::Float32});
}
Expr LitBinary(std::string_view bytes) {
  return detail::ExprAccess::Make({detail::Op::Literal, std::string(bytes), 0, Type::Binary()});
}
Expr LitTimestamp(TimestampValue value) {
  return detail::ExprAccess::Make({detail::Op::Literal, {}, value.micros,
                                   value.utc ? Type::TimestampUtc() : Type::TimestampUs()});
}
Expr LitTicks(int64_t ticks, Type type) {
  if (!type.has_unit())
    throw EngineError(ErrorCode::Type, "LitTicks requires a Timestamp, time-of-day or Duration type");
  if (type.id() == TypeId::kTime32 && (ticks < INT32_MIN || ticks > INT32_MAX))
    throw EngineError(ErrorCode::Invalid, "time literal out of range for " + type.ToString());
  return detail::ExprAccess::Make({detail::Op::Literal, {}, ticks, std::move(type)});
}
Expr LitUtf8(std::string_view value) {
  return detail::ExprAccess::Make({detail::Op::Literal, std::string(value), 0, Type::Utf8});
}
Expr Lit(bool value) { return detail::ExprAccess::Make({detail::Op::Literal, {}, value, Type::Boolean}); }
Expr Lit(std::chrono::sys_days value) {
  const auto days = value.time_since_epoch().count();
  if (days < std::numeric_limits<int32_t>::min() || days > std::numeric_limits<int32_t>::max())
    throw EngineError(ErrorCode::Invalid, "date literal is outside the Date32 range");
  return detail::ExprAccess::Make({detail::Op::Literal, {}, days, Type::Date32});
}
Expr CountRows() { return detail::ExprAccess::Make({detail::Op::CountRows, {}}); }
Expr LitDecimal(std::string_view text) {
  const auto literal = detail::ParseDecimal(text);
  detail::ExprNode node{detail::Op::Literal, {}, 0, literal.type};
  node.decimal = literal.value;
  return detail::ExprAccess::Make(std::move(node));
}
Expr LitNull(Type type) {
  return detail::ExprAccess::Make({detail::Op::TypedNull, {}, 0, std::move(type)});
}
Expr detail::ExprAccess::Between(Expr probe, Expr low, Expr high, bool symmetric) {
  ExprNode node{Op::Between, {}, symmetric ? 1 : 0, Type::Boolean, probe.node_, low.node_};
  node.otherwise = high.node_;
  return Make(std::move(node));
}
Expr detail::ExprAccess::NullIfEqual(Expr a, Expr b) { return Make({Op::NullIf, {}, 1, Type::Int64, a.node_, b.node_}); }
Expr detail::ExprAccess::LookUpKey(Expr key) {
  const auto* e = key.node_.get();
  while (e->op == Op::Cast && e->left) e = e->left.get();
  const bool computes = e->op == Op::Add || e->op == Op::Subtract || e->op == Op::Multiply || e->op == Op::Negate;
  return computes ? Make({.op = Op::LookUpKey, .left = key.node_}) : key;
}
Expr detail::ExprAccess::NullIfNested(Expr a, Type type, Expr b, bool only_nulls) {
  return Make({Op::NullIf, {}, only_nulls ? kCastOfSql | kCastOnlyNulls : kCastOfSql, std::move(type), a.node_, b.node_});
}
Expr detail::ExprAccess::WithType(const Expr& expr, Type type) {
  auto node = Get(expr);
  node.type = std::move(type);
  return Make(std::move(node));
}
Expr detail::ExprAccess::SliceAt(Expr value, Expr position) {
  return Make({Op::Slice, {}, 0, Type::Utf8, value.node_, position.node_});
}
Expr detail::ExprAccess::SqlSlice(Expr value, Expr first, Expr last) {
  ExprNode node{Op::Slice, {}, 0, Type::Utf8, value.node_, first.node_};
  node.otherwise = last.node_;
  return Make(std::move(node));
}
Expr detail::ExprAccess::InExprs(Expr probe, std::vector<Expr> values) {
  ExprNode node{Op::InExprs, {}, 0, Type::Boolean, probe.node_};
  node.fields.reserve(values.size());
  for (auto& v : values) AddField(node, {}, std::move(v));
  return Make(std::move(node));
}
Expr detail::ExprAccess::Assert(Expr condition, std::string message) {
  return Make({Op::Assert, std::move(message), 0, Type::Boolean, condition.node_});
}
Expr detail::ExprAccess::ConcatWs(Expr separator, std::vector<Expr> values) {
  ExprNode node{Op::ConcatWs, {}, 0, Type::Utf8, separator.node_};
  node.fields.reserve(values.size());
  for (auto& v : values) AddField(node, {}, std::move(v));
  return Make(std::move(node));
}
Expr detail::ExprAccess::IsDistinctFrom(Expr left, Expr right, bool negated) {
  return Make({Op::IsDistinctFrom, {}, negated ? 1 : 0, Type::Boolean, left.node_, right.node_});
}
Expr detail::ExprAccess::SimpleCase(Expr operand, std::vector<Expr> when_then, Expr else_expr) {
  ExprNode node{Op::SimpleCase, {}, 0, Type::Int64, operand.node_};
  node.otherwise = else_expr.node_;
  node.fields.reserve(when_then.size());
  for (auto& e : when_then) AddField(node, {}, std::move(e));
  return Make(std::move(node));
}
Expr detail::ExprAccess::AtTimeZone(Expr timestamp, std::string zone) {
  return Make({Op::AtTimeZone, std::move(zone), 0, Type::TimestampUs(), timestamp.node_});
}
Expr detail::ExprAccess::InstantOf(Expr local_time, std::string zone, InstantRule rule) {
  return Make({Op::AtTimeZone, std::move(zone), static_cast<int64_t>(rule), Type::TimestampUs(), local_time.node_});
}
Expr detail::ExprAccess::LastDay(Expr date) { return Make({Op::LastDay, {}, 0, Type::Date32, date.node_}); }
Expr detail::ExprAccess::TimeBucket(Expr value, int64_t width) {
  return Make({Op::TimeBucket, {}, width, Type::Date32, value.node_});
}
Expr detail::ExprAccess::FindValue(Op op, Expr in, Expr value) { return Make({op, {}, 1, {}, in.node_, value.node_}); }
Expr detail::ExprAccess::ListPosition(Expr list, Expr value) {
  return Make({Op::ListPosition, {}, 0, {}, list.node_, value.node_});
}
Expr detail::ExprAccess::ListAny(Expr list, Expr value, int64_t orders) {
  return Make({Op::ListAny, {}, orders, {}, list.node_, value.node_});
}
Expr detail::ExprAccess::ListReduce(Expr list, Op aggregate, std::string separator, bool empty_text) {
  return Make({.op = Op::ListReduce, .name = std::move(separator), .value = static_cast<int64_t>(aggregate), .left = list.node_, .length = empty_text});
}
Expr detail::ExprAccess::PartsOfMinute(Expr value, int64_t parts) {
  return Make({Op::Second, {}, parts, Type::Int64, value.node_});
}
Expr detail::ExprAccess::SumDistinct(Expr value) {
  return Make({Op::SumDistinct, {}, 0, Type::Int64, value.node_});
}
Expr detail::ExprAccess::AvgDistinct(Expr value) {
  return Make({Op::AvgDistinct, {}, 0, Type::Float64, value.node_});
}
Expr detail::ExprAccess::Store(Op op, Expr operand, Int128 order, int64_t required) {
  ExprNode node{op, {}, required, Type::LargeBinary(), operand.node_};
  node.decimal = order;
  return Make(std::move(node));
}
Expr detail::ExprAccess::PairAggregate(Op op, Expr y, Expr x, std::optional<Expr> condition) {
  ExprNode node{op, {}, 0, Type::Float64, y.node_, x.node_};
  if (condition) node.otherwise = condition->node_;
  return Make(std::move(node));
}
Expr detail::ExprAccess::CorrIfVaried(Expr y, Expr x) { return Make({Op::Corr, {}, kIfVaried, Type::Float64, y.node_, x.node_}); }
Expr detail::ExprAccess::OrderedAggregate(Op op, Expr value, std::vector<OrderKey> order, std::string separator,
                                          int64_t option, std::optional<Expr> condition, bool latest) {
  if (order.size() > 32) throw EngineError(ErrorCode::Invalid, "an aggregate takes at most 32 ordering keys");
  ExprNode node{op, std::move(separator), option, Type::Int64, value.node_};
  if (condition) node.otherwise = condition->node_;
  for (size_t k = 0; k < order.size(); ++k) {
    node.decimal |= Int128((order[k].descending ? 1 : 0) + (order[k].nulls_first ? 2 : 0)) << (2 * k);
    AddField(node, "key", std::move(order[k].value));
  }
  if (latest) node.decimal |= kLatestPlace;
  return Make(std::move(node));
}
namespace {
std::vector<detail::ExprAccess::OrderKey> OrderKeys(const std::vector<SortKey>& order) {
  std::vector<detail::ExprAccess::OrderKey> keys;
  for (const auto& key : order) keys.push_back({Col(key.name), key.descending, key.nulls_first});
  return keys;
}
}  // namespace
Expr Expr::StringAgg(std::string separator, std::vector<SortKey> order_by) const {
  return detail::ExprAccess::OrderedAggregate(detail::Op::StringAgg, *this, OrderKeys(order_by), std::move(separator));
}
Expr Expr::ListAgg(std::vector<SortKey> order_by) const {
  return detail::ExprAccess::OrderedAggregate(detail::Op::ListAgg, *this, OrderKeys(order_by));
}
Expr Expr::First(std::vector<SortKey> order_by) const {
  if (order_by.empty()) throw EngineError(ErrorCode::Invalid, "first requires an order, because rows have none of their own; any_value gives any one of the values");
  return detail::ExprAccess::OrderedAggregate(detail::Op::FirstKept, *this, OrderKeys(order_by), "first");
}
Expr Expr::Last(std::vector<SortKey> order_by) const {
  if (order_by.empty()) throw EngineError(ErrorCode::Invalid, "last requires an order, because rows have none of their own");
  // The last row is the first one in the opposite order.
  for (auto& key : order_by) {
    key.descending = !key.descending;
    key.nulls_first = !key.nulls_first;
  }
  return detail::ExprAccess::OrderedAggregate(detail::Op::FirstKept, *this, OrderKeys(order_by), "last", 0, {}, true);
}
Expr Expr::ArgMin(Expr by) const { return detail::ExprAccess::ArgExtreme(*this, std::move(by), false); }
Expr Expr::ArgMax(Expr by) const { return detail::ExprAccess::ArgExtreme(*this, std::move(by), true); }
Expr detail::ExprAccess::ArgExtreme(Expr value, Expr by, bool max, std::optional<Expr> condition,
                                    std::vector<OrderKey> ties) {
  ties.insert(ties.begin(), {std::move(by), max});
  return OrderedAggregate(Op::FirstKept, std::move(value), std::move(ties), max ? "arg_max" : "arg_min", 2,
                          std::move(condition));
}
Expr Expr::Corr(Expr x) const { return detail::ExprAccess::PairAggregate(detail::Op::Corr, *this, std::move(x)); }
Expr Expr::CovarPop(Expr x) const { return detail::ExprAccess::PairAggregate(detail::Op::CovarPop, *this, std::move(x)); }
Expr Expr::CovarSamp(Expr x) const { return detail::ExprAccess::PairAggregate(detail::Op::CovarSamp, *this, std::move(x)); }
Expr Expr::RegrSlope(Expr x) const { return detail::ExprAccess::PairAggregate(detail::Op::RegrSlope, *this, std::move(x)); }
Expr Expr::Add(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Add, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::Subtract(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Subtract, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::Multiply(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Multiply, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::Divide(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Divide, {}, 0, Type::Float64, node_, other.node_});
}
Expr Expr::Modulo(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Modulo, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::IntDivide(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::IntDivide, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::Greater(Expr other) const { return other.Less(*this); }
Expr Expr::GreaterEqual(Expr other) const { return other.LessEqual(*this); }
Expr Expr::Cast(Type type, Rounding rounding) const {
  return detail::ExprAccess::Make({detail::Op::Cast, {}, rounding == Rounding::Truncate ? detail::kCastTruncates : 0, type, node_});
}
Expr Expr::TryCast(Type type, Rounding rounding) const {
  const auto truncates = rounding == Rounding::Truncate ? detail::kCastTruncates : 0;
  return detail::ExprAccess::Make({detail::Op::Cast, {}, detail::kCastTries | truncates, type, node_});
}
Expr detail::ExprAccess::SqlCast(Expr expr, Type type, bool try_cast) {
  return Make({detail::Op::Cast, {}, detail::kCastOfSql | (try_cast ? detail::kCastTries : 0), type, std::move(expr.node_)});
}
Expr Expr::Negate() const { return detail::ExprAccess::Make({detail::Op::Negate, {}, 0, Type::Int64, node_}); }
Expr Expr::Avg() const { return detail::ExprAccess::Make({detail::Op::Avg, {}, 0, Type::Int64, node_}); }
Expr Expr::BitAnd() const { return detail::ExprAccess::Make({detail::Op::BitAnd, {}, 0, Type::Int64, node_}); }
Expr Expr::BitOr() const { return detail::ExprAccess::Make({detail::Op::BitOr, {}, 0, Type::Int64, node_}); }
Expr Expr::BitXor() const { return detail::ExprAccess::Make({detail::Op::BitXor, {}, 0, Type::Int64, node_}); }
Expr Expr::StddevSamp() const { return detail::ExprAccess::Make({detail::Op::StddevSamp, {}, 0, Type::Int64, node_}); }
Expr Expr::StddevPop() const { return detail::ExprAccess::Make({detail::Op::StddevPop, {}, 0, Type::Int64, node_}); }
Expr Expr::VarSamp() const { return detail::ExprAccess::Make({detail::Op::VarSamp, {}, 0, Type::Int64, node_}); }
Expr Expr::VarPop() const { return detail::ExprAccess::Make({detail::Op::VarPop, {}, 0, Type::Int64, node_}); }
Expr Expr::AnyValue() const { return detail::ExprAccess::Make({detail::Op::AnyValue, {}, 0, Type::Int64, node_}); }
Expr Expr::Min() const { return detail::ExprAccess::Make({detail::Op::Min, {}, 0, Type::Int64, node_}); }
Expr Expr::Max() const { return detail::ExprAccess::Make({detail::Op::Max, {}, 0, Type::Int64, node_}); }
Expr Expr::Less(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Less, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::LessEqual(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::LessEqual, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::Equal(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Equal, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::NotEqual(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::NotEqual, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::And(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::And, {}, 0, Type::Boolean, node_, other.node_});
}
Expr Expr::Or(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Or, {}, 0, Type::Boolean, node_, other.node_});
}
Expr Expr::Not() const { return detail::ExprAccess::Make({detail::Op::Not, {}, 0, Type::Boolean, node_}); }
Expr Expr::IsNull() const { return detail::ExprAccess::Make({detail::Op::IsNull, {}, 0, Type::Boolean, node_}); }
Expr Expr::IsNotNull() const { return detail::ExprAccess::Make({detail::Op::IsNotNull, {}, 0, Type::Boolean, node_}); }
Expr NullIf(Expr a, Expr b) {
  return detail::ExprAccess::Make({detail::Op::NullIf, {}, 0, Type::Int64, a.node_, b.node_});
}
Expr IfElse(Expr condition, Expr then_expr, Expr else_expr) {
  detail::ExprNode node{detail::Op::IfElse, {}, 0, Type::Int64, condition.node_, then_expr.node_};
  node.otherwise = else_expr.node_;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::Year() const { return detail::ExprAccess::Make({detail::Op::Year, {}, 0, Type::Int64, node_}); }
Expr Expr::Abs() const { return detail::ExprAccess::Make({detail::Op::Abs, {}, 0, Type::Int64, node_}); }
Expr Expr::Floor() const { return detail::ExprAccess::Make({detail::Op::Floor, {}, 0, Type::Int64, node_}); }
Expr Expr::Ceil() const { return detail::ExprAccess::Make({detail::Op::Ceil, {}, 0, Type::Int64, node_}); }
Expr Expr::Round(int32_t digits) const {
  return detail::ExprAccess::Make({detail::Op::Round, {}, digits, Type::Int64, node_});
}
Expr Expr::Trunc(int32_t digits) const {
  return detail::ExprAccess::Make({detail::Op::Trunc, {}, digits, Type::Int64, node_});
}
Expr Expr::Sqrt() const { return detail::ExprAccess::Make({detail::Op::Sqrt, {}, 0, Type::Float64, node_}); }
Expr Expr::Power(Expr exponent) const {
  return detail::ExprAccess::Make({detail::Op::Power, {}, 0, Type::Float64, node_, exponent.node_});
}
Expr Expr::Ln() const { return detail::ExprAccess::Make({detail::Op::Ln, {}, 0, Type::Float64, node_}); }
Expr Expr::Log10() const { return detail::ExprAccess::Make({detail::Op::Log10, {}, 0, Type::Float64, node_}); }
Expr Expr::Log2() const { return detail::ExprAccess::Make({detail::Op::Log2, {}, 0, Type::Float64, node_}); }
Expr Expr::Exp() const { return detail::ExprAccess::Make({detail::Op::Exp, {}, 0, Type::Float64, node_}); }
Expr Expr::Sign() const { return detail::ExprAccess::Make({detail::Op::Sign, {}, 0, Type::Int8, node_}); }
static Expr MathCall(detail::MathFunction function, std::shared_ptr<const detail::ExprNode> node) {
  return detail::ExprAccess::Make({detail::Op::MathFunction, {}, static_cast<int64_t>(function), Type::Float64, std::move(node)});
}
Expr Expr::Sin() const { return MathCall(detail::MathFunction::Sin, node_); }
Expr Expr::Cos() const { return MathCall(detail::MathFunction::Cos, node_); }
Expr Expr::Tan() const { return MathCall(detail::MathFunction::Tan, node_); }
Expr Expr::Cot() const { return MathCall(detail::MathFunction::Cot, node_); }
Expr Expr::Asin() const { return MathCall(detail::MathFunction::Asin, node_); }
Expr Expr::Acos() const { return MathCall(detail::MathFunction::Acos, node_); }
Expr Expr::Atan() const { return MathCall(detail::MathFunction::Atan, node_); }
Expr Expr::Sinh() const { return MathCall(detail::MathFunction::Sinh, node_); }
Expr Expr::Cosh() const { return MathCall(detail::MathFunction::Cosh, node_); }
Expr Expr::Tanh() const { return MathCall(detail::MathFunction::Tanh, node_); }
Expr Expr::Asinh() const { return MathCall(detail::MathFunction::Asinh, node_); }
Expr Expr::Acosh() const { return MathCall(detail::MathFunction::Acosh, node_); }
Expr Expr::Atanh() const { return MathCall(detail::MathFunction::Atanh, node_); }
Expr Expr::Cbrt() const { return MathCall(detail::MathFunction::Cbrt, node_); }
Expr Expr::Degrees() const { return MathCall(detail::MathFunction::Degrees, node_); }
Expr Expr::Radians() const { return MathCall(detail::MathFunction::Radians, node_); }
Expr Expr::Atan2(Expr x) const {
  return detail::ExprAccess::Make({detail::Op::Atan2, {}, 0, Type::Int64, node_, x.node_});
}
Expr Expr::IsNan() const { return detail::ExprAccess::Make({detail::Op::IsNan, {}, 0, Type::Int64, node_}); }
Expr Expr::IsInfinite() const { return detail::ExprAccess::Make({detail::Op::IsInfinite, {}, 0, Type::Int64, node_}); }
Expr Expr::IsFinite() const { return detail::ExprAccess::Make({detail::Op::IsFinite, {}, 0, Type::Int64, node_}); }
Expr Expr::Gcd(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Gcd, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::Lcm(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Lcm, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::BitwiseAnd(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::BitwiseAnd, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::BitwiseOr(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::BitwiseOr, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::BitwiseXor(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::BitwiseXor, {}, 0, Type::Int64, node_, other.node_});
}
Expr Expr::BitwiseNot() const { return detail::ExprAccess::Make({detail::Op::BitwiseNot, {}, 0, Type::Int64, node_}); }
Expr Expr::ShiftLeft(Expr count) const {
  return detail::ExprAccess::Make({detail::Op::ShiftLeft, {}, 0, Type::Int64, node_, count.node_});
}
Expr Expr::ShiftRight(Expr count) const {
  return detail::ExprAccess::Make({detail::Op::ShiftRight, {}, 0, Type::Int64, node_, count.node_});
}
Expr Expr::Hour() const { return detail::ExprAccess::Make({detail::Op::Hour, {}, 0, Type::Int64, node_}); }
Expr Expr::Minute() const { return detail::ExprAccess::Make({detail::Op::Minute, {}, 0, Type::Int64, node_}); }
Expr Expr::Second() const { return detail::ExprAccess::Make({detail::Op::Second, {}, 0, Type::Int64, node_}); }
Expr Expr::DateTrunc(std::string unit) const {
  constexpr std::string_view units[]{"year", "quarter", "month", "week", "day", "hour", "minute", "second"};
  auto it = std::ranges::find(units, unit);
  if (it == std::end(units)) throw EngineError(ErrorCode::Invalid, "invalid date_trunc unit: " + unit);
  return detail::ExprAccess::Make({detail::Op::DateTrunc, std::move(unit), it - units, Type::Date32, node_});
}
Expr Expr::TimeBucket(int64_t count, std::string unit) const {
  constexpr int64_t kDay = 86'400'000'000;
  struct Unit { std::string_view name; int64_t months, micros; };
  constexpr Unit units[]{{"year", 12, 0}, {"quarter", 3, 0}, {"month", 1, 0}, {"week", 0, 7 * kDay}, {"day", 0, kDay},
                         {"hour", 0, kDay / 24}, {"minute", 0, kDay / 1440}, {"second", 0, 1'000'000}, {"millisecond", 0, 1000},
                         {"microsecond", 0, 1}};
  const auto it = std::ranges::find(units, unit, &Unit::name);
  if (it == std::end(units)) throw EngineError(ErrorCode::Invalid, "invalid time_bucket unit: " + unit);
  const auto months = detail::Int128{count} * it->months, micros = detail::Int128{count} * it->micros;
  (void)detail::StepsToBucket(Type::Date32, months, micros);
  // `length` tells whether these are months.
  return detail::ExprAccess::Make({.op = detail::Op::TimeBucket, .name = std::to_string(count) + " " + unit,
                                   .value = static_cast<int64_t>(months + micros), .left = node_, .length = months != 0});
}
detail::BucketSteps detail::StepsToBucket(const Type& type, Int128 months, Int128 micros) {
  constexpr int64_t kDay = 86'400'000'000;
  if (months < 0 || micros < 0 || months + micros == 0) throw EngineError(ErrorCode::Invalid, "time_bucket requires a positive interval");
  if (months > INT32_MAX || micros > INT64_MAX / 3) throw EngineError(ErrorCode::Invalid, "time_bucket interval is out of range");
  const Type source = type.is_date() ? Type::Date32 : type;
  // One of these units is what DateTrunc computes, faster.
  if (months == 12 || months == 3 || months == 1)
    return {source, months == 12 ? DateUnit::Year : months == 3 ? DateUnit::Quarter : DateUnit::Month, 0, source};
  if (months) return {source, {}, -static_cast<int64_t>(months), source};
  if (type.is_date()) {
    // Midnight starts a bucket if the width divides a day.
    if (kDay % micros == 0) return {source, {}, 0, source};
    if (micros % kDay == 0) return {source, {}, static_cast<int64_t>(micros / kDay), source};
  }
  // Whole seconds or milliseconds cannot hold the start of a bucket that is no multiple of them.
  Type result = source;
  if (!type.is_date() && ((type.unit() == TimeUnit::Second && micros % 1'000'000) || (type.unit() == TimeUnit::Milli && micros % 1000)))
    result = Type::Timestamp(TimeUnit::Micro, type.timezone());
  // Seconds and milliseconds reach every date. A width that nanoseconds cannot hold is whole microseconds.
  const Type stamp = type.is_date() ? micros % 1000      ? Type::TimestampUs()
                                    : micros % 1'000'000 ? Type::Timestamp(TimeUnit::Milli)
                                                         : Type::Timestamp(TimeUnit::Second)
                     : result.unit() == TimeUnit::Nano && micros > INT64_MAX / 1000
                         ? Type::Timestamp(TimeUnit::Micro, type.timezone())
                         : result;
  return {stamp, {}, static_cast<int64_t>(micros * TicksPerSecond(stamp.unit()) / 1'000'000), result};
}
Expr Expr::DayOfWeek() const { return detail::ExprAccess::Make({detail::Op::DayOfWeek, {}, 0, Type::Int64, node_}); }
Expr Expr::IsoDayOfWeek() const { return detail::ExprAccess::Make({detail::Op::IsoDayOfWeek, {}, 0, Type::Int64, node_}); }
Expr Expr::DayOfYear() const { return detail::ExprAccess::Make({detail::Op::DayOfYear, {}, 0, Type::Int64, node_}); }
Expr Expr::Week() const { return detail::ExprAccess::Make({detail::Op::Week, {}, 0, Type::Int64, node_}); }
Expr Expr::Quarter() const { return detail::ExprAccess::Make({detail::Op::Quarter, {}, 0, Type::Int64, node_}); }
Expr Expr::Epoch() const { return detail::ExprAccess::Make({detail::Op::Epoch, {}, 0, Type::Float64, node_}); }
Expr detail::ExprAccess::Fold(Op op, const char* name, std::vector<Expr> expressions) {
  if (expressions.size() < 2) throw EngineError(ErrorCode::Invalid, std::string(name) + " requires at least two arguments");
  // Keep the evaluation stack shallow while preserving left-to-right precedence.
  while (expressions.size() > 1) {
    size_t count = 0;
    for (size_t i = 0; i < expressions.size(); i += 2) {
      if (i + 1 == expressions.size()) expressions[count++] = expressions[i];
      else expressions[count++] = Make({op, {}, 0, Type::Int64, expressions[i].node_, expressions[i + 1].node_});
    }
    expressions.erase(expressions.begin() + count, expressions.end());
  }
  return expressions.front();
}
Expr Coalesce(std::vector<Expr> expressions) { return detail::ExprAccess::Fold(detail::Op::Coalesce, "coalesce", std::move(expressions)); }
Expr Greatest(std::vector<Expr> expressions) { return detail::ExprAccess::Fold(detail::Op::Greatest, "greatest", std::move(expressions)); }
Expr Least(std::vector<Expr> expressions) { return detail::ExprAccess::Fold(detail::Op::Least, "least", std::move(expressions)); }
Expr Expr::Month() const {
  return detail::ExprAccess::Make({detail::Op::Month, {}, 0, Type::Int64, node_});
}
Expr Expr::Day() const {
  return detail::ExprAccess::Make({detail::Op::Day, {}, 0, Type::Int64, node_});
}
Expr Expr::DateAddDays(Expr days) const {
  return detail::ExprAccess::Make({detail::Op::DateAddDays, {}, 0, Type::Date32, node_, days.node_});
}
Expr Expr::DateDiffDays(Expr start) const {
  return detail::ExprAccess::Make({detail::Op::DateDiffDays, {}, 0, Type::Int64, node_, start.node_});
}
Expr Expr::DateAddInterval(std::string unit, Expr count) const {
  constexpr std::string_view units[]{"year", "quarter", "month", "week", "day",
                                     "hour", "minute", "second", "millisecond", "microsecond"};
  auto it = std::ranges::find(units, unit);
  if (it == std::end(units)) throw EngineError(ErrorCode::Invalid, "invalid interval unit: " + unit);
  return detail::ExprAccess::Make(
      {detail::Op::DateAddInterval, std::move(unit), it - units, Type::Date32, node_, count.node_});
}
Expr Expr::DateDiff(std::string unit, Expr start) const {
  constexpr std::string_view units[]{"year", "quarter", "month", "week", "day",
                                     "hour", "minute", "second", "millisecond", "microsecond"};
  auto it = std::ranges::find(units, unit);
  if (it == std::end(units)) throw EngineError(ErrorCode::Invalid, "invalid date_diff unit: " + unit);
  return detail::ExprAccess::Make(
      {detail::Op::DateDiff, std::move(unit), it - units, Type::Int64, node_, start.node_});
}
Expr Expr::Strftime(std::string format) const {
  (void)detail::TimeFormat::ForFormatting(format);
  return detail::ExprAccess::Make({detail::Op::Strftime, std::move(format), 0, Type::Utf8, node_});
}
Expr Expr::Strptime(std::string format) const {
  const Type type = detail::TimeFormat::ForParsing(format)->parsed_type();
  return detail::ExprAccess::Make({detail::Op::Strptime, std::move(format), 0, type, node_});
}
Expr Expr::TryStrptime(std::string format) const {
  const Type type = detail::TimeFormat::ForParsing(format)->parsed_type();
  return detail::ExprAccess::Make({detail::Op::Strptime, std::move(format), 1, type, node_});
}
Expr MakeDate(Expr year, Expr month, Expr day) {
  return detail::ExprAccess::Make(
      {detail::Op::MakeDate, {}, 0, Type::Date32, year.node_, month.node_, 0, day.node_});
}
Expr MakeTime(Expr hour, Expr minute, Expr second) {
  return detail::ExprAccess::Make(
      {detail::Op::MakeTime, {}, 0, Type::Time(TimeUnit::Micro), hour.node_, minute.node_, 0, second.node_});
}
Expr MakeTimestamp(Expr year, Expr month, Expr day, Expr hour, Expr minute, Expr second) {
  // The end of a day, 24:00:00, is a point in time but not a time of day, so this takes
  // the microseconds since midnight as an integer.
  auto micros = detail::ExprAccess::Make(
      {detail::Op::MakeTime, {}, 0, Type::Int64, hour.node_, minute.node_, 0, second.node_});
  return MakeDate(std::move(year), std::move(month), std::move(day)).DateAddInterval("microsecond", std::move(micros));
}
Expr Expr::Length() const {
  return detail::ExprAccess::Make({detail::Op::Length, {}, 0, Type::Int64, node_});
}
Expr Expr::ByteLength() const {
  return detail::ExprAccess::Make({detail::Op::ByteLength, {}, 0, Type::Int64, node_});
}
Expr Expr::Lower() const {
  return detail::ExprAccess::Make({detail::Op::Lower, {}, 0, Type::Utf8, node_});
}
Expr Expr::Upper() const {
  return detail::ExprAccess::Make({detail::Op::Upper, {}, 0, Type::Utf8, node_});
}
Expr Expr::Trim(std::optional<Expr> characters) const {
  return detail::ExprAccess::Make({detail::Op::Trim, {}, 0, Type::Utf8, node_, characters ? characters->node_ : nullptr});
}
Expr Expr::LTrim(std::optional<Expr> characters) const {
  return detail::ExprAccess::Make({detail::Op::LTrim, {}, 0, Type::Utf8, node_, characters ? characters->node_ : nullptr});
}
Expr Expr::RTrim(std::optional<Expr> characters) const {
  return detail::ExprAccess::Make({detail::Op::RTrim, {}, 0, Type::Utf8, node_, characters ? characters->node_ : nullptr});
}
Expr Expr::Concat(Expr other) const {
  return detail::ExprAccess::Make({detail::Op::Concat, {}, 0, Type::Utf8, node_, other.node_});
}
Expr Expr::IsIn(std::vector<InValue> values) const {
  auto list = std::make_shared<detail::InList>();
  for (auto& value : values) {
    Type type;
    if (auto n = std::get_if<int64_t>(&value)) {
      type = Type::Int64;
      list->integers.push_back(*n);
    } else if (auto u = std::get_if<uint64_t>(&value)) {
      type = Type::Int64;
      list->integers.push_back(*u);
    } else if (auto text = std::get_if<std::string>(&value)) {
      type = Type::Utf8;
      list->strings.push_back(std::move(*text));
    } else if (auto binary = std::get_if<BinaryValue>(&value)) {
      type = Type::Binary();
      list->strings.push_back(std::move(binary->bytes));
    } else if (auto date = std::get_if<DateValue>(&value)) {
      type = Type::Date64();
      list->integers.push_back(date->millis);
    } else if (auto time = std::get_if<TimestampValue>(&value)) {
      type = time->utc ? Type::TimestampUtc() : Type::TimestampUs();
      list->integers.push_back(time->micros);
    } else {
      list->has_null = true;
      continue;
    }
    if (list->element_type && *list->element_type != type)
      throw EngineError(ErrorCode::Type, "is_in requires matching literal types");
    list->element_type = type;
  }
  std::ranges::sort(list->integers);
  std::ranges::sort(list->strings);
  list->SetBits();
  return detail::ExprAccess::In(*this, std::move(list));
}
void detail::InList::SetBits() {
  // Up to 128 bytes for each number. The search among so few would not take longer than to miss a cache.
  constexpr uint64_t kSpanOfNumber = 1024, kMostBits = uint64_t{1} << 19;
  bits.clear();
  if (integers.empty()) return;
  const auto last = static_cast<UInt128>(integers.back()) - static_cast<UInt128>(integers.front());
  if (last >= std::min(kSpanOfNumber * integers.size(), kMostBits)) return;
  bits.resize(static_cast<uint64_t>(last) / 64 + 1);
  for (const auto n : integers) {
    const auto at = static_cast<uint64_t>(n - integers.front());
    bits[at / 64] |= uint64_t{1} << (at % 64);
  }
}
Expr detail::ExprAccess::In(Expr probe, std::shared_ptr<const InList> list) {
  ExprNode node{Op::IsIn, {}, 0, Type::Boolean, probe.node_};
  node.membership = std::move(list);
  return Make(std::move(node));
}
Expr Expr::StartsWith(std::string pattern) const {
  return detail::ExprAccess::Make({detail::Op::StartsWith, std::move(pattern), 0, Type::Boolean, node_});
}
Expr Expr::EndsWith(std::string pattern) const {
  return detail::ExprAccess::Make({detail::Op::EndsWith, std::move(pattern), 0, Type::Boolean, node_});
}
Expr Expr::Contains(std::string pattern) const {
  return detail::ExprAccess::Make({detail::Op::Contains, std::move(pattern), 0, Type::Boolean, node_});
}
Expr Expr::Like(std::string pattern) const {
  return detail::ExprAccess::Make({detail::Op::Like, std::move(pattern), 0, Type::Boolean, node_});
}
Expr Expr::Like(Expr pattern, std::string escape) const {
  if (escape.size() > 1 || (!escape.empty() && (escape[0] == '\0' || static_cast<unsigned char>(escape[0]) >= 0x80)))
    throw EngineError(ErrorCode::Invalid, "ESCAPE must be a single non-NUL ASCII character");
  if (escape.empty() && pattern.node_->op == detail::Op::Literal && pattern.node_->type.is_text())
    return Like(pattern.node_->name);
  return detail::ExprAccess::Make({detail::Op::LikeExpr, std::move(escape), 0, Type::Boolean, node_, pattern.node_});
}
Expr Expr::ILike(Expr pattern, std::string escape) const {
  if (escape.size() > 1 || (!escape.empty() && (escape[0] == '\0' || static_cast<unsigned char>(escape[0]) >= 0x80)))
    throw EngineError(ErrorCode::Invalid, "ESCAPE must be a single non-NUL ASCII character");
  if (escape.empty() && pattern.node_->op == detail::Op::Literal && pattern.node_->type.is_text() &&
      std::ranges::all_of(pattern.node_->name, [](char c) { return static_cast<unsigned char>(c) < 0x80; }))
    return detail::ExprAccess::Make({detail::Op::Like, pattern.node_->name, 1, Type::Boolean, node_});
  return detail::ExprAccess::Make({detail::Op::LikeExpr, std::move(escape), 1, Type::Boolean, node_, pattern.node_});
}
Expr Expr::Replace(std::string from, std::string to) const {
  return detail::ExprAccess::Make({detail::Op::Replace, std::move(from), 0, Type::Utf8, node_, LitUtf8(to).node_});
}
namespace {
bool IsConstantText(const detail::ExprNode& node) { return node.op == detail::Op::Literal && node.type.is_text(); }
}  // namespace
Expr detail::ExprAccess::FindText(Expr text, Expr other, TextPlace place) {
  if (const auto& node = Get(other); IsConstantText(node))
    return place == TextPlace::Anywhere ? text.Contains(node.name) : place == TextPlace::Begin ? text.StartsWith(node.name) : text.EndsWith(node.name);
  return Make({Op::FindText, {}, static_cast<int64_t>(place), Type::Boolean, text.node_, other.node_});
}
Expr detail::ExprAccess::Replace(Expr text, Expr from, Expr to) {
  ExprNode node{Op::Replace, {}, 0, Type::Utf8, text.node_, to.node_};
  if (IsConstantText(Get(from))) node.name = Get(from).name;
  else node.otherwise = from.node_;
  return Make(std::move(node));
}
Expr Expr::RegexpLike(std::string pattern) const {
  return detail::ExprAccess::Make({detail::Op::RegexpLike, std::move(pattern), 0, Type::Boolean, node_});
}
Expr Expr::RegexpExtract(std::string pattern, int64_t group) const {
  return detail::ExprAccess::Make({detail::Op::RegexpExtract, std::move(pattern), group, Type::Utf8, node_});
}
Expr Expr::RegexpReplace(std::string pattern, std::string replacement, bool replace_all) const {
  return detail::ExprAccess::Make({detail::Op::RegexpReplace, std::move(pattern), replace_all, Type::Utf8,
                                   node_, LitUtf8(std::move(replacement)).node_});
}
Expr Expr::SplitPart(std::string delimiter, int64_t part_number) const {
  return detail::ExprAccess::Make({detail::Op::SplitPart, std::move(delimiter), part_number, Type::Utf8, node_});
}
Expr Expr::Substr(int64_t start, int64_t length) const {
  if (length < 0) throw EngineError(ErrorCode::Invalid, "substring length must be nonnegative");
  detail::ExprNode node{detail::Op::Substr, {}, start, Type::Utf8, node_};
  node.length = length;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::Substr(Expr start, std::optional<Expr> length) const {
  detail::ExprNode node{detail::Op::Substr, {}, 0, Type::Utf8, node_, start.node_};
  if (length) node.otherwise = length->node_;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::SliceRange(int64_t begin, std::optional<int64_t> end) const {
  return SliceRange(Lit(begin), end ? std::optional(Lit(*end)) : std::nullopt);
}
Expr Expr::SliceRange(Expr begin, std::optional<Expr> end) const {
  detail::ExprNode node{detail::Op::Slice, {}, detail::kSliceFromZero | (end ? 0 : detail::kSliceToEnd), Type::Utf8, node_, begin.node_};
  if (end) node.otherwise = end->node_;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::Left(Expr count) const {
  return detail::ExprAccess::Make({detail::Op::Left, {}, 0, Type::Utf8, node_, count.node_});
}
Expr Expr::Right(Expr count) const {
  return detail::ExprAccess::Make({detail::Op::Right, {}, 0, Type::Utf8, node_, count.node_});
}
Expr Expr::LPad(Expr length, std::optional<Expr> pad) const {
  detail::ExprNode node{detail::Op::LPad, {}, 0, Type::Utf8, node_, length.node_};
  node.otherwise = pad ? pad->node_ : LitUtf8(" ").node_;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::RPad(Expr length, std::optional<Expr> pad) const {
  detail::ExprNode node{detail::Op::RPad, {}, 0, Type::Utf8, node_, length.node_};
  node.otherwise = pad ? pad->node_ : LitUtf8(" ").node_;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::Repeat(Expr count) const {
  return detail::ExprAccess::Make({detail::Op::Repeat, {}, 0, Type::Utf8, node_, count.node_});
}
Expr Expr::Reverse() const {
  return detail::ExprAccess::Make({detail::Op::Reverse, {}, 0, Type::Utf8, node_});
}
Expr Expr::Strpos(Expr needle) const {
  return detail::ExprAccess::Make({detail::Op::Strpos, {}, 0, Type::Int64, node_, needle.node_});
}
Expr Expr::InitCap() const {
  return detail::ExprAccess::Make({detail::Op::InitCap, {}, 0, Type::Utf8, node_});
}
Expr Expr::Ascii() const {
  return detail::ExprAccess::Make({detail::Op::Ascii, {}, 0, Type::Int32, node_});
}
Expr Expr::Chr() const {
  return detail::ExprAccess::Make({detail::Op::Chr, {}, 0, Type::Utf8, node_});
}
Expr Expr::Hex() const {
  return detail::ExprAccess::Make({detail::Op::Hex, {}, 0, Type::Utf8, node_});
}
Expr Expr::Md5() const {
  return detail::ExprAccess::Make({detail::Op::Md5, {}, 0, Type::Utf8, node_});
}
Expr Expr::Translate(Expr from, Expr to) const {
  detail::ExprNode node{detail::Op::Translate, {}, 0, Type::Utf8, node_, from.node_};
  node.otherwise = to.node_;
  return detail::ExprAccess::Make(std::move(node));
}
Expr Expr::Sum() const { return detail::ExprAccess::Make({detail::Op::Sum, {}, 0, Type::Int64, node_}); }
Expr Expr::Count() const { return detail::ExprAccess::Make({detail::Op::Count, {}, 0, Type::Int64, node_}); }
Expr Expr::CountDistinct() const {
  return detail::ExprAccess::Make({detail::Op::CountDistinct, {}, 0, Type::Int64, node_});
}
Expr Expr::Alias(std::string name) const {
  return detail::ExprAccess::Make({detail::Op::Alias, std::move(name), 0, Type::Int64, node_});
}
}  // namespace quixote

namespace quixote::detail {
namespace {
struct Binding { std::shared_ptr<const BoundExpr> expr; Field field; bool aggregate = false; };

bool Numeric(Type t) {
  return t.integer_bits() || t.is_floating() || t.id() == TypeId::Decimal128;
}

// Whether both are numbers, points in time or lengths of time, so that their values can be compared though their types differ.
bool CanBeEqual(const Type& a, const Type& b) {
  const auto instant = [](const Type& type) { return type.is_date() || type.id() == TypeId::Timestamp; };
  return (Numeric(a) && Numeric(b)) || (instant(a) && instant(b)) || (a.is_time() && b.is_time()) || (a.is_duration() && b.is_duration());
}

void Widen(Binding& operand, Type target) {
  if (operand.field.type == target) return;
  auto cast = std::make_shared<BoundExpr>(BoundExpr{
      Op::Cast, target, operand.field.nullable, 0, 0, operand.expr});
  if (operand.expr->op == Op::Literal && target.has_byte_offsets()) {
    cast->op = Op::Literal;
    cast->text = operand.expr->text;
    cast->left.reset();
  } else if (operand.expr->op == Op::Literal) {
    const auto input = LiteralNumber(*operand.expr);
    Int128 lane;
    if (!ConvertNumeric(input, operand.field.type, target, lane))
      throw EngineError(ErrorCode::Type, "literal exceeds promoted type");
    cast->decimal = lane;
    cast->op = Op::Literal;
    cast->value = static_cast<int64_t>(lane);
    cast->left.reset();
  }
  operand.field.type = target;
  operand.expr = std::move(cast);
}

// An integer as a decimal, with as many digits as its type can need, or as a literal has. False for other types.
bool ToDecimal(Binding& x) {
  if (x.field.type.id() == TypeId::Decimal128) return true;
  if (!x.field.type.integer_bits()) return false;
  if (x.expr->op == Op::Literal) {
    auto lit = ParseDecimal(DecimalString(LiteralNumber(*x.expr), 0));
    auto bound = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, lit.type, false});
    bound->decimal = lit.value;
    x.expr = std::move(bound);
    x.field.type = lit.type;
    return true;
  }
  const int bits = x.field.type.integer_bits();
  Widen(x, Type::Decimal128(bits == 64 ? (x.field.type.is_unsigned_integer() ? 20 : 19) : bits == 32 ? 10 : 5, 0));
  return true;
}

Type CommonInteger(Type a, Type b, bool comparison = false) {
  if (a.is_unsigned_integer() == b.is_unsigned_integer())
    return a.integer_bits() >= b.integer_bits() ? a : b;
  if (a.is_unsigned_integer()) std::swap(a, b);
  for (Type t : {Type::Int8, Type::Int16, Type::Int32, Type::Int64})
    if (t.integer_bits() >= a.integer_bits() && t.integer_bits() > b.integer_bits()) return t;
  if (comparison) return Type::Decimal128(20, 0);
  throw EngineError(ErrorCode::Type, "UInt64 and signed integers require an explicit cast");
}

// Whether `length` is a constant that is a whole number of the ticks of `type`.
bool HasTicksIn(const Binding& length, const Type& type) {
  if (length.expr->op != Op::Literal) return false;
  Int128 there, back;
  return ConvertNumeric(length.expr->value, length.field.type, type, there) && ConvertNumeric(there, type, length.field.type, back) && back == length.expr->value;
}

void Promote(Binding& left, Binding& right, bool comparison = false) {
  const auto a = left.field.type, b = right.field.type;
  if (a == b) return;
  if ((a.is_text() && b.is_text()) || (a.is_binary() && b.is_binary()) || (a.is_date() && b.is_date())) {
    const Type target = a.is_date() ? Type::Date64() : a.offset_width() == 8 ? a : b;
    Widen(left, target);
    Widen(right, target);
    return;
  }
  if (a.is_duration() && b.is_duration()) {
    // A constant is compared in the unit of the other side if it can say the same in that. To convert a column takes time.
    if (comparison && (HasTicksIn(left, b) || HasTicksIn(right, a))) return HasTicksIn(left, b) ? Widen(left, b) : Widen(right, a);
    const auto type = comparison ? kSecondsToCompare : Type::Duration(FinerUnit(a.unit(), b.unit()));
    Widen(left, type);
    Widen(right, type);
    return;
  }
  if (!Numeric(a) || !Numeric(b)) return;
  Type target;
  if (a.integer_bits() && b.integer_bits()) target = CommonInteger(a, b, comparison);
  else if (a == Type::Float32 || b == Type::Float32 ||
           (a.is_floating() && b.integer_bits()) || (b.is_floating() && a.integer_bits()))
    target = Type::Float64;
  else return;
  Widen(left, target);
  Widen(right, target);
}

// For a comparison of more than two values: if they are lengths of time with different units, all become what Promote makes of two.
void PromoteLengths(std::initializer_list<std::span<Binding>> values) {
  const Type* first = nullptr;
  bool differ = false;
  for (const auto& some : values)
    for (const auto& value : some) {
      if (!value.field.type.is_duration()) return;
      differ |= first && *first != value.field.type;
      if (!first) first = &value.field.type;
    }
  if (!differ) return;
  for (const auto& some : values)
    for (auto& value : some) Widen(value, kSecondsToCompare);
}

bool CanOverflow(const BoundExpr& e, const ColumnBounds* columns = nullptr);

// See ExprAccess::LookUpKey. If the key is converted to a wider type, it is computed there, where it can have a partner.
std::shared_ptr<const BoundExpr> KeyThatFits(const std::shared_ptr<const BoundExpr>& key);

// For two values that no operator `op` takes, or no comparison.
[[noreturn]] void ThrowOperands(Op op, const Type& a, const Type& b) {
  const bool turned = op == Op::Add || op == Op::Subtract;
  const char* verb = "compared with";
  if (op == Op::Add) verb = "added to";
  if (op == Op::Subtract) verb = "subtracted from";
  if (op == Op::Multiply) verb = "multiplied by";
  if (op == Op::Divide || op == Op::IntDivide || op == Op::Modulo) verb = "divided by";
  throw EngineError(ErrorCode::Type, "a value of type " + (turned ? b : a).ToString() + " cannot be " + verb + " one of type " + (turned ? a : b).ToString());
}

// The calculations with lengths of time, and with the points in time around them. Each is one with the numbers of ticks.
class TimeArithmetic {
 public:
  // Nothing if none of the two is a length and they have no difference either.
  static std::optional<Binding> Bind(const ExprNode& node, const Binding& left, const Binding& right) {
    const auto op = node.op;
    const auto &a = left.field.type, &b = right.field.type;
    if (op != Op::Add && op != Op::Subtract && op != Op::Multiply && op != Op::Divide && op != Op::IntDivide && op != Op::Modulo) return {};
    const bool lengths = a.is_duration() && b.is_duration();
    if (op == Op::Subtract && a.is_date() && b.is_date()) return Make(node, Op::DateDiffDays, left, right, Type::Int64);
    if (op == Op::Subtract && ((Instant(a) && Instant(b)) || (a.is_time() && b.is_time()))) return Difference(node, left, right);
    if (!a.is_duration() && !b.is_duration()) return {};
    if (lengths && op != Op::Multiply) {
      const auto finer = Type::Duration(FinerUnit(a.unit(), b.unit()));
      const auto result = op == Op::Divide ? Type::Float64 : op == Op::IntDivide ? Type::Int64 : finer;
      // How often one goes into the other does not depend on the unit.
      for (const auto& type : {finer, a, b})
        if ((type == finer || op == Op::Divide || op == Op::IntDivide) && Has(left, type) && Has(right, type))
          return Make(node, op, Ticks(left, type), Ticks(right, type), result);
      return Wide(node, left, right, result);
    }
    if ((op == Op::Add && (Instant(a) || Instant(b))) || (op == Op::Subtract && Instant(a))) {
      const auto& instant = Instant(a) ? a : b;
      const auto unit = FinerUnit(UnitOf(instant), (Instant(a) ? b : a).unit());
      const auto type = Type::Timestamp(unit, instant.timezone());
      const auto length = Type::Duration(unit), &x = Instant(a) ? type : length, &y = Instant(a) ? length : type;
      return Has(left, x) && Has(right, y) ? Make(node, op, Ticks(left, x), Ticks(right, y), type) : Wide(node, left, right, type);
    }
    if ((op == Op::Multiply && (Numeric(a) || Numeric(b))) || (op == Op::Divide && Numeric(b))) {
      const auto type = a.is_duration() ? a : b;
      if (const auto& number = a.is_duration() ? b : a; number == Type::UInt64 || number.id() == TypeId::Decimal128) {
        auto wide = a.is_duration() ? Wide(node, left, right, type) : Wide(node, right, left, type);
        wide.field.name = Name(node, left, right);
        return wide;
      }
      const auto factor = [&](const Binding& x) {  // A whole number keeps the result exact.
        return x.field.type.is_duration() ? Ticks(x, type) : x.field.type.integer_bits() ? As(x, Type::Int64) : As(x, Type::Float64);
      };
      auto x = factor(left), y = factor(right);
      if (x.field.type == Type::Int64 && y.field.type == Type::Int64)
        return Make(node, op == Op::Divide ? Op::IntDivide : op, std::move(x), std::move(y), type);
      x = As(std::move(x), Type::Float64), y = As(std::move(y), Type::Float64);
      auto real = Make(node, op, std::move(x), std::move(y), Type::Float64);
      auto name = real.field.name;
      real = As(As(std::move(real), Type::Int64), type);
      real.field.name = std::move(name);
      return real;
    }
    ThrowOperands(op, a, b);
  }

  static Binding Negated(const ExprNode& node, const Binding& length) {
    return Of(node, length, "negate");
  }
  // abs(), and the parts that a clock would show for the length: whole days, and the hours, minutes and seconds beside them.
  static std::optional<Binding> Function(const ExprNode& node, const Binding& length) {
    const auto op = node.op;
    const auto type = length.field.type;
    if (op == Op::Abs) return Of(node, length, "abs");
    const auto second = TicksPerSecond(type.unit());
    const auto number = [](int64_t value) {
      return Binding{std::make_shared<BoundExpr>(BoundExpr{Op::Literal, Type::Int64, false, 0, value}), {"", Type::Int64, false, {}}};
    };
    const auto ticks = Ticks(length, type);
    const auto count = [&](int64_t seconds) { return Make(node, Op::IntDivide, ticks, number(seconds * second), Type::Int64); };
    std::optional<Binding> part;
    const char* name = "";
    if (op == Op::Epoch) name = "epoch", part = Make(node, Op::Divide, ticks, number(second), Type::Float64);
    if (op == Op::Day) name = "day", part = count(86400);
    if (op == Op::Hour) name = "hour", part = Make(node, Op::Modulo, count(3600), number(24), Type::Int64);
    if (op == Op::Minute) name = "minute", part = Make(node, Op::Modulo, count(60), number(60), Type::Int64);
    if (op == Op::Second) name = "second", part = Make(node, Op::Modulo, count(1), number(60), Type::Int64);
    if (part) part->field.name = std::string(name) + "(" + length.field.name + ")";
    return part;
  }

 private:
  static bool Instant(const Type& type) { return type.is_date() || type.id() == TypeId::Timestamp; }
  static TimeUnit UnitOf(const Type& type) { return type == Type::Date32 ? TimeUnit::Second : type.is_date() ? TimeUnit::Milli : type.unit(); }
  static Binding As(Binding x, const Type& type) { return Widen(x, type), x; }
  // Whether `x` has the unit of `type`, or is a constant that is a whole number of its ticks.
  static bool Has(const Binding& x, const Type& type) {
    return (x.field.type.id() == type.id() && x.field.type.unit() == type.unit()) || HasTicksIn(x, type);
  }
  // The number of ticks that `x` has as a value of `type`.
  static Binding Ticks(Binding x, const Type& type) { return As(As(std::move(x), type), Type::Int64); }

  static Binding Difference(const ExprNode& node, const Binding& left, const Binding& right) {
    const auto &a = left.field.type, &b = right.field.type;
    const auto unit = FinerUnit(UnitOf(a), UnitOf(b));
    if (a.is_time()) return a.unit() == b.unit() ? Make(node, node.op, Ticks(left, Type::Duration(unit)), Ticks(right, Type::Duration(unit)), Type::Duration(unit))
                                                 : Wide(node, left, right, Type::Duration(unit));
    if (!a.is_date() && !b.is_date() && a.timezone().empty() != b.timezone().empty())
      throw EngineError(ErrorCode::Type, "a timestamp with a time zone and one without have no difference; cast one of them");
    const auto type = Type::Timestamp(unit, a.is_date() ? b.timezone() : a.timezone());
    // Two zones name the same instants.
    if (!Has(left, type) || !Has(right, type)) return Wide(node, left, right, Type::Duration(unit));
    const auto ticks = [&](const Binding& x) { return Ticks(x, x.field.type.is_date() ? type : Type::Timestamp(unit, x.field.type.timezone())); };
    return Make(node, node.op, ticks(left), ticks(right), Type::Duration(unit));
  }

  static std::string Name(const ExprNode& node, const Binding& left, const Binding& right) {
    const auto op = node.op;
    const auto* symbol = op == Op::Add ? " + " : op == Op::Subtract ? " - " : op == Op::Multiply ? " * " : op == Op::Modulo ? " % " : op == Op::IntDivide ? " // " : " / ";
    return "(" + left.field.name + symbol + right.field.name + ")";
  }
  static Binding Wide(const ExprNode& node, const Binding& left, const Binding& right, const Type& type) {
    const bool nullable = left.field.nullable || right.field.nullable;
    auto expr = std::make_shared<BoundExpr>(BoundExpr{Op::WideTicks, type, nullable, 0, static_cast<int64_t>(node.op)});
    expr->left = left.expr;
    expr->right = right.expr;
    expr->place = node.place;
    return {std::move(expr), {Name(node, left, right), type, nullable, {}}};
  }
  // `op` is the operator that computes what `node` says.
  static Binding Make(const ExprNode& node, Op op, Binding left, Binding right, const Type& type) {
    const bool nullable = left.field.nullable || right.field.nullable;
    const bool real = op == Op::Divide || left.field.type == Type::Float64;
    auto expr = std::make_shared<BoundExpr>(BoundExpr{op, real ? Type::Float64 : Type::Int64, nullable});
    expr->left = left.expr;
    expr->right = right.expr;
    expr->place = node.place;
    expr->can_overflow = CanOverflow(*expr);
    if (type.has_unit()) expr->text = type.ToString();  // for the error
    Binding result{std::move(expr), {Name(node, left, right), real ? Type::Float64 : Type::Int64, nullable, {}}};
    return As(std::move(result), type);
  }
  static Binding Of(const ExprNode& node, const Binding& length, const char* name) {
    const auto type = length.field.type;
    const auto ticks = Ticks(length, type);
    auto expr = std::make_shared<BoundExpr>(BoundExpr{node.op, Type::Int64, length.field.nullable});
    expr->left = ticks.expr;
    expr->place = node.place;
    expr->can_overflow = CanOverflow(*expr);
    expr->text = type.ToString();
    return As({std::move(expr), {std::string(name) + "(" + length.field.name + ")", Type::Int64, length.field.nullable, {}}}, type);
  }
};

// As Promote, for a comparison, which also takes an integer beside a decimal.
void PromoteForCompare(Binding& a, Binding& b) {
  Promote(a, b, true);
  if (a.field.type == b.field.type || (a.field.type.id() != TypeId::Decimal128 && b.field.type.id() != TypeId::Decimal128)) return;
  ToDecimal(a);
  ToDecimal(b);
}

// C Data field names are NUL-terminated. Keep literal bytes intact in the
// bound expression and escape embedded NUL only in its display name.
std::string LiteralName(std::string name) {
  const auto first = name.find('\0');
  if (first == name.npos) return name;
  const auto nuls = static_cast<size_t>(std::count(name.begin() + static_cast<std::ptrdiff_t>(first), name.end(), '\0'));
  std::string out;
  out.reserve(name.size() + nuls);
  out.append(name, 0, first);
  for (size_t i = first; i < name.size(); ++i) {
    if (name[i] == '\0') out.append("\\0", 2);
    else out.push_back(name[i]);
  }
  return out;
}

// Conditional branches can disagree about child nullability. Names, metadata,
// list offset widths and leaf types still describe the same Arrow layout.
Type NestedCommonType(const Type& a, const Type& b) {
  if (a == b) return a;
  if (!a.is_nested() || a.id() != b.id() || a.fields().size() != b.fields().size())
    throw EngineError(ErrorCode::Type, "incompatible nested types");
  std::vector<Field> fields;
  for (size_t i = 0; i < a.fields().size(); ++i) {
    auto f = a.fields()[i];
    const auto& g = b.fields()[i];
    if (f.name != g.name || f.metadata != g.metadata)
      throw EngineError(ErrorCode::Type, "incompatible nested fields");
    f.type = NestedCommonType(f.type, g.type);
    f.nullable |= g.nullable;
    fields.push_back(std::move(f));
  }
  if (a.id() == TypeId::kMap) {
    const auto entries = fields.front().type.fields();
    return Type::Map(entries[0], entries[1], a.keys_sorted() && b.keys_sorted());
  }
  if (!a.is_list()) return Type::Struct(std::move(fields));
  return a.id() == TypeId::kList ? Type::List(std::move(fields[0])) : Type::LargeList(std::move(fields[0]));
}

Type ConditionalType(Binding& yes, Binding& no) {
  Promote(yes, no);
  auto a = yes.field.type, b = no.field.type;
  auto type = a;
  const auto refused = [&] { return EngineError(ErrorCode::Type, "a condition cannot choose between a value of type " + a.ToString() + " and one of type " + b.ToString()); };
  if (a.is_nested()) return NestedCommonType(a,b);
  if (a != b) {
    auto decimal_type = [&](const Binding& arm) {
      if (arm.field.type.id() == TypeId::Decimal128) return arm.field.type;
      if (arm.field.type.integer_bits() && arm.expr->op == Op::Literal)
        return ParseDecimal(DecimalString(LiteralNumber(*arm.expr), 0)).type;
      throw refused();
    };
    if (a.id() == TypeId::Decimal128 || b.id() == TypeId::Decimal128) {
      auto x = decimal_type(yes), y = decimal_type(no);
      int scale = std::max(x.scale(), y.scale());
      int precision = std::max(x.precision() - x.scale(), y.precision() - y.scale()) + scale;
      type = Type::Decimal128(std::min(38, precision), scale);
    } else throw refused();
  }
  return type;
}

}  // namespace

Type MapEntriesType(const Type& map) {
  std::vector<Field> fields{map.key_field(), map.item_field()};
  fields[0].name = "key";
  fields[1].name = "value";
  return Type::List(Type::Struct(std::move(fields)));
}
Type AggregateType(Op op, const Type& value) {
  if (op == Op::Min || op == Op::Max || op == Op::AnyValue || IsBitwiseAggregate(op)) return value;
  if (value.is_duration() && (op == Op::Sum || op == Op::Avg)) return value;
  if (IsVariance(op) || op == Op::Avg || (op == Op::Sum && value.is_floating())) return Type::Float64;
  if (op == Op::Sum && value.id() == TypeId::Decimal128) return Type::Decimal128(38, value.scale());
  return op == Op::Sum && value.is_unsigned_integer() ? Type::UInt64 : Type::Int64;
}

namespace {
bool IsAggregate(Op op) {
  return IsVariance(op) || IsBitwiseAggregate(op) || op == Op::AnyValue || op == Op::Avg || op == Op::Min || op == Op::Max || op == Op::Sum ||
         op == Op::Count || op == Op::CountRows || StoresBytes(op) || op == Op::KeepNumber || IsDistinctAggregate(op) ||
         ReadsCollected(op);
}

using BindReduction = std::function<Binding(const ExprNode&)>;

Binding BindCoalesce(const ExprNode&, const BoundPlan&, const BindReduction*);
Type UnifyTerms(std::span<Binding> terms, Op op);

Binding Bind(const ExprNode& node, const BoundPlan& input, bool reduction,
             const BindReduction* extract = nullptr);

// What the names of a ListApply stand for while its value and its condition are bound.
struct ElementScope {
  explicit ElementScope(int64_t id, const Field& field)
      // The last number only tells those of one ListApply from those of another around it.
      : id(id), element(std::make_shared<BoundExpr>(BoundExpr{Op::CastPart, field.type, field.nullable, 0, id})),
        place(std::make_shared<BoundExpr>(BoundExpr{Op::CastPart, Type::Int64, false, 1, id})), field(field), outer(std::exchange(innermost, this)) {}
  ~ElementScope() { innermost = outer; }
  ElementScope(const ElementScope&) = delete;
  ElementScope& operator=(const ElementScope&) = delete;
  const int64_t id;
  const std::shared_ptr<const BoundExpr> element, place;
  const Field field;
  ElementScope* const outer;
  static thread_local ElementScope* innermost;
};
thread_local ElementScope* ElementScope::innermost = nullptr;

// Takes everything out of the value or condition of a ListApply that is the same for all elements of a list. That is computed
// once for each row, and the elements read it as parts from number 2 on.
class ElementParts {
 public:
  explicit ElementParts(const ElementScope& scope) : scope_(scope) {}
  std::vector<TreePtr<const BoundExpr>> of_row;
  bool reads_place = false;
  std::shared_ptr<const BoundExpr> Of(const std::shared_ptr<const BoundExpr>& whole) {
    alive_.push_back(whole);
    return In(whole);
  }

 private:
  std::shared_ptr<const BoundExpr> In(const std::shared_ptr<const BoundExpr>& expr) {
    CheckStack();
    reads_place = reads_place || expr == scope_.place;
    if (!expr || expr == scope_.element || expr == scope_.place || expr->op == Op::Literal || expr->op == Op::TypedNull) return expr;
    auto& known = done_[expr.get()];
    if (known) return known;
    std::shared_ptr<BoundExpr> copy;
    if (Reads(*expr)) {
      copy = std::make_shared<BoundExpr>(*expr);
      copy->left = In(expr->left);
      copy->right = In(expr->right);
      copy->otherwise = In(expr->otherwise);
      for (auto& field : copy->fields) field = In(field);
    } else {
      auto at = std::ranges::find_if(of_row, [&](const auto& other) { return BoundExprEqual(other, expr); }) - of_row.begin();
      if (at == std::ssize(of_row)) of_row.emplace_back(expr);
      copy = std::make_shared<BoundExpr>(BoundExpr{Op::CastPart, expr->type, expr->nullable, static_cast<size_t>(at) + 2});
    }
    return done_[expr.get()] = std::move(copy);
  }

  // Whether the expression reads the element or its place. Another ListApply inside has what it reads of this one in its fields.
  bool Reads(const BoundExpr& expr) {
    CheckStack();
    if (&expr == scope_.element.get() || &expr == scope_.place.get()) return true;
    if (const auto known = reads_.find(&expr); known != reads_.end()) return known->second;
    const auto part = [&](const auto& e) { return e && Reads(*e); };
    const bool reads = part(expr.left) || part(expr.right) || part(expr.otherwise) || std::ranges::any_of(expr.fields, part);
    return reads_[&expr] = reads;
  }
  const ElementScope& scope_;
  // The parts are known by their addresses, which others could get once these are gone.
  std::vector<std::shared_ptr<const BoundExpr>> alive_;
  std::unordered_map<const BoundExpr*, bool> reads_;
  std::unordered_map<const BoundExpr*, std::shared_ptr<const BoundExpr>> done_;
};

// The field of a struct that a cast puts into the field `name`, or null if that is a new one.
// SQL does not look at the case of a name.
const Field* SameField(std::span<const Field> fields, std::string_view name, int64_t mode) {
  const auto lower = [](char c) { return c >= 'A' && c <= 'Z' ? static_cast<char>(c + 32) : c; };
  auto same = std::ranges::find(fields, name, &Field::name);
  if (same == fields.end() && (mode & kCastOfSql))
    same = std::ranges::find_if(fields, [&](const Field& f) { return std::ranges::equal(f.name, name, {}, lower, lower); });
  return same == fields.end() ? nullptr : &*same;
}

// The elements of a list, the key and the value of a map, or the fields of a struct.
std::span<const Field> PartsOf(const Type& type) {
  return type.id() == TypeId::kMap ? type.fields().front().type.fields() : type.fields();
}

// What a cast of two lists, maps or structs puts into part `i` of the new one. Null if that is a new field of a struct.
const Field* CastSource(const Type& from, const Type& to, size_t i, int64_t mode) {
  const auto source = PartsOf(from);
  return to.id() == TypeId::kStruct ? SameField(source, PartsOf(to)[i].name, mode) : &source[i];
}

Expr CastAs(const Expr& value, const Type& type, int64_t mode) {
  return ExprAccess::Make({Op::Cast, {}, mode, type, ExprAccess::Node(value)});
}

// What becomes of the parts of a nested value in a cast to `to`: the elements of a list, the
// keys and values of a map, or one entry for each field of a struct. `mode` is that of the cast. With kCastOnlyNulls it
// allows parts of types that cannot be cast, since these are NULL in every row.
std::vector<TreePtr<const BoundExpr>> PartCasts(const Type& from, const Type& to, int64_t mode) {
  CheckStack();
  const auto fail = [&](const std::string& why = {}) {
    throw EngineError(ErrorCode::Type, "cannot cast " + from.ToString() + " to " + to.ToString() + why);
  };
  const bool maps = from.id() == TypeId::kMap && to.id() == TypeId::kMap;
  const bool structs = from.id() == TypeId::kStruct && to.id() == TypeId::kStruct;
  if (!maps && !structs && !(from.is_list() && to.is_list())) fail();
  // The entries stay in their order, which other keys can break: 2 and 10 as text.
  if (maps && to.keys_sorted() && !(from.keys_sorted() && from.key_field().type == to.key_field().type))
    fail(": its keys may not be in order");
  const auto source = PartsOf(from), target = PartsOf(to);
  BoundPlan parts;
  for (const auto& field : source) {
    auto part = std::make_shared<BoundExpr>(BoundExpr{Op::CastPart, field.type, field.nullable});
    part->column = parts.values.size();
    parts.values.push_back(std::move(part));
    parts.schema.fields.push_back(field);
  }
  std::vector<TreePtr<const BoundExpr>> casts;
  bool found = false;
  for (size_t i = 0; i < target.size(); ++i) {
    const auto* part = CastSource(from, to, i, mode);
    const auto bind = [&](const Expr& value) { return Bind(ExprAccess::Get(CastAs(value, target[i].type, mode)), parts, false); };
    const auto cast = [&] {
      try {
        return bind(Col(part->name));
      } catch (const EngineError& error) {
        if (!(mode & kCastOnlyNulls) || error.code() != ErrorCode::Type) throw;
        return bind(LitNull(target[i].type));
      }
    };
    auto bound = part ? cast() : bind(LitNull(target[i].type));
    found |= part != nullptr;
    // TRY_CAST makes a map null if it cannot convert one of its keys.
    if (!target[i].nullable && bound.field.nullable && !(maps && i == 0 && !source[i].nullable))
      fail(": '" + target[i].name + "' can be null");
    casts.push_back(std::move(bound.expr));
  }
  if (!found) fail(": they have no field in common");
  return casts;
}

// A struct or list that is packed only to be cast takes its values in the right types from the start.
// So a NULL or an empty list among them can become anything. Nothing if the names or null rules do not
// allow it, or if the cast leaves a value out. That one can still fail.
std::optional<Binding> BindPackedAs(const ExprNode& pack, const Type& type, int64_t mode, const BoundPlan& input,
                                    const BindReduction* extract) {
  const auto cast_to = [&](const TreePtr<const ExprNode>* value, const Type& to) {
    return !value || (*value)->op == Op::TypedNull ? LitNull(to) : CastAs(ExprAccess::Share(*value), to, mode);
  };
  ExprNode cast{pack.op};
  cast.place = pack.place;
  // Elements whose types must be known first. The cast reads them from here, because binding them once more would double
  // the work with every level.
  BoundPlan elements;
  const auto packs = [](const auto& field) { return field.second->op == Op::ListPack || field.second->op == Op::StructPack; };
  if (pack.op == Op::ListPack && pack.fields.size() > 1 && std::ranges::none_of(pack.fields, packs)) {
    // Numbers of different types take their common one first, as in a list that is not cast at once: 1 beside 2.5 is
    // '1.0'. Nested elements of different types have no common one.
    std::vector<Binding> values;
    for (const auto& [_, value] : pack.fields) {
      values.push_back(Bind(*value, input, false, extract));
      elements.values.push_back(values.back().expr);
      elements.schema.fields.push_back(values.back().field);
    }
    std::optional<Type> common;
    const auto differs = [&](const Binding& value) { return value.field.type != values.front().field.type; };
    if (!values.front().field.type.is_nested() && std::ranges::any_of(values, differs)) common = UnifyTerms(values, pack.op);
    for (size_t i = 0; i < pack.fields.size(); ++i) {
      const auto element = ExprAccess::ColumnAt(i);
      const auto unified = pack.fields[i].second->op == Op::TypedNull ? pack.fields[i].second
                                                                      : ExprAccess::Node(common ? CastAs(element, *common, mode) : element);
      ExprAccess::AddField(cast, {}, cast_to(&unified, type.value_field().type));
    }
  } else if (pack.op == Op::ListPack) {
    for (const auto& [_, value] : pack.fields) ExprAccess::AddField(cast, {}, cast_to(&value, type.value_field().type));
  } else {
    std::vector<Field> given;
    for (const auto& [name, value] : pack.fields) given.push_back({name, Type::Int64});
    size_t taken = 0;
    for (const auto& field : type.fields()) {
      const auto* part = SameField(given, field.name, mode);
      taken += part != nullptr;
      ExprAccess::AddField(cast, field.name, cast_to(part ? &pack.fields[part - given.data()].second : nullptr, field.type));
    }
    if (taken != given.size()) return std::nullopt;
  }
  auto bound = elements.values.empty() ? Bind(cast, input, false, extract) : Bind(cast, elements, false);
  // The type says that each part can be null, even if none of these values can.
  for (size_t i = 0; i < cast.fields.size(); ++i)
    if (bound.expr->fields[i]->nullable && !type.fields()[pack.op == Op::ListPack ? 0 : i].nullable) return std::nullopt;
  auto packed = std::make_shared<BoundExpr>(*bound.expr);
  packed->type = bound.field.type = type;
  bound.expr = std::move(packed);
  return bound;
}

std::pair<Int128, Int128> IntegerBounds(const BoundExpr& e, int depth = 0, const ColumnBounds* columns = nullptr);
// The number of nodes a non-memoizing pass visits in a bound expression, counting a shared subexpression
// once per use, saturating. A BETWEEN of nested types binds its probe once but puts it in several
// comparisons, so this can be far above the physical node count; see the Op::Between case in Bind.
uint64_t SaturatingNodes(const BoundExpr& e);
// Whether 2^46 rows, more than any query reads, cannot take a sum of this operand out of 64 bits.
bool SumAlwaysFits(const BoundExpr& e) {
  return e.type.integer_bits() && LargestInteger(e) <= Int128{1} << 16;
}

Binding BindNode(const ExprNode& node, const BoundPlan& input, bool reduction, const BindReduction* extract);

Binding Bind(const ExprNode& node, const BoundPlan& input, bool reduction,
             const BindReduction* extract) {
  return WithPlace(node.place, [&] { return BindNode(node, input, reduction, extract); });
}

// A single wildcard at either end of a LIKE only needs the corresponding byte comparison.
void SimplifyLike(BoundExpr& like) {
  auto& text = like.text;
  const auto wildcard = text.find_first_of("%_");
  if (wildcard == std::string::npos || text[wildcard] != '%') return;
  if (wildcard + 1 == text.size()) {
    like.op = Op::StartsWith;
    text.pop_back();
  } else if (wildcard == 0 && (static_cast<unsigned char>(text[1]) & 0xc0) != 0x80 && text.find_first_of("%_", 1) == std::string::npos) {
    like.op = Op::EndsWith;
    text.erase(0, 1);
  }
}

// A LIKE whose pattern is the same for all rows, with an escape character. A regular expression says how every match begins, so that
// a scan of a file can skip what does not. SQL has done this already.
void UseConstantPattern(const ExprNode& node, BoundExpr& like) {
  constexpr size_t kMost = 1000;  // A longer one could have more steps than a regular expression may have.
  const auto& pattern = *node.right;
  if (node.value || pattern.op != Op::Literal || pattern.name.size() > kMost) return;
  like.right.reset();
  if (pattern.name.find(node.name[0]) == std::string::npos) {
    like.op = Op::Like;
    like.text = pattern.name;
    SimplifyLike(like);
  } else {
    like.op = Op::RegexpLike;
    like.text = LikeToRegex(pattern.name, node.name[0], false);  // It also tells two patterns in one query apart.
    like.regex = CompileRegex(like.text);
  }
}

Binding BindNode(const ExprNode& node, const BoundPlan& input, bool reduction, const BindReduction* extract) {
  CheckStack();
  ChargePlanWork();
  if (extract && IsAggregate(node.op)) return (*extract)(node);
  if (IsDistinctAggregate(node.op))
    throw EngineError(ErrorCode::Invalid, "distinct aggregates require a group_by aggregate");
  if (node.op >= Op::RowNumber && node.op <= Op::Lead)
    throw EngineError(ErrorCode::Invalid, "Pass window functions to Window()/window().");
  if (node.op == Op::Column) {
    if (node.value) return {input.values[node.value - 1], input.schema.fields[node.value - 1]};
    for (std::size_t i = 0; i < input.schema.fields.size() - input.hidden; ++i) {
      if (input.schema.fields[i].name == node.name) return {input.values[i], input.schema.fields[i]};
    }
    ThrowUnknown("unknown field: ", std::span(input.schema.fields).first(input.schema.fields.size() - input.hidden), node.name);
  }
  if (node.op == Op::CastPart) {
    const auto* scope = ElementScope::innermost;
    while (scope && scope->id != node.value / 2) scope = scope->outer;
    if (!scope) throw EngineError(ErrorCode::Invalid, "an element is used outside of the function that takes the list apart");
    if (node.value % 2) return {scope->place, {"place", Type::Int64, false, {}}};
    return {scope->element, scope->field};
  }
  if (node.op == Op::Alias) {
    auto bound = Bind(*node.left, input, reduction, extract);
    bound.field.name = node.name;
    return bound;
  }
  auto result = std::make_shared<BoundExpr>(BoundExpr{node.op, Type::Int64, false});
  Binding binding{result, {"", Type::Int64, false, {}}};
  if (node.op == Op::Literal) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    result->value = node.value;
    result->decimal = node.decimal;
    result->type = node.type;
    binding.field.type = node.type;
    binding.field.name = node.type == Type::Boolean ? (node.value ? "true" : "false") : std::to_string(node.value);
    if (node.type == Type::UInt64) binding.field.name = std::to_string(static_cast<uint64_t>(node.value));
    if (node.type.is_text()) {
      result->text = node.name;
      binding.field.name = LiteralName(node.name);
    }
    if (node.type.is_binary()) {
      result->text = node.name;
      binding.field.name = "binary";
    }
    if (node.type == Type::Float32) binding.field.name = std::to_string(std::bit_cast<float>(static_cast<int32_t>(node.value)));
    if (node.type == Type::Float64) binding.field.name = std::to_string(std::bit_cast<double>(node.value));
    if (node.type == Type::Date32) binding.field.name = "date32(" + binding.field.name + ")";
    if (node.type.id() == TypeId::Decimal128) binding.field.name = DecimalString(node.decimal, node.type.scale());
    return binding;
  }();
  if (node.op == Op::Unreadable) {
    result->type = node.type;
    result->nullable = true;
    result->text = node.name;
    return {result, {"unreadable", node.type, true, {}}};
  }
  if (node.op == Op::TypedNull) {
    result->type = node.type;
    result->nullable = true;
    return {result, {"null", node.type, true, {}}};
  }
  result->place = node.place;
  if (IsAggregate(node.op)) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (!reduction) throw EngineError(ErrorCode::Invalid, "an aggregate cannot stand here: not inside of another aggregate, and not in a condition or a value for each row");
    binding.aggregate = true;
    if (node.op == Op::CountRows) binding.field.name = "count_rows()";
    else {
      auto child = Bind(*node.left, input, false);
      if (child.field.type.is_nested() && node.op != Op::Count && node.op != Op::AnyValue &&
          !StoresBytes(node.op) && node.op != Op::KeepNumber && node.op != Op::ListAgg && node.op != Op::FirstKept)
        throw EngineError(ErrorCode::Type, "nested aggregation supports count, any_value, first, arg_min, arg_max and list");
      if (node.op == Op::Sum && child.field.type == Type::Boolean) {  // the number of rows with true
        BoundExpr number{Op::Cast, Type::Int8, child.field.nullable};
        number.left = child.expr;
        child.expr = std::make_shared<BoundExpr>(std::move(number));
        child.field.type = Type::Int8;
      }
      if ((IsVariance(node.op) || node.op == Op::Avg || node.op == Op::Sum) && !Numeric(child.field.type)) {
        throw EngineError(ErrorCode::Type, "aggregate requires numeric input");
      }
      if (IsBitwiseAggregate(node.op) && !child.field.type.integer_bits())
        throw EngineError(ErrorCode::Type, "bitwise aggregate requires integer input");
      result->type = binding.field.type = AggregateType(node.op, child.field.type);
      if (node.op == Op::Avg && node.value == kWholeAverage) result->type = binding.field.type = Type::Int64;
      if (KeepsKey(node.op) && node.type.is_nested()) result->type = binding.field.type = node.type;  // reads keys
      result->left = child.expr;
      result->exact_sum = node.op == Op::Sum && result->type.integer_bits() && !SumAlwaysFits(*child.expr);
      if (IsQuantile(node.op)) {
        result->value = node.value;
        result->decimal = node.decimal;
        result->length = node.length;
        auto type = node.op == Op::QuantileCont ? InterpolatedType(child.field.type, node.value) : child.field.type;
        if (!type && node.value & QuantileFlags::kMedian) {
          result->op = Op::QuantileDisc;
          type = child.field.type;
        }
        if (!type) throw EngineError(ErrorCode::Type, "quantile_cont requires numeric or temporal input");
        result->type = binding.field.type = *type;
      }
      if (OrdersCollected(node.op)) {
        if (node.op == Op::StringAgg && !child.field.type.has_byte_offsets())
          throw EngineError(ErrorCode::Type, "string_agg requires string or binary input");
        if (node.op != Op::FirstKept && node.value && child.field.type.is_nested())
          throw EngineError(ErrorCode::Type, "nested distinct values are unsupported");
        result->type = binding.field.type =
            node.op == Op::ListAgg ? Type::List(child.field.type) : child.field.type;
        result->value = node.value;
        result->text = node.name;
        result->decimal = node.decimal;
        for (const auto& [name, key] : node.fields) {
          auto bound = Bind(*key, input, false);
          if (bound.field.type.is_nested()) throw EngineError(ErrorCode::Type, "nested sort keys are unsupported");
          result->fields.push_back(std::move(bound.expr));
        }
        if (node.otherwise && Bind(*node.otherwise, input, false).field.type != Type::Boolean)
          throw EngineError(ErrorCode::Type, "an aggregate's condition must be boolean");
      }
      if (IsPairStatistic(node.op)) {
        const auto x = Bind(*node.right, input, false);
        if (!Numeric(child.field.type) || !Numeric(x.field.type))
          throw EngineError(ErrorCode::Type, "a statistic of pairs requires numeric input");
        if (node.otherwise && Bind(*node.otherwise, input, false).field.type != Type::Boolean)
          throw EngineError(ErrorCode::Type, "an aggregate's condition must be boolean");
        result->type = binding.field.type = Type::Float64;
        result->value = node.value;
      }
      if (StoresBytes(node.op)) {
        result->type = binding.field.type = Type::LargeBinary();
        result->decimal = node.decimal;
        result->value = node.value;
      }
      if (node.op == Op::KeepNumber) {
        result->type = binding.field.type = child.field.type.fields()[1].type;
        result->decimal = node.decimal;
        result->value = node.value;
      }
      const char* name;
      switch (node.op) {
        case Op::Collect: name = "collect"; break;
        case Op::StddevSamp: name = "stddev_samp"; break;
        case Op::StddevPop: name = "stddev_pop"; break;
        case Op::VarSamp: name = "var_samp"; break;
        case Op::VarPop: name = "var_pop"; break;
        case Op::AnyValue: name = "any_value"; break;
        case Op::QuantileCont: name = node.value & QuantileFlags::kMedian ? "median" : "quantile_cont"; break;
        case Op::QuantileDisc: name = "quantile_disc"; break;
        case Op::StringAgg: name = "string_agg"; break;
        case Op::ListAgg: name = "list"; break;
        case Op::FirstKept: name = node.name.c_str(); break;
        case Op::Corr: name = "corr"; break;
        case Op::CovarPop: name = "covar_pop"; break;
        case Op::CovarSamp: name = "covar_samp"; break;
        case Op::RegrSlope: name = "regr_slope"; break;
        case Op::KeepFirst: case Op::KeepNumber: case Op::CoMoments:
        case Op::Sum: name = "sum"; break;
        case Op::Min: name = "min"; break;
        case Op::Max: name = "max"; break;
        case Op::BitAnd: name = "bit_and"; break;
        case Op::BitOr: name = "bit_or"; break;
        case Op::BitXor: name = "bit_xor"; break;
        case Op::Avg: name = "avg"; break;
        case Op::Count: name = "count"; break;
        default: throw EngineError(ErrorCode::Internal, "unknown reduction");
      }
      binding.field.name = std::string(name) + "(" + child.field.name + ")";
    }
    result->nullable = binding.field.nullable = node.op != Op::Count && node.op != Op::CountRows;
    return binding;
  }();
  if (node.op == Op::StructPack) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    std::vector<Field> fields;
    for (const auto& [name, expr] : node.fields) {
      auto child = Bind(*expr, input, false, extract);
      // As in a list, any part can be null, whatever this value is. SQL says so too.
      child.field.nullable = true;
      child.field.name = name;
      fields.push_back(std::move(child.field));
      result->fields.push_back(std::move(child.expr));
    }
    result->type = Type::Struct(std::move(fields));
    return {result, {"struct", result->type, false}};
  }();
  if (node.op == Op::ListZip) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    std::vector<Field> fields;
    for (const auto& [name, expr] : node.fields) {
      auto list = Bind(*expr, input, false, extract);
      if (!list.field.type.is_list()) throw EngineError(ErrorCode::Type, "list_zip requires lists");
      fields.push_back({name, list.field.type.value_field().type, true, {}});
      result->fields.push_back(std::move(list.expr));
    }
    result->value = node.value;
    result->type = Type::List(Type::Struct(std::move(fields)));
    return {result, {"list_zip", result->type, false}};
  }();
  if (node.op == Op::ListPack) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    std::vector<Binding> values;
    values.reserve(node.fields.size());
    for (const auto& [_, expr] : node.fields) values.push_back(Bind(*expr, input, false, extract));
    const auto item = values.empty() ? Type(Type::Int32) : UnifyTerms(values, node.op);
    std::string name = "list(";
    for (auto& value : values) {
      if (!result->fields.empty()) name += ", ";
      name += value.field.name;
      result->fields.push_back(std::move(value.expr));
    }
    result->type = Type::List(item);
    return {result, {name + ")", result->type, false}};
  }();
  if (node.op == Op::ListConcat) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    // a || b || c is one step, so that it copies each element once.
    std::vector<const ExprNode*> terms;
    const auto* first = &node;
    for (; first->op == node.op && first->value == node.value; first = first->left.get()) terms.push_back(first->right.get());
    terms.push_back(first);
    std::vector<Binding> values;
    values.reserve(terms.size());
    for (const auto* term : std::views::reverse(terms)) {
      values.push_back(Bind(*term, input, false, extract));
      if (!values.back().field.type.is_list()) throw EngineError(ErrorCode::Type, "list_concat requires lists");
    }
    result->type = UnifyTerms(values, node.op);
    result->value = node.value;
    result->nullable = !node.value && std::ranges::any_of(values, [](const Binding& value) { return value.field.nullable; });
    std::string name = "list_concat(";
    for (auto& value : values) {
      if (!result->fields.empty()) name += ", ";
      name += value.field.name;
      result->fields.push_back(std::move(value.expr));
    }
    return {result, {name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::ListApply) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto list = Bind(*node.left, input, false, extract);
    if (!list.field.type.is_list()) throw EngineError(ErrorCode::Type, "list_transform and list_filter require a list");
    const ElementScope scope(node.value, list.field.type.value_field());
    ElementParts parts(scope);
    if (node.otherwise) {
      const auto condition = Bind(*node.otherwise, input, false, extract);
      if (condition.field.type != Type::Boolean) throw EngineError(ErrorCode::Type, "list_filter requires a boolean expression");
      result->part_casts.emplace_back(parts.Of(condition.expr));
    }
    auto value = Bind(*node.right, input, false, extract);
    result->part_casts.emplace_back(parts.Of(value.expr));
    result->length = parts.reads_place;
    result->fields = std::move(parts.of_row);
    result->left = list.expr;
    result->nullable = list.field.nullable;
    result->type = list.field.type.offset_width() == 8 ? Type::LargeList(value.field.type) : Type::List(value.field.type);
    return {result, {std::string(node.otherwise ? "list_filter(" : "list_transform(") + list.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::Coalesce || node.op == Op::Greatest || node.op == Op::Least)
    return BindCoalesce(node, input, extract);
  if (node.op == Op::Cast && ((node.left->op == Op::StructPack && node.type.id() == TypeId::kStruct) ||
                              (node.left->op == Op::ListPack && node.type.is_list())))
    if (auto packed = BindPackedAs(*node.left, node.type, node.value, input, extract)) return std::move(*packed);
  auto left = Bind(*node.left, input, false, extract);
  if (node.op == Op::StructField) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    auto fields = left.field.type.fields();
    if (left.field.type.id() != TypeId::kStruct) throw EngineError(ErrorCode::Type, "struct_field requires a struct");
    auto it = std::ranges::find(fields, node.name, &Field::name);
    if (it == fields.end()) throw EngineError(ErrorCode::Invalid, "unknown struct field: " + node.name);
    result->column = it - fields.begin();
    auto field = *it;
    result->left = left.expr;
    result->nullable = field.nullable = field.nullable || left.field.nullable;
    result->type = field.type;
    return {result, std::move(field)};
  }();
  if (node.op == Op::MapGet || node.op == Op::MapKeys || node.op == Op::MapValues)
    return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto& map = left.field.type;
    if (map.id() != TypeId::kMap) throw EngineError(ErrorCode::Type, "map expression requires a map");
    result->left = left.expr;
    const bool lookup = node.op == Op::MapGet;
    result->value = node.value;
    const auto& field = node.op == Op::MapKeys ? map.key_field() : map.item_field();
    result->type = lookup ? field.type : Type::List(Field{"item", field.type, field.nullable, field.metadata});
    result->nullable = lookup || left.field.nullable;
    if (node.right) {
      result->right = Bind(*node.right, input, false, extract).expr;
      const auto& key = map.key_field().type;
      const auto& needle = result->right->type;
      const bool lengths = key != needle && key.is_duration() && needle.is_duration();
      if (lengths) result->value = 1;  // Always by how long they are.
      if (key != needle && !lengths && !(node.value && CanBeEqual(key, needle)) && !(key.integer_bits() && needle.integer_bits()) &&
          !(key.is_text() && needle.is_text()) && !(key.is_binary() && needle.is_binary()))
        throw EngineError(ErrorCode::Type, "map_get requires a compatible key");
    }
    const auto name = lookup ? "map_get" : node.op == Op::MapKeys ? "map_keys" : "map_values";
    return {result, {std::string(name) + "(" + left.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::Split) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto separator = Bind(*node.right, input, false, extract);
    if (!left.field.type.is_text() || !separator.field.type.is_text())
      throw EngineError(ErrorCode::Type, "split requires UTF-8 text and separator");
    result->left = left.expr;
    result->right = separator.expr;
    result->type = Type::List(left.field.type);
    result->nullable = left.field.nullable;
    return {result, {"split(" + left.field.name + ", " + separator.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::Series) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto stop = Bind(*node.right, input, false, extract), step = Bind(*node.otherwise, input, false, extract);
    const auto& type = left.field.type;
    const bool micros = type == Type::TimestampUs() || type == Type::TimestampUtc();
    if (stop.field.type != type || step.field.type != Type::Int64 || !(micros || (type == Type::Int64 && !node.length)))
      throw EngineError(ErrorCode::Type, "a series requires two integers or two timestamps, and a step");
    result->left = left.expr;
    result->right = stop.expr;
    result->otherwise = step.expr;
    result->value = node.value;
    result->length = node.length;
    result->type = Type::List(type);
    result->nullable = left.field.nullable || stop.field.nullable || step.field.nullable;
    return {result, {std::string(node.value & 1 ? "generate_series(" : "range(") + left.field.name + ", " + stop.field.name + ", " + step.field.name + ")",
                     result->type, result->nullable}};
  }();
  if (node.op == Op::MapPack) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto values = Bind(*node.right, input, false, extract);
    if (!left.field.type.is_list() || !values.field.type.is_list()) throw EngineError(ErrorCode::Type, "a map requires a list of keys and a list of values");
    result->left = left.expr;
    result->right = values.expr;
    result->type = Type::Map(left.field.type.value_field().type, values.field.type.value_field().type);
    result->nullable = left.field.nullable || values.field.nullable;
    return {result, {"map(" + left.field.name + ", " + values.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::Slice && left.field.type.is_list()) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    result->left = left.expr;
    result->value = node.value;
    result->type = left.field.type;
    result->nullable = left.field.nullable;
    auto name = "slice(" + left.field.name;
    const auto position = [&](const TreePtr<const ExprNode>& at) {
      auto bound = Bind(*at, input, false, extract);
      if (!bound.field.type.integer_bits()) throw EngineError(ErrorCode::Type, "slice requires integer positions");
      result->nullable |= bound.field.nullable;
      name += ", " + bound.field.name;
      return std::move(bound.expr);
    };
    result->right = position(node.right);
    if (node.otherwise) result->otherwise = position(node.otherwise);
    return {result, {name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::ListLength || node.op == Op::ListElement || (node.op >= Op::ListContains && node.op <= Op::ListAny))
    return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (node.op == Op::ListElement && left.field.type.is_text())
      throw EngineError(ErrorCode::Type, "one position gives an element of a list. For a character of a text take a part of it, such as name[0:1]");
    if (!left.field.type.is_list() && !(node.op == Op::ListLength && left.field.type.has_list_offsets())) throw EngineError(ErrorCode::Type, "list expression requires a list");
    result->left = left.expr;
    result->value = node.value;
    result->nullable = left.field.nullable || node.op != Op::ListLength;
    const auto& item = left.field.type.fields().front().type;
    const char* name = "list_length";
    if (node.op == Op::ListElement) { result->type = item; name = "list_element"; }
    if (node.op >= Op::ListContains) {
      name = node.op == Op::ListContains ? "list_contains" : node.op == Op::ListPosition ? "list_position" : "list_any";
      result->type = node.op == Op::ListPosition ? Type::Int64 : Type::Boolean;
      if (node.right) {
        result->right = Bind(*node.right, input, false, extract).expr;
        const auto& needle = result->right->type;
        const bool texts = (item.is_text() && needle.is_text()) || (item.is_binary() && needle.is_binary());
        if (node.op == Op::ListContains && item != needle && item.is_duration() && needle.is_duration()) result->value = 1;  // As for a map.
        const bool numbers = node.op == Op::ListContains ? (result->value && CanBeEqual(item, needle)) || (item.integer_bits() && needle.integer_bits())
                                                         : item.id() == TypeId::Decimal128 && needle.id() == TypeId::Decimal128;
        if (item.is_nested() ? !SameValues(item, needle) : needle != item && !texts && !numbers)
          throw EngineError(ErrorCode::Type, std::string(name) + " requires a compatible " + (item.is_nested() ? "" : "scalar ") + "needle");
      }
    }
    return {result, {std::string(name) + "(" + left.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::MapEntries) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (left.field.type.id() != TypeId::kMap) throw EngineError(ErrorCode::Type, "map_entries requires a map");
    result->left = left.expr;
    result->nullable = left.field.nullable;
    result->type = MapEntriesType(left.field.type);
    return {result, {"map_entries(" + left.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::ListOrder || node.op == Op::ListFlatten || node.op == Op::ListMeet) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto& type = left.field.type;
    if (!type.is_list()) throw EngineError(ErrorCode::Type, "list expression requires a list");
    result->left = left.expr;
    result->value = node.value;
    result->nullable = left.field.nullable;
    result->type = type;
    std::string name = node.op == Op::ListOrder ? node.value & kListOnce ? "list_distinct" : node.value & kListReverses ? "list_reverse" : "list_sort"
                       : node.op == Op::ListFlatten ? "flatten" : node.value == kFirstHasAny ? "list_has_any" : node.value == kFirstHasAll ? "list_has_all" : "list_intersect";
    if (node.op == Op::ListFlatten) {
      if (!type.value_field().type.is_list()) throw EngineError(ErrorCode::Type, "flatten requires a list of lists");
      result->type = Type(type.value_field().type);
    }
    name += "(" + left.field.name;
    if (node.op == Op::ListMeet) {
      const auto right = Bind(*node.right, input, false, extract);
      if (!right.field.type.is_list() || right.field.type.value_field().type != type.value_field().type)
        throw EngineError(ErrorCode::Type, "two lists are compared only with elements of the same type");
      result->right = right.expr;
      result->nullable = result->nullable || right.field.nullable;
      if (node.value != kListsShare) result->type = Type::Boolean;
      name += ", " + right.field.name;
    }
    return {result, {name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::ListVector) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto op = static_cast<ListVectorOp>(node.value);
    const char* const name = op == kVecInnerProduct ? "list_inner_product"
                           : op == kVecNegativeInnerProduct ? "list_negative_inner_product"
                           : op == kVecCosineSimilarity ? "list_cosine_similarity"
                           : op == kVecCosineDistance ? "list_cosine_distance"
                           : op == kVecDistance ? "list_distance"
                                                : "list_norm";
    if (!left.field.type.is_list()) throw EngineError(ErrorCode::Type, std::string(name) + " requires a list");
    const auto& item = left.field.type.value_field().type;
    if (!item.is_floating()) throw EngineError(ErrorCode::Type, std::string(name) + " requires a list of floating-point numbers");
    result->left = left.expr;
    result->value = node.value;
    result->type = item;
    result->nullable = left.field.nullable || op == kVecCosineSimilarity || op == kVecCosineDistance;
    std::string label = std::string(name) + "(" + left.field.name;
    if (op != kVecNorm) {
      if (!node.right) throw EngineError(ErrorCode::Invalid, std::string(name) + " requires two lists");
      const auto right = Bind(*node.right, input, false, extract);
      if (!right.field.type.is_list() || right.field.type.value_field().type != item)
        throw EngineError(ErrorCode::Type, std::string(name) + " requires two lists with elements of the same floating-point type");
      result->right = right.expr;
      result->nullable = result->nullable || right.field.nullable;
      label += ", " + right.field.name;
    }
    return {result, {label + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::ListReduce) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto op = static_cast<Op>(node.value);
    const char* const name = op == Op::Count ? "list_count" : op == Op::Sum ? "list_sum" : op == Op::Avg ? "list_avg" : op == Op::Min ? "list_min"
                           : op == Op::Max ? "list_max" : op == Op::AnyValue ? "list_any_value" : "list_string_agg";
    if (!left.field.type.is_list()) throw EngineError(ErrorCode::Type, std::string(name) + " requires a list");
    const auto& item = left.field.type.value_field().type;
    // A sum of booleans counts those that are true.
    const bool adds = op == Op::Sum || op == Op::Avg;
    if (op == Op::StringAgg ? !item.has_byte_offsets() : adds && !Numeric(item) && !item.is_duration() && (op == Op::Avg || item != Type::Boolean))
      throw EngineError(ErrorCode::Type, std::string(name) + " does not take the elements of a " + left.field.type.ToString());
    result->left = left.expr;
    result->value = node.value;
    result->text = node.name;
    result->length = node.length;
    result->nullable = left.field.nullable || op != Op::Count;
    result->type = op == Op::StringAgg ? item : AggregateType(op, item);
    return {result, {std::string(name) + "(" + left.field.name + ")", result->type, result->nullable}};
  }();
  if (node.op == Op::LookUpKey) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    auto key = KeyThatFits(left.expr);
    const bool nullable = key->nullable;
    return {std::move(key), {left.field.name, left.field.type, nullable}};
  }();
  if (node.op == Op::NullIf) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    auto right = Bind(*node.right, input, false, extract);
    const auto &a = left.field.type, &b = right.field.type;
    // The kernel compares two numbers, two points in time, or two texts with offsets of two widths.
    const bool nested = node.value && a != b && a.is_nested() && b.is_nested();
    const bool mixed = nested || (node.value && a != b && (CanBeEqual(a, b) || (a.is_text() && b.is_text()) || (a.is_binary() && b.is_binary())));
    // It converts nested values itself, only to compare them. So the first argument is computed once.
    if (nested) {
      BoundPlan value;
      value.schema.fields.push_back({"value", a});
      value.values.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::CastPart, a, true}));
      result->part_casts.push_back(Bind(ExprAccess::Get(CastAs(Col("value"), b, node.value)), value, false).expr);
    }
    result->type = mixed ? a : ConditionalType(left, right);
    result->nullable = true;
    result->left = left.expr;
    result->right = right.expr;
    return {result, {"null_if(" + left.field.name + ", " + right.field.name + ")", result->type, true}};
  }();
  if (node.op == Op::IfElse) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    // A CASE is one of these for each WHEN, chained through the else side. A loop follows it.
    struct Arm { Binding condition, yes; };
    std::vector<Arm> arms;
    const ExprNode* rest = &node;
    for (; rest->op == Op::IfElse; rest = rest->otherwise.get()) {
      auto condition = arms.empty() ? std::move(left) : Bind(*rest->left, input, false, extract);
      if (condition.field.type != Type::Boolean)
        throw EngineError(ErrorCode::Type, "if_else condition must be boolean");
      arms.push_back({std::move(condition), Bind(*rest->right, input, false, extract)});
    }
    auto no = Bind(*rest, input, false, extract);
    for (; !arms.empty(); arms.pop_back()) {
      auto& [condition, yes] = arms.back();
      const auto type = ConditionalType(yes, no);
      const bool nullable = yes.field.nullable || no.field.nullable;
      BoundExpr chosen{Op::IfElse, type, nullable};
      chosen.left = condition.expr;
      chosen.right = yes.expr;
      chosen.otherwise = no.expr;
      no = {std::make_shared<BoundExpr>(std::move(chosen)),
            {"if_else(" + condition.field.name + ", " + yes.field.name + ", " + no.field.name + ")", type, nullable}};
    }
    return no;
  }();
  if (node.op == Op::Between) {
    auto low = Bind(*node.right, input, false, extract);
    auto high = Bind(*node.otherwise, input, false, extract);
    const bool nullable = left.field.nullable || low.field.nullable || high.field.nullable;
    const Field inside{"between(" + left.field.name + ", " + low.field.name + ", " + high.field.name + ")", Type::Boolean, nullable};
    if (left.field.type.is_nested() && low.field.type.is_nested() && high.field.type.is_nested()) {
      const auto make = [&](Op op, auto a, auto b) { return std::make_shared<const BoundExpr>(BoundExpr{op, Type::Boolean, nullable, 0, 0, a, b}); };
      const auto within = [&](const Binding& from, const Binding& to) {
        NestedCommonType(from.field.type, left.field.type);
        NestedCommonType(to.field.type, left.field.type);
        return make(Op::And, make(Op::LessEqual, from.expr, left.expr), make(Op::LessEqual, left.expr, to.expr));
      };
      // The second is for SYMMETRIC. The probe is bound once and shared into two comparisons (four for
      // SYMMETRIC), so Bind's work stays linear but the tree a later non-memoizing pass walks need not.
      // Charge that size, so a probe that is itself a large such tree (nested types wrapped in a list,
      // say, nested in turn) is capped here rather than exploding in a downstream walk.
      auto between = node.value ? make(Op::Or, within(low, high), within(high, low)) : within(low, high);
      ChargePlanWork(SaturatingNodes(*between));
      return {std::move(between), inside};
    }
    PromoteLengths({{&left, 1}, {&low, 1}, {&high, 1}});
    PromoteForCompare(left, low);
    PromoteForCompare(left, high);
    PromoteForCompare(low, high);
    PromoteForCompare(left, low);
    const bool decimals = left.field.type.id() == TypeId::Decimal128 &&
                          low.field.type.id() == TypeId::Decimal128 &&
                          high.field.type.id() == TypeId::Decimal128;
    const bool same = left.field.type == low.field.type && left.field.type == high.field.type;
    if (!decimals && (!same || (!Numeric(left.field.type) && !left.field.type.has_byte_offsets() &&
        !left.field.type.is_date() && !left.field.type.has_unit() && left.field.type != Type::Boolean)))
      ThrowOperands(node.op, left.field.type, (left.field.type != low.field.type ? low : high).field.type);
    result->left = left.expr;
    result->right = low.expr;
    result->otherwise = high.expr;
    result->value = node.value;
    result->type = Type::Boolean;
    result->nullable = nullable;
    return {OnColumn(std::move(result)), inside};
  }
  if (node.op == Op::InExprs) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (node.fields.empty()) {
      result->op = Op::Literal;
      result->type = Type::Boolean;
      result->value = 0;
      result->nullable = false;
      return {result, {"false", Type::Boolean, false, {}}};
    }
    std::vector<Binding> items;
    items.reserve(node.fields.size());
    for (const auto& f : node.fields) items.push_back(Bind(*f.second, input, false, extract));
    PromoteLengths({{&left, 1}, items});
    for (auto& item : items) PromoteForCompare(left, item);
    for (auto& item : items) PromoteForCompare(left, item);
    bool nullable = left.field.nullable;
    for (const auto& item : items) {
      nullable |= item.field.nullable;
      const bool decimals = left.field.type.id() == TypeId::Decimal128 && item.field.type.id() == TypeId::Decimal128;
      bool ok = decimals || left.field.type == item.field.type;
      if (!ok && left.field.type.is_nested()) { NestedCommonType(left.field.type, item.field.type); ok = true; }
      if (!ok) ThrowOperands(node.op, left.field.type, item.field.type);
      result->fields.push_back(item.expr);
    }
    result->left = left.expr;
    result->type = Type::Boolean;
    result->nullable = nullable;
    return {result, {"in(" + left.field.name + ")", Type::Boolean, nullable}};
  }();
  if (node.op == Op::OrNull || node.op == Op::Fails) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const bool value = node.op == Op::OrNull;
    result->left = left.expr;
    result->type = value ? left.field.type : Type::Boolean;
    result->nullable = value;
    return {result, {(value ? "or_null(" : "fails(") + left.field.name + ")", result->type, value}};
  }();
  if (node.op == Op::Assert) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (left.field.type != Type::Boolean)
      throw EngineError(ErrorCode::Type, "assert requires a boolean operand");
    result->left = left.expr;
    result->text = node.name;
    result->type = Type::Boolean;
    result->nullable = false;
    return {result, {"assert(" + left.field.name + ")", Type::Boolean, false}};
  }();
  if (node.op == Op::ConcatWs) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (!left.field.type.is_text())
      throw EngineError(ErrorCode::Type, "concat_ws requires UTF-8 separator");
    Type out_type = left.field.type;
    result->fields.reserve(node.fields.size());
    for (const auto& f : node.fields) {
      auto item = Bind(*f.second, input, false, extract);
      if (!item.field.type.is_text())
        throw EngineError(ErrorCode::Type, "concat_ws requires UTF-8 arguments");
      if (item.field.type.offset_width() == 8) out_type = Type::LargeUtf8();
      result->fields.push_back(std::move(item.expr));
    }
    result->left = left.expr;
    result->type = out_type;
    result->nullable = left.field.nullable;
    return {result, {"concat_ws(" + left.field.name + ")", out_type, left.field.nullable}};
  }();
  if (node.op == Op::IsDistinctFrom) {
    auto right = Bind(*node.right, input, false, extract);
    PromoteForCompare(left, right);
    const bool decimals = left.field.type.id() == TypeId::Decimal128 && right.field.type.id() == TypeId::Decimal128;
    bool ok = decimals || left.field.type == right.field.type;
    if (!ok && left.field.type.is_nested()) { NestedCommonType(left.field.type, right.field.type); ok = true; }
    if (!ok) ThrowOperands(node.op, left.field.type, right.field.type);
    result->left = left.expr;
    result->right = right.expr;
    result->value = node.value;
    result->type = Type::Boolean;
    result->nullable = false;
    return {result, {(node.value ? "is_not_distinct_from(" : "is_distinct_from(") +
                     left.field.name + ", " + right.field.name + ")", Type::Boolean, false}};
  }
  if (node.op == Op::SimpleCase) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (node.fields.size() < 2 || node.fields.size() % 2 != 0 || !node.otherwise)
      throw EngineError(ErrorCode::Invalid, "simple_case requires at least one when/then pair and an else branch");
    const size_t arms = node.fields.size() / 2;
    std::vector<Binding> whens, thens;
    whens.reserve(arms);
    thens.reserve(arms);
    for (size_t k = 0; k < arms; ++k) {
      whens.push_back(Bind(*node.fields[2 * k].second, input, false, extract));
      thens.push_back(Bind(*node.fields[2 * k + 1].second, input, false, extract));
    }
    auto else_b = Bind(*node.otherwise, input, false, extract);
    PromoteLengths({{&left, 1}, whens});
    for (auto& w : whens) PromoteForCompare(left, w);
    for (auto& w : whens) PromoteForCompare(left, w);
    for (const auto& w : whens) {
      const bool decimals = left.field.type.id() == TypeId::Decimal128 && w.field.type.id() == TypeId::Decimal128;
      bool ok = decimals || left.field.type == w.field.type;
      if (!ok && left.field.type.is_nested()) { NestedCommonType(left.field.type, w.field.type); ok = true; }
      if (!ok) throw EngineError(ErrorCode::Type, "case operand and when types do not match");
    }
    Type out_type = else_b.field.type;
    if (out_type.is_nested()) {
      for (const auto& t : thens) out_type = NestedCommonType(out_type, t.field.type);
    } else {
      bool any_decimal = out_type.id() == TypeId::Decimal128;
      for (auto& t : thens) {
        if (t.field.type.id() == TypeId::Decimal128) any_decimal = true;
        out_type = ConditionalType(t, else_b);
      }
      if (any_decimal && else_b.field.type.id() == TypeId::Decimal128) {
        int max_int = else_b.field.type.precision() - else_b.field.type.scale();
        int max_scale = else_b.field.type.scale();
        for (auto& t : thens) {
          const Type dt = ConditionalType(t, else_b);
          max_int = std::max(max_int, dt.precision() - dt.scale());
          max_scale = std::max(max_scale, dt.scale());
        }
        out_type = Type::Decimal128(std::min(38, max_int + max_scale), max_scale);
      } else {
        for (auto& t : thens) out_type = ConditionalType(t, else_b);
      }
    }
    bool nullable = else_b.field.nullable;
    for (const auto& then : thens) nullable |= then.field.nullable;
    // A column can be compared again for each value, and a chain of comparisons runs in blocks. Those of two
    // texts do not.
    const auto comparable = [&](const Binding& when) {
      if (left.field.type.has_byte_offsets() && when.expr->op != Op::Literal) return false;
      return left.field.type == when.field.type || (left.field.type.id() == TypeId::Decimal128 &&
          when.field.type.id() == TypeId::Decimal128 && left.field.type.scale() == when.field.type.scale());
    };
    if (arms <= 16 && left.expr->op == Op::Column && !left.field.type.is_nested() &&
        !out_type.is_nested() &&
        std::ranges::all_of(whens, comparable)) {
      auto chain = else_b.expr;
      for (size_t k = arms; k-- > 0;) {
        BoundExpr equal{Op::Equal, Type::Boolean, left.field.nullable || whens[k].field.nullable};
        equal.left = left.expr;
        equal.right = whens[k].expr;
        BoundExpr chosen{Op::IfElse, out_type, nullable};
        chosen.left = std::make_shared<BoundExpr>(std::move(equal));
        chosen.right = thens[k].expr;
        chosen.otherwise = std::move(chain);
        chain = std::make_shared<BoundExpr>(std::move(chosen));
      }
      return {chain, {"case(" + left.field.name + ")", out_type, nullable}};
    }
    result->fields.reserve(node.fields.size());
    for (size_t k = 0; k < arms; ++k) {
      result->fields.push_back(whens[k].expr);
      result->fields.push_back(thens[k].expr);
    }
    result->left = left.expr;
    result->otherwise = else_b.expr;
    result->type = out_type;
    result->nullable = nullable;
    return {result, {"case(" + left.field.name + ")", out_type, nullable}};
  }();
  if (node.op == Op::TimeBucket && !node.name.empty()) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    const auto type = left.field.type;
    if (!type.is_date() && type.id() != TypeId::Timestamp)
      throw EngineError(ErrorCode::Type, "time_bucket requires Date32, Date64 or Timestamp");
    const auto steps = StepsToBucket(type, node.length ? node.value : 0, node.length ? 0 : node.value);
    left.field = {"time_bucket(" + left.field.name + ", '" + node.name + "')", type, left.field.nullable, {}};
    if (type.is_date()) Widen(left, Type::Date32);  // A Date64 can hold a time of day, which does not count.
    Widen(left, steps.from);
    if (steps.unit || steps.width) {
      result->op = steps.unit ? Op::DateTrunc : Op::TimeBucket;
      result->value = steps.unit ? static_cast<int64_t>(*steps.unit) : steps.width;
      result->type = steps.from;
      result->nullable = left.field.nullable;
      result->left = std::exchange(left.expr, result);
    }
    Widen(left, steps.type);
    if (type.is_date()) Widen(left, type);  // By way of a Date32 again, so that the result is at midnight.
    return left;
  }();
  if (left.field.type.is_duration() && node.op != Op::Negate)
    if (auto value = TimeArithmetic::Function(node, left)) return std::move(*value);
  if (node.op >= Op::Year) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    result->left = left.expr;
    result->nullable = left.field.nullable;
    result->type = node.type;
    result->text = node.name;
    result->value = node.value;
    result->length = node.length;
    const auto type = left.field.type;
    std::string name;
    switch (node.op) {
      case Op::Year: name = "year"; break;
      case Op::Abs: case Op::Floor: case Op::Ceil: case Op::Round: case Op::RoundEven: case Op::Trunc: {
        name = node.op == Op::Abs ? "abs" : node.op == Op::Floor ? "floor" : node.op == Op::Ceil ? "ceil" :
               node.op == Op::Round ? "round" : node.op == Op::RoundEven ? "round_even" : "trunc";
        if (!Numeric(type)) throw EngineError(ErrorCode::Type, name + " requires numeric input");
        result->type = type;
        if (node.op != Op::Abs && type.id() == TypeId::Decimal128) {
          int scale = TakesDigits(node.op) ? std::clamp<int>(node.value, 0, type.scale()) : 0;
          result->type = Type::Decimal128(type.precision(), scale);
        }
        break;
      }
      case Op::Sqrt: case Op::Power: case Op::Ln: case Op::Log10: case Op::Log2: case Op::Exp: case Op::Sign: {
        name = node.op == Op::Sqrt ? "sqrt" : node.op == Op::Power ? "power" : node.op == Op::Ln ? "ln" :
               node.op == Op::Log10 ? "log10" : node.op == Op::Log2 ? "log2" : node.op == Op::Exp ? "exp" : "sign";
        if (!Numeric(type)) throw EngineError(ErrorCode::Type, name + " requires numeric input");
        result->type = node.op == Op::Sign ? Type::Int8 : Type::Float64;
        break;
      }
      case Op::MathFunction: case Op::Atan2: {
        constexpr const char* names[] = {"sin", "cos", "tan", "cot", "asin", "acos", "atan", "sinh", "cosh",
                                         "tanh", "asinh", "acosh", "atanh", "cbrt", "degrees", "radians"};
        name = node.op == Op::Atan2 ? "atan2" : names[node.value];
        if (!Numeric(type)) throw EngineError(ErrorCode::Type, name + " requires numeric input");
        result->type = Type::Float64;
        break;
      }
      case Op::IsNan: case Op::IsInfinite: case Op::IsFinite:
        name = node.op == Op::IsNan ? "is_nan" : node.op == Op::IsInfinite ? "is_infinite" : "is_finite";
        if (!Numeric(type)) throw EngineError(ErrorCode::Type, name + " requires numeric input");
        result->type = Type::Boolean;
        break;
      case Op::Gcd: case Op::Lcm: case Op::BitwiseAnd: case Op::BitwiseOr: case Op::BitwiseXor:
      case Op::BitwiseNot: case Op::ShiftLeft: case Op::ShiftRight:
        name = node.op == Op::Gcd ? "gcd" : node.op == Op::Lcm ? "lcm" : node.op == Op::BitwiseAnd ? "bitwise_and" :
               node.op == Op::BitwiseOr ? "bitwise_or" : node.op == Op::BitwiseXor ? "bitwise_xor" :
               node.op == Op::BitwiseNot ? "bitwise_not" : node.op == Op::ShiftLeft ? "shift_left" : "shift_right";
        if (!type.integer_bits()) throw EngineError(ErrorCode::Type, name + " requires integers");
        result->type = type;  // a second operand can widen it below
        break;
      case Op::Hour: case Op::Minute: case Op::Second:
        name = node.op == Op::Hour ? "hour" : node.op == Op::Minute ? "minute" : "second";
        if (type.id() != TypeId::Timestamp && !type.is_time())
          throw EngineError(ErrorCode::Type, name + " requires Timestamp or Time");
        break;
      case Op::TimeBucket:
        name = "time_bucket";
        if ((type != Type::Date32 && type.id() != TypeId::Timestamp) || !node.value)
          throw EngineError(ErrorCode::Internal, "time_bucket requires Date32 or Timestamp and a width");
        result->type = type;
        break;
      case Op::DateTrunc:
        name = "date_trunc";
        if (!type.is_date() && type.id() != TypeId::Timestamp)
          throw EngineError(ErrorCode::Type, "date_trunc requires Date32, Date64 or Timestamp");
        if (type.is_date() && static_cast<DateUnit>(node.value) > DateUnit::Day)
          throw EngineError(ErrorCode::Invalid, "invalid date truncation unit: " + node.name);
        result->type = type;
        break;
      case Op::LastDay:
        name = "last_day";
        if (type != Type::Date32) throw EngineError(ErrorCode::Internal, "last_day requires Date32");
        break;
      case Op::DayOfWeek: case Op::IsoDayOfWeek: case Op::DayOfYear: case Op::Week: case Op::Quarter:
        name = node.op == Op::DayOfWeek ? "day_of_week" : node.op == Op::IsoDayOfWeek ? "iso_day_of_week" :
               node.op == Op::DayOfYear ? "day_of_year" : node.op == Op::Week ? "week" : "quarter";
        if (!type.is_date() && type.id() != TypeId::Timestamp)
          throw EngineError(ErrorCode::Type, name + " requires Date32, Date64 or Timestamp");
        break;
      case Op::Epoch:
        name = "epoch";
        if (!type.is_date() && type.id() != TypeId::Timestamp && !type.is_time())
          throw EngineError(ErrorCode::Type, "epoch requires Date32, Date64, Timestamp or Time");
        break;
      case Op::AtTimeZone:
        name = "timezone";
        if (type.id() != TypeId::Timestamp) throw EngineError(ErrorCode::Type, "a time zone requires Timestamp");
        if (node.value && !type.timezone().empty()) throw EngineError(ErrorCode::Type, "the instant of a local time requires a Timestamp without a time zone");
        result->time_zone = TimeZone::Find(node.name);
        if (!result->time_zone) throw EngineError(ErrorCode::Invalid, "unknown time zone '" + node.name + "'");
        result->type = Type::Timestamp(type.unit(), type.timezone().empty() ? "UTC" : "");
        break;
      case Op::DateAddInterval: {
        name = "date_add_interval";
        if (!type.is_date() && type.id() != TypeId::Timestamp)
          throw EngineError(ErrorCode::Type, "date_add_interval requires Date32, Date64 or Timestamp");
        const auto unit = static_cast<IntervalUnit>(node.value);
        if (type.is_date()) {
          result->type = unit > IntervalUnit::Day ? Type::TimestampUs() : type;
        } else if (unit == IntervalUnit::Millisecond && type.unit() == TimeUnit::Second) {
          result->type = Type::Timestamp(TimeUnit::Milli, type.timezone());
        } else if (unit == IntervalUnit::Microsecond &&
                   (type.unit() == TimeUnit::Second || type.unit() == TimeUnit::Milli)) {
          result->type = Type::Timestamp(TimeUnit::Micro, type.timezone());
        } else {
          result->type = type;
        }
        break;
      }
      case Op::DateDiff: {
        name = "date_diff";
        if (!type.is_date() && type.id() != TypeId::Timestamp && !type.is_time())
          throw EngineError(ErrorCode::Type, "date_diff requires Date32, Date64, Timestamp or Time");
        result->type = Type::Int64;
        break;
      }
      case Op::Strftime:
        name = "strftime";
        if (!type.is_date() && type.id() != TypeId::Timestamp)
          throw EngineError(ErrorCode::Type, "strftime requires Date32, Date64 or Timestamp");
        result->time_format = TimeFormat::ForFormatting(node.name);
        break;
      case Op::Strptime:
        name = node.value ? "try_strptime" : "strptime";
        if (!type.is_text()) throw EngineError(ErrorCode::Type, name + " requires UTF-8");
        result->time_format = TimeFormat::ForParsing(node.name);
        result->nullable |= node.value != 0;
        break;
      case Op::MakeDate: case Op::MakeTime:
        name = node.op == Op::MakeDate ? "make_date" : "make_time";
        if (!type.integer_bits()) throw EngineError(ErrorCode::Type, name + " requires integers");
        break;
      case Op::Month: name = "month"; break;
      case Op::Day: name = "day"; break;
      case Op::DateAddDays: result->type = type; name = "date_add_days"; break;
      case Op::DateDiffDays: name = "date_diff_days"; break;
      case Op::Length: name = "length"; break;
      case Op::ByteLength: name = "byte_length"; break;
      case Op::Lower: name = "lower"; break;
      case Op::Upper: name = "upper"; break;
      case Op::Trim: name = "trim"; break;
      case Op::LTrim: name = "ltrim"; break;
      case Op::RTrim: name = "rtrim"; break;
      case Op::Concat: name = "concat"; break;
      case Op::IsIn: {
        const auto& list = *node.membership;
        const Type expected = type.integer_bits() ? Type::Int64 : type.is_text() ? Type::Utf8 :
            type.is_binary() ? Type::Binary() : type.is_date() ? Type::Date64() : type;
        if ((!expected.has_byte_offsets() && expected != Type::Int64 && !expected.is_date() && !expected.has_unit()) ||
            (list.element_type && *list.element_type != expected))
          throw EngineError(ErrorCode::Type, "is_in requires matching literal types");
        if (type == Type::Date32 && list.element_type) {
          auto days = std::make_shared<InList>(list);
          std::erase_if(days->integers, [](Int128 ms) { return ms % 86400000 != 0; });
          for (auto& ms : days->integers) ms /= 86400000;
          days->SetBits();
          result->membership = std::move(days);
        } else result->membership = node.membership;
        result->nullable |= list.has_null;
        name = "is_in"; break;
      }
      case Op::StartsWith: name = "starts_with"; break;
      case Op::EndsWith: name = "ends_with"; break;
      case Op::Contains: name = "contains"; break;
      case Op::Like: {
        name = node.value ? "ilike" : "like";
        // Keep the original pattern in the field name.
        if (node.value) {
          std::ranges::transform(result->text, result->text.begin(), LowerAscii);
          break;
        }
        SimplifyLike(*result);
        break;
      }
      case Op::RegexpLike: name = "regexp_like"; break;
      case Op::RegexpExtract: name = "regexp_extract"; break;
      case Op::RegexpReplace: name = "regexp_replace"; break;
      case Op::Replace: name = "replace"; break;
      case Op::SplitPart: name = "split_part"; break;
      case Op::Substr: name = "substr"; break;
      case Op::Slice: name = "slice"; break;
      case Op::Left: name = "left"; break;
      case Op::Right: name = "right"; break;
      case Op::LPad: name = "lpad"; break;
      case Op::RPad: name = "rpad"; break;
      case Op::Repeat: name = "repeat"; break;
      case Op::Reverse: name = "reverse"; break;
      case Op::Strpos: name = "strpos"; break;
      case Op::FindText:
        name = std::array{"contains", "starts_with", "ends_with"}[static_cast<size_t>(node.value)];
        break;
      case Op::LikeExpr: name = node.value ? "ilike" : "like"; break;
      case Op::InitCap: name = "initcap"; break;
      case Op::Ascii: name = "ascii"; break;
      case Op::Translate: name = "translate"; break;
      case Op::Chr:
        name = "chr";
        if (!type.integer_bits()) throw EngineError(ErrorCode::Type, "chr requires an integer");
        break;
      case Op::Hex:
        name = "hex";
        if (!type.has_byte_offsets() && !type.integer_bits())
          throw EngineError(ErrorCode::Type, "hex requires a string, bytes or an integer");
        if (type.offset_width() == 8) result->type = Type::LargeUtf8();
        break;
      case Op::Md5:
        name = "md5";
        if (!type.has_byte_offsets()) throw EngineError(ErrorCode::Type, "md5 requires a string or bytes");
        break;
      default: throw EngineError(ErrorCode::Internal, "unknown scalar operation");
    }
    if (result->type == Type::Utf8 && type.is_text()) result->type = type;
    std::string arguments = left.field.name;
    if (node.op <= Op::DateDiffDays && !type.is_date() &&
        !(node.op <= Op::Day && type.id() == TypeId::Timestamp))
      throw EngineError(ErrorCode::Type, name + " requires a date");
    if (node.op >= Op::StartsWith && node.op <= Op::Concat && !type.is_text() &&
        !(node.op == Op::ByteLength && type.is_binary()))
      throw EngineError(ErrorCode::Type, name + " requires UTF-8");
    const bool regex = node.op >= Op::RegexpLike && node.op <= Op::RegexpReplace;
    if (regex) {
      if (node.op == Op::RegexpExtract && (node.value < 0 || node.value > 9))
        throw EngineError(ErrorCode::Invalid, "regexp_extract group must be between 0 and 9");
      result->regex = CompileRegex(node.name, node.right ? std::optional<std::string_view>(node.right->name) : std::nullopt);
      if (auto plain = node.op == Op::RegexpLike ? AsPlainText(*result->regex) : std::nullopt) {
        result->op = plain->begin ? Op::StartsWith : plain->end ? Op::EndsWith : Op::Contains;
        result->text = std::move(plain->text);
        result->regex = nullptr;
      }
    }
    if (regex || (node.op == Op::Replace && !node.otherwise) || node.op == Op::SplitPart ||
        node.op == Op::DateAddInterval || node.op == Op::DateDiff || node.op == Op::Strftime ||
        node.op == Op::Strptime || node.op == Op::AtTimeZone)
      arguments += ", '" + LiteralName(node.name) + "'";
    if (node.op == Op::SplitPart || node.op == Op::RegexpExtract) arguments += ", " + std::to_string(node.value);
    if (node.right) {
      auto right = Bind(*node.right, input, false, extract);
      const auto rhs = right.field.type;
      if (node.op == Op::DateAddDays && rhs != Type::Int32 && rhs != Type::Int64)
        throw EngineError(ErrorCode::Type, "date_add_days requires Int32 or Int64 days");
      if (node.op == Op::DateAddInterval && rhs != Type::Int32 && rhs != Type::Int64)
        throw EngineError(ErrorCode::Type, "date_add_interval requires Int32 or Int64 count");
      if (node.op == Op::DateDiffDays && !rhs.is_date())
        throw EngineError(ErrorCode::Type, "date_diff_days requires a date as its start");
      if (node.op == Op::DateDiff) {
        const bool lhs_time = type.is_time();
        const bool rhs_time = rhs.is_time();
        if (lhs_time != rhs_time || (!rhs_time && !rhs.is_date() && rhs.id() != TypeId::Timestamp))
          throw EngineError(ErrorCode::Type, "date_diff requires compatible temporal operands");
        if (lhs_time && static_cast<IntervalUnit>(node.value) < IntervalUnit::Hour)
          throw EngineError(ErrorCode::Invalid, "invalid time date_diff unit: " + node.name);
      }
      if ((node.op == Op::MakeDate || node.op == Op::MakeTime) && !rhs.integer_bits())
        throw EngineError(ErrorCode::Type, name + " requires integers");
      if (node.op == Op::Concat && !rhs.is_text())
        throw EngineError(ErrorCode::Type, "concat requires UTF-8");
      if ((node.op == Op::Power || node.op == Op::Atan2) && !Numeric(rhs))
        throw EngineError(ErrorCode::Type, name + " requires numeric input");
      if (node.op >= Op::Gcd && node.op <= Op::ShiftRight) {
        if (!rhs.integer_bits()) throw EngineError(ErrorCode::Type, name + " requires integers");
        result->type = node.op <= Op::Lcm ? Type::Int64 : CommonInteger(type, rhs);
      }
      if (node.op == Op::Concat && rhs.offset_width() == 8) result->type = rhs;
      if ((node.op == Op::Trim || node.op == Op::LTrim || node.op == Op::RTrim) && !rhs.is_text())
        throw EngineError(ErrorCode::Type, name + " requires UTF-8 characters to remove");
      if ((node.op == Op::Substr || node.op == Op::Slice) && !rhs.integer_bits())
        throw EngineError(ErrorCode::Type, name + " requires integer positions");
      if ((node.op == Op::Left || node.op == Op::Right || node.op == Op::LPad ||
           node.op == Op::RPad || node.op == Op::Repeat) && !rhs.integer_bits())
        throw EngineError(ErrorCode::Type, name + " requires an integer count");
      if (node.op == Op::Strpos && !rhs.is_text())
        throw EngineError(ErrorCode::Type, "strpos requires UTF-8 needle");
      if ((node.op == Op::FindText || node.op == Op::Replace) && !rhs.is_text())
        throw EngineError(ErrorCode::Type, name + " requires UTF-8");
      if (node.op == Op::LikeExpr && !rhs.is_text())
        throw EngineError(ErrorCode::Type, name + " requires UTF-8 pattern");
      if (node.op == Op::Translate && !rhs.is_text())
        throw EngineError(ErrorCode::Type, "translate requires UTF-8");
      result->right = right.expr;
      result->nullable |= right.field.nullable;
      arguments += ", " + right.field.name;
      if (node.op == Op::LikeExpr && !node.name.empty()) {
        arguments += ", '" + LiteralName(node.name) + "'";
        UseConstantPattern(node, *result);
      }
      if (node.op == Op::RegexpReplace && node.value) arguments += ", true";
    } else if (TakesDigits(node.op) || node.op == Op::TimeBucket) {
      arguments += ", " + std::to_string(node.value);
    } else if (node.op == Op::DateTrunc) {
      arguments += ", '" + node.name + "'";
    } else if (node.op == Op::Substr) {
      arguments += ", " + std::to_string(node.value) + ", " + std::to_string(node.length);
    } else if (node.op >= Op::StartsWith && node.op <= Op::Like) {
      arguments += ", '" + LiteralName(node.name) + "'";
    }
    if (node.otherwise) {
      auto other = Bind(*node.otherwise, input, false, extract);
      if (node.op == Op::MakeDate && !other.field.type.integer_bits())
        throw EngineError(ErrorCode::Type, "make_date requires integers");
      if (node.op == Op::MakeTime && !Numeric(other.field.type))
        throw EngineError(ErrorCode::Type, "make_time requires a number of seconds");
      if ((node.op == Op::LPad || node.op == Op::RPad) && !other.field.type.is_text())
        throw EngineError(ErrorCode::Type, name + " requires UTF-8 padding");
      if ((node.op == Op::Substr || node.op == Op::Slice) && !other.field.type.integer_bits())
        throw EngineError(ErrorCode::Type, name + " requires integer positions");
      if ((node.op == Op::Translate || node.op == Op::Replace) && !other.field.type.is_text())
        throw EngineError(ErrorCode::Type, name + " requires UTF-8");
      if ((node.op == Op::LPad || node.op == Op::RPad || node.op == Op::Translate) &&
          other.field.type.offset_width() == 8)
        result->type = other.field.type;
      result->otherwise = other.expr;
      result->nullable |= other.field.nullable;
      arguments += ", " + other.field.name;
    }
    // Whole numbers have no digits behind the point.
    if (type.integer_bits() && (node.op == Op::Floor || node.op == Op::Ceil || (TakesDigits(node.op) && node.value >= 0)))
      return {left.expr, {name + "(" + arguments + ")", type, left.field.nullable}};
    Field field{name + "(" + arguments + ")", result->type, result->nullable};
    return {node.op == Op::IsIn ? OnColumn(std::move(result)) : std::move(result), std::move(field)};
  }();
  if (node.op == Op::Cast && (left.field.type.is_nested() || node.type.is_nested())) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (left.field.type == node.type) return left;
    const bool try_cast = (node.value & kCastTries) != 0;
    if (node.type.is_text()) result->op = Op::FormatNested;
    else result->part_casts = PartCasts(left.field.type, node.type, node.value);
    result->left = left.expr;
    result->value = node.value;
    result->type = binding.field.type = node.type;
    result->nullable = binding.field.nullable = left.field.nullable || try_cast;
    binding.field.name = (try_cast ? "try_cast(" : "cast(") + left.field.name + ")";
    if (left.expr->op == Op::TypedNull) binding.expr = std::make_shared<BoundExpr>(BoundExpr{Op::TypedNull, node.type, true});
    return binding;
  }();
  if (node.op == Op::Negate || node.op == Op::Cast) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (node.op == Op::Negate && left.field.type.is_unsigned_integer())
      throw EngineError(ErrorCode::Type, "cannot negate an unsigned integer");
    if (node.op == Op::Cast && left.field.type == node.type) return left;
    if (node.op == Op::Negate && left.field.type.is_duration()) return TimeArithmetic::Negated(node, left);
    const bool try_cast = node.op == Op::Cast && (node.value & kCastTries) != 0;
    const auto double_or_decimal = [](Type t) { return t == Type::Float64 || t.id() == TypeId::Decimal128; };
    const bool from_boolean = node.op == Op::Cast && left.field.type == Type::Boolean && double_or_decimal(node.type);
    const bool to_boolean = node.op == Op::Cast && node.type == Type::Boolean && double_or_decimal(left.field.type);
    if (from_boolean && left.expr->op != Op::TypedNull) {
      // A Boolean is 0 or 1 to any other number.
      BoundExpr number{Op::Cast, Type::Int32, left.field.nullable};
      number.left = left.expr;
      left.expr = std::make_shared<BoundExpr>(std::move(number));
      left.field.type = Type::Int32;
    }
    if (to_boolean && left.expr->op != Op::TypedNull) {
      // A number is false only when it is zero.
      result->op = Op::NotEqual;
      result->left = left.expr;
      result->right = std::make_shared<BoundExpr>(BoundExpr{Op::Literal, left.field.type, false});
      result->type = binding.field.type = Type::Boolean;
      result->nullable = binding.field.nullable = left.field.nullable || try_cast;
      binding.field.name = (try_cast ? "try_cast(" : "cast(") + left.field.name + ")";
      return binding;
    }
    const auto time_storage = [](Type t) { return t == Type::Int64 || t.id() == TypeId::Timestamp; };
    const auto length_storage = [](Type t) { return t == Type::Int64 || t.is_duration(); };
    // Int64 <-> Timestamp or Duration reinterprets ticks; between two of one kind the unit converts. A time of day is as long after midnight.
    const bool timestamp_cast = node.op == Op::Cast && ((time_storage(left.field.type) && time_storage(node.type)) ||
                                                        (length_storage(left.field.type) && length_storage(node.type)) ||
                                                        (left.field.type.is_duration() && node.type == kSecondsToCompare) ||
                                                        (left.field.type.is_time() && (node.type.is_time() || node.type.is_duration())));
    const auto text_or_bool_cast = [](Type a, Type b) {
      return (a == Type::Float32 || a.integer_bits()) && (b == Type::Boolean || b.is_text());
    };
    const auto number_to_text = [&]() -> std::optional<Op> {
      if (node.op != Op::Cast || !node.type.is_text()) return std::nullopt;
      if (left.field.type == Type::Boolean) return Op::FormatInteger;
      if (left.field.type == Type::Float64) return Op::FormatFloat32;
      if (left.field.type.id() == TypeId::Decimal128) return Op::FormatDecimal;
      return std::nullopt;
    }();
    const auto text_to_number = [&]() -> std::optional<Op> {
      if (node.op != Op::Cast || !left.field.type.is_text()) return std::nullopt;
      if (node.type == Type::Boolean) return Op::ParseBoolean;
      if (node.type.id() == TypeId::Decimal128) return Op::ParseDecimal;
      return std::nullopt;
    }();
    const bool scalar_cast = node.op == Op::Cast &&
        (text_or_bool_cast(left.field.type, node.type) || text_or_bool_cast(node.type, left.field.type));
    const bool parse_float64 = node.op == Op::Cast && left.field.type.is_text() && node.type == Type::Float64;
    if (scalar_cast && node.type.is_text()) result->op = left.field.type.integer_bits() ? Op::FormatInteger : Op::FormatFloat32;
    if ((scalar_cast && left.field.type.is_text()) || parse_float64)
      result->op = node.type.integer_bits() ? Op::ParseInteger : Op::ParseFloat32;
    if (number_to_text) result->op = *number_to_text;
    if (text_to_number) result->op = *text_to_number;
    const auto from = left.field.type, to = node.type;
    const auto is_temporal = [](Type t) { return t.is_date() || t.id() == TypeId::Timestamp || t.is_time(); };
    const bool temporal_text_cast = node.op == Op::Cast &&
        (((is_temporal(from) || from.is_duration()) && to.is_text()) || (from.is_text() && is_temporal(to)));
    if (temporal_text_cast) result->op = to.is_text() ? Op::FormatTemporal : Op::ParseTemporal;
    const auto date_peer = [&](Type t) { return time_storage(t) || t == Type::Date32; };
    const bool date_cast = (from == Type::Date64() && date_peer(to)) || (to == Type::Date64() && date_peer(from)) ||
                           (from == Type::Date32 && to.id() == TypeId::Timestamp) ||
                           (from.id() == TypeId::Timestamp && (to == Type::Date32 || to.is_time()));
    // SQL writes the bytes of a BLOB as text. Expr::Cast takes them as they are, as Arrow does.
    const bool sql_cast = (node.value & kCastOfSql) != 0;
    const bool bytes_cast = node.op == Op::Cast && ((from.is_text() && to.is_binary()) || (from.is_binary() && to.is_text()));
    if (bytes_cast && to.is_text()) result->op = sql_cast ? Op::FormatBlob : Op::DecodeUtf8;
    if (bytes_cast && to.is_binary() && sql_cast) result->op = Op::ParseBlob;
    const bool offset_cast = (from.is_text() && to.is_text()) || (from.is_binary() && to.is_binary()) || bytes_cast;
    if (!scalar_cast && !parse_float64 && !number_to_text && !text_to_number && !from_boolean && !to_boolean && !temporal_text_cast && !timestamp_cast && !(node.op == Op::Cast && (date_cast || offset_cast)) && (!Numeric(left.field.type) || (node.op == Op::Cast && !Numeric(node.type))))
      throw EngineError(ErrorCode::Type, node.op == Op::Cast ? "cannot cast " + from.ToString() + " to " + to.ToString()
                                                             : std::string("numeric operand required"));
    if (node.op == Op::Cast && left.expr->op == Op::TypedNull) {
      result->op = Op::TypedNull;
      result->type = binding.field.type = node.type;
      result->nullable = binding.field.nullable = true;
      binding.field.name = (try_cast ? "try_cast(" : "cast(") + left.field.name + ")";
      return binding;
    }
    result->left = left.expr;
    result->value = node.op == Op::Cast ? node.value : 0;
    result->type = binding.field.type = node.op == Op::Cast ? node.type : left.field.type;
    result->nullable = binding.field.nullable = left.field.nullable || try_cast;
    binding.field.name = (node.op == Op::Cast ? (try_cast ? "try_cast(" : "cast(") : "negate(") + left.field.name + ")";
    result->can_overflow = CanOverflow(*result);
    return binding;
  }();
  if (node.op == Op::Not || node.op == Op::IsNull || node.op == Op::IsNotNull)
    return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (node.op == Op::Not && left.field.type != Type::Boolean)
      throw EngineError(ErrorCode::Type, "not requires a boolean operand");
    result->left = left.expr;
    result->type = binding.field.type = Type::Boolean;
    result->nullable = binding.field.nullable = node.op == Op::Not && left.field.nullable;
    const auto* name = node.op == Op::Not ? "not(" : node.op == Op::IsNull ? "is_null(" : "is_not_null(";
    binding.field.name = name + left.field.name + ")";
    return binding;
  }();
  auto right = Bind(*node.right, input, false, extract);
  if (node.op == Op::And || node.op == Op::Or) return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (left.field.type != Type::Boolean || right.field.type != Type::Boolean)
      throw EngineError(ErrorCode::Type, "and/or require boolean operands");
    result->left = left.expr;
    result->right = right.expr;
    result->type = binding.field.type = Type::Boolean;
    result->nullable = binding.field.nullable = left.field.nullable || right.field.nullable;
    binding.field.name = "(" + left.field.name + (node.op == Op::And ? " & " : " | ") + right.field.name + ")";
    return binding;
  }();
  // Both operands are bound: nothing below calls this function again.
  return [&]() QUIXOTE_OWN_FRAME -> Binding {
    if (auto value = TimeArithmetic::Bind(node, left, right)) return std::move(*value);
    const bool arithmetic = node.op == Op::Modulo || node.op == Op::IntDivide || node.op == Op::Divide || node.op == Op::Add || node.op == Op::Subtract || node.op == Op::Multiply;
    if (node.op == Op::IntDivide && node.type.id() != TypeId::Decimal128 && Numeric(left.field.type) && Numeric(right.field.type) &&
        (left.field.type.id() == TypeId::Decimal128 || right.field.type.id() == TypeId::Decimal128)) {
      Widen(left, Type::Float64);
      Widen(right, Type::Float64);
    } else if ((node.op == Op::Modulo || node.op == Op::IntDivide) && Numeric(left.field.type) && Numeric(right.field.type) &&
        left.field.type != right.field.type && (left.field.type.is_floating() || right.field.type.is_floating())) {
      Widen(left, Type::Float64);
      Widen(right, Type::Float64);
    } else Promote(left, right, !arithmetic);
    const bool decimals = left.field.type.id() == TypeId::Decimal128 && right.field.type.id() == TypeId::Decimal128;
    // Align literals once for operations that use the larger scale. Increasing
    // precision by the same amount preserves the number of integer digits and
    // hence the result type of addition and subtraction.
    if (decimals && (!arithmetic || node.op == Op::Add || node.op == Op::Subtract)) {
      auto rescale = [](Binding& literal, int scale) {
        const auto& e = *literal.expr;
        const int delta = scale - e.type.scale();
        Int128 value = e.decimal;
        if (e.op != Op::Literal || delta <= 0 || e.type.precision() + delta > 38 ||
            __builtin_mul_overflow(value, DecimalPower(delta), &value)) return;
        auto scaled = std::make_shared<BoundExpr>(e);
        scaled->decimal = value;
        scaled->type = literal.field.type = Type::Decimal128(e.type.precision() + delta, scale);
        literal.expr = std::move(scaled);
      };
      rescale(left, right.field.type.scale());
      rescale(right, left.field.type.scale());
    }
    if (node.op == Op::Modulo && decimals && left.field.type != right.field.type) {
      const auto lhs = left.field.type, rhs = right.field.type;
      const int scale = std::max(lhs.scale(), rhs.scale());
      const int digits = std::max(lhs.precision() - lhs.scale(), rhs.precision() - rhs.scale()) + scale;
      const Type common = digits > 38 ? Type::Float64 : Type::Decimal128(digits, scale);
      Widen(left, common);
      Widen(right, common);
    }
    const bool same_decimals = left.field.type.id() == TypeId::Decimal128 && right.field.type.id() == TypeId::Decimal128;
    bool compatible = left.field.type == right.field.type;
    const bool nested = !arithmetic && left.field.type.is_nested();
    if (!compatible && nested) {
      NestedCommonType(left.field.type, right.field.type);
      compatible = true;
    }
    if (!same_decimals && (!compatible ||
        (arithmetic && !Numeric(left.field.type)) ||
        (!arithmetic && !nested && node.op != Op::Equal && node.op != Op::NotEqual &&
         !Numeric(left.field.type) && !left.field.type.has_byte_offsets() && !left.field.type.is_date() &&
         !left.field.type.has_unit() && left.field.type != Type::Boolean))) {
      ThrowOperands(node.op, left.field.type, right.field.type);
    }
    result->left = left.expr;
    result->right = right.expr;
    result->type = binding.field.type =
        node.op == Op::Divide && left.field.type != Type::Float32 ? Type::Float64 : arithmetic ? left.field.type : Type::Boolean;
    if (same_decimals && arithmetic && node.op != Op::Divide && node.op != Op::Modulo && node.op != Op::IntDivide) {
      const auto lhs = left.field.type, rhs = right.field.type;
      const auto scale = node.op == Op::Multiply ? lhs.scale() + rhs.scale() : std::max(lhs.scale(), rhs.scale());
      if (scale > 38) throw EngineError(ErrorCode::NotImplemented, "decimal result scale exceeds38");
      const auto precision = node.op == Op::Multiply ? lhs.precision() + rhs.precision() + 1 :
          std::max(lhs.precision() - lhs.scale(), rhs.precision() - rhs.scale()) + scale + 1;
      result->type = binding.field.type = Type::Decimal128(std::min(38, precision), scale);
    }
    result->nullable = binding.field.nullable = left.field.nullable || right.field.nullable;
    const auto* symbol = node.op == Op::Add ? " + " : node.op == Op::Subtract ? " - " :
                         node.op == Op::Modulo ? " % " : node.op == Op::IntDivide ? " // " : node.op == Op::Divide ? " / " : node.op == Op::Multiply ? " * " : node.op == Op::NotEqual ? " != " :
                         node.op == Op::Less ? " < " : node.op == Op::LessEqual ? " <= " : " == ";
    binding.field.name = "(" + left.field.name + symbol + right.field.name + ")";
    result->can_overflow = CanOverflow(*result);
    if (!arithmetic) binding.expr = OnColumn(std::move(result));
    return binding;
  }();
}

const char* TermsName(Op op) {
  return op == Op::Coalesce ? "coalesce" : op == Op::Greatest ? "greatest" : op == Op::Least ? "least" : op == Op::ListConcat ? "list_concat" : "a list";
}

// Gives all terms the one type that they have in common, but for what is nullable in a nested one.
Type UnifyTerms(std::span<Binding> terms, Op op) {
  const char* op_name = TermsName(op);
  const bool keeps = op == Op::Coalesce || op == Op::ListPack;
  auto type = terms.front().field.type;
  if (!std::ranges::all_of(terms, [type](const Binding& term) { return term.field.type == type; })) {
    const auto all = [&](auto pred) { return std::ranges::all_of(terms, [&](const Binding& b) { return pred(b.field.type); }); };
    if (type.is_nested()) {
      for (const auto& term : terms) type = NestedCommonType(type, term.field.type);
    } else if (all([](Type t) { return t.is_duration(); })) {
      for (const auto& term : terms) type = Type::Duration(FinerUnit(type.unit(), term.field.type.unit()));
    } else if (all([](Type t) { return t.is_text(); })) type = Type::LargeUtf8();
    else if (all([](Type t) { return t.is_binary(); })) type = Type::LargeBinary();
    else if (all([](Type t) { return t.is_date(); })) type = Type::Date64();
    else if (all([](Type t) { return t.integer_bits(); })) {
      for (const auto& term : terms) type = CommonInteger(type, term.field.type);
    } else if (!keeps && all([](Type t) { return t.id() == TypeId::Decimal128; })) {
      int max_int = 0, max_scale = 0;
      for (const auto& term : terms) {
        max_int = std::max(max_int, term.field.type.precision() - term.field.type.scale());
        max_scale = std::max(max_scale, term.field.type.scale());
      }
      if (max_int + max_scale > 38)
        throw EngineError(ErrorCode::Type, std::string(op_name) + " decimal arguments exceed 38 digits");
      type = Type::Decimal128(max_int + max_scale, max_scale);
    } else if (all(Numeric) &&
               (std::ranges::any_of(terms, [](const Binding& b) { return b.field.type == Type::Float32; }) ||
                all([](Type t) { return t.integer_bits() || t.is_floating(); }))) {
      type = Type::Float64;
    } else throw EngineError(ErrorCode::Type, std::string(op_name) + " requires compatible argument types");
    if (!type.is_nested()) for (auto& term : terms) Widen(term, type);
  }
  return type;
}

Binding BindCoalesce(const ExprNode& root, const BoundPlan& input, const BindReduction* extract) {
  const Op op = root.op;
  const char* op_name = TermsName(op);
  // Resolve one type for the whole argument list before binding its balanced
  // evaluation tree. Pairwise promotion would depend on the argument order.
  std::vector<Binding> terms;
  auto collect = [&](auto& self, const ExprNode& node) -> void {
    CheckStack();
    ChargePlanWork();
    if (node.op != op) {
      terms.push_back(Bind(node, input, false, extract));
      return;
    }
    self(self, *node.left);
    self(self, *node.right);
  };
  collect(collect, root);
  const auto type = UnifyTerms(terms, op);
  auto next = terms.begin();
  auto combine = [&](auto& self, const ExprNode& node) -> Binding {
    CheckStack();
    ChargePlanWork();
    if (node.op != op) return std::move(*next++);
    auto left = self(self, *node.left);
    auto right = self(self, *node.right);
    const bool nullable = left.field.nullable && right.field.nullable;
    auto bound = std::make_shared<BoundExpr>(BoundExpr{op, type, nullable, 0, 0, left.expr, right.expr});
    return {bound, {std::string(op_name) + "(" + left.field.name + ", " + right.field.name + ")", type, nullable}};
  };
  return combine(combine, root);
}

void CheckNames(const Schema& schema) {
  const auto& fields = schema.fields;
  const auto refuse = [](const Field& field) { throw EngineError(ErrorCode::Invalid, "duplicate output field: " + field.name); };
  if (fields.size() <= 16) {
    for (auto field = fields.begin(); field != fields.end(); ++field)
      if (std::ranges::find(fields.begin(), field, field->name, &Field::name) != field) refuse(*field);
    return;
  }
  // Every step of a plan comes here, and comparing each name with all others takes long for many columns.
  std::unordered_set<std::string_view> names(fields.size());
  for (const auto& field : fields)
    if (!names.insert(field.name).second) refuse(field);
}
BoundPlan StageInput(const BoundPlan& input) {
  auto plan = BindInput(input.schema);
  plan.upstream = std::make_shared<BoundPlan>(input);
  return plan;
}
}  // namespace

bool CastWritesNested(const Type& from, const Type& to) {
  CheckStack();
  if (!from.is_nested()) return false;
  if (!to.is_nested()) return to.is_text();
  if (from.id() != to.id() && !(from.is_list() && to.is_list())) return false;
  const auto parts = PartsOf(to);
  for (size_t i = 0; i < parts.size(); ++i)
    if (const auto* part = CastSource(from, to, i, kCastOfSql); part && CastWritesNested(part->type, parts[i].type)) return true;
  return false;
}

bool IsWindowFunction(Op op) { return ReadsFrame(op) || (op >= Op::RowNumber && op <= Op::Lead) || op == Op::EwmMean || op == Op::TimeMean; }
bool IsReduction(Op op) { return IsAggregate(op) || op == Op::CallAggregate; }
bool ReadsFrame(Op op) {
  return IsAggregate(op) || op == Op::FirstValue || op == Op::LastValue || op == Op::NthValue;
}

bool ReadsRange(Op op) { return ReadsFrame(op) || op == Op::TimeMean; }

BoundPlan BindInput(const Schema& schema) {
  CheckNames(schema);
  BoundPlan plan{schema};
  for (std::size_t i = 0; i < schema.fields.size(); ++i) {
    const auto& field = schema.fields[i];
    plan.values.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, i}));
  }
  return plan;
}

bool IsWholeColumn(const BoundExpr& value) { return value.op == Op::EncodeKey || value.op == Op::DecodeKey || value.op == Op::SeriesParts; }

// Whether an operator on this plan needs a stage of its own, as its expressions cannot take the place of the
// values here.
static bool NeedsStage(const BoundPlan& input) {
  return input.aggregate || input.row_limit || !input.order.empty() || input.single_row ||
         std::ranges::any_of(input.values, [](const auto& value) { return IsWholeColumn(*value); });
}

BoundPlan BindFilter(const BoundPlan& input, std::span<const Expr> predicates) {
  if (NeedsStage(input)) return BindFilter(StageInput(input), predicates);
  auto plan = input;
  plan.seen = {};  // That was for the other conditions alone.
  for (const auto& predicate : predicates) {
    auto binding = Bind(ExprAccess::Get(predicate), input, false);
    if (binding.field.type != Type::Boolean) throw EngineError(ErrorCode::Type, "filter requires a boolean expression");
    plan.predicates.push_back(std::move(binding.expr));
  }
  return plan;
}

FilterStep PrepareFilterStep(const std::shared_ptr<const BoundPlan>& input, std::span<const Expr> predicates) {
  auto base = NeedsStage(*input) ? std::make_shared<BoundPlan>(StageInput(*input)) : input;
  std::vector<std::shared_ptr<const BoundExpr>> bound;
  bound.reserve(predicates.size());
  for (const auto& predicate : predicates) {
    auto binding = Bind(ExprAccess::Get(predicate), *base, false);
    if (binding.field.type != Type::Boolean) throw EngineError(ErrorCode::Type, "filter requires a boolean expression");
    bound.push_back(std::move(binding.expr));
  }
  return {std::move(base), std::move(bound)};
}

namespace {
// Which aggregates that are bound in a way of their own are in some expressions, found in one walk.
struct SpecialAggregates {
  bool collected = false, distinct = false;
  bool extreme = false;  // MIN or MAX, which is only special for lists, structs and maps
  bool sum = false;  // or an average, which is only special for lengths of time
  bool any = false;
  bool composed = false;  // An aggregate stands inside of an expression that is none itself, as in sum(a) / sum(b).
};
bool AddsUp(Op op) { return op == Op::Sum || op == Op::Avg || op == Op::SumDistinct || op == Op::AvgDistinct; }
void FindSpecial(const ExprNode& node, SpecialAggregates& found) {
  CheckStack();
  ChargePlanWork();
  found.collected |= ReadsCollected(node.op);
  found.distinct |= IsDistinctAggregate(node.op);
  found.extreme |= KeepsKey(node.op);
  found.sum |= AddsUp(node.op);
  found.any |= IsReduction(node.op);
  for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
    if (child) FindSpecial(*child, found);
  for (const auto& [name, field] : node.fields) FindSpecial(*field, found);
}
SpecialAggregates FindSpecial(const std::vector<Expr>& expressions) {
  SpecialAggregates found;
  for (const auto& expr : expressions) {
    const auto* node = &ExprAccess::Get(expr);
    while (node->op == Op::Alias) node = node->left.get();
    const auto others = std::exchange(found.any, false);
    FindSpecial(*node, found);
    found.composed |= found.any && !IsReduction(node->op);
    found.any |= others;
  }
  return found;
}
bool ReadsCollected(const Expr& expr) {
  SpecialAggregates found;
  FindSpecial(ExprAccess::Get(expr), found);
  return found.collected;
}
BoundPlan BindCollected(const BoundPlan&, const std::vector<Expr>& keys, const std::vector<Expr>& expressions);

bool IsComputed(const BoundExpr& e) { return e.op != Op::Column && e.op != Op::Literal && e.op != Op::TypedNull; }

// Without the casts from one integer type to another, which keep the number. Selects that lie on top
// of each other can add any number of casts, and every cast is asked. So this looks through a few.
const BoundExpr& WithoutIntegerCasts(const BoundExpr& expr) {
  const auto* e = &expr;
  for (int casts = 0; casts < 8 && e->op == Op::Cast && e->type.integer_bits() && e->left->type.integer_bits(); ++casts)
    e = e->left.get();
  return *e;
}
// The number that a literal stands for, also after a cast to another integer type.
std::optional<Int128> LiteralInteger(const BoundExpr& expr) {
  const auto& e = WithoutIntegerCasts(expr);
  if (e.op != Op::Literal || !(e.type.integer_bits() || (e.type.id() == TypeId::Decimal128 && e.type.scale() == 0))) return {};
  return LiteralNumber(e);
}
// The least and the greatest value of an integer type.
std::pair<Int128, Int128> IntegerRange(const Type& type) {
  const auto half = Int128{1} << (type.integer_bits() - 1);
  return type.is_unsigned_integer() ? std::pair{Int128{0}, 2 * half - 1} : std::pair{-half, half - 1};
}
// What +, -, * and unary minus can give before the result has to fit its type.
template <class BoundsOf>
std::pair<Int128, Int128> ResultBounds(const BoundExpr& e, const BoundsOf& bounds) {
  const auto a = bounds(*e.left);
  if (e.op == Op::Negate) return {-a.second, -a.first};
  const auto b = bounds(*e.right);
  if (e.op == Op::Add) return {a.first + b.first, a.second + b.second};
  if (e.op == Op::Subtract) return {a.first - b.second, a.second - b.first};
  // The product of two UInt64 can be too large even for 128 bits with a sign.
  const auto times = [](Int128 x, Int128 y) {
    Int128 product;
    return __builtin_mul_overflow(x, y, &product) ? ((x < 0) == (y < 0) ? Int128{1} : Int128{-1}) << 126 : product;
  };
  const auto products = {times(a.first, b.first), times(a.first, b.second), times(a.second, b.first), times(a.second, b.second)};
  return {std::min(products), std::max(products)};
}
// What an integer can be. It looks at the last operator alone, because the caller visits all of them.
std::pair<Int128, Int128> PossibleRange(const BoundExpr& e) {
  if (const auto value = LiteralInteger(e)) return {*value, *value};
  if (e.op == Op::Modulo) if (const auto divisor = LiteralInteger(*e.right); divisor && *divisor) {
    const auto most = (*divisor < 0 ? -*divisor : *divisor) - 1;
    return {e.type.is_unsigned_integer() ? Int128{0} : -most, most};
  }
  return IntegerRange(e.type);
}
// The least and the greatest value that an integer expression can have, by its types and literals. Every operator below it
// fails if it leaves its type. So this looks only a few operators deep, as the binding asks for each of them.
std::pair<Int128, Int128> IntegerBounds(const BoundExpr& e, int depth, const ColumnBounds* columns) {
  const auto type = IntegerRange(e.type);
  if (const auto value = LiteralInteger(e)) return {*value, *value};
  if (depth == 4) return type;
  const auto of = [&](const BoundExpr& part) { return IntegerBounds(part, depth + 1, columns); };
  const auto within = [&](Int128 least, Int128 most) { return std::pair{std::max(least, type.first), std::min(most, type.second)}; };
  switch (e.op) {
    case Op::Column: {
      const auto known = columns && !e.type.is_unsigned_integer() ? (*columns)(e.column) : std::nullopt;
      return known ? within(known->first, known->second) : type;
    }
    case Op::Modulo: return PossibleRange(e);
    case Op::Cast: {
      if (!e.left->type.integer_bits()) return type;
      const auto from = of(*e.left);
      return within(from.first, from.second);
    }
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Negate: {
      const auto [least, most] = ResultBounds(e, of);
      return within(least, most);
    }
    case Op::IfElse: {
      if (!e.right->type.integer_bits() || !e.otherwise->type.integer_bits()) return type;
      const auto a = of(*e.right), b = of(*e.otherwise);
      return {std::min(a.first, b.first), std::max(a.second, b.second)};
    }
    default: return type;
  }
}
bool CanOverflow(const BoundExpr& e, const ColumnBounds* columns) {
  if (e.op != Op::Add && e.op != Op::Subtract && e.op != Op::Multiply && e.op != Op::Negate) return false;
  if (!e.type.integer_bits()) return false;
  const auto [least, most] = ResultBounds(e, [&](const BoundExpr& part) { return IntegerBounds(part, 0, columns); });
  const auto type = IntegerRange(e.type);
  return least < type.first || most > type.second;
}
std::shared_ptr<const BoundExpr> KeyThatFits(const std::shared_ptr<const BoundExpr>& key) {
  auto e = key;
  const auto holds = [](const Type& type, const Type& other) {
    return type.integer_bits() && other.integer_bits() && IntegerRange(type).first <= IntegerRange(other).first && IntegerRange(type).second >= IntegerRange(other).second;
  };
  while (e->op == Op::Cast && holds(e->type, e->left->type)) e = e->left;
  if (!e->can_overflow || CanFailOnAnyRow(*e->left, Overflow::Fails) || (e->right && CanFailOnAnyRow(*e->right, Overflow::Fails))) return key;
  auto wide = std::make_shared<BoundExpr>(*e);
  const auto widen = [&](std::shared_ptr<const BoundExpr>& operand) {
    if (!operand || operand->type == key->type) return;
    auto cast = std::make_shared<BoundExpr>(BoundExpr{Op::Cast, key->type, operand->nullable});
    cast->left = operand;
    operand = std::move(cast);
  };
  if (e->type != key->type) {
    wide->type = key->type;
    widen(wide->left);
    widen(wide->right);
    wide->can_overflow = CanOverflow(*wide);
  }
  if (!wide->can_overflow) return wide;
  auto out = std::make_shared<BoundExpr>(BoundExpr{Op::LookUpKey, key->type, true});
  out->left = std::move(wide);
  return out;
}
bool NeverZero(const BoundExpr& expr) {
  const auto& e = WithoutIntegerCasts(expr);
  if (e.op == Op::Literal && e.type.id() == TypeId::Decimal128) return e.decimal != 0;
  if (const auto value = LiteralInteger(e)) return *value != 0;
  if (e.op == Op::Literal && e.type == Type::Float64) return std::bit_cast<double>(e.value) != 0;
  // NULLIF(x, 0). The division by a null is a null.
  if (e.op != Op::NullIf) return false;
  const auto& zero = WithoutIntegerCasts(*e.right);
  return zero.op == Op::Literal && zero.type.id() == TypeId::Decimal128 ? zero.decimal == 0 : LiteralInteger(zero) == Int128{0};
}
// Whether every value of the decimal type `from` fits the decimal type `to`.
bool FitsType(const Type& from, const Type& to) {
  return from.id() == TypeId::Decimal128 && from.scale() <= to.scale() &&
         from.precision() - from.scale() <= to.precision() - to.scale();
}
bool DecimalCanFail(const BoundExpr& e) {
  const auto digits = e.type.precision();
  switch (e.op) {
    // The type of the result has a digit to spare, unless it would have more than 38.
    case Op::Add: case Op::Subtract: {
      const auto a = e.left->type, b = e.right->type;
      return digits < std::max(a.precision() - a.scale(), b.precision() - b.scale()) + std::max(a.scale(), b.scale()) + 1;
    }
    case Op::Multiply: return digits < e.left->type.precision() + e.right->type.precision();
    case Op::Modulo: return !NeverZero(*e.right);
    case Op::Cast: {
      const auto from = e.left->type;
      if (!from.integer_bits()) return !FitsType(from, e.type);
      const int most = from.integer_bits() == 64 ? (from.is_unsigned_integer() ? 20 : 19)
                     : from.integer_bits() == 32 ? 10 : from.integer_bits() == 16 ? 5 : 3;
      return digits - e.type.scale() < most;
    }
    case Op::IfElse: return !FitsType(e.right->type, e.type) || !FitsType(e.otherwise->type, e.type);
    case Op::Coalesce: return !FitsType(e.left->type, e.type) || !FitsType(e.right->type, e.type);
    case Op::NullIf: return !FitsType(e.left->type, e.type);
    default: return true;
  }
}
}  // namespace

// Whether an interval of constant length is added to a date or a time, such as in ts + INTERVAL 5 HOUR.
static bool AddsFixedTime(const BoundExpr& e) { return (e.op == Op::DateAddInterval || e.op == Op::DateAddDays) && e.right->op == Op::Literal; }

bool OperatorCanFail(const BoundExpr& e, Overflow overflow) {
  if (!IsComputed(e)) return false;
  if (e.type.id() == TypeId::Decimal128) {
    const bool arithmetic = e.op == Op::Add || e.op == Op::Subtract || e.op == Op::Multiply || e.op == Op::Negate;
    return !(arithmetic && overflow == Overflow::Accepted) && DecimalCanFail(e);
  }
  if (e.type.has_byte_offsets() || e.type.is_nested()) return true;
  switch (e.op) {
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Negate:
      return e.can_overflow && (overflow == Overflow::Fails || overflow == Overflow::TimesMayHide);
    case Op::DateAddInterval: case Op::DateAddDays: return !AddsFixedTime(e) || (overflow != Overflow::TimesMayHide && overflow != Overflow::AllMayHide);
    case Op::Divide:
    case Op::Less: case Op::LessEqual: case Op::Equal: case Op::NotEqual: case Op::IsDistinctFrom:
    case Op::And: case Op::Or: case Op::Not: case Op::IsNull: case Op::IsNotNull:
    case Op::IfElse: case Op::SimpleCase: case Op::NullIf: case Op::Between: case Op::InExprs:
      return false;
    case Op::Modulo: return !e.type.is_floating() && !NeverZero(*e.right);
    case Op::IntDivide: {
      if (!NeverZero(*e.right)) return true;
      if (!e.type.integer_bits() || e.type.is_unsigned_integer()) return false;
      // The least value has no counterpart, so -1 cannot divide it.
      const auto divisor = PossibleRange(*e.right);
      return divisor.first <= -1 && divisor.second >= -1 && PossibleRange(*e.left).first == IntegerRange(e.type).first;
    }
    case Op::Abs:
      return !e.type.is_floating() &&
             !(e.type.integer_bits() && PossibleRange(*e.left).first > IntegerRange(e.type).first);
    case Op::Round: case Op::RoundEven: return !e.type.is_floating();  // of a whole number, to tens or more
    case Op::Cast: {
      const auto from = e.left->type;
      if (from.id() == TypeId::Decimal128) return !e.type.is_floating();
      if (!from.integer_bits()) return !(from == Type::Float32 && e.type == Type::Float64);
      if (e.type.is_floating()) return false;
      if (!e.type.integer_bits()) return true;
      const auto value = PossibleRange(*e.left), fits = IntegerRange(e.type);
      return value.first < fits.first || value.second > fits.second;
    }
    // Those from YEAR to ParseBoolean share one kernel, which has an error bitmap only for these.
    default: return e.op < Op::Year || e.op > Op::ParseBoolean || CanFailOnARow(e.op);
  }
}

int Direction(const BoundExpr& e) {
  CheckStack();
  // A local time can fall when the clocks change, and a NaN has its own place in an order.
  const auto is_time = [](const Type& type) { return type.id() == TypeId::Timestamp && type.timezone().empty(); };
  // The days of all times in a coarser unit do not fit into a DATE.
  const auto has_day = [&](const Type& type) { return is_time(type) && (type.unit() == TimeUnit::Micro || type.unit() == TimeUnit::Nano); };
  switch (e.op) {
    case Op::Column: return e.type.integer_bits() || e.type == Type::Date32 || is_time(e.type);
    case Op::Cast:
      return (e.left->type.integer_bits() ? !OperatorCanFail(e) : has_day(e.left->type) && e.type == Type::Date32) ? Direction(*e.left) : 0;
    case Op::Year: return Direction(*e.left);
    case Op::DateAddDays: {
      if (e.type != Type::Date32 || e.left->op != Op::Literal || !e.right->type.integer_bits()) return 0;
      const auto [least, most] = IntegerBounds(*e.right);
      return e.left->value + least >= INT32_MIN && e.left->value + most <= INT32_MAX ? Direction(*e.right) : 0;
    }
    case Op::Negate: return e.type.integer_bits() && !e.can_overflow ? -Direction(*e.left) : 0;
    case Op::Add: case Op::Subtract: case Op::Multiply: {
      if (!e.type.integer_bits() || e.can_overflow) return 0;
      const auto left = LiteralInteger(*e.left), right = LiteralInteger(*e.right);
      if (left.has_value() == right.has_value()) return 0;
      const int direction = Direction(right ? *e.left : *e.right);
      if (e.op == Op::Multiply) return right.value_or(left.value_or(0)) < 0 ? -direction : direction;
      return e.op == Op::Subtract && left ? -direction : direction;
    }
    default: return 0;
  }
}

bool CanFailOnAnyRow(const BoundExpr& e, Overflow overflow) {
  CheckStack();
  if (e.op == Op::OrNull || e.op == Op::Fails) return false;
  // Its last step gives NULL where it fails. What is in its operands now can be more than when it was made.
  if (e.op == Op::LookUpKey) return CanFailOnAnyRow(*e.left->left, overflow) || (e.left->right && CanFailOnAnyRow(*e.left->right, overflow));
  // The operand of another operator, unlike a result, is not stored as text.
  const bool fails = !e.type.has_byte_offsets() ? OperatorCanFail(e, overflow) : IsComputed(e) &&
      (e.op == Op::Cast ? e.type.offset_width() < e.left->type.offset_width() :
       e.op != Op::IfElse && e.op != Op::SimpleCase && e.op != Op::NullIf &&
       !((e.op == Op::Concat || e.op == Op::ConcatWs) && (overflow == Overflow::MayHide || overflow == Overflow::AllMayHide)) &&
       (e.op < Op::Year || e.op > Op::ParseBoolean || CanFailOnARow(e.op)));
  return fails || (e.left && CanFailOnAnyRow(*e.left, overflow)) || (e.right && CanFailOnAnyRow(*e.right, overflow)) ||
         (e.otherwise && CanFailOnAnyRow(*e.otherwise, overflow)) ||
         std::ranges::any_of(e.fields, [&](const auto& field) { return CanFailOnAnyRow(*field, overflow); });
}

std::shared_ptr<const BoundExpr> ReplaceColumns(const std::shared_ptr<const BoundExpr>& expr,
    const std::vector<std::shared_ptr<const BoundExpr>>& columns, bool nullable, ExprCopies& copies) {
  CheckStack();
  if (!expr) return {};
  if (expr->op == Op::Column) return columns[expr->column];
  if (const auto known = copies.find(expr.get()); known != copies.end()) return known->second;
  auto copy = std::make_shared<BoundExpr>(*expr);
  copy->nullable = copy->nullable || nullable;
  copy->left = ReplaceColumns(expr->left, columns, nullable, copies);
  copy->right = ReplaceColumns(expr->right, columns, nullable, copies);
  copy->otherwise = ReplaceColumns(expr->otherwise, columns, nullable, copies);
  for (auto& field : copy->fields) field = ReplaceColumns(field, columns, nullable, copies);
  copies.emplace(expr.get(), copy);
  return copy;
}

Int128 LargestInteger(const BoundExpr& e) {
  const auto [least, most] = IntegerBounds(e);
  return std::max(-least, most);
}

bool IsShort(const BoundExpr& e, int& room) {
  CheckStack();
  return --room >= 0 && (!e.left || IsShort(*e.left, room)) && (!e.right || IsShort(*e.right, room)) &&
         (!e.otherwise || IsShort(*e.otherwise, room)) && std::ranges::all_of(e.fields, [&](const auto& field) { return IsShort(*field, room); }) &&
         std::ranges::all_of(e.part_casts, [&](const auto& cast) { return !cast || IsShort(*cast, room); });
}

static bool MayOverflow(const BoundExpr& e, const ColumnBounds* columns) {
  CheckStack();
  if (e.op == Op::OrNull || e.op == Op::Fails) return false;
  const auto may = [&](const auto& part) { return part && MayOverflow(*part, columns); };
  if (e.op == Op::LookUpKey) return may(e.left->left) || may(e.left->right);
  if (e.can_overflow && (!columns || !e.type.integer_bits() || CanOverflow(e, columns))) return true;
  return may(e.left) || may(e.right) || may(e.otherwise) || std::ranges::any_of(e.fields, may) || std::ranges::any_of(e.part_casts, may);
}

bool MayOverflow(const BoundExpr& e) { return MayOverflow(e, nullptr); }
bool MayOverflow(const BoundExpr& e, const ColumnBounds& columns) { return MayOverflow(e, &columns); }
std::optional<std::pair<int64_t, int64_t>> BoundsOf(const BoundExpr& e, const ColumnBounds& columns) {
  if (!e.type.integer_bits() || e.type.is_unsigned_integer()) return {};
  const auto [least, most] = IntegerBounds(e, 0, &columns);
  return std::pair(static_cast<int64_t>(least), static_cast<int64_t>(most));
}

bool MakesSeries(const BoundExpr& e) {
  CheckStack();
  const auto makes = [](const auto& part) { return part && MakesSeries(*part); };
  return e.op == Op::Series || makes(e.left) || makes(e.right) || makes(e.otherwise) || std::ranges::any_of(e.fields, makes) ||
         std::ranges::any_of(e.part_casts, makes);
}
bool MakesSeries(const ExprNode& e) {
  CheckStack();
  ChargePlanWork();
  return e.op == Op::Series || (e.left && MakesSeries(*e.left)) || (e.right && MakesSeries(*e.right)) || (e.otherwise && MakesSeries(*e.otherwise)) ||
         std::ranges::any_of(e.fields, [](const auto& field) { return MakesSeries(*field.second); });
}

namespace {
// The most bytes that a text can have. It knows only of parts that are often put together with others.
uint64_t MostBytes(const BoundExpr& e) {
  CheckStack();
  switch (e.op) {
    case Op::Literal: return e.text.size();
    case Op::FormatInteger: case Op::FormatFloat32: case Op::FormatDecimal: case Op::FormatTemporal: return 128;
    case Op::Concat: {
      const auto left = MostBytes(*e.left);
      return left < INT32_MAX ? left + MostBytes(*e.right) : left + 1;
    }
    default: return INT32_MAX;
  }
}
}  // namespace

bool CanMakeLongText(const BoundExpr& e) {
  CheckStack();
  if (e.op == Op::Concat && e.type.offset_width() == 4 && MostBytes(e) > INT32_MAX) return true;
  if (e.op == Op::Replace && e.type.offset_width() == 4 && (e.right->op != Op::Literal || e.right->text.size() > e.text.size())) return true;
  return (e.left && CanMakeLongText(*e.left)) || (e.right && CanMakeLongText(*e.right)) ||
         (e.otherwise && CanMakeLongText(*e.otherwise)) ||
         std::ranges::any_of(e.fields, [](const auto& field) { return CanMakeLongText(*field); }) ||
         std::ranges::any_of(e.part_casts, [](const auto& part) { return CanMakeLongText(*part); });
}

namespace {
// An expression over a computed column contains the column's own expression, once for each use.
// They share it, but an evaluation walks it every time, and so do most passes over a plan. If each
// of some nested selects uses a column twice, every level doubles the work.
struct ExprWalk {
  struct Seen { uint64_t nodes; bool can_fail, can_overflow; };
  std::unordered_map<const BoundExpr*, Seen> seen;
  Seen Of(const BoundExpr& e) {
    CheckStack();
    if (const auto known = seen.find(&e); known != seen.end()) return known->second;
    Seen all{1, OperatorCanFail(e, Overflow::MayHide), e.can_overflow};
    const auto add = [&](const auto& part) {
      if (!part) return;
      const auto one = Of(*part);
      all.nodes = std::min(all.nodes + one.nodes, uint64_t{1} << 62);
      all.can_fail |= one.can_fail;
      all.can_overflow |= one.can_overflow;
    };
    add(e.left); add(e.right); add(e.otherwise);
    for (const auto& field : e.fields) add(field);
    for (const auto& cast : e.part_casts) add(cast);
    return seen.emplace(&e, all).first->second;
  }
};
uint64_t SaturatingNodes(const BoundExpr& e) {
  ExprWalk walk;
  return walk.Of(e).nodes;
}
// How often the expression uses a column that `input` computes.
size_t ComputedUses(const ExprNode& node, const BoundPlan& input) {
  CheckStack();
  ChargePlanWork();
  if (node.op == Op::Column) {
    const auto field = std::ranges::find(input.schema.fields, node.name, &Field::name);
    return field != input.schema.fields.end() && IsComputed(*input.values[field - input.schema.fields.begin()]);
  }
  size_t uses = 0;
  for (const auto* part : {&node.left, &node.right, &node.otherwise}) if (*part) uses += ComputedUses(**part, input);
  for (const auto& field : node.fields) uses += ComputedUses(*field.second, input);
  return uses;
}
// How often the first part of a node is planned. A BETWEEN of lists or structs compares it with both ends, and a symmetric one twice. Nobody
// knows the types yet, but the result of another BETWEEN is none of these. Other parts are not nested so deep that it matters.
int TimesRead(const ExprNode& node) {
  if (!node.left) return 0;
  return node.op != Op::Between || node.left->op == Op::Between ? 1 : node.value ? 4 : 2;
}
// Whether the expressions have at most `most` nodes as trees. Nearly every call of the API asks this about a few nodes, so it takes no memory.
// It also says no if it would have to remember more nodes than have room here.
bool FewNodes(std::initializer_list<std::span<const Expr>> lists, size_t most) {
  std::array<const ExprNode*, 64> open;
  size_t count = 0, nodes = 0;
  for (const auto& expressions : lists) for (const auto& e : expressions) {
    open[count++] = &ExprAccess::Get(e);
    while (count) {
      const auto& node = *open[--count];
      if (++nodes > most || count + 6 > open.size()) return false;
      for (int i = TimesRead(node); i > 0; --i) open[count++] = node.left.get();
      if (node.right) open[count++] = node.right.get();
      if (node.otherwise) open[count++] = node.otherwise.get();
      if (node.fields.empty()) continue;
      if (count + node.fields.size() > open.size()) return false;
      for (const auto& field : node.fields) open[count++] = field.second.get();
    }
  }
  return true;
}
}  // namespace

void CheckRepeats(std::initializer_list<std::span<const Expr>> lists) {
  if (current_plan_work) return;  // A statement has a budget for all of its planning.
  const auto most = max_plan_work;
  if (FewNodes(lists, most)) return;
  constexpr auto kMost = uint64_t{1} << 60;
  std::unordered_map<const ExprNode*, uint64_t> parts;
  const auto count = [&](const auto& self, const ExprNode& node) -> uint64_t {
    CheckStack();
    if (const auto known = parts.find(&node); known != parts.end()) return known->second;
    uint64_t nodes = 1;
    if (const auto times = TimesRead(node)) nodes += times * self(self, *node.left);
    for (const auto* part : {&node.right, &node.otherwise}) if (*part) nodes += self(self, **part);
    nodes = std::min(nodes, kMost);
    for (const auto& field : node.fields) nodes = std::min(nodes + self(self, *field.second), kMost);
    return parts.emplace(&node, nodes).first->second;
  };
  uint64_t nodes = 0;
  for (const auto& expressions : lists)
    for (const auto& e : expressions) nodes = std::min(nodes + count(count, ExprAccess::Get(e)), kMost);
  // An expression that is only long has as many parts of its own.
  if (nodes > most && nodes / kPlanWorkPerExpression > parts.size())
    throw EngineError(ErrorCode::ResourceLimit,
                      "an expression repeats its parts too often. It uses the same part several times, and that part does so again. Compute the "
                      "inner part as a column in a select of its own, and use that column instead");
}

namespace {
// How many nodes a walk over an expression of the plan meets again, where it is the most.
uint64_t MostRepeated(const BoundPlan& plan) {
  uint64_t most = 0;
  for (const auto& value : plan.values) {
    ExprWalk walk;
    const auto nodes = walk.Of(*value).nodes;
    most = std::max(most, nodes - walk.seen.size());
  }
  return most;
}
// From how many on computed columns get a stage of their own, and how many are too many where that
// is not possible. A node takes up to 0.5 ms for a batch of 32,768 rows, so a batch then takes two
// minutes, but a table of a few rows only 40 ms.
constexpr uint64_t kRepeatedNodes = 256, kMostRepeated = uint64_t{1} << 18;

// The same columns, but with what they compute in a stage of its own, so that expressions read the
// results. The stage computes every row, also those that a CASE or a filter above it would skip.
// So what can fail on a row stays an expression, and only the parts of it that cannot fail go into
// the stage. An integer overflow alone is no reason for that if it is in a whole column: the query
// says itself that it is computed for all rows here. Nothing if there is nothing to compute.
std::optional<BoundPlan> StageComputed(const BoundPlan& input) {
  ExprWalk walk;
  auto inner = input;
  inner.values.clear();
  inner.schema.fields.clear();
  bool computes = false;
  std::unordered_map<size_t, std::shared_ptr<const BoundExpr>> columns;
  ExprCopies above;  // How the expressions above the stage read each part.
  const auto emit = [&](const std::shared_ptr<const BoundExpr>& value) {
    const auto slot = inner.values.size();
    inner.values.push_back(value);
    // Nobody refers to these names. The columns above keep theirs.
    inner.schema.fields.push_back({std::to_string(slot), value->type, value->nullable});
    return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, value->type, value->nullable, slot});
  };
  const auto read = [&](auto& self, const std::shared_ptr<const BoundExpr>& e, bool whole) -> std::shared_ptr<const BoundExpr> {
    CheckStack();
    if (!e || e->op == Op::Literal || e->op == Op::TypedNull) return e;
    if (const auto known = above.find(e.get()); known != above.end()) return known->second;
    std::shared_ptr<const BoundExpr> result;
    if (e->op == Op::Column) {
      auto& column = columns[e->column];
      if (!column) column = emit(e);
      result = column;
    } else if (const auto seen = walk.Of(*e); !seen.can_fail && (!seen.can_overflow || whole)) {
      result = emit(e);
      computes = true;
    } else {
      auto copy = std::make_shared<BoundExpr>(*e);
      copy->left = self(self, e->left, false);
      copy->right = self(self, e->right, false);
      copy->otherwise = self(self, e->otherwise, false);
      for (auto& field : copy->fields) field = self(self, field, false);
      result = std::move(copy);
    }
    above.emplace(e.get(), result);
    return result;
  };
  std::vector<std::shared_ptr<const BoundExpr>> values;
  for (const auto& value : input.values) values.push_back(read(read, value, true));
  if (!computes) return {};
  auto outer = StageInput(inner);
  outer.schema = input.schema;
  outer.values = std::move(values);
  return outer;
}

// For a plan whose expressions repeat what `input` computes too often, the input with a stage that computes it.
std::optional<BoundPlan> StageRepeated(const BoundPlan& input, const BoundPlan& plan) {
  const auto repeated = MostRepeated(plan);
  if (repeated <= kRepeatedNodes) return {};
  if (auto staged = StageComputed(input)) return staged;
  if (repeated > kMostRepeated)
    throw EngineError(ErrorCode::ResourceLimit,
        "nested subqueries repeat a computed column too often; store the result of an inner one in a table first");
  return {};
}
}  // namespace

namespace {
std::optional<std::vector<Expr>> AddUpTicks(const BoundPlan& input, const std::vector<Expr>& expressions);
std::optional<std::pair<BoundPlan, std::vector<Expr>>> AddExtremeKeys(const BoundPlan& input, const std::vector<Expr>& expressions);
}  // namespace

// Whether this is a call of an aggregate function of the host.
static bool CallsHost(const Expr& expr) {
  const auto* node = &ExprAccess::Get(expr);
  while (node->op == Op::Alias) node = node->left.get();
  return node->op == Op::CallAggregate;
}

namespace {
bool ContainsDistinct(const ExprNode& node);
BoundPlan BindDistinctAggregates(const BoundPlan& source, const std::vector<Expr>& keys, const std::vector<Expr>& expressions);
}  // namespace

// Every row has a constant, as in `count(1)`, so nobody has to look at it. Not for a distinct count, which counts it once.
static std::shared_ptr<const BoundExpr> CountsAllRows(std::shared_ptr<const BoundExpr> reduction) {
  if (reduction->op != Op::Count || reduction->left->op != Op::Literal || reduction->left->nullable) return reduction;
  auto rows = std::make_shared<BoundExpr>(*reduction);
  rows->op = Op::CountRows;
  rows->left.reset();
  return rows;
}

void ThrowUnknown(std::string message, std::span<const Field> fields, const std::string& name) {
  message += name;
  const auto find = [&](std::string_view text) { return std::ranges::find(fields, text, &Field::name); };
  if (name == "*") message += ". To keep all columns and add some, use with_columns() in Python";
  if (name.starts_with('-') && find(std::string_view(name).substr(1)) != fields.end())
    message += ". To begin with the largest value, pass descending=True in Python";
  if (const auto dot = name.find('.'); dot != std::string::npos) {
    const auto outer = name.substr(0, dot), inner = name.substr(dot + 1);
    const auto field = find(outer);
    if (field != fields.end() && field->type.id() == TypeId::kStruct && std::ranges::find(field->type.fields(), inner, &Field::name) != field->type.fields().end())
      message += ". A field of a struct is, in Python, col(\"" + outer + "\").struct_field(\"" + inner + "\")";
  }
  constexpr std::string_view kSuffix = "_right";
  if (name.ends_with(kSuffix)) {
    const auto key = name.substr(0, name.size() - kSuffix.size());
    if (find(key) != fields.end())
      message += ". A key that both sides of a join share is one column: write " + key + ". To keep both, give the keys of each side, in Python with left_on and right_on";
  }
  throw EngineError(ErrorCode::Invalid, std::move(message));
}

BoundPlan BindSelect(const BoundPlan& input, const std::vector<Expr>& expressions) {
  const PlanWorkAllowance allowance(expressions.size());
  const auto special = FindSpecial(expressions);
  if (special.sum)
    if (const auto sums = AddUpTicks(input, expressions)) return BindSelect(input, *sums);
  if (special.composed) return BindComposedReductions(input, nullptr, expressions);
  if (std::ranges::any_of(expressions, CallsHost)) return BindHostGroups(input, {}, expressions);
  if (special.collected) return BindCollected(input, {}, expressions);
  if (NeedsStage(input)) return BindSelect(StageInput(input), expressions);
  if (special.extreme)
    if (const auto keyed = AddExtremeKeys(input, expressions)) return BindSelect(keyed->first, keyed->second);
  if (special.distinct) {
    if (!std::ranges::all_of(expressions, [](const Expr& e) { return ContainsReduction(ExprAccess::Get(e)); }))
      throw EngineError(ErrorCode::Invalid, "cannot mix reductions and row expressions in select");
    return BindDistinctAggregates(input, {}, expressions);
  }
  BoundPlan plan{{{}, input.schema.metadata}, {}, input.predicates};
  plan.seen = input.seen;
  plan.upstream = input.upstream;
  bool first = true;
  // Most selects name columns in the order they have. So the search for the next one starts there.
  const auto columns = std::span(input.schema.fields).first(input.schema.fields.size() - input.hidden);
  auto next = columns.begin();
  for (const auto& expr : expressions) {
    const auto& node = ExprAccess::Get(expr);
    const auto& named = node.op == Op::Alias ? *node.left : node;
    Binding binding;
    if (named.op == Op::Column && !named.value) {
      auto column = std::ranges::find(next, columns.end(), named.name, &Field::name);
      if (column == columns.end()) {
        column = std::ranges::find(columns.begin(), next, named.name, &Field::name);
        if (column == next) ThrowUnknown("unknown field: ", columns, named.name);
      }
      binding = {input.values[column - columns.begin()], *column};
      binding.field.name = node.name;
      next = column + 1;
    } else {
      binding = Bind(node, input, true);
    }
    if (!first && plan.aggregate != binding.aggregate) {
      throw EngineError(ErrorCode::Invalid, "cannot mix reductions and row expressions in select");
    }
    plan.aggregate = binding.aggregate;
    first = false;
    plan.values.push_back(CountsAllRows(std::move(binding.expr)));
    plan.schema.fields.push_back(std::move(binding.field));
  }
  CheckNames(plan.schema);
  // Two uses can repeat something. One cannot, whatever the column contains. Most selects read a
  // table or only name its columns, and need no search for each of them.
  const auto repeats = [&](const Expr& e) {
    const auto& node = ExprAccess::Get(e);
    return node.op != Op::Column && ComputedUses(node, input) > 1;
  };
  if (std::ranges::any_of(input.values, [](const auto& value) { return IsComputed(*value); }) &&
      std::ranges::any_of(expressions, repeats)) {
    if (const auto staged = StageRepeated(input, plan)) return BindSelect(*staged, expressions);
  }
  return plan;
}
namespace {
std::shared_ptr<const BoundExpr> EncodedKey(std::shared_ptr<const BoundExpr> value) {
  const bool nullable = value->nullable;
  return std::make_shared<BoundExpr>(BoundExpr{Op::EncodeKey, Type::LargeBinary(), nullable, 0, 0, std::move(value)});
}

std::shared_ptr<const BoundExpr> DecodedKey(std::shared_ptr<const BoundExpr> key, const Type& type) {
  const bool nullable = key->nullable;
  return std::make_shared<BoundExpr>(BoundExpr{Op::DecodeKey, type, nullable, 0, 0, std::move(key)});
}

// A stage for the keys, which come after the first `size` columns, and for these. But one that can fail stays an
// expression above it, so that a CASE or a FILTER around it still decides for which rows it is computed.
BoundPlan StageKeys(const BoundPlan& plan, size_t size) {
  const auto stays = [&](size_t i) { return i < size && (CanFailOnAnyRow(*plan.values[i]) || CanMakeLongText(*plan.values[i])); };
  size_t staying = 0;
  for (size_t i = 0; i < size; ++i) staying += stays(i);
  if (!staying) return StageInput(plan);
  auto stage = plan;
  stage.values.clear();
  stage.schema.fields.clear();
  stage.hidden = 0;
  const auto add = [&](const std::shared_ptr<const BoundExpr>& value) {
    stage.values.push_back(value);
    stage.schema.fields.push_back({std::to_string(stage.values.size()), value->type, value->nullable});  // Nobody refers to these names.
    return stage.values.size() - 1;
  };
  std::unordered_map<size_t, size_t> places;  // of the columns that an expression above reads
  const auto read = [&](const std::shared_ptr<const BoundExpr>& column) {
    const auto known = places.find(column->column);
    return known != places.end() ? known->second : places.emplace(column->column, add(column)).first->second;
  };
  ExprCopies copies;
  std::vector<std::shared_ptr<const BoundExpr>> values;
  for (size_t i = 0; i < plan.values.size(); ++i) {
    const auto& value = plan.values[i];
    values.push_back(stays(i) ? RemapColumns(value, read, copies)
                              : std::make_shared<const BoundExpr>(BoundExpr{Op::Column, value->type, value->nullable, add(value)}));
  }
  auto above = StageInput(stage);
  above.schema = plan.schema;
  above.values = std::move(values);
  return above;
}

// Adds a column with the key of each nested one of `keys`, which then read those columns. They get a stage of
// their own, because a grouping reads a column faster than an expression. No name finds these columns.
BoundPlan AddNestedKeys(const BoundPlan& input, std::vector<Expr>& keys, NestedKeys& types) {
  std::optional<BoundPlan> plan;
  for (size_t i = 0; i < keys.size(); ++i) {
    auto binding = Bind(ExprAccess::Get(keys[i]), input, false);
    if (!binding.field.type.is_nested()) continue;
    if (!plan) plan = input;
    types.resize(i + 1);
    types[i] = binding.field.type;
    auto& fields = plan->schema.fields;
    // The same value twice has one key.
    auto at = input.values.size();
    while (at < plan->values.size() && !BoundExprEqual(plan->values[at]->left, binding.expr)) ++at;
    keys[i] = ExprAccess::ColumnAt(at).Alias(binding.field.name);
    if (at < plan->values.size()) continue;
    // The columns of a plan need different names, although nobody asks for this one.
    std::string name = "_key_" + std::to_string(i);
    while (std::ranges::find(fields, name, &Field::name) != fields.end()) name += "_";
    plan->values.push_back(EncodedKey(std::move(binding.expr)));
    fields.push_back({name, Type::LargeBinary(), binding.field.nullable, binding.field.metadata});
    ++plan->hidden;
  }
  if (!plan) return input;
  auto keyed = StageKeys(*plan, input.values.size());
  keyed.hidden = plan->hidden;
  return keyed;
}
}  // namespace

NestedKeys NestedTypes(const Schema& schema) {
  NestedKeys types;
  for (const auto& field : schema.fields) types.push_back(field.type.is_nested() ? std::optional(field.type) : std::nullopt);
  return types;
}
BoundPlan BindNestedKeys(const BoundPlan& input) {
  auto plan = StageInput(input);
  for (size_t i = 0; i < plan.values.size(); ++i) {
    auto& type = plan.schema.fields[i].type;
    if (!type.is_nested()) continue;
    type = Type::LargeBinary();
    plan.values[i] = EncodedKey(plan.values[i]);
  }
  return plan;
}
BoundPlan BindNestedValues(const BoundPlan& keys, const NestedKeys& types) {
  auto plan = StageInput(keys);
  for (size_t i = 0; i < types.size(); ++i) {
    if (!types[i]) continue;
    plan.values[i] = (types[i]->is_duration() ? LengthFromTicks : DecodedKey)(plan.values[i], plan.schema.fields[i].type = *types[i]);
  }
  return plan;
}

BoundPlan BindDistinct(const BoundPlan& input) {
  if (std::ranges::any_of(input.schema.fields, [](const auto& field) { return field.type.is_nested(); })) {
    return BindNestedValues(BindDistinct(BindNestedKeys(input)), NestedTypes(input.schema));
  }
  if (input.schema.fields.empty()) {
    auto groups = BindGroupBy(input, {Lit(true)}, {});
    groups.distinct = BoundPlan::Distinct::Rows;
    return BindSelect(groups, {});
  }
  if (NeedsStage(input))
    return BindDistinct(StageInput(input));
  auto plan = input;
  plan.aggregate = true;
  plan.distinct = BoundPlan::Distinct::Rows;
  plan.keys.swap(plan.values);
  return plan;
}

bool BoundExprEqual(const std::shared_ptr<const BoundExpr>& a, const std::shared_ptr<const BoundExpr>& b) {
  CheckStack();
  if (a == b) return true;
  if (!a || !b) return false;
  if (a->op != b->op || a->type != b->type || a->nullable != b->nullable || a->column != b->column ||
      a->value != b->value || a->decimal != b->decimal || a->text != b->text || a->length != b->length ||
      a->membership != b->membership || a->regex != b->regex || a->fields.size() != b->fields.size() ||
      a->part_casts.size() != b->part_casts.size()) {
    return false;
  }
  if (!BoundExprEqual(a->left, b->left) || !BoundExprEqual(a->right, b->right) ||
      !BoundExprEqual(a->otherwise, b->otherwise)) {
    return false;
  }
  for (size_t i = 0; i < a->fields.size(); ++i) {
    if (!BoundExprEqual(a->fields[i], b->fields[i])) return false;
  }
  for (size_t i = 0; i < a->part_casts.size(); ++i)
    if (!BoundExprEqual(a->part_casts[i], b->part_casts[i])) return false;
  return true;
}

std::shared_ptr<const BoundPlan> DistinctStoragePlan(const std::shared_ptr<const BoundPlan>& plan) {
  auto storage = std::make_shared<BoundPlan>(*plan);
  for (auto& value : storage->values) {
    if (!IsDistinctAggregate(value->op)) continue;
    auto base = std::make_shared<BoundExpr>(*value);
    base->op = BaseAggregateOp(value->op);
    value = std::move(base);
  }
  return storage;
}

namespace {
bool ContainsDistinct(const ExprNode& node) {
  CheckStack();
  ChargePlanWork();
  return IsDistinctAggregate(node.op) || (node.left && ContainsDistinct(*node.left)) ||
         (node.right && ContainsDistinct(*node.right)) || (node.otherwise && ContainsDistinct(*node.otherwise)) ||
         std::ranges::any_of(node.fields, [](const auto& field) { return ContainsDistinct(*field.second); });
}
}  // namespace

bool ContainsReduction(const ExprNode& node) {
  CheckStack();
  ChargePlanWork();
  return IsAggregate(node.op) || (node.left && ContainsReduction(*node.left)) ||
         (node.right && ContainsReduction(*node.right)) || (node.otherwise && ContainsReduction(*node.otherwise)) ||
         std::ranges::any_of(node.fields, [](const auto& field) { return ContainsReduction(*field.second); });
}

namespace {
void CheckReductions(const std::vector<Expr>& aggregates) {
  if (!std::ranges::all_of(aggregates, [](const Expr& e) { return ContainsReduction(ExprAccess::Get(e)); }))
    throw EngineError(ErrorCode::Invalid, "grouped values must be reductions");
}

// Whether an expression makes a list, struct or map of values that are none.
bool MakesNested(const ExprNode& node) {
  CheckStack();
  ChargePlanWork();
  if (node.op == Op::StructPack || node.op == Op::ListPack || node.op == Op::MapPack || node.op == Op::Split || node.op == Op::Series || node.op == Op::ListApply || node.type.is_nested()) return true;
  for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
    if (child && MakesNested(*child)) return true;
  return std::ranges::any_of(node.fields, [](const auto& field) { return MakesNested(*field.second); });
}

// Finds each MIN and MAX of lists, structs or maps. Only those that can be one are bound for their type, because
// this can take long, as for a regular expression.
void FindNestedExtremes(const ExprNode& node, const BoundPlan& input, std::vector<const ExprNode*>& found) {
  CheckStack();
  ChargePlanWork();
  if (KeepsKey(node.op)) {
    const auto nested = [](const Field& field) { return field.type.is_nested(); };
    if (!node.type.is_nested() && (MakesNested(*node.left) || std::ranges::any_of(input.schema.fields, nested)) &&
        Bind(*node.left, input, false).field.type.is_nested()) found.push_back(&node);
    return;
  }
  for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
    if (child) FindNestedExtremes(*child, input, found);
  for (const auto& [name, field] : node.fields) FindNestedExtremes(*field, input, found);
}

// `node` with the `with` of each node that is among `found`.
TreePtr<const ExprNode> Replace(const TreePtr<const ExprNode>& node, const std::vector<const ExprNode*>& found,
                                const std::vector<Expr>& with) {
  CheckStack();
  ChargePlanWork();
  if (!node) return node;
  if (const auto at = std::ranges::find(found, node.get()); at != found.end()) return ExprAccess::Node(with[at - found.begin()]);
  auto copy = *node;
  bool changed = false;
  const auto visit = [&](TreePtr<const ExprNode>& child) {
    auto next = Replace(child, found, with);
    changed |= next != child;
    child = std::move(next);
  };
  visit(copy.left);
  visit(copy.right);
  visit(copy.otherwise);
  for (auto& [name, field] : copy.fields) visit(field);
  if (!changed) return node;
  return std::make_shared<const ExprNode>(std::move(copy));
}

}  // namespace

std::shared_ptr<const BoundExpr> LengthFromTicks(std::shared_ptr<const BoundExpr> number, const Type& type) {
  const auto cast = [](std::shared_ptr<const BoundExpr> value, const Type& to) -> std::shared_ptr<const BoundExpr> {
    if (value->type == to) return value;
    const bool nullable = value->nullable;
    return std::make_shared<BoundExpr>(BoundExpr{Op::Cast, to, nullable, 0, 0, std::move(value)});
  };
  return cast(cast(std::move(number), Type::Int64), type);
}

namespace {
// Whether the value could be a time or a length of time, as far as a look at the expression can tell. To bind it is the only way to
// be sure, and takes longer. Numbers of columns and what is calculated with them alone are neither.
bool MayBeTime(const ExprNode& node, const BoundPlan& input) {
  CheckStack();
  ChargePlanWork();
  const auto time = [](const Type& type) { return type.is_date() || type.has_unit(); };
  switch (node.op) {
    case Op::Column: {
      if (node.value) return time(input.schema.fields[node.value - 1].type);
      const auto field = std::ranges::find(input.schema.fields, node.name, &Field::name);
      return field != input.schema.fields.end() && time(field->type);
    }
    case Op::Literal: case Op::TypedNull: case Op::Cast: return time(node.type);
    case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Divide: case Op::Modulo: case Op::IntDivide: case Op::Negate: case Op::Abs:
      return MayBeTime(*node.left, input) || (node.right && MayBeTime(*node.right, input));
    case Op::IfElse: return MayBeTime(*node.right, input) || MayBeTime(*node.otherwise, input);
    default: return true;
  }
}

// Finds each sum and average of lengths of time.
void FindSumsOfLengths(const ExprNode& node, const BoundPlan& input, std::vector<const ExprNode*>& found, std::vector<Field>& fields) {
  CheckStack();
  ChargePlanWork();
  if (AddsUp(node.op)) {
    if (!MayBeTime(*node.left, input)) return;
    if (auto value = Bind(*node.left, input, false).field; value.type.is_duration()) found.push_back(&node), fields.push_back(std::move(value));
    return;
  }
  for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
    if (child) FindSumsOfLengths(*child, input, found, fields);
  for (const auto& [name, field] : node.fields) FindSumsOfLengths(*field, input, found, fields);
}

// A sum of lengths of time is one of numbers, and so is an average, which gets the nearest number of ticks. Nothing if there are none.
std::optional<std::vector<Expr>> AddUpTicks(const BoundPlan& input, const std::vector<Expr>& expressions) {
  std::vector<const ExprNode*> found;
  std::vector<Field> fields;
  for (const auto& expr : expressions) FindSumsOfLengths(ExprAccess::Get(expr), input, found, fields);
  if (found.empty()) return {};
  std::vector<Expr> sums;
  for (size_t i = 0; i < found.size(); ++i) {
    auto node = *found[i];
    node.left = ExprAccess::Node(ExprAccess::Make(*node.left).Cast(Type::Int64));
    if (BaseAggregateOp(node.op) == Op::Avg) node.value = kWholeAverage;
    sums.push_back(ExprAccess::Make(std::move(node)).Cast(Type::Int64).Cast(fields[i].type));
  }
  auto rewritten = expressions;
  for (auto& expr : rewritten) {
    const auto* const node = &ExprAccess::Get(expr);
    expr = ExprAccess::Share(Replace(ExprAccess::Node(expr), found, sums));
    // One without a name keeps the one that it would have for numbers.
    if (const auto at = std::ranges::find(found, node); at != found.end()) {
      const bool sum = node->op == Op::Sum || node->op == Op::SumDistinct;
      expr = expr.Alias(std::string(sum ? "sum" : "avg") + (BaseAggregateOp(node->op) == node->op ? "(" : "_distinct(") + fields[at - found.begin()].name + ")");
    }
  }
  return rewritten;
}

// Such aggregates read a column with the keys of the values, which the input gets, and know the type to return.
// Nothing if there are none.
std::optional<std::pair<BoundPlan, std::vector<Expr>>> AddExtremeKeys(const BoundPlan& input, const std::vector<Expr>& expressions) {
  std::vector<const ExprNode*> found;
  for (const auto& expr : expressions) {
    // Most are columns.
    const auto& node = ExprAccess::Get(expr);
    const auto& named = node.op == Op::Alias ? *node.left : node;
    if (named.op != Op::Column) FindNestedExtremes(named, input, found);
  }
  if (found.empty()) return {};
  std::vector<Expr> keys;
  for (const auto* node : found) keys.push_back(ExprAccess::Make(*node->left));
  NestedKeys types;
  auto keyed = AddNestedKeys(input, keys, types);
  for (size_t i = 0; i < found.size(); ++i) keys[i] = ExprAccess::Make({found[i]->op, {}, 0, *types[i], ExprAccess::Node(keys[i])});
  auto rewritten = expressions;
  for (auto& expr : rewritten) expr = ExprAccess::Share(Replace(ExprAccess::Node(expr), found, keys));
  return std::pair{std::move(keyed), std::move(rewritten)};
}

void FindDistinct(const ExprNode& node, std::vector<const ExprNode*>& found) {
  CheckStack();
  ChargePlanWork();
  if (IsDistinctAggregate(node.op)) found.push_back(&node);
  for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
    if (child) FindDistinct(*child, found);
  for (const auto& [name, field] : node.fields) FindDistinct(*field, found);
}

auto ColumnRef(size_t index, Type type, bool nullable) {
  return std::make_shared<BoundExpr>(BoundExpr{Op::Column, type, nullable, index});
}

// A group has at least one row, so its ANY_VALUE of a value that is never
// null is never null. A reduction without keys still returns a row for no
// input, and that row is null.
bool NeverNullInGroup(const BoundExpr& reduction) {
  return reduction.op == Op::AnyValue && !reduction.left->nullable;
}

// Binds distinct aggregates inside one GroupBy/Reduce stage.
// Distinct aggregates of one operand with no other reduction keep the
// BindDistinct path, which has a bitmap for dense integers and counts a
// sorted prefix: the rows are deduplicated and then reduced plainly. Every
// other plan keeps its distinct aggregates on `group`, which reduces each
// operand's distinct values in the same pass as the other aggregates.
BoundPlan BindDistinctAggregates(const BoundPlan& source, const std::vector<Expr>& keys,
                                 const std::vector<Expr>& expressions) {
  CheckReductions(expressions);
  // Lists, structs and maps are told apart by their keys.
  std::vector<const ExprNode*> operands;
  for (const auto& expr : expressions) FindDistinct(ExprAccess::Get(expr), operands);
  std::vector<Expr> operand_keys;
  for (const auto* node : operands) operand_keys.push_back(ExprAccess::Make(*node->left));
  NestedKeys nested;
  const auto input = AddNestedKeys(source, operand_keys, nested);

  BoundPlan group{{{}, input.schema.metadata}, {}, input.predicates, true};
  group.upstream = input.upstream;
  BoundPlan result{{{}, input.schema.metadata}};

  for (const auto& key : keys) {
    auto binding = Bind(ExprAccess::Get(key), input, false);
    const size_t idx = group.schema.fields.size();
    group.keys.push_back(std::move(binding.expr));
    group.schema.fields.push_back({"k" + std::to_string(idx), binding.field.type, binding.field.nullable, {}});
    result.values.push_back(ColumnRef(idx, binding.field.type, binding.field.nullable));
    result.schema.fields.push_back(std::move(binding.field));
  }

  std::vector<std::shared_ptr<const BoundExpr>> distinct_inputs;
  BindReduction extract = [&](const ExprNode& node) -> Binding {
    auto aggregate = node;
    // A distinct aggregate has the public type and nullability of its base reduction.
    const bool is_distinct = IsDistinctAggregate(node.op);
    if (is_distinct) {
      aggregate.op = BaseAggregateOp(node.op);
      const auto operand = static_cast<size_t>(std::ranges::find(operands, &node) - operands.begin());
      if (operand < nested.size() && nested[operand]) aggregate.left = ExprAccess::Node(operand_keys[operand]);
    }
    auto binding = Bind(aggregate, input, true);
    auto reduction = std::make_shared<BoundExpr>(*binding.expr);
    if (!keys.empty() && NeverNullInGroup(*reduction)) reduction->nullable = binding.field.nullable = false;
    if (is_distinct) {
      binding.field.name.insert(node.op == Op::CountDistinct ? 5 : 3, "_distinct");
      reduction->op = node.op;
      if (std::ranges::none_of(distinct_inputs, [&](const auto& seen) { return BoundExprEqual(seen, reduction->left); }))
        distinct_inputs.push_back(reduction->left);
      // The same aggregate of the same operand is computed once.
      for (size_t i = 0; i < group.values.size(); ++i) {
        if (SameReduction(*group.values[i], *reduction))
          return {ColumnRef(keys.size() + i, reduction->type, reduction->nullable), binding.field};
      }
    }
    const size_t slot = group.schema.fields.size();
    group.schema.fields.push_back({"a" + std::to_string(slot), reduction->type, reduction->nullable, {}});
    group.values.push_back(reduction);
    return {ColumnRef(slot, reduction->type, reduction->nullable), binding.field};
  };

  for (const auto& expression : expressions) {
    auto binding = Bind(ExprAccess::Get(expression), {}, false, &extract);
    result.values.push_back(binding.expr);
    result.schema.fields.push_back(std::move(binding.field));
  }
  CheckNames(result.schema);

  const bool unique_tuples = distinct_inputs.size() == 1 &&
      std::ranges::all_of(group.values, [](const auto& value) { return IsDistinctAggregate(value->op); });
  if (unique_tuples) {
    BoundPlan operands{{{}, input.schema.metadata}, {}, input.predicates};
    operands.upstream = input.upstream;
    for (size_t k = 0; k < keys.size(); ++k) {
      operands.values.push_back(group.keys[k]);
      operands.schema.fields.push_back({"v" + std::to_string(k), group.schema.fields[k].type,
                                        group.schema.fields[k].nullable, {}});
      group.keys[k] = ColumnRef(k, group.schema.fields[k].type, group.schema.fields[k].nullable);
    }
    const auto& dist_expr = distinct_inputs.front();
    const size_t dist_col = operands.values.size();
    operands.values.push_back(dist_expr);
    operands.schema.fields.push_back({"v" + std::to_string(dist_col), dist_expr->type, dist_expr->nullable, {}});
    operands = BindDistinct(operands);

    for (auto& value : group.values) {
      auto reduced = std::make_shared<BoundExpr>(*value);
      reduced->op = BaseAggregateOp(value->op);
      reduced->left = ColumnRef(dist_col, dist_expr->type, dist_expr->nullable);
      if (reduced->op == Op::Count && !dist_expr->nullable) {
        reduced->op = Op::CountRows;
        reduced->left.reset();
      }
      value = std::move(reduced);
    }
    group.predicates.clear();
    group.upstream = std::make_shared<BoundPlan>(std::move(operands));
    result.upstream = std::make_shared<BoundPlan>(std::move(group));
    return result;
  }

  // If every output expression is a 1:1 column reference to group's outputs in order,
  // avoid an extra post-aggregation Project stage.
  bool identity = result.values.size() == group.schema.fields.size();
  for (size_t i = 0; identity && i < result.values.size(); ++i) {
    const auto& e = *result.values[i];
    if (e.op != Op::Column || e.column != i) identity = false;
  }
  if (identity) {
    group.schema.fields = std::move(result.schema.fields);
    return group;
  }
  result.upstream = std::make_shared<BoundPlan>(std::move(group));
  return result;
}
}  // namespace

bool GroupingCanFail(const BoundPlan& plan) {
  ExprWalk walk;
  const auto fails = [&](const auto& self, const std::shared_ptr<const BoundExpr>& e) -> bool {
    if (!e) return false;
    // A list or a correlation reads its columns as one struct. Only its parts can fail.
    if (e->op == Op::StructPack) return std::ranges::any_of(e->fields, [&](const auto& part) { return self(self, part); });
    return walk.Of(*e).can_fail;
  };
  const auto any = [&](const auto& all) { return std::ranges::any_of(all, [&](const auto& e) { return fails(fails, e); }); };
  // The part of an aggregate that is computed for each row.
  const auto argument_fails = [&](const auto& e) {
    return fails(fails, e->left) || fails(fails, e->right) || fails(fails, e->otherwise) || any(e->fields) || any(e->part_casts);
  };
  const auto* stage = &plan;
  while (stage && !stage->aggregate) stage = stage->upstream.get();  // these compute with the groups, as for a median
  // A DISTINCT has a stage of its own, whose keys are the arguments.
  for (; stage; stage = stage->upstream.get())
    if (any(stage->keys) || any(stage->predicates) ||
        (stage->aggregate ? std::ranges::any_of(stage->values, argument_fails) : any(stage->values))) return true;
  return false;
}

// A struct that the query makes of simple values does not need a key of its own as other nested values do: their encoding
// takes each value of each row one by one. The grouping has the fields as keys, and a stage above it makes the struct again.
static std::optional<BoundPlan> GroupByFields(const BoundPlan& input, const std::vector<Expr>& keys,
                                              const std::vector<Expr>& aggregates) {
  struct Key {
    Field field;
    std::vector<size_t> columns;  // of the grouping
    bool packed;
  };
  std::vector<Key> results;
  std::vector<Expr> columns;
  auto plan = input;
  const auto taken = [&](const std::string& name) {
    const auto has = [&](const Expr& e) { return ExprAccess::Get(e).name == name; };
    return std::ranges::any_of(keys, has) || std::ranges::any_of(aggregates, has) ||
           std::ranges::find(plan.schema.fields, name, &Field::name) != plan.schema.fields.end();
  };
  std::unordered_map<size_t, size_t> places;  // of the plan's columns among those of the grouping
  bool any = false;
  for (const auto& key : keys) {
    auto binding = Bind(ExprAccess::Get(key), input, false);
    const auto& parts = binding.expr->fields;
    const bool packed = binding.expr->op == Op::StructPack && !parts.empty() &&
                        std::ranges::none_of(parts, [](const auto& part) { return part->type.is_nested(); });
    auto& result = results.emplace_back(Key{std::move(binding.field), {}, packed});
    if (!packed) {
      result.columns.push_back(columns.size());
      columns.push_back(key);
      continue;
    }
    any = true;
    for (const auto& part : parts) {
      size_t at = 0;
      while (at < plan.values.size() && !BoundExprEqual(plan.values[at], part)) ++at;
      const auto [place, added] = places.emplace(at, columns.size());
      result.columns.push_back(place->second);
      if (!added) continue;
      std::string name = "_field_" + std::to_string(columns.size());
      while (taken(name)) name += "_";
      columns.push_back(ExprAccess::ColumnAt(at).Alias(name));
      if (at < plan.values.size()) continue;
      plan.values.push_back(part);
      plan.schema.fields.push_back({std::move(name), part->type, part->nullable, {}});
      ++plan.hidden;
    }
  }
  if (!any) return {};
  const auto grouped = StageInput(BindGroupBy(plan, columns, aggregates));
  auto above = grouped;
  above.values.clear();
  above.schema.fields.clear();
  for (auto& [field, from, packed] : results) {
    auto value = grouped.values[from.front()];
    if (packed) {
      auto pack = std::make_shared<BoundExpr>(BoundExpr{Op::StructPack, field.type, false});
      for (const auto at : from) pack->fields.push_back(grouped.values[at]);
      value = std::move(pack);
    }
    above.values.push_back(std::move(value));
    above.schema.fields.push_back(std::move(field));
  }
  above.values.insert(above.values.end(), grouped.values.begin() + columns.size(), grouped.values.end());
  above.schema.fields.insert(above.schema.fields.end(), grouped.schema.fields.begin() + columns.size(), grouped.schema.fields.end());
  CheckNames(above.schema);
  return above;
}

BoundPlan BindGroupBy(const BoundPlan& input, const std::vector<Expr>& keys,
                      const std::vector<Expr>& aggregates) {
  const PlanWorkAllowance allowance(keys.size() + aggregates.size());
  const auto special = FindSpecial(aggregates);
  if (special.sum)
    if (const auto sums = AddUpTicks(input, aggregates)) return BindGroupBy(input, keys, *sums);
  if (special.composed) return BindComposedReductions(input, &keys, aggregates);
  if (std::ranges::any_of(aggregates, CallsHost)) return BindHostGroups(input, keys, aggregates);
  if (special.collected) return BindCollected(input, keys, aggregates);
  // Without keys all rows are one group, also if there are none, as in a select of reductions.
  if (keys.empty()) {
    if (aggregates.empty()) throw EngineError(ErrorCode::Invalid, "group_by needs a key or an aggregate");
    CheckReductions(aggregates);
    return BindSelect(input, aggregates);
  }
  if (NeedsStage(input)) return BindGroupBy(StageInput(input), keys, aggregates);
  if (special.extreme)
    if (const auto keyed = AddExtremeKeys(input, aggregates)) return BindGroupBy(keyed->first, keys, keyed->second);
  {
    auto columns = keys;
    NestedKeys types;
    const auto keyed = AddNestedKeys(input, columns, types);
    if (!types.empty()) {
      if (auto grouped = GroupByFields(input, keys, aggregates)) return std::move(*grouped);
      return BindNestedValues(BindGroupBy(keyed, columns, aggregates), types);
    }
  }
  if (special.distinct) return BindDistinctAggregates(input, keys, aggregates);
  BoundPlan plan{{{}, input.schema.metadata}, {}, input.predicates, true};
  plan.upstream = input.upstream;
  for (const auto& key : keys) {
    auto binding = Bind(ExprAccess::Get(key), input, false);
    plan.keys.push_back(std::move(binding.expr));
    plan.schema.fields.push_back(std::move(binding.field));
  }
  for (const auto& expression : aggregates) {
    auto binding = Bind(ExprAccess::Get(expression), input, true);
    if (!binding.aggregate) throw EngineError(ErrorCode::Invalid, "grouped values must be reductions");
    if (NeverNullInGroup(*binding.expr)) {
      auto value = std::make_shared<BoundExpr>(*binding.expr);
      value->nullable = binding.field.nullable = false;
      binding.expr = std::move(value);
    }
    plan.values.push_back(CountsAllRows(std::move(binding.expr)));
    plan.schema.fields.push_back(std::move(binding.field));
  }
  CheckNames(plan.schema);
  return plan;
}

BoundPlan BindLimit(const BoundPlan& input, uint64_t rows, uint64_t offset) {
  // A selection of columns can stand after a sort, for example to drop the keys. The limit goes below it, next to the sort,
  // which then keeps only the rows up to the end of the page.
  if (input.upstream && !input.upstream->order.empty() && !NeedsStage(input) && !input.ExtendsRows() && input.predicates.empty() &&
      input.distinct == BoundPlan::Distinct::None && std::ranges::all_of(input.values, [](const auto& v) { return v->op == Op::Column; })) {
    auto plan = input;
    plan.upstream = std::make_shared<BoundPlan>(BindLimit(*input.upstream, rows, offset));
    return plan;
  }
  auto plan = StageInput(input);
  plan.row_limit = rows;
  plan.row_offset = offset;
  return plan;
}

BoundPlan BindSingleRow(const BoundPlan& input) {
  auto plan = StageInput(input);
  plan.single_row = true;
  plan.single_row_place = current_place;
  for (auto& field : plan.schema.fields) field.nullable = true;
  for (auto& value : plan.values) {
    auto copy = std::make_shared<BoundExpr>(*value);
    copy->nullable = true;
    value = std::move(copy);
  }
  return plan;
}

namespace {
std::shared_ptr<const BoundExpr> NavigationDefault(const ExprNode& node, const BoundPlan& source,
                                                   Type type) {
  if (!node.right) return {};
  if (node.right->op != Op::Literal)
    throw EngineError(ErrorCode::Type, "navigation default must be a literal");
  auto literal = Bind(*node.right, source, false).expr;
  const auto from = literal->type;
  if (from == type) return literal;
  auto adjusted = std::make_shared<BoundExpr>(*literal);
  adjusted->type = type;
  if ((from == Type::Utf8 && type == Type::LargeUtf8()) ||
      (from == Type::Binary() && type == Type::LargeBinary())) return adjusted;
  if ((type.integer_bits() && from.integer_bits()) ||
      (type == Type::Date64() && from == Type::Date32) ||
      (type == Type::Float32 && (from == Type::Float64 || from.integer_bits()))) {
    Int128 lane;
    if (ConvertNumeric(LiteralNumber(*literal), from, type, lane)) {
      adjusted->value = static_cast<int64_t>(lane);
      return adjusted;
    }
  }
  if (from.id() == TypeId::Decimal128 && type.id() == TypeId::Decimal128) {
    if (ConvertNumeric(literal->decimal, from, type, adjusted->decimal, true)) return adjusted;
  }
  throw EngineError(ErrorCode::Type, "navigation default does not match the input type");
}

// The column of `projected` with this value, which gets one that is called `name` and a number if it has none.
size_t PrivateColumn(BoundPlan& projected, const Binding& value, const std::string& name) {
  if (value.expr->op == Op::Column) return value.expr->column;
  const auto column = projected.values.size();
  auto hidden = value.field;
  hidden.name = name + std::to_string(column);
  while (std::ranges::any_of(projected.schema.fields, [&](const auto& f) { return f.name == hidden.name; }))
    hidden.name += "_";
  projected.values.push_back(value.expr);
  projected.schema.fields.push_back(std::move(hidden));
  return column;
}
size_t WindowValueColumn(BoundPlan& projected, const Binding& value) { return PrivateColumn(projected, value, "_window_"); }
}  // namespace

namespace {
size_t SortColumn(const Schema& schema, const std::string& name) {
  const auto it = std::ranges::find(schema.fields, name, &Field::name);
  if (it == schema.fields.end()) ThrowUnknown("unknown field: ", schema.fields, name);
  return static_cast<size_t>(it - schema.fields.begin());
}

// Finds the columns of `source` to sort by. A list, struct or map is sorted by its key, for which `projected`,
// whose first columns are those of `source`, gets a column.
std::vector<BoundPlan::OrderKey> SortColumns(BoundPlan& projected, const BoundPlan& source, const std::vector<SortKey>& keys) {
  std::vector<BoundPlan::OrderKey> order;
  std::vector<size_t> places(source.values.size());
  for (const auto& key : keys) {
    const auto column = SortColumn(source.schema, key.name);
    const auto& field = source.schema.fields[column];
    auto& place = places[column];
    if (!field.type.is_nested()) place = column;
    else if (!place) place = PrivateColumn(projected, {EncodedKey(source.values[column]), {{}, Type::LargeBinary(), field.nullable, {}}}, "_key_");
    order.push_back({place, key.descending, key.nulls_first});
  }
  return order;
}
}  // namespace

BoundPlan BindWindow(const BoundPlan& input, const std::vector<std::string>& partitions,
                     const std::vector<SortKey>& order, const std::vector<Expr>& expressions, const WindowFrame& frame) {
  const FramedExpressions calls{expressions, frame};
  return BindWindow(input, partitions, order, {&calls, 1});
}

BoundPlan BindWindow(const BoundPlan& input, const std::vector<std::string>& partitions,
                     const std::vector<SortKey>& order, std::span<const FramedExpressions> calls) {
  if (std::ranges::all_of(calls, [](const auto& call) { return call.expressions.empty(); }))
    throw EngineError(ErrorCode::Invalid, "window requires expressions");
  auto projected = StageInput(input);
  const auto source = BindInput(input.schema);
  auto result = BindInput(input.schema);
  auto window = std::make_shared<WindowPlan>();
  std::vector<Type> order_types;
  for (const auto& key : order) order_types.push_back(input.schema.fields[SortColumn(input.schema, key.name)].type);
  std::vector<std::pair<size_t, Type>> from_keys;  // the outputs that are keys, and the types of their values
  std::vector<std::pair<size_t, Type>> from_ticks;  // the sums and averages of lengths of time
  std::vector<std::pair<const Expr*, std::shared_ptr<const BoundFrame>>> framed;
  for (const auto& [expressions, frame] : calls) {
    const auto bound = BindFrame(frame, order_types);
    for (const auto& expression : expressions) framed.emplace_back(&expression, bound);
  }
  for (const auto& [expression, bound_frame] : framed) {
    const auto& alias = ExprAccess::Get(*expression);
    if (alias.op != Op::Alias || alias.name.empty())
      throw EngineError(ErrorCode::Invalid, "window outputs require an alias");
    const auto& node = *alias.left;
    const bool extreme_row = node.op == Op::FirstKept && node.value == 2 && node.fields.size() == 1;
    if (ReadsCollected(node.op) && ((!extreme_row && !IsPairStatistic(node.op) && !IsQuantile(node.op)) || node.otherwise))
      throw EngineError(ErrorCode::NotImplemented, "aggregates that order their rows are not supported as window functions");
    if (IsQuantile(node.op) && node.value & QuantileFlags::kDistinct)
      throw EngineError(ErrorCode::NotImplemented, "quantiles of distinct values are not supported as window functions");
    if (IsBitwiseAggregate(node.op))
      throw EngineError(ErrorCode::NotImplemented, "bitwise aggregates are not supported as window functions");
    WindowFunction fn{node.op};
    fn.place = node.place;
    Field field{alias.name, Type::Int64, false, {}};
    const bool navigation = node.op == Op::Lag || node.op == Op::Lead;
    const bool reads_value = ReadsFrame(node.op) && !IsAggregate(node.op);
    if (ReadsFrame(node.op)) fn.frame = bound_frame;
    if (node.op == Op::EwmMean || node.op == Op::TimeMean) {
      const bool over_time = node.op == Op::TimeMean;
      if (over_time && !node.value) throw EngineError(ErrorCode::Invalid, "a mean over time is a function of a window join, which says when the time begins and ends");
      const auto input = Bind(*node.left, source, false).field.type;
      if (!input.integer_bits() && !input.is_floating() && input.id() != TypeId::Decimal128)
        throw EngineError(ErrorCode::Type, (over_time ? "a mean over time" : "an exponentially weighted mean") + std::string(" requires numbers, not ") + input.ToString());
      const auto real = ExprAccess::Make(*node.left).Cast(Type::Float64);
      fn.column = WindowValueColumn(projected, Bind(ExprAccess::Get(real), source, false));
      if (!over_time) fn.decay = BindDecay(node, order_types);
      field.type = Type::Float64;
      field.nullable = true;
    } else if (navigation || reads_value || (IsAggregate(node.op) && node.op != Op::CountRows)) {
      auto value = Bind(*node.left, source, false);
      const bool keys = KeepsKey(node.op) && value.field.type.is_nested();
      if (keys) {
        from_keys.emplace_back(result.schema.fields.size(), value.field.type);
        value = {EncodedKey(value.expr), {{}, Type::LargeBinary(), value.field.nullable, {}}};
      }
      const bool lengths = AddsUp(node.op) && value.field.type.is_duration();
      if (lengths) {
        from_ticks.emplace_back(result.schema.fields.size(), value.field.type);
        Widen(value, Type::Int64);
      }
      fn.column = WindowValueColumn(projected, value);
      if (navigation) {
        if (node.value < 0) throw EngineError(ErrorCode::Invalid, "negative window offset");
        fn.offset = static_cast<uint64_t>(node.value);
        field.type = value.field.type;
        field.nullable = value.field.nullable || (!node.right && fn.offset != 0);
        fn.fallback = NavigationDefault(node, source, field.type);
        fn.ignore_nulls = node.length != 0;
      } else if (reads_value || node.op == Op::AnyValue) {
        // Any value will do, so take the first one in the frame.
        if (node.op == Op::AnyValue) fn.op = Op::FirstValue;
        if (node.op == Op::NthValue && node.value < 1)
          throw EngineError(ErrorCode::Invalid, "nth_value counts rows from one");
        fn.offset = static_cast<uint64_t>(node.value);
        fn.ignore_nulls = node.op == Op::AnyValue || node.length != 0;
        SimplifyFrame(fn);
        field.type = value.field.type;
        field.nullable = true;
      } else {
        // A distinct aggregate has the type and the final step of its base aggregate.
        ExprNode base = node;
        base.op = BaseAggregateOp(node.op);
        if (IsDistinctAggregate(node.op) && value.field.type.is_nested())
          throw EngineError(ErrorCode::Type, "nested distinct values are unsupported");
        if (IsQuantile(node.op) && value.field.type.is_nested())
          throw EngineError(ErrorCode::NotImplemented, "quantiles of lists, structs and maps are not supported as window functions");
        if (base.op == Op::Sum && value.field.type == Type::Boolean) {
          field.type = Type::Int64;
          field.nullable = true;
        } else {
          if (keys || lengths) base.left = ExprAccess::Node(ExprAccess::ColumnAt(fn.column));
          if (lengths && base.op == Op::Avg) base.value = kWholeAverage;
          auto aggregate = Bind(base, keys || lengths ? projected : source, true);
          field.type = aggregate.field.type;
          field.nullable = aggregate.field.nullable;
          fn.aggregate = std::move(aggregate.expr);
        }
        if (IsQuantile(node.op)) {
          fn.op = fn.aggregate->op;  // The median of a type without a midpoint is a discrete one.
          field.nullable = true;
        }
        if (HasSecondColumn(node.op)) {
          fn.by = WindowValueColumn(projected, Bind(extreme_row ? *node.fields[0].second : *node.right, source, false));
          field.nullable = true;
        }
      }
      if (fn.frame && RunsByRow(*fn.frame, fn.op, value.field.type)) {
        fn.frame.reset();
        fn.by_row = true;
      }
    } else if (!IsAggregate(node.op) && node.op != Op::Rank && node.op != Op::DenseRank &&
               node.op != Op::RowNumber) {
      throw EngineError(ErrorCode::Invalid, "expected a window function or aggregate");
    } else if (fn.frame && RunsByRow(*fn.frame, fn.op, Type::Int64)) {
      // The rows up to this one are as many as its number.
      fn.op = Op::RowNumber;
      fn.frame.reset();
    }
    result.schema.fields.push_back(std::move(field));
    window->functions.push_back(std::move(fn));
  }
  CheckNames(result.schema);
  std::vector<SortKey> keys;
  for (const auto& name : partitions) keys.push_back({name});
  keys.insert(keys.end(), order.begin(), order.end());
  window->keys = SortColumns(projected, source, keys);
  if (projected.values.size() == source.values.size()) projected = input;
  if (!keys.empty()) {
    auto sorted_projection = StageInput(projected);
    sorted_projection.order = window->keys;
    projected = std::move(sorted_projection);
  }
  window->partition_keys = partitions.size();
  result.window = std::move(window);
  result.upstream = std::make_shared<BoundPlan>(std::move(projected));
  // Ordinary projections own output handoff, canonicalization and collection.
  auto plan = StageInput(result);
  for (const auto& [i, type] : from_keys) plan.values[i] = DecodedKey(plan.values[i], plan.schema.fields[i].type = type);
  for (const auto& [i, type] : from_ticks) plan.values[i] = LengthFromTicks(plan.values[i], plan.schema.fields[i].type = type);
  return plan;
}

BoundPlan BindCall(const BoundPlan& input, std::shared_ptr<const HostFunction> function,
                   const std::vector<Expr>& arguments, const std::string& name) {
  const auto source = BindInput(input.schema);
  auto call = std::make_shared<CallPlan>();
  for (const auto& argument : arguments) {
    const auto i = call->arguments.values.size();
    auto value = Bind(ExprAccess::Get(argument), source, false);
    if (arguments.size() != function->arguments.size() || value.field.type != function->arguments[i])
      throw EngineError(ErrorCode::Internal, "a call's arguments differ from its declaration");
    call->arguments.values.push_back(std::move(value.expr));
    call->arguments.schema.fields.push_back({"arg" + std::to_string(i), function->arguments[i], true, {}});
  }
  auto plan = BindInput(input.schema);
  for (size_t i = 0; i < plan.values.size(); ++i) call->pass_through.push_back(i);
  plan.schema.fields.push_back({name, function->result, true, {}});
  CheckNames(plan.schema);
  call->function = std::move(function);
  plan.call = std::move(call);
  plan.upstream = std::make_shared<BoundPlan>(input);
  return StageInput(plan);
}

Expr ExprAccess::CallAggregate(std::shared_ptr<const HostAggregate> aggregate, std::vector<Expr> arguments,
                               std::optional<Expr> condition) {
  ExprNode node{Op::CallAggregate};
  node.host = std::move(aggregate);
  for (auto& argument : arguments) AddField(node, {}, std::move(argument));
  if (condition) node.otherwise = std::move(condition->node_);
  return Make(std::move(node));
}

BoundPlan BindHostGroups(const BoundPlan& input, const std::vector<Expr>& keys, const std::vector<Expr>& aggregates) {
  if (NeedsStage(input)) return BindHostGroups(StageInput(input), keys, aggregates);
  {
    auto columns = keys;
    NestedKeys types;
    const auto keyed = AddNestedKeys(input, columns, types);
    if (!types.empty()) return BindNestedValues(BindHostGroups(keyed, columns, aggregates), types);
  }
  // Here, and not below for the built-in ones alone, as all aggregates have to read the same input.
  if (const auto keyed = AddExtremeKeys(input, aggregates)) return BindHostGroups(keyed->first, keys, keyed->second);
  std::vector<Expr> built_in;
  for (const auto& expr : aggregates) {
    if (CallsHost(expr)) continue;
    if (ContainsDistinct(ExprAccess::Get(expr)))
      throw EngineError(ErrorCode::NotImplemented,
                        "an aggregate with DISTINCT is not supported beside a host aggregate function; compute one of "
                        "them in a subquery");
    built_in.push_back(expr);
  }
  // The keys and the built-in aggregates are bound as if they were alone.
  BoundPlan grouped{{{}, input.schema.metadata}, {}, input.predicates, true};
  grouped.upstream = input.upstream;
  if (!keys.empty()) grouped = BindGroupBy(input, keys, built_in);
  else if (!built_in.empty()) grouped = BindSelect(input, built_in);
  // Collected values are read by a projection above the grouping.
  std::vector<const BoundPlan*> readers;
  const BoundPlan* groups = &grouped;
  for (; !groups->aggregate; groups = groups->upstream.get()) readers.push_back(groups);
  if (groups->upstream != input.upstream) {
    // BindSelect has put what the input computes into a stage, see StageRepeated. All aggregates have to read that.
    if (const auto staged = StageComputed(input)) return BindHostGroups(*staged, keys, aggregates);
    throw EngineError(ErrorCode::Internal, "a host grouping reads another input than its built-in aggregates");
  }

  // The step reads columns alone. The projection in front of it computes them, on all threads. It has only what
  // the step reads: another column of the input may fail for a row that no aggregate looks at.
  auto source = input;
  source.values.clear();
  source.schema.fields.clear();
  source.hidden = 0;
  const auto column = [&](const std::shared_ptr<const BoundExpr>& expr) {
    const auto known = std::ranges::find_if(source.values, [&](const auto& value) { return BoundExprEqual(value, expr); });
    const auto at = static_cast<size_t>(known - source.values.begin());
    if (known == source.values.end()) {
      source.schema.fields.push_back({"_host_" + std::to_string(at), expr->type, expr->nullable, {}});
      source.values.push_back(expr);
    }
    return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, expr->type, expr->nullable, at});
  };
  // An operand of a built-in aggregate. The parts of a struct stay apart, as some aggregates read them one by one.
  const auto operand = [&](const std::shared_ptr<const BoundExpr>& expr) -> std::shared_ptr<const BoundExpr> {
    if (!expr || expr->op == Op::Literal || expr->op == Op::TypedNull) return expr;
    if (expr->op != Op::StructPack) return column(expr);
    auto parts = std::make_shared<BoundExpr>(*expr);
    for (auto& part : parts->fields) part = column(part);
    return parts;
  };
  auto step = std::make_shared<HostGroupPlan>();
  step->has_keys = !keys.empty();
  step->groups = *groups;
  step->groups.upstream = nullptr;
  step->groups.predicates.clear();
  for (auto& key : step->groups.keys) key = column(key);
  for (auto& value : step->groups.values) {
    auto reduction = std::make_shared<BoundExpr>(*value);
    // count() only asks whether there is a value. The grouping can tell that for some expressions without computing
    // them, and then a value that does not fit is no error. So it gets the expression here too, and its columns.
    if (value->op == Op::Count)
      reduction->left = RemapColumns(value->left, [&](const std::shared_ptr<const BoundExpr>& expr) { return column(expr)->column; });
    else
      reduction->left = operand(reduction->left);
    reduction->right = operand(reduction->right);
    reduction->otherwise = operand(reduction->otherwise);
    for (auto& field : reduction->fields) field = operand(field);
    value = std::move(reduction);
  }
  if (keys.empty()) {
    step->groups.keys.push_back(column(Bind(ExprAccess::Get(Lit(int64_t{0})), input, false).expr));
    step->groups.schema.fields.insert(step->groups.schema.fields.begin(), Field{"_group", Type::Int64, false, {}});
  }
  std::vector<Field> results;
  for (const auto& expr : aggregates) {
    if (!CallsHost(expr)) continue;
    const auto* node = &ExprAccess::Get(expr);
    while (node->op == Op::Alias) node = node->left.get();
    step->calls.push_back({node->host, {}});
    auto& call = step->calls.back();
    std::optional<Expr> condition;
    if (node->otherwise) {
      condition = ExprAccess::Share(node->otherwise);
      call.arguments.predicates.push_back(column(Bind(*node->otherwise, input, false).expr));
    }
    for (size_t i = 0; i < node->fields.size(); ++i) {
      const auto& type = node->host->function.arguments[i];
      auto argument = ExprAccess::Share(node->fields[i].second);
      // An expression that fails for a row outside the FILTER does no harm.
      if (condition) argument = IfElse(*condition, argument, LitNull(type));
      call.arguments.values.push_back(column(Bind(ExprAccess::Get(argument), input, false).expr));
      call.arguments.schema.fields.push_back({"arg" + std::to_string(i), type, true, {}});
    }
    results.push_back({"_result_" + std::to_string(results.size()), node->host->function.result, true, {}});
  }

  if (std::ranges::any_of(input.values, [](const auto& value) { return IsComputed(*value); })) {
    if (const auto staged = StageRepeated(input, source)) return BindHostGroups(*staged, keys, aggregates);
  }

  const auto append = [](BoundPlan& to, const Field& field, size_t at) {
    to.values.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, at}));
    to.schema.fields.push_back(field);
  };
  auto plan = BindInput(groups->schema);
  plan.upstream = std::make_shared<BoundPlan>(std::move(source));
  for (const auto& result : results) append(plan, result, plan.values.size());
  plan.host_groups = std::move(step);
  for (auto reader = readers.rbegin(); reader != readers.rend(); ++reader) {
    auto next = **reader;
    const auto first = plan.schema.fields.size() - results.size();
    for (size_t i = 0; i < results.size(); ++i) append(next, results[i], first + i);
    next.upstream = std::make_shared<BoundPlan>(std::move(plan));
    plan = std::move(next);
  }
  // The order in which the caller wants them.
  const auto all = StageInput(plan);
  auto ordered = all;
  ordered.values.clear();
  ordered.schema.fields.clear();
  const auto take = [&](size_t at, const std::string& name) {
    ordered.values.push_back(all.values[at]);
    ordered.schema.fields.push_back(all.schema.fields[at]);
    if (!name.empty()) ordered.schema.fields.back().name = name;
  };
  for (size_t k = 0; k < keys.size(); ++k) take(k, {});
  size_t next_built_in = keys.size(), next_result = all.values.size() - results.size();
  for (const auto& expr : aggregates) {
    const auto& node = ExprAccess::Get(expr);
    if (CallsHost(expr)) take(next_result++, node.op == Op::Alias ? node.name : node.host->name);
    else take(next_built_in++, {});
  }
  CheckNames(ordered.schema);
  return ordered;
}

namespace {
// What is stored for an aggregate: the value alone for a quantile, a struct of the condition,
// the value and the ordering keys for an ordered aggregate, or of the condition and both
// numbers of a pair. A row that the filter excludes has nulls for the others, so an
// expression that fails there does no harm. Without `test_nulls` the condition does not look at the
// fields that must not be null.
Expr CollectedOperand(const ExprNode& node, const BoundPlan& input, bool test_nulls = true) {
  auto value = ExprAccess::Make(*node.left);
  if (IsQuantile(node.op)) return value;
  auto condition = node.otherwise ? ExprAccess::Make(*node.otherwise) : Lit(true);
  const auto guard = [&, filter = condition](const Expr& expr) {
    return node.otherwise ? IfElse(filter, expr, LitNull(Bind(ExprAccess::Get(expr), input, false).field.type)) : expr;
  };
  value = guard(value);
  if (IsPairStatistic(node.op)) {
    const auto x = guard(ExprAccess::Make(*node.right));
    return StructPack({{"condition", condition.And(value.IsNotNull()).And(x.IsNotNull())}, {"y", value}, {"x", x}});
  }
  std::vector<std::pair<std::string, Expr>> fields{{"condition", condition}, {"value", value}};
  for (const auto& [name, key] : node.fields) fields.emplace_back("key" + std::to_string(fields.size()), guard(ExprAccess::Share(key)));
  const auto required = !test_nulls ? 0 : node.op == Op::StringAgg ? 1 : node.op == Op::FirstKept ? node.value : 0;
  for (int64_t f = 1; f <= required; ++f) fields[0].second = fields[0].second.And(fields[f].second.IsNotNull());
  return StructPack(std::move(fields));
}

// Plans the aggregates that read collected values: a grouping that collects each operand
// once, and a projection of its groups that evaluates the aggregates.
BoundPlan BindCollected(const BoundPlan& input, const std::vector<Expr>& keys, const std::vector<Expr>& expressions) {
  if (NeedsStage(input))
    return BindCollected(StageInput(input), keys, expressions);
  struct Output {
    size_t reduction;
    std::optional<Binding> reader;
  };
  std::vector<Output> outputs;
  std::vector<Expr> reductions;
  struct Stored {
    Op op;
    Int128 order;  // Of the row to keep. Collected rows are put in order later.
    int64_t required;
    std::shared_ptr<const BoundExpr> operand;
    size_t reduction;
    bool each_once;
    Expr unbound;
  };
  std::vector<Stored> stored;
  // What is stored needs names that no key or other output has.
  std::string prefix = "__stored";
  const auto taken = [&](const Expr& expr) { return ExprAccess::Get(expr).name.starts_with(prefix); };
  while (std::ranges::any_of(keys, taken) || std::ranges::any_of(expressions, taken)) prefix += "_";
  bool distinct = false;
  for (const auto& expr : expressions) {
    if (!ReadsCollected(expr)) {
      distinct |= ContainsDistinct(ExprAccess::Get(expr));
      outputs.push_back({reductions.size(), {}});
      reductions.push_back(expr);
      continue;
    }
    auto reader = Bind(ExprAccess::Get(expr), input, true);
    if (!ReadsCollected(reader.expr->op))
      throw EngineError(ErrorCode::Invalid, reader.field.name + " must be a top-level reduction");
    const auto* node = &ExprAccess::Get(expr);
    while (node->op == Op::Alias) node = node->left.get();
    auto op = StoredAggregate(node->op);
    const auto order = op == Op::KeepFirst ? node->decimal : Int128{0};
    auto operand = CollectedOperand(*node, input, op != Op::KeepFirst);
    auto bound = Bind(ExprAccess::Get(operand), input, false).expr;
    int64_t required = 0;
    if (op == Op::KeepFirst && KeepsNumber(bound->type.fields())) {
      op = Op::KeepNumber;
      required = node->value;
    } else if (op == Op::KeepFirst && node->value) {
      operand = CollectedOperand(*node, input);
      bound = Bind(ExprAccess::Get(operand), input, false).expr;
    }
    const bool each_once = (node->op == Op::ListAgg || node->op == Op::StringAgg) && node->value;
    const auto known = std::ranges::find_if(stored, [&](const Stored& s) {
      return s.op == op && s.order == order && s.required == required && BoundExprEqual(s.operand, bound);
    });
    if (known != stored.end()) {
      known->each_once &= each_once;
      outputs.push_back({known->reduction, std::move(reader)});
      continue;
    }
    stored.push_back({op, order, required, std::move(bound), reductions.size(), each_once, operand});
    outputs.push_back({reductions.size(), std::move(reader)});
    reductions.push_back(ExprAccess::Store(op, operand, order, required).Alias(prefix + std::to_string(stored.size())));
  }
  for (size_t s = 0; s < stored.size(); ++s)
    if (stored[s].each_once) reductions[stored[s].reduction] = ExprAccess::Store(Op::Collect, stored[s].unbound, 0, kEachOnce).Alias(prefix + std::to_string(s + 1));
  const auto groups = keys.empty() && !distinct ? BindSelect(input, reductions) : BindGroupBy(input, keys, reductions);
  auto plan = StageInput(groups);
  const auto fields = std::exchange(plan.schema.fields, {});
  const auto values = std::exchange(plan.values, {});
  for (size_t k = 0; k < keys.size(); ++k) {
    plan.schema.fields.push_back(fields[k]);
    plan.values.push_back(values[k]);
  }
  for (auto& [reduction, reader] : outputs) {
    const auto column = keys.size() + reduction;
    if (!reader) {
      plan.schema.fields.push_back(fields[column]);
      plan.values.push_back(values[column]);
      continue;
    }
    if (ExprAccess::Get(reductions[reduction]).left->op == Op::KeepNumber) {
      plan.schema.fields.push_back(std::move(reader->field));
      plan.values.push_back(values[column]);
      continue;
    }
    // Only the types of the value and the ordering keys matter from here on.
    auto read = std::make_shared<BoundExpr>(*reader->expr);
    read->fields.insert(read->fields.begin(), read->left);
    for (auto& field : read->fields) field = std::make_shared<BoundExpr>(BoundExpr{Op::TypedNull, field->type, true});
    read->left = values[column];
    plan.schema.fields.push_back(std::move(reader->field));
    plan.values.push_back(std::move(read));
  }
  CheckNames(plan.schema);
  return plan;
}
}  // namespace

BoundPlan BindSort(const BoundPlan& input, const std::vector<SortKey>& keys) {
  if (keys.empty()) throw EngineError(ErrorCode::Invalid, "sort requires at least one key");
  auto projected = StageInput(input);
  if (std::ranges::none_of(keys, [&](const SortKey& key) { return input.schema.fields[SortColumn(input.schema, key.name)].type.is_nested(); })) {
    for (const auto& key : keys) projected.order.push_back({SortColumn(input.schema, key.name), key.descending, key.nulls_first});
    return projected;
  }
  auto result = BindInput(input.schema);
  auto order = SortColumns(projected, result, keys);
  auto sorted = StageInput(projected);
  sorted.order = std::move(order);
  result.upstream = std::make_shared<BoundPlan>(std::move(sorted));
  return result;
}

ScanProjection PruneInput(BoundPlan& plan, std::optional<size_t> first_filter) {
  ScanProjection projection{!plan.predicates.empty()};
  const auto distinct = [](const auto& value) { return IsDistinctAggregate(value->op); };
  if (plan.aggregate && (!projection.filtering || std::ranges::none_of(plan.values, distinct))) {
    projection.scalar_reduction = plan.keys.empty();
    projection.grouped_reduction = !plan.keys.empty();
  }
  auto remap = [](const auto& expr, std::vector<std::size_t>& columns) {
    return RemapColumns(expr, [&](size_t column) {
      const auto it = std::ranges::find(columns, column);
      const auto slot = size_t(it - columns.begin());
      if (it == columns.end()) columns.push_back(column);
      return slot;
    });
  };
  if (first_filter) {
    bool used = false;
    for (const auto& expr : plan.predicates) VisitColumnRefs(*expr, [&](size_t column) { used |= column == *first_filter; });
    if (used) projection.filters.push_back(*first_filter);
  }
  for (auto& expr : plan.predicates) expr = remap(expr, projection.filters);
  for (auto& expr : plan.values) expr = remap(expr, projection.outputs);
  for (auto& expr : plan.keys) expr = remap(expr, projection.outputs);
  return projection;
}

void ProjectByteLengths(BoundPlan& plan, ScanProjection& projection, bool all_byte_types,
                        std::span<const uint8_t> char_length_columns) {
  // Direct projections and aggregate operands can use the same length slot.
  // Leave a slot alone if any key or other output needs the actual strings or mixes byte/char lengths.
  auto length = [&](const auto& expr) -> const BoundExpr* {
    const auto* arg = plan.aggregate ? expr->left.get() : expr.get();
    if (!arg || !arg->left || arg->left->op != Op::Column) return nullptr;
    if (arg->op == Op::ByteLength) {
      const bool ok = all_byte_types ? arg->left->type.has_byte_offsets() : arg->left->type == Type::Utf8;
      return ok ? arg : nullptr;
    }
    if (arg->op == Op::Length && arg->left->type.is_text()) {
      const size_t phys = projection.outputs[arg->left->column];
      if (phys < char_length_columns.size() && char_length_columns[phys]) return arg;
    }
    return nullptr;
  };
  if (std::ranges::none_of(plan.values, length)) return;
  enum Kind : uint8_t { kNone = 0, kByte = 1, kChar = 2, kBlocked = 3 };
  std::vector<uint8_t> kinds(projection.outputs.size(), kNone);
  auto block = [&](size_t slot) { kinds[slot] = kBlocked; };
  for (const auto& key : plan.keys) VisitColumnRefs(*key, block);
  for (const auto& value : plan.values) {
    if (const auto* arg = length(value)) {
      const size_t slot = arg->left->column;
      const uint8_t want = arg->op == Op::ByteLength ? kByte : kChar;
      if (kinds[slot] == kNone) kinds[slot] = want;
      else if (kinds[slot] != want) kinds[slot] = kBlocked;
    } else {
      VisitColumnRefs(*value, block);
    }
  }
  for (auto& value : plan.values) {
    const auto* arg = length(value);
    if (!arg) continue;
    const size_t slot = arg->left->column;
    if (kinds[slot] != kByte && kinds[slot] != kChar) continue;
    auto& target = kinds[slot] == kByte ? projection.byte_lengths : projection.char_lengths;
    const size_t phys = projection.outputs[slot];
    if (std::ranges::find(target, phys) == target.end()) target.push_back(phys);
    auto column = std::make_shared<BoundExpr>(BoundExpr{Op::Column, Type::Int64, arg->nullable, slot});
    if (plan.aggregate) {
      auto aggregate = std::make_shared<BoundExpr>(*value);
      aggregate->left = std::move(column);
      value = std::move(aggregate);
    } else {
      value = std::move(column);
    }
  }
}

void ProjectCounts(const BoundPlan& plan, ScanProjection& projection) {
  auto mark_validity_usage = [&](const BoundExpr& expr, std::vector<bool>& valid_used, std::vector<bool>& value_used) {
    auto walk = [&](auto& self, const BoundExpr& e) -> void {
      if ((e.op == Op::IsNull || e.op == Op::IsNotNull) && e.left && e.left->op == Op::Column) {
        if (e.left->column < valid_used.size()) valid_used[e.left->column] = true;
        return;
      }
      if (e.op == Op::Column) {
        if (e.column < value_used.size()) value_used[e.column] = true;
        return;
      }
      if (e.left) self(self, *e.left);
      if (e.right) self(self, *e.right);
      if (e.otherwise) self(self, *e.otherwise);
      for (const auto& f : e.fields) if (f) self(self, *f);
    };
    walk(walk, expr);
  };
  if (projection.filtering && !plan.predicates.empty()) {
    std::vector<bool> valid_used(projection.filters.size()), value_used(projection.filters.size());
    for (const auto& pred : plan.predicates) mark_validity_usage(*pred, valid_used, value_used);
    for (size_t slot = 0; slot < valid_used.size(); ++slot)
      if (valid_used[slot] && !value_used[slot]) projection.validity_filters.push_back(projection.filters[slot]);
  }
  if (!plan.order.empty() || plan.window) return;
  std::vector<bool> valid_out(projection.outputs.size()), value_out(projection.outputs.size());
  const auto reads_out = [&](const BoundExpr& expr) {
    VisitColumnRefs(expr, [&](size_t slot) {
      if (slot < value_out.size()) value_out[slot] = true;
    });
  };
  for (const auto& key : plan.keys) reads_out(*key);
  if (plan.aggregate) {
    std::vector<bool> counted(projection.outputs.size()), needs_values(projection.outputs.size());
    const auto reads = [&](const BoundExpr& expr) { VisitColumnRefs(expr, [&](size_t slot) { needs_values[slot] = true; }); };
    for (const auto& key : plan.keys) reads(*key);
    for (const auto& value : plan.values) {
      if (value->op == Op::Count && value->left->op == Op::Column) {
        counted[value->left->column] = true;
        if (value->left->column < valid_out.size()) valid_out[value->left->column] = true;
      } else {
        reads(*value);
        mark_validity_usage(*value, valid_out, value_out);
      }
    }
    for (size_t slot = 0; slot < counted.size(); ++slot)
      if (counted[slot] && !needs_values[slot]) projection.counted.push_back(projection.outputs[slot]);
  } else {
    for (const auto& value : plan.values) mark_validity_usage(*value, valid_out, value_out);
  }
  for (size_t slot = 0; slot < valid_out.size(); ++slot)
    if (valid_out[slot] && !value_out[slot]) projection.validity_only.push_back(projection.outputs[slot]);
}

void ProjectCodedText(const BoundPlan& plan, ScanProjection& projection, bool distinct) {
  if (!plan.aggregate) {
    if (!projection.accepts_coded_text || !plan.order.empty() || plan.distinct != BoundPlan::Distinct::None ||
        plan.ExtendsRows() || plan.window || plan.call)
      return;
    std::vector<bool> needs_text(projection.outputs.size());
    const auto reads = [&](const BoundExpr& expr) { VisitColumnRefs(expr, [&](size_t slot) { needs_text[slot] = true; }); };
    for (size_t out = 0; out < plan.values.size(); ++out) {
      const bool accepted = out < 64 && (projection.accepts_coded_text & (uint64_t{1} << out)) != 0;
      const auto& value = *plan.values[out];
      const bool gathered = out < projection.gathers_text.size() && projection.gathers_text[out];  // A join key can go out twice.
      if (accepted && ChosenText(value)) reads(*value.left);
      else if (!(accepted || gathered) || value.op != Op::Column) reads(value);
    }
    for (size_t out = 0; out < plan.values.size() && out < 64; ++out) {
      if (!(projection.accepts_coded_text & (uint64_t{1} << out))) continue;
      const auto* chosen = ChosenText(*plan.values[out]);
      const auto& col = chosen ? *chosen : *plan.values[out];
      if (col.op != Op::Column || !col.type.has_byte_offsets() || needs_text[col.column]) continue;
      projection.coded_text.push_back(projection.outputs[col.column]);
      needs_text[col.column] = true;
    }
    return;
  }
  std::vector<bool> needs_text(projection.outputs.size()), uses_coded(projection.outputs.size());
  const auto reads = [&](const BoundExpr& expr) {
    VisitColumnRefs(expr, [&](size_t slot) {
      if (slot < needs_text.size()) needs_text[slot] = true;
    });
  };
  auto visit_value = [&](auto& self, const BoundExpr& expr) -> void {
    if ((expr.op == Op::IsNull || expr.op == Op::IsNotNull) && expr.left && expr.left->op == Op::Column) {
      if (expr.left->column < uses_coded.size()) uses_coded[expr.left->column] = true;
      return;
    }
    if ((expr.op == Op::Equal || expr.op == Op::NotEqual || expr.op == Op::Less || expr.op == Op::LessEqual) &&
        expr.left && expr.right) {
      const bool l_col = expr.left->op == Op::Column && expr.left->type.has_byte_offsets();
      const bool r_col = expr.right->op == Op::Column && expr.right->type.has_byte_offsets();
      if (l_col && expr.right->op == Op::Literal) {
        if (expr.left->column < uses_coded.size()) uses_coded[expr.left->column] = true;
        return;
      }
      if (r_col && expr.left->op == Op::Literal) {
        if (expr.right->column < uses_coded.size()) uses_coded[expr.right->column] = true;
        return;
      }
      if (l_col && r_col) {
        if (expr.left->column < uses_coded.size()) uses_coded[expr.left->column] = true;
        if (expr.right->column < uses_coded.size()) uses_coded[expr.right->column] = true;
        return;
      }
    }
    if (expr.op == Op::Column) {
      if (expr.column < needs_text.size()) needs_text[expr.column] = true;
      return;
    }
    if (expr.left) self(self, *expr.left);
    if (expr.right) self(self, *expr.right);
    if (expr.otherwise) self(self, *expr.otherwise);
    for (const auto& f : expr.fields) if (f) self(self, *f);
  };
  for (const auto& key : plan.keys) {
    if (key->op == Op::Column) {
      if (key->column < uses_coded.size() && key->type.has_byte_offsets()) uses_coded[key->column] = true;
    } else {
      reads(*key);
    }
  }
  for (const auto& value : plan.values) {
    if ((value->op == Op::Count || value->op == Op::Min || value->op == Op::Max || value->op == Op::AnyValue ||
         (distinct && IsDistinctAggregate(value->op))) &&
        value->left && value->left->op == Op::Column) {
      if (value->left->column < uses_coded.size() && value->left->type.has_byte_offsets())
        uses_coded[value->left->column] = true;
    } else if (value->op == Op::KeepFirst && value->left && value->left->op == Op::StructPack) {
      for (const auto& f : value->left->fields) {
        if (f && f->op == Op::Column && f->type.has_byte_offsets()) {
          if (f->column < uses_coded.size()) uses_coded[f->column] = true;
        } else if (f) {
          visit_value(visit_value, *f);
        }
      }
    } else {
      visit_value(visit_value, *value);
    }
  }
  for (size_t slot = 0; slot < uses_coded.size(); ++slot) {
    if (uses_coded[slot] && !needs_text[slot]) projection.coded_text.push_back(projection.outputs[slot]);
  }
}
}  // namespace quixote::detail
