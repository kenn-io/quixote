// SPDX-License-Identifier: MIT
// date_trunc(), year() and a cast to DATE never go down when the time goes up. So a comparison with a constant is a range
// of the column itself: date_trunc('month', d) = DATE '2020-03-01' is d BETWEEN DATE '2020-03-01' AND DATE '2020-03-31'.
// The range costs much less than the function, and tells which parts of a file or table cannot have such a row.
#include <chrono>
#include <limits>

#include "expression.h"
#include "sql/planner_internal.h"
#include "temporal.h"

namespace quixote::sql {
namespace {

using Wide = __int128;
constexpr Wide kSecond = 1'000'000'000, kDay = 86'400 * kSecond;
// std::chrono::year ends at 32767. Nobody compares with a year out here.
constexpr int64_t kLastDay = 9'000'000, kLastYear = 24'000;

Wide FloorTo(Wide value, Wide width) {
  const auto above = value % width;
  return value - (above < 0 ? above + width : above);
}

// The day number of the first day of a month, counted from January of the year 0.
Wide MonthStart(int64_t month) {
  using namespace std::chrono;
  const auto year = static_cast<int>(FloorTo(month, 12) / 12);
  return sys_days{std::chrono::year{year} / static_cast<int>(month - int64_t{year} * 12 + 1) / 1}.time_since_epoch().count();
}

// The start of the step that a point in time is in, and that of the next one, in nanoseconds. Nothing if it is too far away.
std::optional<std::pair<Wide, Wide>> StepOf(detail::DateUnit unit, Wide nanos) {
  using enum detail::DateUnit;
  const auto day = FloorTo(nanos, kDay) / kDay;
  if (day > kLastDay || day < -kLastDay) return {};
  const auto fixed = [&](Wide width) { return std::pair(FloorTo(nanos, width), FloorTo(nanos, width) + width); };
  const auto months = [&](int64_t width) {
    const std::chrono::year_month_day date{std::chrono::sys_days{std::chrono::days{static_cast<int>(day)}}};
    const auto month = static_cast<int64_t>(int{date.year()}) * 12 + static_cast<int64_t>(unsigned{date.month()}) - 1;
    const auto first = static_cast<int64_t>(FloorTo(month, width));
    return std::pair(MonthStart(first) * kDay, MonthStart(first + width) * kDay);
  };
  switch (unit) {
    case Year: return months(12);
    case Quarter: return months(3);
    case Month: return months(1);
    case Week: {
      constexpr Wide kMonday = 4;  // 5 January 1970
      const auto monday = FloorTo(day - kMonday, 7) + kMonday;
      return std::pair(monday * kDay, (monday + 7) * kDay);
    }
    case Day: return fixed(kDay);
    case Hour: return fixed(3600 * kSecond);
    case Minute: return fixed(60 * kSecond);
    case Second: return fixed(kSecond);
  }
  return {};
}

Wide NanosPerTick(const Type& type) { return type == Type::Date32 ? kDay : kSecond / detail::TicksPerSecond(type.unit()); }

bool IsDateOrTime(const Type& type) {
  return type == Type::Date32 || (type.id() == TypeId::Timestamp && type.timezone().empty());
}

}  // namespace

std::optional<StepComparison> StepComparison::Find(PlannerState& st, const BoundVal& value, std::span<const BoundVal> constants,
                                                   const std::vector<ColumnRef>& cols, Position pos) {
  using detail::Op;
  if (value.is_untyped_null) return {};
  const auto& node = detail::ExprAccess::Get(value.expr);
  const bool cast = node.op == Op::Cast && node.type == Type::Date32;
  if ((node.op != Op::DateTrunc && node.op != Op::Year && !cast) || !node.left || node.left->op != Op::Column) return {};
  const auto column = std::ranges::find(cols, node.left->name, &ColumnRef::physical);
  if (column == cols.end() || !IsDateOrTime(column->type) || (cast && column->type == Type::Date32)) return {};
  if (node.op == Op::DateTrunc && value.type != column->type) return {};
  // TRY_CAST gives NULL for a day that DATE cannot have. Only a time in seconds or milliseconds reaches that far. For such a
  // day an ordinary cast fails, and here it compares like every other.
  if (cast && (node.value & detail::kCastTries) && detail::TicksPerSecond(column->type.unit()) <= 1000) return {};
  // A quoted constant takes the common type of all.
  const auto other = [&](const BoundVal& constant) { return !IsQuotedStringLiteral(constant) && constant.type != value.type; };
  if (node.op != Op::Year && std::ranges::any_of(constants, IsQuotedStringLiteral) && std::ranges::any_of(constants, other)) return {};
  StepComparison found(detail::ExprAccess::Share(node.left), column->type);
  for (const auto& constant : constants) {
    // An unbound parameter must still infer its type from all the operands.
    if (constant.has_param && st.inferred_params && st.params.empty()) return {};
    if (constant.is_untyped_null || detail::ExprAccess::Get(constant.expr).op != Op::Literal) return {};
    if (node.op == Op::Year) {
      if (!constant.type.integer_bits()) return {};
      const auto year = detail::ExprAccess::Get(constant.expr).value;
      // A large UBIGINT looks like a negative number here.
      if (year > kLastYear || year < (constant.type.is_unsigned_integer() ? 0 : -kLastYear)) return {};
      found.Add(MonthStart(year * 12) * kDay, MonthStart(year * 12 + 12) * kDay);
      continue;
    }
    const auto c = IsQuotedStringLiteral(constant) ? CoerceTo(st, constant, value.type, pos) : constant;
    if (detail::ExprAccess::Get(c.expr).op != Op::Literal) return {};
    if (!IsDateOrTime(c.type)) return {};
    const auto nanos = Wide{detail::ExprAccess::Get(c.expr).value} * NanosPerTick(c.type);
    const auto step = StepOf(cast ? detail::DateUnit::Day : static_cast<detail::DateUnit>(node.value), nanos);
    if (!step) return {};
    found.Add(step->first == nanos ? step->first : step->second, step->second);
  }
  return found;
}

StepComparison::StepComparison(Expr column, Type type) : column_(std::move(column)), type_(std::move(type)) {}

void StepComparison::Add(Wide first, Wide after) {
  const auto ticks = [&](Wide nanos) { return -(FloorTo(-nanos, NanosPerTick(type_)) / NanosPerTick(type_)); };
  steps_.emplace_back(ticks(first), ticks(after));
}

// The values from the tick `first` to the one before `after`. NULL for a NULL, as every comparison.
Expr StepComparison::Range(std::optional<Wide> first, std::optional<Wide> after) const {
  const bool days = type_ == Type::Date32;
  const Wide least = days ? std::numeric_limits<int32_t>::min() : std::numeric_limits<int64_t>::min();
  const Wide most = days ? std::numeric_limits<int32_t>::max() : std::numeric_limits<int64_t>::max();
  const auto tick = [&](Wide at) {
    return days ? Lit(std::chrono::sys_days{std::chrono::days{static_cast<int>(at)}}) : LitTicks(static_cast<int64_t>(at), type_);
  };
  const Wide low = std::max(first.value_or(least), least), high = std::min(after.value_or(most + 1) - 1, most);
  if (low > high) return column_.Less(tick(least));
  if (high == most) return column_.GreaterEqual(tick(low));
  if (low == least) return column_.LessEqual(tick(high));
  return detail::ExprAccess::Between(column_, tick(low), tick(high));
}

Expr StepComparison::Compare(std::string_view op) const {
  const auto [first, after] = steps_.front();
  if (op == "=") return Range(first, after);
  if (op == "!=") return Range(first, after).Not();
  if (op == "<") return Range({}, first);
  if (op == "<=") return Range({}, after);
  return op == ">" ? Range(after, {}) : Range(first, {});
}

Expr StepComparison::Between() const { return Range(steps_[0].first, steps_[1].second); }

Expr StepComparison::In() const {
  std::vector<Expr> ranges;
  for (const auto& [first, after] : steps_) ranges.push_back(Range(first, after));
  return FoldBalanced(std::move(ranges), &Expr::Or);
}

}  // namespace quixote::sql
