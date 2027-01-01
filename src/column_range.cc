// SPDX-License-Identifier: MIT
// Many conversions never go down when their value goes up, or never go up: a cast to DATE, date_trunc(), year(), and sums and products
// with constants. So the values that give a result between two others are a range.
//
// The new condition has to be exactly equal to the old one, with the same errors. So a conversion counts only if it is on the list in
// Conversion::Of(), and if each of its steps has a result for every value that can come there, starting with all values of the column's
// type, or with those between the bounds that a file has for it: none may fail, and none may give NULL. Holds() is the only question that
// decides this. Everything else stays as it was.
//
// There are two exceptions, kCalendar, for times that no calendar has: the days of a time in seconds or milliseconds that a DATE cannot
// have, and the first year, day or other step of date_trunc() in a type, which begins before the first value. For such a time the
// function is an error, and here it is compared like every other. TRY_CAST is no exception, because it gives NULL there. ORDER BY makes no
// exception at all, as it is no condition that the user wrote on these times: see can_fail().
#include "column_range.h"

#include <algorithm>
#include <chrono>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "expression.h"
#include "stack_guard.h"
#include "temporal.h"

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;
using Wide = Int128;
constexpr Wide kSecond = 1'000'000'000, kDay = 86'400 * kSecond;  // In nanoseconds.
// std::chrono::year ends at 32767. Nobody compares with a year out here.
constexpr int64_t kLastDay = 9'000'000, kLastYear = 24'000;
// A test of many ranges would cost more than the function and one look into a list.
constexpr size_t kMostRanges = 4;

Wide FloorDiv(Wide value, Wide width) { return value / width - (value % width < 0); }
Wide CeilDiv(Wide value, Wide width) { return -FloorDiv(-value, width); }

// From the first value to the last one. There are none if they are the other way round.
struct Values {
  Wide least, most;
  bool Within(const Values& other) const { return least >= other.least && most <= other.most; }
};

// The day number of the first day of a month, counted from January of the year 0.
Wide MonthStart(int64_t month) {
  using namespace std::chrono;
  const auto year = static_cast<int64_t>(FloorDiv(month, 12));
  return sys_days{std::chrono::year{static_cast<int>(year)} / static_cast<int>(month - year * 12 + 1) / 1}.time_since_epoch().count();
}

// The start of the step that a point in time is in, and that of the next one, in nanoseconds. Nothing if it is too far away.
std::optional<std::pair<Wide, Wide>> StepOf(DateUnit unit, Wide nanos) {
  const auto day = FloorDiv(nanos, kDay);
  if (day > kLastDay || day < -kLastDay) return {};
  const auto fixed = [&](Wide width) { return std::pair(FloorDiv(nanos, width) * width, (FloorDiv(nanos, width) + 1) * width); };
  const auto months = [&](int64_t width) {
    const std::chrono::year_month_day date{std::chrono::sys_days{std::chrono::days{static_cast<int>(day)}}};
    const auto month = static_cast<int64_t>(int{date.year()}) * 12 + static_cast<int64_t>(unsigned{date.month()}) - 1;
    const auto first = static_cast<int64_t>(FloorDiv(month, width)) * width;
    return std::pair(MonthStart(first) * kDay, MonthStart(first + width) * kDay);
  };
  switch (unit) {
    case DateUnit::Year: return months(12);
    case DateUnit::Quarter: return months(3);
    case DateUnit::Month: return months(1);
    case DateUnit::Week: {
      constexpr Wide kMonday = 4;  // 5 January 1970
      const auto monday = FloorDiv(day - kMonday, 7) * 7 + kMonday;
      return std::pair(monday * kDay, (monday + 7) * kDay);
    }
    case DateUnit::Day: return fixed(kDay);
    case DateUnit::Hour: return fixed(3600 * kSecond);
    case DateUnit::Minute: return fixed(60 * kSecond);
    case DateUnit::Second: return fixed(kSecond);
  }
  return {};
}

// The number of units that are always as long, or 0.
Wide NanosOf(IntervalUnit unit) {
  switch (unit) {
    case IntervalUnit::Week: return 7 * kDay;
    case IntervalUnit::Day: return kDay;
    case IntervalUnit::Hour: return 3600 * kSecond;
    case IntervalUnit::Minute: return 60 * kSecond;
    case IntervalUnit::Second: return kSecond;
    case IntervalUnit::Millisecond: return kSecond / 1000;
    case IntervalUnit::Microsecond: return kSecond / 1'000'000;
    default: return 0;
  }
}

// A local time can go back when the clocks change.
bool IsTime(const Type& type) { return type.id() == TypeId::Timestamp && type.timezone().empty(); }
bool IsDateOrTime(const Type& type) { return type == Type::Date32 || IsTime(type); }
Wide NanosPerTick(const Type& type) { return type == Type::Date32 ? kDay : kSecond / TicksPerSecond(type.unit()); }

std::optional<Values> AllOf(const Type& type) {
  if (type.integer_bits()) {
    const auto half = Wide{1} << (type.integer_bits() - 1);
    return type.is_unsigned_integer() ? Values{0, 2 * half - 1} : Values{-half, half - 1};
  }
  if (type.id() == TypeId::Decimal128 && type.scale() == 0) return Values{1 - DecimalPower(type.precision()), DecimalPower(type.precision()) - 1};
  if (type == Type::Date32) return Values{std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()};
  if (type.id() == TypeId::Timestamp) return Values{std::numeric_limits<int64_t>::min(), std::numeric_limits<int64_t>::max()};
  return {};
}

// How an expression comes from a column, one step after the other.
class Conversion {
 public:
  // Nothing if it can go up and down, or fail.
  static std::optional<Conversion> Of(const BoundExpr& e, const ColumnBounds* bounds = nullptr);

  // The same as a range of the column, or nothing if the values are too far away to tell.
  std::optional<ExprPtr> Between(std::optional<Wide> least, std::optional<Wide> most) const;
  bool converts() const { return !steps_.empty(); }
  // See WayBack.
  const BoundExpr& column() const { return *column_; }
  bool turned() const { return std::ranges::count_if(steps_, [](const Step& step) { return step.kind == Kind::Times && step.number < 0; }) % 2; }
  bool one_to_one() const { return std::ranges::all_of(steps_, [](const Step& step) { return step.kind == Kind::Add || step.kind == Kind::Times; }); }
  std::optional<Wide> Last(Wide result, bool descending) const;
  // Whether it needed one of the exceptions of the calendar.
  bool can_fail() const { return can_fail_; }

 private:
  enum class Kind { Add, Times, Floor, Truncate, Year };
  struct Step {
    Kind kind;
    Wide number;     // That is added, multiplied or divided by. For the last two, how many nanoseconds one of the operand has.
    DateUnit unit;   // Of Truncate.
    Values operand;  // All that it can be.
  };
  // The first and the last value that is wanted. Without one, every value on that side is.
  struct Wanted { std::optional<Wide> least, most; };
  // Which values of the column give the wanted results. Nothing if the values are too far away to tell, or if `none` do.
  std::optional<Wanted> OfColumn(Wanted wanted, bool& none) const;

  // What a step does with results that its type does not have. All steps but those of the calendar count only without any.
  enum class Beyond { kNone, kCalendar };
  bool Do(Kind kind, Wide number, const std::optional<Type>& type, Beyond beyond = Beyond::kNone, DateUnit unit = DateUnit::Day);
  // Which operands of a step with these results give the wanted ones. Nothing if a value is too far away to tell.
  static std::optional<Wanted> Undo(const Step& step, const Values& results, const Wanted& wanted);
  // Whether the type has all results so far.
  bool Holds(const Type& type) const {
    const auto all = AllOf(type);
    return all && results_.Within(*all);
  }

  std::shared_ptr<const BoundExpr> column_;
  std::vector<Step> steps_;
  std::optional<Wide> first_;  // The first value of the type, if a start of date_trunc() can be before it.
  bool can_fail_ = false;
  // All that comes out of the last step, or a little more. After one of the calendar also what its type does not have: there is a day
  // behind the last DATE, and a condition on that DATE does not mean it.
  Values results_;
};

// Adds a step whose result has this type, or none if it is only a part of a computation. False if the type does not hold all results.
bool Conversion::Do(Kind kind, Wide number, const std::optional<Type>& type, Beyond beyond, DateUnit unit) {
  const auto [least, most] = results_;
  Values results = results_;
  switch (kind) {
    case Kind::Add: results = {least + number, most + number}; break;
    case Kind::Times:
      if (__builtin_mul_overflow(number < 0 ? most : least, number, &results.least) || __builtin_mul_overflow(number < 0 ? least : most, number, &results.most)) return false;
      break;
    case Kind::Floor: results = {FloorDiv(least, number), FloorDiv(most, number)}; break;
    case Kind::Truncate: results.least = least - 366 * kDay / number; break;
    case Kind::Year: {
      // Nearly. A year has 365 or 366 days.
      const auto first = FloorDiv(least * number, kDay), last = FloorDiv(most * number, kDay);
      results = {1969 + std::min(FloorDiv(first, 365), FloorDiv(first, 366)), 1971 + std::max(FloorDiv(last, 365), FloorDiv(last, 366))};
    }
  }
  steps_.push_back({kind, number, unit, results_});
  results_ = results;
  first_ = kind == Kind::Truncate && IsTime(*type) && !Holds(*type) ? std::optional(AllOf(*type)->least) : std::nullopt;
  if (!type || Holds(*type)) return true;
  can_fail_ = true;
  return beyond == Beyond::kCalendar;
}

std::optional<Conversion> Conversion::Of(const BoundExpr& e, const ColumnBounds* bounds) {
  CheckStack();
  if (e.op == Op::Column) {
    const auto all = AllOf(e.type);
    if (!all) return {};
    Conversion found;
    found.column_ = std::make_shared<BoundExpr>(e);
    found.results_ = *all;
    if (const auto known = bounds ? (*bounds)(e.column) : std::nullopt) found.results_ = {known->first, known->second};
    return found;
  }
  if (!e.left) return {};
  const auto constant = [](const auto& operand) { return operand && operand->op == Op::Literal; };
  // The conversion of an operand, if the other one is a constant.
  const auto of = [&](const auto& operand, const auto& other) { return operand && constant(other) ? Of(*operand, bounds) : std::nullopt; };
  const bool turned = constant(e.left);
  switch (e.op) {
    case Op::Cast: {
      const auto &from = e.left->type, &to = e.type;
      const bool to_day = IsTime(from) && to == Type::Date32;
      // An integer is compared with a UBIGINT as a decimal.
      const bool numbers = from.integer_bits() && (to.integer_bits() || (to.id() == TypeId::Decimal128 && to.scale() == 0));
      // A length is added to the ticks of a time.
      const bool ticks = (IsTime(from) && to == Type::Int64) || (from == Type::Int64 && IsTime(to));
      if (!numbers && !ticks && !(IsDateOrTime(from) && IsDateOrTime(to))) return {};
      auto found = Of(*e.left, bounds);
      if (!found) return {};
      if (numbers || ticks) return found->Holds(to) ? found : std::nullopt;
      const auto a = NanosPerTick(from), b = NanosPerTick(to);
      if (a == b) return found;
      const auto beyond = to_day && !(e.value & kCastTries) ? Beyond::kCalendar : Beyond::kNone;
      return (a < b ? found->Do(Kind::Floor, b / a, to, beyond) : found->Do(Kind::Times, a / b, to)) ? found : std::nullopt;
    }
    case Op::DateTrunc: case Op::Year: {
      if (!IsDateOrTime(e.left->type) || (e.op == Op::DateTrunc && e.type != e.left->type)) return {};
      auto found = Of(*e.left, bounds);
      const bool year = e.op == Op::Year;
      const bool done = found && found->Do(year ? Kind::Year : Kind::Truncate, NanosPerTick(e.left->type), e.type, year ? Beyond::kNone : Beyond::kCalendar,
                                           year ? DateUnit::Year : static_cast<DateUnit>(e.value));
      return done ? found : std::nullopt;
    }
    case Op::DateAddDays: {
      if (e.type != Type::Date32) return {};
      auto found = turned ? of(e.right, e.left) : of(e.left, e.right);
      return found && found->Do(Kind::Add, LiteralNumber(turned ? *e.left : *e.right), e.type) ? found : std::nullopt;
    }
    case Op::DateAddInterval: {
      // An hour is as long in each time zone, but a day is not.
      const auto width = NanosOf(static_cast<IntervalUnit>(e.value));
      const bool instant = e.type.id() == TypeId::Timestamp && width < kDay;
      if (!width || (!IsDateOrTime(e.type) && !instant) || e.left->type != e.type || width % NanosPerTick(e.type)) return {};
      const auto ticks = width / NanosPerTick(e.type);
      auto found = turned ? of(e.right, e.left) : of(e.left, e.right);
      if (!found) return {};
      if (!turned) return found->Do(Kind::Add, LiteralNumber(*e.right) * ticks, e.type) ? found : std::nullopt;
      // The number itself is not one of the type.
      return found->Do(Kind::Times, ticks, Type::Int64) && found->Do(Kind::Add, LiteralNumber(*e.left), e.type) ? found : std::nullopt;
    }
    case Op::Negate: {
      auto found = e.type.integer_bits() ? Of(*e.left, bounds) : std::nullopt;
      return found && found->Do(Kind::Times, -1, e.type) ? found : std::nullopt;
    }
    case Op::Add: case Op::Subtract: case Op::Multiply: {
      if (!e.type.integer_bits()) return {};
      auto found = turned ? of(e.right, e.left) : of(e.left, e.right);
      if (!found) return {};
      const auto number = LiteralNumber(turned ? *e.left : *e.right);
      if (e.op == Op::Multiply) return number && found->Do(Kind::Times, number, e.type) ? found : std::nullopt;
      if (e.op == Op::Add) return found->Do(Kind::Add, number, e.type) ? found : std::nullopt;
      if (!turned) return found->Do(Kind::Add, -number, e.type) ? found : std::nullopt;
      return found->Do(Kind::Times, -1, std::nullopt) && found->Do(Kind::Add, number, e.type) ? found : std::nullopt;
    }
    default: return {};
  }
}

std::optional<Conversion::Wanted> Conversion::Undo(const Step& step, const Values& results, const Wanted& wanted) {
  if (step.kind == Kind::Times && step.number < 0) {
    const auto turned = [](const std::optional<Wide>& value) { return value ? std::optional(-*value) : std::nullopt; };
    const Step up{Kind::Times, -step.number, step.unit, step.operand};
    return Undo(up, {-results.most, -results.least}, {turned(wanted.most), turned(wanted.least)});
  }
  // The step goes up. The first operand whose result is not below `result`, which is one that the step can give. So all products here fit
  // 128 bits: one of a day and a time does, and one of two numbers is not needed.
  const auto first = [&](Wide result) -> std::optional<Wide> {
    switch (step.kind) {
      case Kind::Add: return result - step.number;
      case Kind::Times: return CeilDiv(result, step.number);
      case Kind::Floor: return result * step.number;
      case Kind::Truncate: {
        const auto nanos = result * step.number;
        const auto at = StepOf(step.unit, nanos);
        return at ? std::optional(CeilDiv(at->first == nanos ? at->first : at->second, step.number)) : std::nullopt;
      }
      case Kind::Year:
        if (result > kLastYear || result < -kLastYear) return {};
        return CeilDiv(MonthStart(static_cast<int64_t>(result) * 12) * kDay, step.number);
    }
    return {};
  };
  // The last one whose result is not above it.
  const auto last = [&](Wide result) -> std::optional<Wide> {
    if (step.kind == Kind::Times) return FloorDiv(result, step.number);
    if (step.kind == Kind::Truncate) {
      const auto at = StepOf(step.unit, result * step.number);
      return at ? std::optional(CeilDiv(at->second, step.number) - 1) : std::nullopt;
    }
    const auto next = first(result + 1);
    return next ? std::optional(*next - 1) : std::nullopt;
  };
  Wanted operands;
  if (wanted.least && *wanted.least > results.least && !(operands.least = first(*wanted.least))) return {};
  if (wanted.most && *wanted.most < results.most && !(operands.most = last(*wanted.most))) return {};
  return operands;
}

std::optional<Conversion::Wanted> Conversion::OfColumn(Wanted wanted, bool& none) const {
  Values results = results_;
  for (size_t i = steps_.size(); i-- > 0;) {
    none = (wanted.least && *wanted.least > results.most) || (wanted.most && *wanted.most < results.least) || (wanted.least && wanted.most && *wanted.least > *wanted.most);
    if (none) return {};
    const auto operands = Undo(steps_[i], results, wanted);
    if (!operands) return {};
    wanted = *operands;
    results = steps_[i].operand;
  }
  return wanted;
}

std::optional<Wide> Conversion::Last(Wide result, bool descending) const {
  bool none = false;
  const auto wanted = OfColumn(descending ? Wanted{result, {}} : Wanted{{}, result}, none);
  if (!wanted) return {};
  const auto last = descending != turned() ? wanted->least : wanted->most;
  const auto all = *AllOf(column_->type);
  return last && *last >= all.least && *last <= all.most ? last : std::nullopt;
}

std::optional<ExprPtr> Conversion::Between(std::optional<Wide> least, std::optional<Wide> most) const {
  // The planner writes this for every constant before that value, and it does not say on which side of the constant such a start is.
  if (first_ && (least == first_ || (most && *most == *first_ - 1))) return {};
  bool none = false;
  const auto found = OfColumn({least, most}, none);
  if (!found && !none) return {};
  const auto wanted = found.value_or(Wanted{});
  const auto compare = [&](Op op, ExprPtr a, ExprPtr b) {
    auto out = std::make_shared<BoundExpr>(BoundExpr{op, Type::Boolean, column_->nullable});
    out->left = std::move(a);
    out->right = std::move(b);
    return out;
  };
  const auto literal = [&](Wide value) -> ExprPtr {
    return std::make_shared<BoundExpr>(BoundExpr{Op::Literal, column_->type, false, 0, static_cast<int64_t>(value)});
  };
  const auto all = *AllOf(column_->type);
  const Values range{std::max(wanted.least.value_or(all.least), all.least), std::min(wanted.most.value_or(all.most), all.most)};
  // NULL for a NULL, as every comparison.
  if (none || range.least > range.most) return compare(Op::Less, column_, literal(all.least));
  if (range.most == all.most) return compare(Op::LessEqual, literal(range.least), column_);
  if (range.least == all.least) return compare(Op::LessEqual, column_, literal(range.most));
  if (range.least == range.most) return compare(Op::Equal, column_, literal(range.least));
  auto between = compare(Op::Between, column_, literal(range.least));
  between->otherwise = literal(range.most);
  return between;
}

ExprPtr OnColumn(ExprPtr condition, const ColumnBounds* bounds) {
  const auto& e = *condition;
  const auto constant = [](const auto& operand, const auto& value) { return operand && operand->op == Op::Literal && operand->type == value->type; };
  // The conversion that is compared. Most conditions read a column as it is.
  const auto of = [&](const auto& value) {
    auto found = value->op == Op::Column || value->op == Op::Literal ? std::nullopt : Conversion::Of(*value, bounds);
    return found && found->converts() ? found : std::nullopt;
  };
  switch (e.op) {
    case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: {
      const bool turned = constant(e.left, e.right);
      if (!turned && !constant(e.right, e.left)) return condition;
      const auto found = of(turned ? e.right : e.left);
      if (!found) return condition;
      const auto value = LiteralNumber(turned ? *e.left : *e.right);
      const Wide next = e.op == Op::Less;
      const auto range = e.op == Op::Equal || e.op == Op::NotEqual ? found->Between(value, value) :
                         turned ? found->Between(value + next, {}) : found->Between({}, value - next);
      if (!range) return condition;
      if (e.op != Op::NotEqual) return *range;
      auto others = std::make_shared<BoundExpr>(BoundExpr{Op::Not, Type::Boolean, (*range)->nullable});
      others->left = *range;
      return others;
    }
    case Op::Between: {
      if (e.value || !constant(e.right, e.left) || !constant(e.otherwise, e.left)) return condition;  // SYMMETRIC has a value.
      const auto found = of(e.left);
      const auto range = found ? found->Between(LiteralNumber(*e.right), LiteralNumber(*e.otherwise)) : std::nullopt;
      return range ? *range : condition;
    }
    case Op::IsIn: {
      const auto& list = *e.membership;
      if (list.has_null || list.integers.empty() || list.integers.size() > kMostRanges) return condition;
      const auto found = of(e.left);
      if (!found) return condition;
      ExprPtr any;
      for (const auto value : list.integers) {
        const auto range = found->Between(value, value);
        if (!range) return condition;
        if (!any) {
          any = *range;
          continue;
        }
        auto either = std::make_shared<BoundExpr>(BoundExpr{Op::Or, Type::Boolean, e.nullable});
        either->left = std::move(any);
        either->right = *range;
        any = std::move(either);
      }
      return any;
    }
    default: return condition;
  }
}
}  // namespace

bool ConvertsColumn(const BoundExpr& value) {
  if (value.op == Op::Column || value.op == Op::Literal) return false;
  const auto found = Conversion::Of(value);
  return found && found->converts();
}

std::shared_ptr<const WayBack> WayBack::Of(const BoundExpr& value, const ColumnBounds& bounds) {
  if (value.op == Op::Column || value.op == Op::Literal) return {};
  auto found = Conversion::Of(value, &bounds);
  if (!found || found->can_fail()) return {};
  const auto conversion = std::make_shared<const Conversion>(std::move(*found));
  return std::make_shared<const WayBack>(WayBack{conversion->column().column, conversion->column().type, conversion->turned(), conversion->one_to_one(),
                                                 [conversion](Int128 result, bool descending) { return conversion->Last(result, descending); }});
}

ExprPtr OnColumn(ExprPtr condition) { return OnColumn(std::move(condition), nullptr); }

ExprPtr OnColumn(const ExprPtr& condition, const ColumnBounds& bounds) {
  CheckStack();
  if (condition->op != Op::And && condition->op != Op::Or && condition->op != Op::Not) return OnColumn(condition, &bounds);
  const auto left = OnColumn(condition->left, bounds), right = condition->right ? OnColumn(condition->right, bounds) : nullptr;
  if (left == condition->left && right == condition->right) return condition;
  auto copy = std::make_shared<BoundExpr>(*condition);
  copy->left = left;
  copy->right = right;
  return copy;
}
}  // namespace quixote::detail
