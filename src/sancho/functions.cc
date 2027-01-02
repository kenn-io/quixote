// SPDX-License-Identifier: MIT
#include "sancho/functions.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <functional>
#include <limits>
#include <optional>
#include <string>
#include <utility>

#include "expression.h"
#include "sancho/days.h"
#include "sancho/words.h"
#include "temporal.h"
#include "time_zone.h"

namespace quixote::sancho {
ValuePtr Strict(Called call, Type type) {
  type.optional = type.optional || std::ranges::any_of(call.arguments, [](const auto& argument) { return argument->type.optional; });
  return Make({.op = Value::Op::Function, .type = type, .text = call.name, .parts = std::move(call.arguments), .place = call.place});
}

void Need(const Called& call, std::size_t place, Kind kind) {
  const auto& type = call.arguments[place]->type;
  if (type.kind != kind) Refuse(call.places[place], "`" + call.name + "` takes " + Name(kind) + " here, and this is " + Name(type));
}

void NeedNumber(const Called& call, std::size_t place) {
  const auto& type = call.arguments[place]->type;
  if (!Number(type.kind)) Refuse(call.places[place], "`" + call.name + "` is for numbers, and this is " + Name(type));
}

namespace {
bool Written(const Value& value) { return value.op == Value::Op::Literal; }
int64_t WholeNumber(const std::string& text) {
  int64_t number = 0;
  std::from_chars(text.data(), text.data() + text.size(), number);
  return number;
}
// A number that is written out and is the same for all rows, such as the digits of a `decimal`. A parameter can only be one that no type depends on,
// so that a program is right or wrong whatever is given.
int64_t Constant(const Called& call, std::size_t place, std::string_view what, bool of_type = true) {
  Need(call, place, Kind::Int);
  const auto& value = *call.arguments[place];
  if (!Written(value) && (of_type || value.op != Value::Op::Given))
    Refuse(call.places[place], std::string(what) + " is the same for all rows" + (of_type ? ", and stands here as a number" : ""),
           "write for example `" + std::string(FindFunction(call.name)->form) + "`" + (of_type ? "" : ", or use a `let` or a parameter of the program"));
  return WholeNumber(call.arguments[place]->text);
}
const auto& kInt = quixote::Type::Int64;
quixote::Type DecimalType(const Type& type) { return quixote::Type::Decimal128(type.precision, type.scale); }

// Rewrites use an argument once where they can: each further use computes it again.
constexpr double kLeastFloat = std::numeric_limits<double>::denorm_min();
// Missing instead of a number below 0, or not above 0. NaN is larger than all numbers, and stays.
Expr NotNegative(Expr x) { return NullIf(Greatest({std::move(x), Lit(-kLeastFloat)}), Lit(-kLeastFloat)); }
Expr AboveZero(Expr x) { return NullIf(Greatest({std::move(x), Lit(0.0)}), Lit(0.0)); }

// Whether both are equal, or both missing.
Expr Same(Expr a, Expr b) { return detail::ExprAccess::IsDistinctFrom(std::move(a), std::move(b), true); }
// The value if the condition is true for it. Else the row is an error, also if nobody knows.
Expr Checked(Expr condition, std::string message, Expr value, const quixote::Type& type) {
  return IfElse(detail::ExprAccess::Assert(std::move(condition), std::move(message)), std::move(value), LitNull(type));
}

ValuePtr CheckFloat(Called call) {
  if (call.arguments[0]->type.kind == Kind::Text) return Strict(std::move(call), {Kind::Float, true});
  NeedNumber(call, 0);
  return ToFloat(std::move(call.arguments[0]), call.places[0]);
}
// Only of a text. One that is no number of Sancho is missing, and so are spaces around it.
Expr PlanFloat(const Value&, std::vector<Expr> x) {
  return x[0].RegexpExtract("^-?[0-9][0-9_]*(\\.[0-9]+)?([eE][-+]?[0-9]+)?$").Replace("_", "").TryCast(quixote::Type::Float64);
}

ValuePtr CheckInt(Called call) {
  const auto kind = call.arguments[0]->type.kind;
  if (kind == Kind::Int) return std::move(call.arguments[0]);
  if (kind == Kind::Text) return Strict(std::move(call), {Kind::Int, true});
  NeedNumber(call, 0);
  return Strict(std::move(call), {Kind::Int});
}
Expr PlanInt(const Value& value, std::vector<Expr> x) {
  if (value.parts[0]->type.kind == Kind::Text) return x[0].RegexpExtract("^-?[0-9][0-9_]*$").Replace("_", "").TryCast(kInt);
  return Checked(Same(x[0], x[0].Trunc()), "`int` is for whole numbers. Write `round(x)` for the nearest one", x[0].Cast(kInt), kInt);
}

ValuePtr CheckDecimal(Called call) {
  auto& value = call.arguments[0];
  const bool of_text = value->type.kind == Kind::Text;
  if (!of_text) NeedNumber(call, 0);
  const auto precision = Constant(call, 1, "how many digits a decimal has"), scale = Constant(call, 2, "how many digits stand after the point");
  if (precision < 1 || precision > 38) Refuse(call.places[1], "a decimal has 1 to 38 digits");
  if (scale < 0 || scale > precision) Refuse(call.places[2], "a decimal of " + std::to_string(precision) + " digits has 0 to " + std::to_string(precision) + " of them after the point");
  const Type type{Kind::Decimal, of_text, static_cast<int>(precision), static_cast<int>(scale)};
  if (!of_text && value->type.kind != Kind::Float && value->type.scale <= scale && !Written(*value)) return ToDecimal(std::move(value), type, call.places[0]);
  call.arguments.resize(1);
  return Strict(std::move(call), type);
}
Expr PlanDecimal(const Value& value, std::vector<Expr> x) {
  const auto type = DecimalType(value.type);
  const auto digits = std::to_string(value.type.scale);
  // As a program writes one, and with no more digits after the point than the type has, but for zeros.
  if (value.parts[0]->type.kind == Kind::Text) {
    const std::string behind = value.type.scale ? "[0-9]{1," + digits + "}0*" : "0+";
    return x[0].RegexpExtract("^-?[0-9][0-9_]*(\\." + behind + ")?$").Replace("_", "").TryCast(type);
  }
  // A tie is one if the float is just in the middle, and not if the text of the float is.
  if (value.parts[0]->type.kind == Kind::Float) return x[0].Round(value.type.scale).Cast(type);
  if (value.parts[0]->type.scale <= value.type.scale) return x[0].Cast(type);
  return Checked(Same(x[0], x[0].Trunc(value.type.scale)), "`decimal` would lose digits after the point. Write `round(x, " + digits + ")` first if that is meant", x[0].Cast(type), type);
}

// A time with nanoseconds, without the zeros at its end, and without the seconds if they are 0.
Expr Shortest(Expr time) { return time.RegexpReplace("(:00)?\\.0+$|0+$", ""); }

ValuePtr CheckText(Called call) {
  const auto kind = call.arguments[0]->type.kind;
  if (kind == Kind::Text) return std::move(call.arguments[0]);
  if (kind == Kind::Missing) Refuse(call.places[0], "nothing here says of which type this is", "write a value");
  if (kind == Kind::Period) Refuse(call.places[0], "a number of days or months has no text", "it is added to a date, as in `date + 1 month`");
  // A new type is written like none of these, so it is not known here by itself.
  if (!Number(kind) && kind != Kind::Bool && kind != Kind::Instant && kind != Kind::Date && kind != Kind::TimeOfDay && kind != Kind::Duration)
    NotYet(call.place, "`text` of " + Name(call.arguments[0]->type));
  return Strict(std::move(call), {Kind::Text});
}
// Each value as a program writes it.
Expr PlanText(const Value& value, std::vector<Expr> x) {
  switch (value.parts[0]->type.kind) {
    case Kind::Float: return x[0].Add(Lit(0.0)).Cast(quixote::Type::Utf8);  // There is one zero, and it has no minus.
    case Kind::Instant: return Shortest(x[0].Strftime("%Y-%m-%dT%H:%M:%S.%n")).Concat(LitUtf8("Z"));
    case Kind::TimeOfDay: return Shortest(x[0].Cast(quixote::Type::Timestamp(TimeUnit::Nano)).Strftime("%H:%M:%S.%n"));
    case Kind::Duration: {
      // In the largest unit of which it is a whole number.
      constexpr std::array<std::pair<int64_t, const char*>, 6> units{{{1, " ns"}, {1'000, " us"}, {1'000'000, " ms"}, {1'000'000'000, " s"}, {60'000'000'000, " min"}, {3'600'000'000'000, " h"}}};
      const auto zero = Lit(int64_t{0});
      auto text = LitUtf8("0 s");
      auto whole = x[0].Equal(zero);
      auto out = LitNull(quixote::Type::Utf8);
      for (const auto& [size, name] : units) {
        const auto number = x[0].IntDivide(Lit(size)).Cast(quixote::Type::Utf8).Concat(LitUtf8(name));
        out = size == 1 ? number : IfElse(x[0].Modulo(Lit(size)).Equal(zero), number, out);
      }
      return IfElse(whole, text, out);
    }
    default: return x[0].Cast(quixote::Type::Utf8);
  }
}

// Whole numbers of a number: `floor`, `ceil` and `round`.
ValuePtr CheckWhole(Called call) {
  NeedNumber(call, 0);
  if (call.arguments[0]->type.kind == Kind::Int) return std::move(call.arguments[0]);
  return Strict(std::move(call), {Kind::Int});
}
ValuePtr CheckRound(Called call) {
  if (call.arguments.size() == 1) return CheckWhole(std::move(call));
  NeedNumber(call, 0);
  const auto digits = Constant(call, 1, "how many digits stay after the point", false);
  if (digits < 0) Refuse(call.places[1], "the number of digits after the point is not below 0");
  // It is there, also if the type of the parameter allows that it is not.
  if (auto known = *call.arguments[1]; known.type.optional) known.type.optional = false, known.nodes = Value{}.nodes, call.arguments[1] = Make(std::move(known));
  const auto type = call.arguments[0]->type;
  // No float has more digits after the point than 1074.
  if (type.kind == Kind::Int || (type.kind == Kind::Decimal && digits >= type.scale) || digits >= 1074) return std::move(call.arguments[0]);
  return Strict(std::move(call), type);
}
Expr PlanRound(const Value& value, std::vector<Expr> x) {
  if (value.parts.size() == 1) return x[0].Round().Cast(kInt);
  const auto rounded = x[0].Round(static_cast<int32_t>(WholeNumber(value.parts[1]->text)));
  return value.type.kind == Kind::Decimal ? rounded.Cast(DecimalType(value.type)) : rounded;
}

ValuePtr CheckSign(Called call) {
  NeedNumber(call, 0);
  return Strict(std::move(call), {Kind::Int});
}
Expr PlanSign(const Value& value, std::vector<Expr> x) {
  const auto sign = x[0].Sign().Cast(kInt);
  // NaN is above 0.
  return value.parts[0]->type.kind == Kind::Float ? IfElse(x[0].Greater(Lit(0.0)), Lit(int64_t{1}), sign) : sign;
}

// a - b * floor(a / b), so it has the sign of b.
ValuePtr CheckMod(Called call) {
  NeedNumber(call, 0);
  NeedNumber(call, 1);
  const auto &a = call.arguments[0], &b = call.arguments[1];
  Type type{Kind::Int};
  if (a->type.kind == Kind::Float || b->type.kind == Kind::Float) {
    NoDecimal(call.arguments, call.place);
    type.kind = Kind::Float;
    for (std::size_t i = 0; i < 2; ++i) call.arguments[i] = ToFloat(std::move(call.arguments[i]), call.places[i]);
  } else if (a->type.kind == Kind::Decimal || b->type.kind == Kind::Decimal) {
    type = {Kind::Decimal, false, 38, std::max(a->type.scale, b->type.scale)};
    for (std::size_t i = 0; i < 2; ++i) call.arguments[i] = ToDecimal(std::move(call.arguments[i]), type, call.places[i]);
  }
  // Only a divisor that is written out is never 0.
  type.optional = !Written(*call.arguments[1]) || NearestFloat(call.arguments[1]->text) == 0;
  return Strict(std::move(call), type);
}
Expr PlanMod(const Value& value, std::vector<Expr> x) {
  const auto& by = *value.parts[1];
  const auto zero = value.type.kind == Kind::Float ? Lit(0.0) : value.type.kind == Kind::Int ? Lit(int64_t{0}) : LitDecimal("0").Cast(DecimalType(value.type));
  if (value.type.kind == Kind::Int && Written(by) && WholeNumber(by.text) > 0 && WholeNumber(by.text) < int64_t{1} << 62) return x[0].Modulo(x[1]).Add(x[1]).Modulo(x[1]);
  const auto divisor = NullIf(x[1], zero);
  const auto rest = x[0].Modulo(divisor);  // It has the sign of the first number.
  const auto same = rest.Equal(zero).Or(rest.Less(zero).Equal(divisor.Less(zero)));
  auto result = IfElse(same, rest, rest.Add(divisor));
  return value.type.kind == Kind::Decimal ? result.Cast(DecimalType(value.type)) : result;
}

// Of a float, and missing where there is no value.
ValuePtr CheckRoot(Called call) {
  NeedNumber(call, 0);
  call.arguments[0] = ToFloat(std::move(call.arguments[0]), call.places[0]);
  return Strict(std::move(call), {Kind::Float, true});
}
ValuePtr CheckExp(Called call) {
  NeedNumber(call, 0);
  call.arguments[0] = ToFloat(std::move(call.arguments[0]), call.places[0]);
  return Strict(std::move(call), {Kind::Float});
}

template <Kind result, std::size_t numbers_from = std::size_t(-1)>
ValuePtr CheckTexts(Called call) {
  for (std::size_t i = 0; i < call.arguments.size(); ++i) Need(call, i, i < numbers_from ? Kind::Text : Kind::Int);
  return Strict(std::move(call), {result});
}
// As many characters, or none below 0.
Expr Count(const Value& value, const Expr& count) {
  if (Written(value)) return Lit(std::max(WholeNumber(value.text), int64_t{0}));
  return IfElse(count.Less(Lit(int64_t{0})), Lit(int64_t{0}), count);
}
// Places count from 1, and those outside of the text are left out. So a part that begins before the text is shorter.
Expr PlanSubstring(const Value& value, std::vector<Expr> x) {
  constexpr auto kLeast = std::numeric_limits<int64_t>::min() + 1;  // So that one can be taken away.
  const auto &from = *value.parts[1], &count = *value.parts[2];
  if (Written(from) && Written(count)) {
    const auto first = std::max(WholeNumber(from.text), kLeast), length = std::max(WholeNumber(count.text), int64_t{0});
    return x[0].Substr(std::max(first, int64_t{1}), first < 1 ? std::max(first + length - 1, int64_t{0}) : length);
  }
  const auto one = Lit(int64_t{1}), zero = Lit(int64_t{0});
  const auto length = Count(count, x[2]), before = x[1].Less(one);
  const auto last = IfElse(x[1].Less(Lit(kLeast)), Lit(kLeast), x[1]).Add(length).Subtract(one);
  return x[0].Substr(IfElse(before, one, x[1]), IfElse(before, IfElse(last.Less(zero), zero, last), length));
}
Expr PlanConcat(const Value&, std::vector<Expr> x) {
  auto all = std::move(x[0]);
  for (std::size_t i = 1; i < x.size(); ++i) all = all.Concat(std::move(x[i]));
  return all;
}
// The characters that Unicode calls white space.
constexpr std::string_view kWhite = "\t\n\v\f\r\x1c\x1d\x1e\x1f \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000";

ValuePtr CheckAbs(Called call) {
  NeedNumber(call, 0);
  const auto type = call.arguments[0]->type;
  return Strict(std::move(call), type);
}

// Of the values that are there. So it is missing only if all are.
ValuePtr CheckExtreme(Called call) {
  call.arguments = InOneType(std::move(call.arguments), call.place);
  const auto type = call.arguments[0]->type.With(std::ranges::all_of(call.arguments, [](const auto& argument) { return argument->type.optional; }));
  return Make({.op = Value::Op::Function, .type = type, .text = call.name, .parts = std::move(call.arguments)});
}

constexpr int64_t kDay = 86'400'000'000'000;

// The zone of an argument, which is a text that is written out.
const std::string& Zone(Called& call, std::size_t place) {
  auto& zone = call.arguments[place];
  Need(call, place, Kind::Text);
  if (!Written(*zone)) Refuse(call.places[place], "a time zone is the same for all rows", "write its name here, or in a `let` of the program");
  zone = Literal(Kind::Text, ZoneName(zone->text, call.places[place]));
  return zone->text;
}
// A date can be one of any zone, or of the one that the call names.
void SameZone(const Called& call, std::size_t place, const std::string& zone) {
  Need(call, place, Kind::Date);
  const auto& own = call.arguments[place]->type.zone;
  if (!own.empty() && own != zone) Refuse(call.places[place], "this is a day in " + own + ", and not in " + zone, "`date(d)` is d without its time zone");
}

// The unit of a period of one day, week, month, quarter or year.
std::optional<std::string_view> Unit(const std::string& period) {
  constexpr std::array<std::pair<std::string_view, std::string_view>, 5> units{{{"0 1", "day"}, {"0 7", "week"}, {"1 0", "month"}, {"3 0", "quarter"}, {"12 0", "year"}}};
  const auto at = std::ranges::find(units, period, &std::pair<std::string_view, std::string_view>::first);
  return at == units.end() ? std::nullopt : std::optional(at->second);
}

const auto kMoment = quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
constexpr auto kOtherYears = "a time zone is known for the years 1970 to 2199";

// Whether it is true, or missing because a value in it is.
Expr NotFalse(Expr condition) { return detail::ExprAccess::IsDistinctFrom(std::move(condition), Lit(false), false); }
// A day from the first to the last one, or missing. The distance from the middle of both needs the day only once, so the plan of dates
// that are made of dates stays small.
Expr DayWithin(const Expr& day, int64_t first, int64_t last, const char* message) {
  const auto twice = day.DateDiffDays(Lit(std::chrono::sys_days())).Multiply(Lit(int64_t{2})).Subtract(Lit(first + last)).Abs();
  return Checked(NotFalse(twice.LessEqual(Lit(last - first))), message, day, quixote::Type::Date32);
}
// The rules of the zones are used for these years. `from` and `to` are the limits, in nanoseconds.
Expr LocalTime(const Expr& at, const std::string& zone, int64_t from = kFirstZoneDay * kDay, int64_t to = kEndOfZoneDays * kDay) {
  const auto known = Checked(NotFalse(at.GreaterEqual(LitTicks(from, kMoment)).And(at.Less(LitTicks(to, kMoment)))), kOtherYears, at, kMoment);
  return detail::ExprAccess::AtTimeZone(known, zone);
}
// The first moment in the zone whose local time is not earlier.
Expr Moment(Expr local, const std::string& zone) {
  return detail::ExprAccess::InstantOf(std::move(local), zone, detail::InstantRule::First).Cast(kMoment);
}

ValuePtr CheckFloor(Called call) {
  const auto kind = call.arguments[0]->type.kind;
  if (call.arguments.size() == 1) {
    if (kind == Kind::Instant) Refuse(call.place, "`floor` of an instant needs a length", "write for example `floor(ts, 5 min)`");
    if (kind == Kind::Date) Refuse(call.place, "`floor` of a date needs a period", "write for example `floor(d, 1 month)`");
    return CheckWhole(std::move(call));
  }
  if (Number(kind)) Refuse(call.places[1], "`floor` of a number takes nothing else", "write `floor(x / n) * n` for the last multiple of n");
  const auto& by = *call.arguments[1];
  if (by.type.kind == Kind::Period) {
    if (!Written(by)) Refuse(call.places[1], "the period is the same for all rows", "write it out, as in `floor(d, 1 month)`");
    if (!Unit(by.text)) Refuse(call.places[1], "only a day, a week, a month, a quarter and a year have a beginning in the calendar", "write for example `floor(d, 1 month)`");
    if (kind == Kind::Instant && call.arguments.size() == 2)
      Refuse(call.place, "where a day begins depends on the time zone", "write `floor(ts, 1 day, \"America/New_York\")`, or `floor(ts, 24 h)` for whole days since 1970");
    if (call.arguments.size() == 3) {
      Need(call, 0, Kind::Instant);
      (void)Zone(call, 2);
      return Strict(std::move(call), {Kind::Instant});
    }
    Need(call, 0, Kind::Date);
    const auto type = call.arguments[0]->type;
    return Strict(std::move(call), type);
  }
  if (call.arguments.size() == 3) Refuse(call.places[2], "`floor` takes a time zone only with a day, a week, a month, a quarter or a year", "write for example `floor(ts, 1 day, \"America/New_York\")`");
  Need(call, 0, Kind::Instant);
  Need(call, 1, Kind::Duration);
  const auto& width = *call.arguments[1];
  if (width.op != Value::Op::Literal && width.op != Value::Op::Given) Refuse(call.places[1], "the width is the same for all rows", "write it out, as in `floor(ts, 5 min)`, or use a `let` or a parameter of the program");
  if (width.text[0] == '-' || width.text == "0") Refuse(call.places[1], "the width has to be more than 0");
  return Strict(std::move(call), {Kind::Instant});
}

// The last whole multiple of the width since 1970 that is not after the time.
Expr PlanFloor(const Value& value, std::vector<Expr> parts) {
  if (parts.size() == 1) return parts[0].Floor().Cast(kInt);
  if (const auto& by = *value.parts[1]; by.type.kind == Kind::Period) {
    const std::string unit(*Unit(by.text));
    if (parts.size() == 2) return parts[0].DateTrunc(unit);
    // The period begins in these years, too. Of all periods only a week can begin in another year than 1970 or 2200 does.
    const auto& zone = value.parts[2]->text;
    const auto whole = [&](int64_t day) { return BeginningOfDay(zone, unit == "week" ? day + (11 - day % 7) % 7 : day); };
    const auto from = std::max(kFirstZoneDay * kDay, whole(kFirstZoneDay)), to = std::min(kEndOfZoneDays * kDay, whole(kEndOfZoneDays));
    return Moment(LocalTime(parts[0], zone, from, to).DateTrunc(unit), zone);
  }
  const auto width = std::stoll(value.parts[1]->text);
  // The engine counts from a Monday in 2000, which is the same if a day is a multiple.
  if (kDay % width == 0 && width % 1000 == 0) return parts[0].TimeBucket(width / 1000, "microsecond");
  const auto ticks = parts[0].Cast(quixote::Type::Int64);
  const auto over = ticks.Modulo(Lit(int64_t{width}));  // It has the sign of the time.
  return ticks.Subtract(IfElse(over.Less(Lit(int64_t{0})), over.Add(Lit(int64_t{width})), over)).Cast(quixote::Type::Timestamp(TimeUnit::Nano, "UTC"));
}

// A part of a day, such as its year.
ValuePtr CheckPartOfDay(Called call) {
  if (call.arguments[0]->type.kind == Kind::Instant)
    Refuse(call.place, "the " + call.name + " of an instant depends on the time zone", "write for example `" + call.name + "(date(ts, \"America/New_York\"))`");
  Need(call, 0, Kind::Date);
  return Strict(std::move(call), {Kind::Int});
}
// The day of a moment in some place, or a day without its place.
ValuePtr CheckDate(Called call) {
  if (call.arguments.size() == 1) {
    if (call.arguments[0]->type.kind == Kind::Instant) Refuse(call.place, "the date of an instant depends on the time zone", "write for example `date(ts, \"America/New_York\")`");
    Need(call, 0, Kind::Date);
    return WithType(call.arguments[0], {Kind::Date, call.arguments[0]->type.optional});
  }
  Need(call, 0, Kind::Instant);
  const auto zone = Zone(call, 1);
  return Strict(std::move(call), {Kind::Date, false, 0, 0, zone});
}
ValuePtr CheckTimeOfDay(Called call) {
  if (call.arguments.size() == 1) Refuse(call.place, "the time of day depends on the time zone", "write for example `time_of_day(ts, \"America/New_York\")`");
  Need(call, 0, Kind::Instant);
  (void)Zone(call, 1);
  return Strict(std::move(call), {Kind::TimeOfDay});
}
ValuePtr CheckMoment(Called call) {
  const auto last = call.arguments.size() - 1;
  SameZone(call, 0, Zone(call, last));
  if (last == 2) Need(call, 1, Kind::TimeOfDay);
  return Strict(std::move(call), {Kind::Instant});
}
Expr PlanMoment(const Value& value, std::vector<Expr> x) {
  auto local = DayWithin(x[0], kFirstZoneDay, kEndOfZoneDays - 1, kOtherYears).Cast(quixote::Type::Timestamp(TimeUnit::Nano));
  if (x.size() == 3) local = local.Cast(kInt).Add(x[1]).Cast(quixote::Type::Timestamp(TimeUnit::Nano));
  return Moment(std::move(local), value.parts.back()->text);
}

// In the order of their names.
constexpr auto kMany = std::size_t(-1);
constexpr std::array kTable{
    Function{"abs", 1, 1, "abs(x)", CheckAbs, [](const Value&, std::vector<Expr> x) { return x[0].Abs(); }},
    Function{"ceil", 1, 1, "ceil(x)", CheckWhole, [](const Value&, std::vector<Expr> x) { return x[0].Ceil().Cast(kInt); }},
    Function{"concat", 1, kMany, "concat(first, \" \", last)", CheckTexts<Kind::Text>, PlanConcat},
    Function{"contains", 2, 2, "contains(name, \"a\")", CheckTexts<Kind::Bool>, [](const Value&, std::vector<Expr> x) { return detail::ExprAccess::FindText(x[0], x[1], detail::TextPlace::Anywhere); }},
    Function{"date", 1, 2, "date(ts, \"America/New_York\")", CheckDate, [](const Value& value, std::vector<Expr> x) { return LocalTime(x[0], value.parts[1]->text).Cast(quixote::Type::Date32); }},
    Function{"day", 1, 1, "day(d)", CheckPartOfDay, [](const Value&, std::vector<Expr> x) { return x[0].Day(); }},
    Function{"decimal", 3, 3, "decimal(x, 9, 2)", CheckDecimal, PlanDecimal},
    Function{"ends_with", 2, 2, "ends_with(name, \"a\")", CheckTexts<Kind::Bool>, [](const Value&, std::vector<Expr> x) { return detail::ExprAccess::FindText(x[0], x[1], detail::TextPlace::End); }},
    Function{"exp", 1, 1, "exp(x)", CheckExp, [](const Value&, std::vector<Expr> x) { return x[0].Exp(); }},
    Function{"float", 1, 1, "float(x)", CheckFloat, PlanFloat},
    Function{"floor", 1, 3, "floor(ts, 5 min)", CheckFloor, PlanFloor},
    Function{"greatest", 2, kMany, "greatest(x, y)", CheckExtreme, [](const Value&, std::vector<Expr> x) { return Greatest(std::move(x)); }},
    Function{"instant", 3, 3, "instant(d, 09:30, \"America/New_York\")", CheckMoment, PlanMoment},
    Function{"int", 1, 1, "int(x)", CheckInt, PlanInt},
    Function{"least", 2, kMany, "least(x, y)", CheckExtreme, [](const Value&, std::vector<Expr> x) { return Least(std::move(x)); }},
    Function{"left", 2, 2, "left(name, 3)", CheckTexts<Kind::Text, 1>, [](const Value& value, std::vector<Expr> x) { return x[0].Left(Count(*value.parts[1], x[1])); }},
    Function{"length", 1, 1, "length(name)", CheckTexts<Kind::Int>, [](const Value&, std::vector<Expr> x) { return x[0].Length(); }},
    Function{"ln", 1, 1, "ln(x)", CheckRoot, [](const Value&, std::vector<Expr> x) { return AboveZero(x[0]).Ln(); }},
    Function{"log10", 1, 1, "log10(x)", CheckRoot, [](const Value&, std::vector<Expr> x) { return AboveZero(x[0]).Log10(); }},
    Function{"lower", 1, 1, "lower(name)", CheckTexts<Kind::Text>, [](const Value&, std::vector<Expr> x) { return x[0].Lower(); }},
    Function{"midnight", 2, 2, "midnight(d, \"America/New_York\")", CheckMoment, PlanMoment},
    Function{"mod", 2, 2, "mod(n, 10)", CheckMod, PlanMod},
    Function{"month", 1, 1, "month(d)", CheckPartOfDay, [](const Value&, std::vector<Expr> x) { return x[0].Month(); }},
    Function{"quarter", 1, 1, "quarter(d)", CheckPartOfDay, [](const Value&, std::vector<Expr> x) { return x[0].Quarter(); }},
    Function{"replace", 3, 3, "replace(name, \"a\", \"b\")", CheckTexts<Kind::Text>, [](const Value&, std::vector<Expr> x) { return detail::ExprAccess::Replace(x[0], x[1], x[2]); }},
    Function{"right", 2, 2, "right(name, 3)", CheckTexts<Kind::Text, 1>, [](const Value& value, std::vector<Expr> x) { return x[0].Right(Count(*value.parts[1], x[1])); }},
    Function{"round", 1, 2, "round(x, 2)", CheckRound, PlanRound},
    Function{"sign", 1, 1, "sign(x)", CheckSign, PlanSign},
    Function{"sqrt", 1, 1, "sqrt(x)", CheckRoot, [](const Value&, std::vector<Expr> x) { return NotNegative(x[0]).Sqrt(); }},
    Function{"starts_with", 2, 2, "starts_with(name, \"a\")", CheckTexts<Kind::Bool>, [](const Value&, std::vector<Expr> x) { return detail::ExprAccess::FindText(x[0], x[1], detail::TextPlace::Begin); }},
    Function{"substring", 3, 3, "substring(name, 2, 3)", CheckTexts<Kind::Text, 1>, PlanSubstring},
    Function{"text", 1, 1, "text(x)", CheckText, PlanText},
    Function{"time_of_day", 1, 2, "time_of_day(ts, \"America/New_York\")", CheckTimeOfDay, [](const Value& value, std::vector<Expr> x) {
      const auto day = Lit(kDay);
      return LocalTime(x[0], value.parts[1]->text).Cast(kInt).Modulo(day).Add(day).Modulo(day);
    }},
    Function{"trim", 1, 1, "trim(name)", CheckTexts<Kind::Text>, [](const Value&, std::vector<Expr> x) { return x[0].Trim(LitUtf8(std::string(kWhite))); }},
    Function{"upper", 1, 1, "upper(name)", CheckTexts<Kind::Text>, [](const Value&, std::vector<Expr> x) { return x[0].Upper(); }},
    Function{"weekday", 1, 1, "weekday(d)", CheckPartOfDay, [](const Value&, std::vector<Expr> x) { return x[0].IsoDayOfWeek(); }},
    Function{"year", 1, 1, "year(d)", CheckPartOfDay, [](const Value&, std::vector<Expr> x) { return x[0].Year(); }},
};
static_assert(std::ranges::is_sorted(kTable, {}, &Function::name));
static_assert(std::ranges::all_of(kTable, [](const auto& f) { return words::Has(words::kFunctions, f.name); }), "a function is missing in words.h");
}  // namespace

Expr PlanPower(const Value& value, const Expr& base, const Expr& exponent) {
  const auto zero = Lit(0.0);
  if (Written(*value.parts[1])) {
    const auto number = NearestFloat(value.parts[1]->text);
    const bool whole = number == std::trunc(number);
    const auto known = whole ? (number < 0 ? NullIf(base, zero) : base) : number < 0 ? AboveZero(base) : NotNegative(base);
    return known.Power(exponent);
  }
  const auto none = base.Less(zero).And(exponent.NotEqual(exponent.Trunc())).Or(base.Equal(zero).And(exponent.Less(zero)));
  return IfElse(none, LitNull(quixote::Type::Float64), base.Power(exponent));
}

Expr AddDays(const Expr& day, const std::string& period, int sign) {
  const auto [months, days] = MonthsAndDays(period);
  const auto moved = months ? day.DateAddInterval("month", Lit(sign * months)) : day.DateAddInterval("day", Lit(sign * days));
  return DayWithin(moved, detail::DaysFromCivil(int64_t{1}, 1, 1), detail::DaysFromCivil(int64_t{9999}, 12, 31), "the calendar has the years 1 to 9999, and this day lies outside of them");
}

Expr LastEndedDay(const Expr& at, const std::string& zone) {
  const auto day = LocalTime(at, zone).Cast(quixote::Type::Date32);
  auto last = day.DateAddDays(Lit(int64_t{-1}));
  if (LengthsOfDays(zone).back) {
    // The day before can come back after this moment. The one before that has ended.
    const auto end = detail::ExprAccess::InstantOf(day.Cast(quixote::Type::Timestamp(TimeUnit::Nano)), zone, detail::InstantRule::Over).Cast(kMoment);
    last = IfElse(end.LessEqual(at), last, day.DateAddDays(Lit(int64_t{-2})));
  }
  // A moment can lie before all days, such as one that stands for none, less the delay of the table. In other years than those of the
  // rules a day counts when it has ended everywhere, so it can be known late, but not too early.
  const auto everywhere = detail::ExprAccess::AtTimeZone(at, "UTC").Cast(quixote::Type::Date32).DateAddDays(Lit(int64_t{-2}));
  return IfElse(at.GreaterEqual(LitTicks(kFirstZoneDay * kDay, kMoment)).And(at.Less(LitTicks(kEndOfZoneDays * kDay, kMoment))), last, everywhere);
}

Expr LastEndedPeriod(const Expr& at, const Period& period, bool moments) {
  // The next day has not ended, so neither has its period.
  const auto next = LastEndedDay(at, period.zone).DateAddDays(Lit(int64_t{1})).DateTrunc(std::string(*Unit(period.length)));
  if (!moments) return next.DateAddDays(Lit(int64_t{-1}));
  const auto before = Moment(next.Cast(quixote::Type::Timestamp(TimeUnit::Nano)), period.zone).Cast(quixote::Type::Int64).Subtract(Lit(int64_t{1})).Cast(kMoment);
  // `floor` gives no beginning that is so early. Its local time would not fit for the first years that there are.
  return IfElse(at.Less(LitTicks(kFirstZoneDay * kDay, kMoment)), LitNull(kMoment), before);
}

const Function* FindFunction(std::string_view name) {
  const auto at = std::ranges::lower_bound(kTable, name, {}, &Function::name);
  return at != kTable.end() && at->name == name ? &*at : nullptr;
}
}  // namespace quixote::sancho
