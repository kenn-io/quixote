// SPDX-License-Identifier: MIT
#include "sancho/values.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <optional>
#include <system_error>
#include <utility>

#include "decimal.h"
#include "time_zone.h"

namespace quixote::sancho {
using Op = Value::Op;

bool Number(Kind kind) { return kind == Kind::Int || kind == Kind::Float || kind == Kind::Decimal; }

ValuePtr Make(Value value) {
  for (const auto& part : value.parts) value.nodes += part->nodes;
  return std::make_shared<const Value>(std::move(value));
}

std::pair<int64_t, int64_t> MonthsAndDays(const std::string& period) {
  int64_t months = 0, days = 0;
  const auto space = std::from_chars(period.data(), period.data() + period.size(), months).ptr;
  std::from_chars(space + 1, period.data() + period.size(), days);
  return {months, days};
}
int64_t DaysAfterFirst(const std::string& period) {
  const auto [months, days] = MonthsAndDays(period);
  return (months == 12 ? 366 : months == 3 ? 92 : months == 1 ? 31 : days) - 1;
}
int64_t LeastDaysAfterFirst(const std::string& period) {
  const auto [months, days] = MonthsAndDays(period);
  return (months == 12 ? 365 : months == 3 ? 90 : months == 1 ? 28 : days) - 1;
}

Period PeriodOf(const Value& value) { return {value.parts[1]->text, value.parts.size() == 3 ? value.parts[2]->text : value.type.zone}; }

bool Divides(const Period& part, const Period& whole) {
  const auto [months, days] = MonthsAndDays(part.length);
  const auto [all_months, all_days] = MonthsAndDays(whole.length);
  return part.zone == whole.zone && (days == 1 || (months ? all_months && all_months % months == 0 : all_days && all_days % days == 0));
}

std::string ZoneName(const std::string& name, Place place) {
  if (const auto spelled = detail::TimeZone::Spelled(name); !spelled.empty()) return std::string(spelled);
  const auto similar = detail::TimeZone::Similar(name);
  Refuse(place, "there is no time zone '" + name + "'", similar.empty() ? "write a name of the IANA database, such as \"Europe/Paris\"" : "did you mean \"" + std::string(similar) + "\"?");
}

ValuePtr WithType(const ValuePtr& value, Type type) {
  auto out = *value;
  out.type = std::move(type);
  return std::make_shared<const Value>(std::move(out));
}

ValuePtr Literal(Kind kind, std::string text) { return Make({.op = Op::Literal, .type = {kind, false}, .text = std::move(text)}); }

ValuePtr Float(std::string text, Place place) {
  if (std::isinf(NearestFloat(text))) Refuse(place, "this number does not fit a float", "the largest one is about 1.8e308");
  return Literal(Kind::Float, std::move(text));
}

ValuePtr WholeNumber(std::string text, Place place) {
  int64_t value;
  const auto* end = text.data() + text.size();
  if (const auto [rest, error] = std::from_chars(text.data(), end, value); error != std::errc{} || rest != end)
    Refuse(place, "this number does not fit an int", "an int has at most 64 bits");
  return Literal(Kind::Int, std::move(text));
}

namespace {
// A number such as 12.50, which has 4 digits and 2 of them after the point.
ValuePtr WithPoint(std::string text) {
  const auto point = text.find('.');
  const auto scale = static_cast<int>(text.size() - point - 1);
  const auto digits = static_cast<int>(std::ranges::count_if(text.substr(std::min(text.find_first_not_of("-0."), text.size())), [](char c) { return c != '.'; }));
  return Make({.op = Op::Literal, .type = {Kind::Decimal, false, std::max({digits, scale, 1}), scale}, .text = std::move(text)});
}
}  // namespace

ValuePtr WithPoint(std::string text, Place place) {
  auto value = WithPoint(std::move(text));
  if (value->type.precision > 38) Refuse(place, "a decimal has at most 38 digits", "a float is written with an exponent, as in `1.5e0`");
  return value;
}

// The digits that an int needs as a decimal. One that is written out needs only its own.
Type Exact(const Type& type) { return type.kind == Kind::Decimal ? type : Type{Kind::Decimal, type.optional, 19, 0}; }
Type Exact(const Value& value) {
  if (value.type.kind != Kind::Int || value.op != Op::Literal) return Exact(value.type);
  const auto digits = value.text.size() - (value.text[0] == '-');
  return {Kind::Decimal, false, static_cast<int>(digits), 0};
}

ValuePtr ToDecimal(ValuePtr value, Type type, Place place) {
  type.optional = value->type.optional;
  if (value->op == Op::Literal || value->op == Op::Missing) return Make({.op = value->op, .type = type, .text = value->text});
  if (value->type.kind == Kind::Decimal && value->type.precision == type.precision && value->type.scale == type.scale) return value;
  return Make({.op = Op::ToDecimal, .type = type, .parts = {std::move(value)}, .place = place});
}

ValuePtr ToFloat(ValuePtr value, Place place) {
  if (value->type.kind == Kind::Float) return value;
  if (value->op == Op::Literal) return Float(value->text, place);
  if (value->op == Op::Missing) return Make({.op = Op::Missing, .type = {Kind::Float, true}});
  const Type type{Kind::Float, value->type.optional};
  return Make({.op = Op::ToFloat, .type = type, .parts = {std::move(value)}});
}

namespace {
// A number without an exponent as so many units of 10^-scale. Nothing if they are too many.
std::optional<detail::Int128> Units(const Value& literal, int scale) {
  detail::Int128 units = 0;
  for (const char c : literal.text)
    if (c >= '0' && c <= '9') units = units * 10 + (c - '0');  // At most 38 digits.
  const auto point = literal.text.find('.');  // A whole number that became a decimal has none.
  const auto after = point == std::string::npos ? 0 : static_cast<int>(literal.text.size() - point - 1);
  for (int more = scale - after; more > 0; --more)
    if (__builtin_mul_overflow(units, detail::Int128{10}, &units)) return {};
  return literal.text[0] == '-' ? -units : units;
}

// Exact arithmetic on decimals, or on a decimal and a whole number, that are written out. Nothing if the result has too many digits.
std::optional<std::string> OfDecimals(const Value& value) {
  const auto& a = *value.parts[0];
  const auto& b = *value.parts.back();
  const bool product = value.op == Op::Multiply;
  const int scale = product ? a.type.scale + b.type.scale : std::max(a.type.scale, b.type.scale);
  const auto left = value.op == Op::Minus ? 0 : Units(a, product ? a.type.scale : scale), right = Units(b, product ? b.type.scale : scale);
  detail::Int128 units = 0;
  if (scale > 38 || !left || !right || (product ? __builtin_mul_overflow(*left, *right, &units) : value.op == Op::Add ? __builtin_add_overflow(*left, *right, &units) : __builtin_sub_overflow(*left, *right, &units))) return {};
  const auto most = detail::DecimalPower(38);
  return units > -most && units < most ? std::optional(detail::DecimalString(units, scale)) : std::nullopt;
}
}  // namespace

// Arithmetic on numbers that are written out is a number that is written out, such as the 3600 in `seconds / (60 * 60)`, which is
// not 0. One without a result stays as it is, and is an error for the rows that ask for it. A whole number or a length of time that is
// made from a parameter is like one that is given, as in `ts - minutes * 1 min`.
ValuePtr Calculated(Value value) {
  const bool given = (value.type.kind == Kind::Int || value.type.kind == Kind::Duration) && std::ranges::any_of(value.parts, [](const auto& part) { return part->op == Op::Given; });
  if (!std::ranges::all_of(value.parts, [&](const auto& part) { return part->op == Op::Literal || (given && part->op == Op::Given); })) return Make(std::move(value));
  if (value.type.kind == Kind::Instant || value.type.kind == Kind::Date) return Make(std::move(value));
  if (value.type.kind == Kind::Decimal) {
    auto text = OfDecimals(value);
    return text ? WithPoint(*std::move(text)) : Make(std::move(value));
  }
  if (std::ranges::any_of(value.parts, [](const auto& part) { return part->type.kind == Kind::Decimal; })) return Make(std::move(value));  // A quotient.
  if (value.type.kind == Kind::Int || value.type.kind == Kind::Duration) {
    const auto number = [&](std::size_t i) {
      int64_t out = 0;
      const auto& text = value.parts[i]->text;
      std::from_chars(text.data(), text.data() + text.size(), out);
      return out;
    };
    int64_t result = 0;
    const bool wrong = value.op == Op::Minus ? __builtin_sub_overflow(int64_t{0}, number(0), &result) :
                       value.op == Op::Add ? __builtin_add_overflow(number(0), number(1), &result) :
                       value.op == Op::Subtract ? __builtin_sub_overflow(number(0), number(1), &result) : __builtin_mul_overflow(number(0), number(1), &result);
    if (wrong) return Make(std::move(value));
    return given ? Make({.op = Op::Given, .type = value.type, .text = std::to_string(result)}) : Literal(value.type.kind, std::to_string(result));
  }
  const auto number = [&](std::size_t i) { return NearestFloat(value.parts[i]->text); };
  const double result = value.op == Op::Minus ? -number(0) : value.op == Op::Add ? number(0) + number(1) : value.op == Op::Subtract ? number(0) - number(1) :
                        value.op == Op::Multiply ? number(0) * number(1) : number(1) == 0 ? HUGE_VAL : number(0) / number(1);
  if (!std::isfinite(result)) return Make(std::move(value));
  std::array<char, 32> text;
  return Literal(Kind::Float, std::string(text.data(), std::to_chars(text.data(), text.data() + text.size(), result).ptr));
}

constexpr auto kWhichFloat = "write `float(x)` for the one that is no float";

// A float beside a decimal of a column: neither has all values of the other. A decimal that is written out takes the type of the float.
void NoDecimal(const std::vector<ValuePtr>& values, Place place) {
  for (const auto& value : values)
    if (value->type.kind == Kind::Decimal && value->op != Op::Literal) Refuse(place, "a decimal and a float have no exact result together", "write `float(x)` for the decimal. A number in the program is a float with an `e`, as in `1.0e0`");
}

// Values of which one is chosen, or that are compared: all in the type that they have in common.
std::vector<ValuePtr> InOneType(std::vector<ValuePtr> values, Place place, const std::string& wrong) {
  std::optional<Kind> common;
  for (const auto& value : values) {
    const auto kind = value->type.kind;
    if (kind == Kind::Missing || kind == common) continue;
    if (!common) common = kind;
    else if (!Number(kind) || !Number(*common))
      Refuse(place, Name(*common) + " and " + Name(kind) + wrong, (kind == Kind::Instant && *common == Kind::Text) || (kind == Kind::Text && *common == Kind::Instant) ? "times stand without quotes" : "");
    else if (kind == Kind::Float || *common == Kind::Float) common = Kind::Float;
    else common = Kind::Decimal;
  }
  if (!common) Refuse(place, "nothing here says of which type this is", "write a value beside `missing`");
  if (common == Kind::Period) Refuse(place, "a number of days or months stands only beside a date", "write `date + 1 month`");
  if (common == Kind::Date) {
    // A day without a zone is one of any place, and then so is the result.
    std::string zone;
    bool plain = false;
    for (const auto& value : values) {
      const auto& own = value->type.zone;
      if (value->type.kind == Kind::Missing) continue;
      if (own.empty()) plain = true;
      else if (zone.empty()) zone = own;
      else if (own != zone) Refuse(place, "a day in " + zone + " and a day in " + own + " are not the same time", "`date(d)` is d without its time zone");
    }
    if (plain) zone.clear();
    for (auto& value : values) {
      const Type type{Kind::Date, value->type.optional, 0, 0, zone};
      if (value->type.kind == Kind::Missing) value = Make({.op = Op::Missing, .type = type.With(true)});
      else if (value->type.zone != zone) value = WithType(value, type);
    }
    return values;
  }
  Type exact{Kind::Decimal};
  if (common == Kind::Float) NoDecimal(values, place);
  if (common == Kind::Decimal) {
    int before = 0;
    for (const auto& value : values) {
      if (value->type.kind == Kind::Missing) continue;
      const auto type = Exact(*value);
      exact.scale = std::max(exact.scale, type.scale);
      before = std::max(before, type.precision - type.scale);
    }
    // A sum has 38 digits, but hardly a value that needs them. One that does is an error of its row.
    exact.precision = std::clamp(before + exact.scale, 1, 38);
  }
  for (auto& value : values) {
    if (common == Kind::Float) value = ToFloat(std::move(value), place);
    else if (common == Kind::Decimal) value = value->type.kind == Kind::Missing ? Make({.op = Op::Missing, .type = exact.With(true)}) : ToDecimal(std::move(value), exact, place);
    else if (value->type.kind == Kind::Missing) value = Make({.op = Op::Missing, .type = {*common, true}});
  }
  return values;
}

// Values that are compared with the first one, each in a type in which that asks for what it says.
std::vector<ValuePtr> Comparable(std::vector<ValuePtr> values, Place place) {
  // What is written out takes the type of the column beside it. A column does not, because not every int is a float.
  const auto has = [&](Kind k) { return std::ranges::any_of(values, [&](const auto& value) { return value->type.kind == k && (k == Kind::Float || value->op != Op::Literal); }); };
  if (has(Kind::Float) && has(Kind::Int)) Refuse(place, "an int is compared with a float, and not every int is one", kWhichFloat);
  return InOneType(std::move(values), place, " cannot be compared");
}

ValuePtr Compare(Op op, ValuePtr left, ValuePtr right, Place place) {
  if (left->type.kind == Kind::Missing || right->type.kind == Kind::Missing) Refuse(place, "nothing equals missing", "ask `is missing` or `is present`");
  auto sides = Comparable({std::move(left), std::move(right)}, place);
  const Type type{Kind::Bool, sides[0]->type.optional || sides[1]->type.optional};
  return Make({.op = op, .type = type, .parts = std::move(sides)});
}
}  // namespace quixote::sancho
