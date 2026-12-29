// SPDX-License-Identifier: MIT
#include "sancho/functions.h"

#include <algorithm>
#include <array>
#include <functional>
#include <string>
#include <utility>

#include "sancho/words.h"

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
ValuePtr CheckFloat(Called call) {
  if (call.arguments[0]->type.kind == Kind::Text) NotYet(call.place, "`float` of a text");
  NeedNumber(call, 0);
  return ToFloat(std::move(call.arguments[0]), call.places[0]);
}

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

ValuePtr CheckFloor(Called call) {
  if (call.arguments.size() == 1 || Number(call.arguments[0]->type.kind)) NotYet(call.place, "`floor` of a number");
  Need(call, 0, Kind::Instant);
  Need(call, 1, Kind::Duration);
  const auto& width = *call.arguments[1];
  if (width.op != Value::Op::Literal && width.op != Value::Op::Given) Refuse(call.places[1], "the width is the same for all rows", "write it out, as in `floor(ts, 5 min)`, or use a `let` or a parameter of the program");
  if (width.text[0] == '-' || width.text == "0") Refuse(call.places[1], "the width has to be more than 0");
  return Strict(std::move(call), {Kind::Instant});
}

// The last whole multiple of the width since 1970 that is not after the time.
Expr PlanFloor(const Value& value, std::vector<Expr> parts) {
  constexpr int64_t kDay = 86'400'000'000'000;
  const auto width = std::stoll(value.parts[1]->text);
  // The engine counts from a Monday in 2000, which is the same if a day is a multiple.
  if (kDay % width == 0 && width % 1000 == 0) return parts[0].TimeBucket(width / 1000, "microsecond");
  const auto ticks = parts[0].Cast(quixote::Type::Int64);
  const auto over = ticks.Modulo(Lit(int64_t{width}));  // It has the sign of the time.
  return ticks.Subtract(IfElse(over.Less(Lit(int64_t{0})), over.Add(Lit(int64_t{width})), over)).Cast(quixote::Type::Timestamp(TimeUnit::Nano, "UTC"));
}

// In the order of their names.
constexpr std::array kTable{
    Function{"abs", 1, 1, "abs(x)", CheckAbs, [](const Value&, std::vector<Expr> x) { return x[0].Abs(); }},
    Function{"float", 1, 1, "float(x)", CheckFloat},
    Function{"floor", 1, 2, "floor(ts, 5 min)", CheckFloor, PlanFloor},
    Function{"greatest", 2, std::size_t(-1), "greatest(x, y)", CheckExtreme, [](const Value&, std::vector<Expr> x) { return Greatest(std::move(x)); }},
    Function{"least", 2, std::size_t(-1), "least(x, y)", CheckExtreme, [](const Value&, std::vector<Expr> x) { return Least(std::move(x)); }},
};
static_assert(std::ranges::is_sorted(kTable, {}, &Function::name));
static_assert(std::ranges::all_of(kTable, [](const auto& f) { return words::Has(words::kFunctions, f.name); }), "a function is missing in words.h");
}  // namespace

const Function* FindFunction(std::string_view name) {
  const auto at = std::ranges::lower_bound(kTable, name, {}, &Function::name);
  return at != kTable.end() && at->name == name ? &*at : nullptr;
}
}  // namespace quixote::sancho
