// SPDX-License-Identifier: MIT
#include "sancho/functions.h"

#include <algorithm>
#include <array>
#include <functional>
#include <utility>

#include "sancho/words.h"

namespace quixote::sancho {
ValuePtr Strict(Called call, Type type) {
  type.optional = type.optional || std::ranges::any_of(call.arguments, [](const auto& argument) { return argument->type.optional; });
  return Make({.op = Value::Op::Function, .type = type, .text = call.name, .parts = std::move(call.arguments)});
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

// In the order of their names.
constexpr std::array kTable{
    Function{"abs", 1, 1, "abs(x)", CheckAbs, [](const Value&, std::vector<Expr> x) { return x[0].Abs(); }},
    Function{"float", 1, 1, "float(x)", CheckFloat},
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
