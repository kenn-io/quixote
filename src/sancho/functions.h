// SPDX-License-Identifier: MIT
// Functions of the values of one row, such as abs(x). Each is one entry in the table of functions.cc, and needs nothing in the
// parser, the checker or the planner. Its name has to stand in words.h as well, and what it means in tests/sancho_slow.
#pragma once
#include <string>
#include <string_view>
#include <vector>

#include "quixote/expression.h"
#include "sancho/values.h"

namespace quixote::sancho {
// A function as the program calls it. An argument can be `missing`, which has no type yet: InOneType() gives it one, and Need() refuses it.
struct Called {
  const std::string& name;
  Place place;
  std::vector<ValuePtr> arguments;
  std::vector<Place> places;  // Of the arguments.
};

struct Function {
  std::string_view name;
  std::size_t least, most;  // How many arguments it takes.
  std::string_view form;    // For a message, such as "round(x, 2)".
  // Refuses arguments that do not fit, and gives the value of the call. It can be made of other operations. Else it is a Value with
  // Op::Function, the name of the function as `text`, and `plan` computes it. Whether the result can be missing is decided here.
  ValuePtr (*check)(Called call);
  Expr (*plan)(const Value& value, std::vector<Expr> parts) = nullptr;
};
// Null if there is no such function.
const Function* FindFunction(std::string_view name);

// Of Op::Power.
Expr PlanPower(const Value& value, const Expr& base, const Expr& exponent);

// A call that is computed by `plan`. Missing if an argument is.
ValuePtr Strict(Called call, Type type);
// A day so many months and days later, or with the sign -1 earlier. `period` is the text of a Period.
Expr AddDays(const Expr& day, const std::string& period, int sign);
// The last day of the zone that has ended by a moment.
Expr LastEndedDay(const Expr& at, const std::string& zone);
// No beginning of a period that has ended by then is later, and that of each other one is. They are days or `moments`.
Expr LastEndedPeriod(const Expr& at, const Period& period, bool moments);
// Refuses the argument in this place if it has another type.
void Need(const Called& call, std::size_t place, Kind kind);
void NeedNumber(const Called& call, std::size_t place);
}  // namespace quixote::sancho
