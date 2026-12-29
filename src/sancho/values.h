// SPDX-License-Identifier: MIT
// The rules of Sancho about types, for whoever makes a Value.
#pragma once
#include <string>
#include <vector>

#include "sancho/core.h"

namespace quixote::sancho {
using Kind = Type::Kind;

bool Number(Kind kind);
// A node of the core. Counts its parts.
ValuePtr Make(Value value);

// What is written out, as the text of the program has it.
ValuePtr Literal(Kind kind, std::string text);
ValuePtr Float(std::string text, Place place);
ValuePtr WholeNumber(std::string text, Place place);
ValuePtr WithPoint(std::string text, Place place);  // A decimal, such as 12.50.

// The digits that an int needs as a decimal: 19, or its own if it is written out. A decimal has its own.
Type Exact(const Type& type);
Type Exact(const Value& value);
// Conversions without a word in the program. A Float is rounded once. The caller knows that the type has the digits after the point.
ValuePtr ToDecimal(ValuePtr value, Type type, Place place);
ValuePtr ToFloat(ValuePtr value, Place place);

// `value`, or its result if it is arithmetic on numbers that are written out.
ValuePtr Calculated(Value value);

// Refuses a decimal of a column beside a float.
void NoDecimal(const std::vector<ValuePtr>& values, Place place);
// Values of which one is chosen: all in the type that they have in common, or refused. A `missing` gets that type, too.
std::vector<ValuePtr> InOneType(std::vector<ValuePtr> values, Place place, const std::string& wrong = " have no type in common");
// The same for values that are compared with each other.
std::vector<ValuePtr> Comparable(std::vector<ValuePtr> values, Place place);
ValuePtr Compare(Value::Op op, ValuePtr left, ValuePtr right, Place place);
}  // namespace quixote::sancho
