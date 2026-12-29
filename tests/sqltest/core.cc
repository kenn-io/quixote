// SPDX-License-Identifier: MIT
#include "core.h"

#include <cstddef>
#include <cstdio>
#include <functional>
#include <utility>
#include <variant>
#include <vector>

#include "quixote/error.h"
#include "sancho/core.h"

namespace sqltest {
std::string Json(std::string_view text) {
  std::string out = "\"";
  for (const unsigned char c : text) {
    if (c == '"' || c == '\\') out += '\\';
    if (c >= 32) out += static_cast<char>(c);
    else {
      char code[8];
      std::snprintf(code, sizeof(code), "\\u%04x", static_cast<unsigned>(c));
      out += code;
    }
  }
  return out + '"';
}

namespace {
using namespace quixote::sancho;

template <class T>
std::string List(const std::vector<T>& values, const std::function<std::string(const T&)>& show) {
  std::string out;
  for (const auto& value : values) out += (out.empty() ? "" : ", ") + show(value);
  return "[" + out + "]";
}

std::string Places(const std::vector<std::size_t>& places) {
  return List<std::size_t>(places, [](const auto& place) { return std::to_string(place); });
}

std::string OfType(const Type& type) { return "\"type\": " + Json(Name(type.kind)) + ", \"optional\": " + (type.optional ? "true" : "false"); }

std::string Show(const ValuePtr& value) {
  using Op = Value::Op;
  std::string op, more;
  switch (value->op) {
    case Op::Literal: op = "literal", more = ", \"text\": " + Json(value->text); break;
    case Op::Source: op = "source", more = ", \"column\": " + std::to_string(value->index); break;
    case Op::Found: op = "found", more = ", \"step\": " + std::to_string(value->step) + ", \"column\": " + std::to_string(value->index); break;
    case Op::Own: op = "step", more = ", \"step\": " + std::to_string(value->step); break;
    case Op::ToFloat: op = "float"; break;
    case Op::Minus: op = "minus"; break;
    case Op::Add: op = "+"; break;
    case Op::Subtract: op = "-"; break;
    case Op::Multiply: op = "*"; break;
    case Op::Count: op = "count"; break;
    case Op::Min: op = "min"; break;
    case Op::Max: op = "max"; break;
  }
  if (!value->parts.empty()) more += ", \"parts\": " + List<ValuePtr>(value->parts, Show);
  return "{\"op\": " + Json(op) + ", " + OfType(value->type) + more + "}";
}

std::string Show(const Step& step) {
  if (const auto* value = std::get_if<ValuePtr>(&step)) return "{\"value\": " + Show(*value) + "}";
  const auto& lookup = std::get<Lookup>(step);
  return "{\"lookup\": {\"table\": " + std::to_string(lookup.table) + ", \"keys\": " + List<ValuePtr>(lookup.keys, [](const auto& key) { return Show(key); }) +
         ", \"upper\": " + Show(lookup.upper) + ", \"through\": " + (lookup.through ? "true" : "false") + "}}";
}

std::string Show(const TableCore& table) {
  using Kind = TableCore::Kind;
  const bool input = table.kind == Kind::Input;
  const auto* kind = input ? "input" : table.kind == Kind::Rows ? "rows" : table.kind == Kind::Groups ? "groups" : "one";
  return "{\"name\": " + Json(table.name) + ", \"kind\": " + Json(kind) + ", \"columns\": " +
         List<Column>(table.columns, [](const Column& column) {
           return "{\"name\": " + Json(column.name) + ", " + OfType(column.type) + (column.value ? ", \"value\": " + Show(column.value) : "") + "}";
         }) +
         ", \"keys\": " + Places(table.keys) + ", \"series\": " + Places(table.series) + (table.time ? ", \"time\": " + std::to_string(*table.time) : "") +
         ", \"ties\": " + Places(table.ties) + ", \"clock\": " + (table.clock ? "true" : "false") +
         (input ? "" : ", \"source\": " + std::to_string(table.source) + ", \"steps\": " + List<Step>(table.steps, [](const Step& step) { return Show(step); })) + "}";
}
}  // namespace

std::string CoreAsJson(std::string_view program) {
  try {
    return List<TableCore>(Check(Parse(program)), [](const TableCore& table) { return Show(table); });
  } catch (const quixote::EngineError&) {
    return {};
  }
}
}  // namespace sqltest
