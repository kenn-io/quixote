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

std::string OfType(const Type& type) { return "\"type\": " + Json(Name(type)) + ", \"optional\": " + (type.optional ? "true" : "false"); }

std::string Show(const ValuePtr& value) {
  using Op = Value::Op;
  std::string op, more;
  switch (value->op) {
    case Op::Literal: case Op::Given: op = "literal", more = ", \"text\": " + Json(value->text); break;
    case Op::Key: op = "key", more = ", \"key\": " + std::to_string(value->index); break;
    case Op::Source: op = "source", more = ", \"column\": " + std::to_string(value->index); break;
    case Op::Found: op = "found", more = ", \"step\": " + std::to_string(value->step) + ", \"column\": " + std::to_string(value->index); break;
    case Op::Own: op = "step", more = ", \"step\": " + std::to_string(value->step); break;
    case Op::ToFloat: op = "float"; break;
    case Op::ToDecimal: op = "convert"; break;
    case Op::Minus: op = "minus"; break;
    case Op::Add: op = "+"; break;
    case Op::Subtract: op = "-"; break;
    case Op::Multiply: op = "*"; break;
    case Op::Count: op = "count"; break;
    case Op::CountDistinct: op = "count", more = ", \"distinct\": true"; break;
    case Op::Any: op = "any"; break;
    case Op::Every: op = "every"; break;
    case Op::Sum: op = "sum"; break;
    case Op::Mean: op = "mean"; break;
    case Op::Min: op = "min"; break;
    case Op::Max: op = "max"; break;
    case Op::Quantile: op = "quantile", more = ", \"q\": " + Json(value->text); break;
    case Op::Std: op = "std"; break;
    case Op::Corr: op = "corr"; break;
    case Op::TimeMean: op = "time_mean"; break;
    case Op::First: op = "first"; break;
    case Op::Last: op = "last"; break;
    case Op::ArgMin: op = "arg_min"; break;
    case Op::ArgMax: op = "arg_max"; break;
    case Op::Prior: op = "prior", more = ", \"distance\": " + std::to_string(value->index); break;
    case Op::Next: op = "next", more = ", \"distance\": " + std::to_string(value->index); break;
    case Op::Missing: op = "missing"; break;
    case Op::Divide: op = "/"; break;
    case Op::Power: op = "^"; break;
    case Op::Equal: op = "=="; break;
    case Op::NotEqual: op = "!="; break;
    case Op::Less: op = "<"; break;
    case Op::LessEqual: op = "<="; break;
    case Op::Greater: op = ">"; break;
    case Op::GreaterEqual: op = ">="; break;
    case Op::Like: op = "like"; break;
    case Op::Same: op = "same"; break;
    case Op::In: op = "in"; break;
    case Op::IsMissing: op = "is_missing"; break;
    case Op::Not: op = "not"; break;
    case Op::And: op = "and"; break;
    case Op::Or: op = "or"; break;
    case Op::If: op = "if"; break;
    case Op::Otherwise: op = "otherwise"; break;
    case Op::Function: op = value->text; break;
  }
  const auto& window = value->window;
  const auto first = value->parts.begin(), peers = first + static_cast<std::ptrdiff_t>(Arguments(*value)), end = peers + static_cast<std::ptrdiff_t>(window.peers);
  using Rows = Window::Kind;
  if (window.kind != Rows::Members) {
    const auto* way = window.kind == Rows::LastRows ? (window.full ? "last rows" : "last up to rows") : window.kind == Rows::LastTime ? "last time" : window.kind == Rows::History ? "history" :
                      window.kind == Rows::NextRows ? "next rows" : window.kind == Rows::NextTime ? "next time" : window.kind == Rows::Other ? "rows of step" : "within";
    more += ", \"along\": " + Json(way);
    if (window.kind == Rows::Other) more += ", \"step\": " + std::to_string(value->step);
    if (window.length) more += ", \"length\": " + std::to_string(window.length);
    if (window.kind == Rows::Within) more += ", \"within\": " + List<ValuePtr>({peers, end}, Show);
  }
  if (value->filtered) more += ", \"where\": " + Show(value->parts.back());
  if (peers != first) more += ", \"parts\": " + List<ValuePtr>({first, peers}, Show);
  return "{\"op\": " + Json(op) + ", " + OfType(value->type) + more + "}";
}

std::string Show(const Step& step) {
  if (const auto* value = std::get_if<ValuePtr>(&step)) return "{\"value\": " + Show(*value) + "}";
  const auto& lookup = std::get<Lookup>(step);
  std::string cut;
  const auto bound = [&](const ValuePtr& value, const char* word) {
    if (value) cut += (cut.empty() ? "" : ", ") + ("[" + Json(word)) + ", " + Show(value) + "]";
  };
  bound(lookup.lower, lookup.from ? "from" : "after");
  bound(lookup.upper, lookup.through ? "through" : "before");
  bound(lookup.known, "known");
  return "{\"lookup\": {\"table\": " + std::to_string(lookup.table) + ", \"by\": " + (lookup.by_key ? "\"key\"" : "\"series\"") + (lookup.many ? ", \"many\": true" : "") + (lookup.where ? ", \"where\": " + Show(lookup.where) : "") + ", \"keys\": " + List<ValuePtr>(lookup.keys, [](const auto& key) { return Show(key); }) +
         ", \"cut\": [" + cut + "]" + (lookup.valid ? ", \"valid\": " + (lookup.valid_for ? std::to_string(*lookup.valid_for) : "true") : "") + "}}";
}

std::string Show(const TableCore& table) {
  using Kind = TableCore::Kind;
  const bool input = table.kind == Kind::Input;
  const auto* kind = input ? "input" : table.kind == Kind::Rows ? "rows" : table.kind == Kind::Groups ? "groups" : "one";
  return "{\"name\": " + Json(Shown(table.name)) + ", \"kind\": " + Json(kind) + ", \"columns\": " +
         List<Column>(table.columns, [](const Column& column) {
           return "{\"name\": " + Json(column.name) + ", " + OfType(column.type) + (column.hindsight ? ", \"hindsight\": true" : "") + (column.value ? ", \"value\": " + Show(column.value) : "") + "}";
         }) +
         ", \"keys\": " + Places(table.keys) + ", \"series\": " + Places(table.series) + (table.time ? ", \"time\": " + std::to_string(*table.time) : "") +
         ", \"ties\": " + Places(table.ties) + ", \"clock\": " + (table.clock ? "true" : "false") + (table.delay ? ", \"delay\": " + std::to_string(table.delay) : "") +
         (table.period ? ", \"period\": [" + Json(table.period->length) + ", " + Json(table.period->zone) + "]" : "") +
         ", \"status\": " + Json(table.status == TableCore::Status::Constant ? "constant" : table.status == TableCore::Status::Timed ? "timed" : "open") +
         (input ? "" : ", \"source\": " + std::to_string(table.source) + (table.where.empty() ? "" : ", \"where\": " + List<ValuePtr>(table.where, [](const auto& condition) { return Show(condition); })) +
                          ", \"steps\": " + List<Step>(table.steps, [](const Step& step) { return Show(step); }) +
                          (table.having.empty() ? "" : ", \"having\": " + List<TableCore::End>(table.having, [](const auto& end) { return Show(end.value); })) +
                          (table.sort.empty() ? "" : ", \"sort\": " + List<TableCore::End>(table.sort, [](const auto& end) { return "[" + Show(end.value) + ", " + (end.down ? "true" : "false") + "]"; })) +
                          (table.follows ? ", \"sorted\": true" : "") +
                          (table.first ? ", \"first\": " + std::to_string(*table.first) + ", \"for_each\": " + Places(table.for_each) : "")) + "}";
}
}  // namespace

std::string CoreAsJson(const Record& record) {
  try {
    const auto files = Gather(record.sql, record.files ? *record.files : std::map<std::string, std::string>());
    Uses uses;
    const UsesScope scope(uses, files);
    return "\"core\": " + List<TableCore>(Check(Parse(files, uses), uses), [](const TableCore& table) { return Show(table); });
  } catch (const quixote::EngineError& error) {
    return "\"refused\": " + Json(error.what());
  }
}
}  // namespace sqltest
