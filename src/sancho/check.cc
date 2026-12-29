// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <map>
#include <utility>

#include "c_locale.h"
#include "sancho/core.h"
#include "sancho/words.h"
#include "stack_guard.h"

namespace quixote::sancho {
std::string Name(Type::Kind kind) {
  switch (kind) {
    case Type::Kind::Bool: return "bool";
    case Type::Kind::Int: return "int";
    case Type::Kind::Float: return "float";
    case Type::Kind::Text: return "text";
    case Type::Kind::Instant: return "instant";
    case Type::Kind::Decimal: return "decimal";
  }
  return {};
}

std::string List(const std::vector<std::string>& names) {
  constexpr std::size_t kShown = 30;
  std::string out;
  for (std::size_t i = 0; i < std::min(names.size(), kShown); ++i) out += (i ? ", " : "") + names[i];
  return names.size() > kShown ? out + ", and " + std::to_string(names.size() - kShown) + " more" : out;
}

double NearestFloat(const std::string& text) { return detail::CNumericLocale::Get().ToDouble(text.c_str(), nullptr); }

namespace {
using Kind = Type::Kind;
using Op = Value::Op;

bool Number(Kind kind) { return kind == Kind::Int || kind == Kind::Float || kind == Kind::Decimal; }

ValuePtr Make(Value value) { return std::make_shared<const Value>(std::move(value)); }

std::string List(const std::vector<Column>& columns) {
  std::vector<std::string> names;
  for (const auto& c : columns) names.push_back(c.name);
  return sancho::List(names);
}

std::optional<std::size_t> Find(const std::vector<Column>& columns, std::string_view name) {
  const auto at = std::ranges::find(columns, name, &Column::name);
  return at == columns.end() ? std::nullopt : std::optional<std::size_t>(at - columns.begin());
}

// One role of a column of an input, which has its type.
void CheckRole(const ColumnRole& role, const InputColumn& of, TableCore& out) {
  const auto column = role.column;
  const auto& c = out.columns[column];
  const auto has = [&](const std::vector<std::size_t>& columns) { return std::ranges::find(columns, column) != columns.end(); };
  const auto same = [&] { Refuse(role.place, "'" + c.name + "' is both a series and the time", "a series says which rows stand in one line, and the time puts them in order"); };
  switch (role.role) {
    case Role::Key:
      if (has(out.keys)) Refuse(role.place, "'" + c.name + "' is already a part of the key");
      if (c.type.optional) Refuse(of.type.place, "a part of a key cannot be missing", "write the type without `?`");
      out.keys.push_back(column);
      return;
    case Role::Series:
      if (has(out.series)) Refuse(role.place, "'" + c.name + "' is already a series");
      if (out.time == column) same();
      out.series.push_back(column);
      return;
    case Role::Time:
      if (out.time) Refuse(role.place, "an input has one time", "it is '" + out.columns[*out.time].name + "'");
      if (has(out.series)) same();
      if (c.type.kind != Kind::Instant) Refuse(of.type.place, "a time is an instant, and not " + Name(c.type.kind));
      if (c.type.optional) Refuse(of.type.place, "a time cannot be missing", "write the type without `?`");
      out.time = column;
      out.clock = true;
      return;
  }
}

TableCore CheckInput(const Input& input) {
  TableCore out{.kind = TableCore::Kind::Input, .name = input.name, .place = input.place};
  for (const auto& c : input.columns) {
    constexpr std::array kinds{Kind::Bool, Kind::Int, Kind::Float, Kind::Text, Kind::Instant};
    const auto kind = std::ranges::find(kinds, c.type.name, [](Kind k) { return Name(k); });
    if (kind == kinds.end()) {
      if (words::Has(words::kTypesLater, c.type.name)) NotYet(c.type.place, "the type " + c.type.name);
      Refuse(c.type.place, "there is no type '" + c.type.name + "'", "the types are bool, int, float, text, instant");
    }
    out.columns.push_back({c.name, {*kind, c.type.optional}, c.place, {}});
  }
  for (const auto& role : input.roles) CheckRole(role, input.columns[role.column], out);
  return out;
}

class TableChecker {
 public:
  TableChecker(const Table& table, const Core& above, const std::map<std::string, std::size_t>& places)
      : table_(table), above_(above), places_(places), source_(above[places.at(table.source)]) {
    out_.kind = table.kind == Table::Kind::Rows ? TableCore::Kind::Rows :
                table.kind == Table::Kind::Groups ? TableCore::Kind::Groups : TableCore::Kind::OneGroup;
    out_.name = table.name;
    out_.place = table.place;
    out_.source = places.at(table.source);
  }

  TableCore Run() {
    if (Grouped()) GroupKeys();
    else InheritRoles();
    for (const auto& line : table_.lines) {
      if (line.kind == Line::Kind::Keep) {
        if (Grouped()) Refuse(line.place, "`keep` is for a table of rows", "a group has many rows; write for example `price = max(price)`");
        if (line.all) KeepAll(line);
        else for (const auto& [name, place] : line.names) Keep(name, place);
        continue;
      }
      if (line.kind == Line::Kind::Let) {
        if (const auto row = Row(*line.value)) {
          Define(line);
          rows_[line.name] = *row;
          continue;
        }
      }
      const auto value = Finished(Bind(*line.value), line.value->place);
      Define(line);
      equations_[line.name] = out_.steps.size();
      if (line.kind == Line::Kind::Equation) out_.columns.push_back({line.name, value->type, line.place, Own(out_.steps.size(), value->type)});
      out_.steps.emplace_back(value);
    }
    if (out_.columns.empty())
      Refuse(table_.place, "the table '" + table_.name + "' has no columns", "write a line for each column, such as `paid = price * size`, or `keep price`");
    return std::move(out_);
  }

 private:
  bool Grouped() const { return out_.kind != TableCore::Kind::Rows; }

  static ValuePtr Own(std::size_t step, Type type) { return Make({.op = Op::Own, .type = type, .step = step}); }
  const TableCore& Seen(std::size_t lookup) const { return above_[std::get<Lookup>(out_.steps[lookup]).table]; }
  ValuePtr OfSource(std::size_t column) const { return Make({.op = Op::Source, .type = source_.columns[column].type, .index = column}); }

  // The column of this table that holds a column of the source. A second one of the same name is refused by Define().
  std::size_t Take(std::size_t column) {
    const auto& c = source_.columns[column];
    if (const auto at = Find(out_.columns, c.name)) return *at;
    out_.columns.push_back({c.name, c.type, c.place, OfSource(column)});
    return out_.columns.size() - 1;
  }

  void InheritRoles() {
    for (const auto k : source_.keys) out_.keys.push_back(Take(k));
    for (const auto s : source_.series) out_.series.push_back(Take(s));
    if (source_.time) out_.time = Take(*source_.time);
    for (const auto t : source_.ties) out_.ties.push_back(Take(t));
    out_.clock = source_.clock;
    inherited_ = out_.columns.size();
  }

  void GroupKeys() {
    std::vector<std::size_t> moments;
    for (const auto& [name, place] : table_.keys) {
      const auto column = Find(source_.columns, name);
      if (!column) Unknown(name, place);
      if (Find(out_.columns, name)) Refuse(place, "the group key '" + name + "' is there twice");
      out_.keys.push_back(Take(*column));
      if (source_.clock ? column == source_.time : source_.columns[*column].type.kind == Kind::Instant) moments.push_back(out_.keys.back());
    }
    out_.ties = out_.keys;
    // A group that has the time of its rows as a key has that time, too. Then the other keys tell its series.
    if (moments.size() > 1) NotYet(table_.keys.front().second, "a table with several group keys of the type instant");
    if (moments.empty()) return;
    out_.time = moments.front();
    out_.clock = source_.clock;
    for (const auto k : out_.keys)
      if (k != *out_.time) out_.series.push_back(k);
  }

  void Define(const Line& line) {
    const auto again = [&](const std::string& what) { Refuse(line.place, "'" + line.name + "' is already " + what, "choose another name"); };
    if (equations_.contains(line.name) || rows_.contains(line.name)) again("defined in this table");
    if (Find(out_.columns, line.name)) again("a column of this table");
  }

  void Keep(const std::string& name, Place place) {
    const auto column = Find(source_.columns, name);
    if (!column) Unknown(name, place);
    if (equations_.contains(name) || rows_.contains(name)) Refuse(place, "'" + name + "' is already defined in this table");
    Take(*column);
  }

  // Every column of the source that this table does not define itself, also below.
  void KeepAll(const Line& line) {
    for (const auto& [name, place] : line.names) {
      const auto column = Find(source_.columns, name);
      if (!column) Unknown(name, place);
      if (const auto at = Find(out_.columns, name); at && *at < inherited_)
        Refuse(place, "'" + name + "' has a role in '" + source_.name + "', so it is always kept", "a table has the key, the series and the time of its source");
    }
    for (std::size_t c = 0; c < source_.columns.size(); ++c) {
      const auto& name = source_.columns[c].name;
      if (std::ranges::any_of(line.names, [&](const auto& except) { return except.first == name; })) continue;
      const auto own = std::ranges::find_if(table_.lines, [&](const Line& other) { return other.kind != Line::Kind::Keep && other.name == name; });
      if (own == table_.lines.end()) Take(c);
      else if (own->kind == Line::Kind::Let)
        Refuse(own->place, "`keep all` would leave out the column '" + name + "' of '" + source_.name + "', because this `let` has its name",
               "choose another name, or write `keep all except " + name + "`");
    }
  }

  [[noreturn]] void Unknown(const std::string& name, Place place) const {
    if (rows_.contains(name)) Refuse(place, "'" + name + "' is a row", "write one of its columns, such as `" + name + "." +
                                     Seen(rows_.at(name)).columns.front().name + "`");
    if (Grouped() && !in_aggregate_ && Find(source_.columns, name))
      Refuse(place, "'" + name + "' has many values in a group", "write for example `max(" + name + ")`, or put it behind `by`");
    const bool null = name == "null" || name == "NULL" || name == "None";
    Refuse(place, "there is no '" + name + "' here", null ? "write `missing`" : source_.name + " has " + List(source_.columns));
  }

  ValuePtr Named(const std::string& name, Place place) {
    const auto column = Find(source_.columns, name);
    const auto equation = equations_.find(name);
    if (in_aggregate_) {
      // Whoever reads the program could take it for either.
      if (column && (equation != equations_.end() || rows_.contains(name)))
        Refuse(place, "'" + name + "' can be the column of " + source_.name + " or the '" + name + "' above", "write `" + source_.name + "." + name + "`, or choose another name above");
      if (column) return OfSource(*column);
      if (equation != equations_.end()) NotYet(place, "a value of the group inside of an aggregate");
      Unknown(name, place);
    }
    if (equation != equations_.end()) return Own(equation->second, std::get<ValuePtr>(out_.steps[equation->second])->type);
    if (rows_.contains(name)) Unknown(name, place);
    if (column && (!Grouped() || Find(out_.columns, name))) return OfSource(*column);
    Unknown(name, place);
  }

  // The place of the table whose rows these are. The parser knows the name, but it can be that of this table.
  std::size_t Above(const Node& rows) const {
    const auto table = places_.find(rows.text);
    if (table == places_.end()) Refuse(rows.place, "the table '" + rows.text + "' looks into itself", "a table can only look into tables above it");
    return table->second;
  }

  // How a program writes a name or a column of a row, or nothing for all else.
  static std::string Written(const Node& node) {
    if (node.kind == Node::Kind::Name) return node.text;
    const auto of = node.kind == Node::Kind::Column ? Written(*node.parts[0]) : "";
    return of.empty() ? "" : of + "." + node.text;
  }

  // For a message: how to get a row of `other`, in the words of the program, so that it can be copied. `rows` is what stands there now.
  std::string Example(const TableCore& other, const Node* rows = nullptr) const {
    std::vector<std::string> keys;
    if (rows) for (const auto& part : rows->parts) keys.push_back(Written(*part));
    if (keys.size() != other.series.size() || std::ranges::find(keys, "") != keys.end()) {
      keys.clear();
      for (const auto s : other.series) keys.push_back(other.columns[s].name);
    }
    std::string of;
    for (const auto& key : keys) of += (of.empty() ? "" : ", ") + key;
    const auto time = source_.time ? source_.columns[*source_.time].name : other.time ? other.columns[*other.time].name : "ts";
    return "last(" + other.name + " of " + (keys.size() == 1 ? of : keys.empty() ? "…" : "(" + of + ")") + " through " + time + ")";
  }

  // The step of the lookup, if `node` is one row of another table or a name for one.
  std::optional<std::size_t> Row(const Node& node) {
    if (node.kind == Node::Kind::Name) {
      const auto row = rows_.find(node.text);
      return row == rows_.end() ? std::nullopt : std::optional(row->second);
    }
    if (node.kind != Node::Kind::Call || node.parts.size() != 1 || node.parts[0]->kind != Node::Kind::Rows) return {};
    if (node.text != "last") NotYet(node.place, "`" + node.text + "` of rows of another table");
    if (in_aggregate_) NotYet(node.place, "a lookup inside of an aggregate");
    if (Grouped()) NotYet(node.place, "a lookup in a table of groups");
    const auto& rows = *node.parts[0];
    const auto place = Above(rows);
    const auto& other = above_[place];
    if (other.kind != TableCore::Kind::Input) NotYet(rows.place, "a lookup into a table that is no input");
    if (!other.time) NotYet(rows.place, "a lookup into an input without a time");
    if (other.series.empty()) Refuse(rows.place, "'" + other.name + "' has no series", "a line `series sym : text` says which rows stand in one line");
    if (rows.parts.size() != other.series.size()) {
      std::string all;
      for (const auto s : other.series) all += (all.empty() ? "" : ", ") + other.columns[s].name;
      Refuse(rows.place, "the series of '" + other.name + "' are " + all + ", and here are " + std::to_string(rows.parts.size()) + " values");
    }
    Lookup out{.table = place, .keys = {}, .upper = {}, .through = rows.through};
    for (std::size_t i = 0; i < rows.parts.size(); ++i) {
      const auto key = Finished(Bind(*rows.parts[i]), rows.parts[i]->place);
      const auto& column = other.columns[other.series[i]];
      if (key->type.kind != column.type.kind)
        Refuse(rows.parts[i]->place, "'" + other.name + "." + column.name + "' is " + Name(column.type.kind) + ", and this is " + Name(key->type.kind));
      if (column.type.kind == Kind::Float) NotYet(rows.place, "a lookup by a series of the type float");
      // Missing is the same as missing here, which no join of the engine finds.
      if (key->type.optional && column.type.optional) NotYet(rows.parts[i]->place, "a lookup where both sides can be missing");
      out.keys.push_back(key);
    }
    const auto& time = other.columns[*other.time].name;
    if (!source_.clock) NotYet(rows.place, "a lookup from a table without a time");
    const auto& own = source_.columns[*source_.time].name;
    if (!rows.upper)
      Refuse(rows.place, "this takes rows of '" + other.name + "' that come later than the row itself", "write `" + Example(other, &rows) + "` for the last row up to its time");
    out.upper = Bind(*rows.upper);
    if (out.upper->type.kind != Kind::Instant)
      Refuse(rows.upper->place, "'" + other.name + "." + time + "' is an instant, and this is " + Name(out.upper->type.kind));
    if (out.upper->op != Op::Source || out.upper->index != *source_.time) NotYet(rows.upper->place, "a bound other than the time of the table, `" + own + "`,");
    out_.steps.emplace_back(std::move(out));
    return out_.steps.size() - 1;
  }

  static constexpr auto kUntilThen = "until then, `float(x)` makes a float of an int";

  static ValuePtr Finished(ValuePtr value, Place place) {
    if (value->type.kind == Kind::Decimal) NotYet(place, "the type decimal", "beside a float, a number such as 0.5 is a float");
    return value;
  }

  static ValuePtr Literal(Kind kind, std::string text) { return Make({.op = Op::Literal, .type = {kind, false}, .text = std::move(text)}); }

  static ValuePtr Float(std::string text, Place place) {
    if (std::isinf(NearestFloat(text))) Refuse(place, "this number does not fit a float", "the largest one is about 1.8e308");
    return Literal(Kind::Float, std::move(text));
  }

  static ValuePtr WholeNumber(std::string text, Place place) {
    int64_t value;
    const auto* end = text.data() + text.size();
    if (const auto [rest, error] = std::from_chars(text.data(), end, value); error != std::errc{} || rest != end)
      Refuse(place, "this number does not fit an int", "an int has at most 64 bits");
    return Literal(Kind::Int, std::move(text));
  }

  static ValuePtr ToFloat(ValuePtr value, Place place) {
    if (value->type.kind == Kind::Float) return value;
    if (value->op == Op::Literal) return Float(value->text, place);
    const Type type{Kind::Float, value->type.optional};
    return Make({.op = Op::ToFloat, .type = type, .parts = {std::move(value)}});
  }

  ValuePtr Bind(const Node& node) {
    detail::CheckStack();
    switch (node.kind) {
      case Node::Kind::Int: return WholeNumber(node.text, node.place);
      case Node::Kind::Decimal: return Literal(Kind::Decimal, node.text);
      case Node::Kind::Float: return Float(node.text, node.place);
      case Node::Kind::Text: return Literal(Kind::Text, node.text);
      case Node::Kind::Bool: return Literal(Kind::Bool, node.text);
      case Node::Kind::Name: return Named(node.text, node.place);
      case Node::Kind::Column: return OfRow(node);
      case Node::Kind::Minus: {
        const auto& of = *node.parts[0];
        if (of.kind == Node::Kind::Int) return WholeNumber("-" + of.text, node.place);
        if (of.kind == Node::Kind::Decimal) return Literal(Kind::Decimal, "-" + of.text);
        if (of.kind == Node::Kind::Float) return Float("-" + of.text, of.place);
        auto value = Bind(of);
        if (!Number(value->type.kind)) Refuse(node.place, "a minus is for numbers, and this is " + Name(value->type.kind));
        if (value->type.kind != Kind::Float) NotYet(node.place, "arithmetic on " + Name(value->type.kind), kUntilThen);
        const auto type = value->type;
        return Make({.op = Op::Minus, .type = type, .parts = {std::move(value)}});
      }
      case Node::Kind::Arithmetic: return Arithmetic(node);
      case Node::Kind::Call: return Call(node);
      case Node::Kind::Rows:
        Refuse(node.place, "these are many rows, and one value is needed",
               "write one of its columns, such as `" + Example(above_[Above(node)], &node) + "." + above_[Above(node)].columns.front().name + "`");
    }
    Refuse(node.place, "this has no value");
  }

  ValuePtr Arithmetic(const Node& node) {
    auto left = Bind(*node.parts[0]), right = Bind(*node.parts[1]);
    for (const auto* side : {&left, &right}) {
      const auto kind = (*side)->type.kind;
      if (kind == Kind::Instant) NotYet(node.place, "arithmetic with an instant");
      if (!Number(kind))
        Refuse(node.place, "`" + node.text + "` is for numbers, and one side is " + Name(kind), kind == Kind::Text ? "texts are joined by `concat(a, b)`" : "");
    }
    if (left->type.kind != Kind::Float && right->type.kind != Kind::Float) NotYet(node.place, "arithmetic without a float", kUntilThen);
    const Type type{Kind::Float, left->type.optional || right->type.optional};
    const auto op = node.text == "+" ? Op::Add : node.text == "-" ? Op::Subtract : Op::Multiply;
    return Make({.op = op, .type = type, .parts = {ToFloat(std::move(left), node.parts[0]->place), ToFloat(std::move(right), node.parts[1]->place)}});
  }

  ValuePtr OfRow(const Node& node) {
    const auto& of = *node.parts[0];
    if (const auto row = Row(of)) {
      const auto& other = Seen(*row);
      const auto column = Find(other.columns, node.text);
      if (!column) Refuse(node.place, "'" + other.name + "' has no column '" + node.text + "'", "it has " + List(other.columns));
      return Make({.op = Op::Found, .type = {other.columns[*column].type.kind, true}, .index = *column, .step = *row});
    }
    if (of.kind == Node::Kind::Name && of.text == source_.name && !equations_.contains(of.text)) {
      const auto column = Find(source_.columns, node.text);
      if (!column) Refuse(node.place, "'" + source_.name + "' has no column '" + node.text + "'", "it has " + List(source_.columns));
      if (Grouped() && !in_aggregate_ && !(Find(out_.columns, node.text) && !equations_.contains(node.text))) Unknown(node.text, node.place);
      return OfSource(*column);
    }
    if (of.kind == Node::Kind::Name && places_.contains(of.text))
      Refuse(of.place, "'" + of.text + "' is a table with many rows", "write for example `" + Example(above_[places_.at(of.text)]) + "." + node.text + "`");
    if (of.kind == Node::Kind::Name) (void)Named(of.text, of.place);
    Refuse(node.place, "only a row has columns", "a row is for example `last(quotes of sym through ts)`");
  }

  ValuePtr Call(const Node& node) {
    if (node.parts.size() == 1 && node.parts[0]->kind == Node::Kind::Rows && Row(node))
      Refuse(node.place, "this is a row, and one value is needed", "write one of its columns: `" + node.text + "(…)." + above_[places_.at(node.parts[0]->text)].columns.front().name + "`");
    if (node.text == "float") {
      if (node.parts.size() != 1) Refuse(node.place, "`float` takes one value");
      auto of = Bind(*node.parts[0]);
      if (of->type.kind == Kind::Text) NotYet(node.place, "`float` of a text");
      if (!Number(of->type.kind)) Refuse(node.place, "`float` is for numbers, and this is " + Name(of->type.kind));
      return ToFloat(std::move(of), node.parts[0]->place);
    }
    const bool count = node.text == "count";
    if (!count && node.text != "min" && node.text != "max") {
      static const std::map<std::string, std::string, std::less<>> others{
          {"avg", "mean(x)"}, {"average", "mean(x)"}, {"stddev", "std(x)"}, {"len", "length(x)"}, {"coalesce", "x otherwise y"}, {"ifnull", "x otherwise y"},
          {"lag", "prior(x)"}, {"lead", "next(x)"}, {"date_trunc", "floor(ts, 5 min)"}, {"time_bucket", "floor(ts, 5 min)"}, {"row_number", "place(x)"}};
      if (const auto other = others.find(node.text); other != others.end()) Refuse(node.place, "there is no function '" + node.text + "'", "write `" + other->second + "`");
      if (words::Has(words::kFunctionsLater, node.text) || node.text == "last") NotYet(node.place, "the function `" + node.text + "`");
      Refuse(node.place, "there is no function '" + node.text + "'");
    }
    if (!Grouped()) {
      if (node.parts.empty()) Refuse(node.place, "`" + node.text + "` needs many rows", "a table of groups has them: `table t: each group of " + source_.name + " by …`");
      NotYet(node.place, "`" + node.text + "` in a table of rows");
    }
    if (in_aggregate_) Refuse(node.place, "an aggregate inside of another one", "give the inner one a name in a table of its own");
    if (node.parts.size() > 1 || (node.parts.empty() && !count)) Refuse(node.place, "`" + node.text + "` takes one value");
    if (node.parts.empty()) return Make({.op = Op::Count, .type = {Kind::Int, false}});
    in_aggregate_ = true;
    auto of = Bind(*node.parts[0]);
    in_aggregate_ = false;
    if (!ReadsMember(*of)) Refuse(node.parts[0]->place, "this is the same for all rows of a group", "`count()` counts the rows");
    of = Finished(std::move(of), node.parts[0]->place);
    // A group has a row. A single one for the whole table can be without any.
    const Type type = count ? Type{Kind::Int, false} : Type{of->type.kind, of->type.optional || out_.kind == TableCore::Kind::OneGroup};
    return Make({.op = count ? Op::Count : node.text == "min" ? Op::Min : Op::Max, .type = type, .parts = {std::move(of)}});
  }

  static bool ReadsMember(const Value& value) {
    return value.op == Op::Source || std::ranges::any_of(value.parts, [](const auto& part) { return ReadsMember(*part); });
  }

  const Table& table_;
  const Core& above_;
  const std::map<std::string, std::size_t>& places_;
  const TableCore& source_;
  TableCore out_{};
  std::map<std::string, std::size_t> equations_, rows_;  // The names above, with their step.
  std::size_t inherited_ = 0;  // The first so many columns have a role in the source.
  bool in_aggregate_ = false;
};
}  // namespace

Core Check(const Program& program) {
  Core core;
  std::map<std::string, std::size_t> places;
  for (const auto& input : program.inputs) {
    places[input.name] = core.size();
    core.push_back(CheckInput(input));
  }
  for (const auto& table : program.tables) {
    core.push_back(TableChecker(table, core, places).Run());
    places[table.name] = core.size() - 1;
  }
  return core;
}
}  // namespace quixote::sancho
