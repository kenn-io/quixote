// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <set>
#include <system_error>
#include <tuple>
#include <utility>

#include "c_locale.h"
#include "plan_work.h"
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
    case Type::Kind::Missing: return "missing";
  }
  return {};
}

std::string Name(const Type& type) {
  return type.kind == Type::Kind::Decimal ? "decimal(" + std::to_string(type.precision) + ", " + std::to_string(type.scale) + ")" : Name(type.kind);
}

std::string List(const std::vector<std::string>& names) {
  constexpr std::size_t kShown = 30;
  std::string out;
  for (std::size_t i = 0; i < std::min(names.size(), kShown); ++i) out += (i ? ", " : "") + names[i];
  return names.size() > kShown ? out + ", and " + std::to_string(names.size() - kShown) + " more" : out;
}

void TableCore::Add(Column column) {
  detail::ChargePlanWork();
  places.emplace(column.name, columns.size());
  columns.push_back(std::move(column));
}

std::optional<std::size_t> TableCore::Find(std::string_view name) const {
  const auto at = places.find(name);
  return at == places.end() ? std::nullopt : std::optional(at->second);
}

double NearestFloat(const std::string& text) { return detail::CNumericLocale::Get().ToDouble(text.c_str(), nullptr); }

namespace {
using Kind = Type::Kind;
using Op = Value::Op;

bool Number(Kind kind) { return kind == Kind::Int || kind == Kind::Float || kind == Kind::Decimal; }

ValuePtr Make(Value value) {
  for (const auto& part : value.parts) value.nodes += part->nodes;
  return std::make_shared<const Value>(std::move(value));
}

// A name or a column of a row, about which a program can ask whether it is there: its operation, step and column.
using Fact = std::tuple<Op, std::size_t, std::size_t>;
using Facts = std::set<Fact>;
Fact FactOf(const Value& value) { return {value.op, value.step, value.index}; }
Facts Union(Facts a, Facts b) {
  if (a.size() < b.size()) std::swap(a, b);
  a.merge(b);
  return a;
}
Facts Intersection(const Facts& a, const Facts& b) {
  Facts out;
  std::ranges::set_intersection(a, b, std::inserter(out, out.end()));
  return out;
}
// What is known to be there where a condition is true, and where it is false.
struct Asked {
  Facts yes, no;
};

std::string List(const std::vector<Column>& columns) {
  std::vector<std::string> names;
  for (const auto& c : columns) names.push_back(c.name);
  return sancho::List(names);
}

// One role of a column of an input, which has its type. `key` and `series` tell which columns have these roles.
void CheckRole(const ColumnRole& role, const InputColumn& of, std::vector<bool>& key, std::vector<bool>& series, TableCore& out) {
  const auto column = role.column;
  const auto& c = out.columns[column];
  const auto same = [&] { Refuse(role.place, "'" + c.name + "' is both a series and the time", "a series says which rows stand in one line, and the time puts them in order"); };
  switch (role.role) {
    case Role::Key:
      if (key[column]) Refuse(role.place, "'" + c.name + "' is already a part of the key");
      if (c.type.optional) Refuse(of.type.place, "a part of a key cannot be missing", "write the type without `?`");
      key[column] = true;
      out.keys.push_back(column);
      return;
    case Role::Series:
      if (series[column]) Refuse(role.place, "'" + c.name + "' is already a series");
      if (out.time == column) same();
      series[column] = true;
      out.series.push_back(column);
      return;
    case Role::Time:
      if (out.time) Refuse(role.place, "an input has one time", "it is '" + out.columns[*out.time].name + "'");
      if (series[column]) same();
      if (c.type.kind != Kind::Instant) Refuse(of.type.place, "a time is an instant, and not " + Name(c.type.kind));
      if (c.type.optional) Refuse(of.type.place, "a time cannot be missing", "write the type without `?`");
      out.time = column;
      out.clock = true;
      return;
  }
}

Type TypeOf(const TypeName& type) {
  constexpr std::array kinds{Kind::Bool, Kind::Int, Kind::Decimal, Kind::Float, Kind::Text, Kind::Instant};
  const auto kind = std::ranges::find(kinds, type.name, [](Kind k) { return Name(k); });
  if (kind == kinds.end()) {
    if (words::Has(words::kTypesLater, type.name)) NotYet(type.place, "the type " + type.name);
    Refuse(type.place, "there is no type '" + type.name + "'", "the types are bool, int, decimal(p, s), float, text, instant");
  }
  return {*kind, type.optional, type.precision, type.scale};
}

TableCore CheckInput(const Input& input) {
  TableCore out{.kind = TableCore::Kind::Input, .name = input.name, .place = input.place};
  for (const auto& c : input.columns) out.Add({c.name, TypeOf(c.type), c.place, {}});
  std::vector<bool> key(input.columns.size()), series(input.columns.size());
  for (const auto& role : input.roles) CheckRole(role, input.columns[role.column], key, series, out);
  return out;
}

class TableChecker {
 public:
  using Constants = std::map<std::string, ValuePtr>;
  TableChecker(const Table& table, const Core& above, const std::map<std::string, std::size_t>& places, const Constants& constants)
      : table_(table), above_(above), places_(places), constants_(constants), source_(above[places.at(table.source)]) {
    out_.kind = table.kind == Table::Kind::Rows ? TableCore::Kind::Rows :
                table.kind == Table::Kind::Groups ? TableCore::Kind::Groups : TableCore::Kind::OneGroup;
    out_.name = table.name;
    out_.place = table.place;
    out_.source = places.at(table.source);
    for (const auto& line : table.lines) {
      if (line.kind == Line::Kind::Let || line.kind == Line::Kind::Equation) defined_.emplace(line.name, &line);
      else if (line.kind == Line::Kind::Keep && !line.all)
        for (const auto& [name, place] : line.names) kept_.insert(name);
    }
  }

  ValuePtr Constant(const Node& node) { return Finished(Bind(node), node.place); }

  // The value of a parameter from the program, as one of its type.
  ValuePtr Default(const sancho::Constant& parameter, const Type& type) {
    auto value = Bind(*parameter.value);
    const auto kind = value->type.kind;
    if (value->type.optional && !type.optional) Refuse(parameter.value->place, "this can be missing, and the type of '" + parameter.name + "' allows none", "write `" + Name(type) + "?`");
    if (kind == Kind::Missing) return Make({.op = Op::Missing, .type = type});
    const bool exact = kind == Kind::Int || kind == Kind::Decimal;
    if (type.kind == Kind::Float && exact) value = ToFloat(std::move(value), parameter.value->place);
    else if (type.kind == Kind::Decimal && exact) value = ToDecimal(Keeps(std::move(value), parameter, type), type);
    else if (kind != type.kind) Refuse(parameter.value->place, "'" + parameter.name + "' is " + Name(type) + ", and this is " + Name(value->type));
    return Make({.op = value->op == Op::Literal ? Op::Given : value->op, .type = type, .index = value->index, .step = value->step, .text = value->text, .parts = value->parts});
  }

  // Refuses a default with more digits after the point than the type of its parameter has. They would be rounded away without a word.
  static ValuePtr Keeps(ValuePtr value, const sancho::Constant& parameter, const Type& type) {
    auto scale = Exact(*value).scale;
    if (value->op == Op::Literal)
      for (auto digit = value->text.rbegin(); scale > type.scale && *digit == '0'; ++digit) --scale;
    if (scale > type.scale)
      Refuse(parameter.value->place, "this has " + std::to_string(scale) + " digits after the point, and the type of '" + parameter.name + "' has " + std::to_string(type.scale), "write the type with more digits, or the value with fewer");
    return value;
  }

  TableCore Run() {
    if (Grouped()) GroupKeys();
    else InheritRoles();
    if (table_.where) Where(*table_.where);
    for (const auto& line : table_.lines) {
      if (line.kind == Line::Kind::Where) {
        if (Grouped() && !out_.steps.empty())
          Refuse(line.place, "`where` chooses the rows of the groups, so it stands above the lines that calculate", "a condition on the finished groups will be written `having`");
        Where(*line.value);
        continue;
      }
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
      if (line.kind == Line::Kind::Equation) out_.Add({line.name, value->type, line.place, Own(out_.steps.size(), value->type)});
      out_.steps.emplace_back(value);
    }
    if (out_.columns.empty())
      Refuse(table_.place, "the table '" + table_.name + "' has no columns", "write a line for each column, such as `paid = price * size`, or `keep price`");
    // A `where` below a column says something about that one, too.
    for (auto& column : out_.columns) column.type.optional = column.type.optional && !known_.contains(FactOf(*column.value));
    return std::move(out_);
  }

 private:
  // Where a name stands. A Member is one of the rows of a group, and a Filter chooses them.
  enum class Scope : uint8_t { Line, Member, Filter };

  // While it lives, these are known to be there.
  class Knowing {
   public:
    Knowing(std::map<Fact, std::size_t>& known, Facts facts) : known_(known), facts_(std::move(facts)) {
      detail::ChargePlanWork(facts_.size());
      for (const auto& fact : facts_) ++known_[fact];
    }
    ~Knowing() {
      for (const auto& fact : facts_)
        if (const auto at = known_.find(fact); !--at->second) known_.erase(at);
    }
    Knowing(const Knowing&) = delete;
    Knowing& operator=(const Knowing&) = delete;

   private:
    std::map<Fact, std::size_t>& known_;
    const Facts facts_;
  };

  // While it lives, names mean those of a row of the group. What an `if` around it has asked was about the group, and not about
  // its rows. An error also has to leave things as they were, because each Knowing around it takes back what it has added.
  class Inside {
   public:
    Inside(TableChecker& checker, Scope scope)
        : checker_(checker), scope_(std::exchange(checker.scope_, scope)), known_(std::exchange(checker.known_, checker.asked_by_where_)) {}
    ~Inside() {
      checker_.scope_ = scope_;
      checker_.known_ = std::move(known_);
    }
    Inside(const Inside&) = delete;
    Inside& operator=(const Inside&) = delete;

   private:
    TableChecker& checker_;
    const Scope scope_;
    std::map<Fact, std::size_t> known_;
  };

  void Where(const Node& node) {
    Asked asked;
    {
      const Inside rows(*this, Grouped() ? Scope::Filter : Scope::Line);
      out_.where.push_back(Condition(node, asked));
    }
    for (const auto& fact : asked.yes) known_[fact] = asked_by_where_[fact] = 1;
  }

  // A value without the `?` that it cannot have here.
  ValuePtr Known(Value value) const {
    value.type.optional = value.type.optional && !known_.contains(FactOf(value));
    return Make(std::move(value));
  }

  // The facts that follow if `value` is there.
  Facts There(const ValuePtr& value) const {
    if (value->step == kOfProgram) return {FactOf(*value)};
    Facts out;
    for (const auto* at = value.get(); at->op == Op::Source || at->op == Op::Own || at->op == Op::Found;) {
      out.insert(FactOf(*at));
      if (at->op == Op::Found) out.insert(RowThere(at->step));
      if (at->op != Op::Own) break;
      at = std::get<ValuePtr>(out_.steps[at->step]).get();  // Another name for the same.
    }
    return out;
  }
  static constexpr std::size_t kOfProgram = std::size_t(-2);  // The step of a constant that can be missing.
  static Fact RowThere(std::size_t lookup) { return {Op::Found, lookup, std::size_t(-1)}; }

  // A column of the row that a lookup has found.
  ValuePtr OfFound(std::size_t lookup, std::size_t column) const {
    const auto type = Seen(lookup).columns[column].type;
    return Known({.op = Op::Found, .type = type.With(type.optional || !known_.contains(RowThere(lookup))), .index = column, .step = lookup});
  }

  ValuePtr Condition(const Node& node, Asked& asked) {
    detail::CheckStack();
    switch (node.kind) {
      case Node::Kind::Not: {
        auto value = Condition(*node.parts[0], asked);
        std::swap(asked.yes, asked.no);
        const auto type = value->type;
        return Make({.op = Op::Not, .type = type, .parts = {std::move(value)}});
      }
      case Node::Kind::And: case Node::Kind::Or: {
        const bool both = node.kind == Node::Kind::And;
        Asked right;
        auto a = Condition(*node.parts[0], asked);
        auto b = [&] {
          const Knowing knowing(known_, both ? asked.yes : asked.no);
          return Condition(*node.parts[1], right);
        }();
        auto either = Intersection(both ? asked.no : asked.yes, both ? right.no : right.yes);
        auto all = Union(std::move(both ? asked.yes : asked.no), std::move(both ? right.yes : right.no));
        asked = both ? Asked{std::move(all), std::move(either)} : Asked{std::move(either), std::move(all)};
        const Type type{Kind::Bool, a->type.optional || b->type.optional};
        return Make({.op = both ? Op::And : Op::Or, .type = type, .parts = {std::move(a), std::move(b)}});
      }
      case Node::Kind::IsMissing: case Node::Kind::IsPresent: {
        const auto& of = *node.parts[0];
        const auto row = Row(of);
        // The time of a row that is there is there, too.
        const auto value = row ? OfFound(*row, *Seen(*row).time) : Finished(Bind(of), of.place);
        (node.kind == Node::Kind::IsPresent ? asked.yes : asked.no) = row ? Facts{RowThere(*row)} : There(value);
        auto missing = Make({.op = Op::IsMissing, .type = {Kind::Bool, false}, .parts = {value}});
        return node.kind == Node::Kind::IsMissing ? missing : Make({.op = Op::Not, .type = {Kind::Bool, false}, .parts = {std::move(missing)}});
      }
      default: {
        auto value = Bind(node);
        if (value->type.kind != Kind::Bool)
          Refuse(node.place, value->type.kind == Kind::Missing ? "a condition is true or false, and this is missing" : "a condition is true or false, and this is of the type " + Name(value->type));
        return value;
      }
    }
  }

  bool Grouped() const { return out_.kind != TableCore::Kind::Rows; }

  static ValuePtr Own(std::size_t step, Type type) { return Make({.op = Op::Own, .type = type, .step = step}); }
  const TableCore& Seen(std::size_t lookup) const { return above_[std::get<Lookup>(out_.steps[lookup]).table]; }
  ValuePtr OfSource(std::size_t column) const { return Known({.op = Op::Source, .type = source_.columns[column].type, .index = column}); }

  // The column of this table that holds a column of the source. A second one of the same name is refused by Define().
  std::size_t Take(std::size_t column) {
    const auto& c = source_.columns[column];
    if (const auto at = out_.Find(c.name)) return *at;
    out_.Add({c.name, c.type, c.place, OfSource(column)});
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
      const auto column = source_.Find(name);
      if (!column) Unknown(name, place);
      if (out_.Find(name)) Refuse(place, "the group key '" + name + "' is there twice");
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
    if (out_.Find(line.name)) again("a column of this table");
  }

  void Keep(const std::string& name, Place place) {
    const auto column = source_.Find(name);
    if (!column) Unknown(name, place);
    if (equations_.contains(name) || rows_.contains(name)) Refuse(place, "'" + name + "' is already defined in this table");
    if (const auto at = out_.Find(name); at && *at >= inherited_) Refuse(place, "'" + name + "' is already a column of this table");
    Take(*column);
  }

  // Every column of the source that no other line names, above or below.
  void KeepAll(const Line& line) {
    for (const auto& [name, place] : line.names) {
      const auto column = source_.Find(name);
      if (!column) Unknown(name, place);
      if (const auto at = out_.Find(name); at && *at < inherited_)
        Refuse(place, "'" + name + "' has a role in '" + source_.name + "', so it is always kept", "a table has the key, the series and the time of its source");
    }
    std::set<std::string_view> except;
    for (const auto& [name, place] : line.names) except.insert(name);
    detail::ChargePlanWork(source_.columns.size());
    for (std::size_t c = 0; c < source_.columns.size(); ++c) {
      const auto& name = source_.columns[c].name;
      if (except.contains(name) || kept_.contains(name)) continue;
      const auto own = defined_.find(name);
      if (own == defined_.end()) Take(c);
      else if (own->second->kind == Line::Kind::Let)
        Refuse(own->second->place, "`keep all` would leave out the column '" + name + "' of '" + source_.name + "', because this `let` has its name",
               "choose another name, or write `keep all except " + name + "`");
    }
  }

  [[noreturn]] void Unknown(const std::string& name, Place place) const {
    if (rows_.contains(name)) Refuse(place, "'" + name + "' is a row", "write one of its columns, such as `" + name + "." +
                                     Seen(rows_.at(name)).columns.front().name + "`");
    if (Grouped() && scope_ == Scope::Line && source_.Find(name))
      Refuse(place, "'" + name + "' has many values in a group", "write for example `max(" + name + ")`, or put it behind `by`");
    if (source_.name.empty()) Refuse(place, "there is no '" + name + "' above", "a value for the whole program can only name others above it");
    const bool null = name == "null" || name == "NULL" || name == "None";
    Refuse(place, "there is no '" + name + "' here", null ? "write `missing`" : source_.name + " has " + List(source_.columns));
  }

  ValuePtr Named(const std::string& name, Place place) {
    const auto column = source_.Find(name);
    const auto equation = equations_.find(name);
    if (scope_ != Scope::Line) {
      // Whoever reads the program could take it for either.
      if (column && (equation != equations_.end() || rows_.contains(name)))
        Refuse(place, "'" + name + "' can be the column of " + source_.name + " or the '" + name + "' above", "write `" + source_.name + "." + name + "`, or choose another name above");
      if (column) return OfSource(*column);
      if (equation != equations_.end()) NotYet(place, "a value of the group inside of an aggregate");
      return OfProgram(name, place);
    }
    if (equation != equations_.end())
      return Known({.op = Op::Own, .type = std::get<ValuePtr>(out_.steps[equation->second])->type, .step = equation->second});
    if (rows_.contains(name)) Unknown(name, place);
    if (column && (!Grouped() || out_.Find(name))) return OfSource(*column);
    if (column) Unknown(name, place);
    return OfProgram(name, place);
  }

  // A constant or parameter. Names of a table come first.
  ValuePtr OfProgram(const std::string& name, Place place) const {
    const auto constant = constants_.find(name);
    if (constant == constants_.end()) Unknown(name, place);
    detail::ChargePlanWork(constant->second->nodes);  // One can be made of others, and each of them twice.
    if (!constant->second->type.optional) return constant->second;
    auto value = *constant->second;
    value.nodes = 1;
    value.step = kOfProgram;  // So a program can ask about this one, too.
    value.index = static_cast<std::size_t>(std::distance(constants_.begin(), constant));
    return Known(std::move(value));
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
    if (scope_ == Scope::Member) NotYet(node.place, "a lookup inside of an aggregate");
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
      if (key->type.kind != column.type.kind && !(column.type.kind == Kind::Decimal && key->type.kind == Kind::Int))
        Refuse(rows.parts[i]->place, "'" + other.name + "." + column.name + "' is " + Name(column.type) + ", and this is " + Name(key->type));
      if (column.type.kind == Kind::Float) NotYet(rows.place, "a lookup by a series of the type float");
      // Missing is the same as missing here, which no join of the engine finds.
      if (key->type.optional && column.type.optional) NotYet(rows.parts[i]->place, "a lookup where both sides can be missing");
      if (column.type.kind == Kind::Decimal && (key->type.kind != Kind::Decimal || key->type.precision != column.type.precision || key->type.scale != column.type.scale)) {
        const auto exact = Exact(key->type);
        if (exact.scale > column.type.scale || exact.precision - exact.scale > column.type.precision - column.type.scale)
          NotYet(rows.parts[i]->place, "a lookup in " + Name(column.type) + " for a value of the type " + Name(key->type) + ", which has more digits,");
        out.keys.push_back(ToDecimal(key, column.type));
        continue;
      }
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

  static ValuePtr Finished(ValuePtr value, Place place) {
    if (value->type.kind == Kind::Missing) Refuse(place, "nothing here says of which type this is", "write it beside a value, as in `price if price > 0 else missing`");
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

  // A number such as 12.50, which has 4 digits and 2 of them after the point.
  static ValuePtr WithPoint(std::string text) {
    const auto point = text.find('.');
    const auto scale = static_cast<int>(text.size() - point - 1);
    const auto digits = static_cast<int>(std::ranges::count_if(text.substr(std::min(text.find_first_not_of("-0."), text.size())), [](char c) { return c != '.'; }));
    return Make({.op = Op::Literal, .type = {Kind::Decimal, false, std::max({digits, scale, 1}), scale}, .text = std::move(text)});
  }
  ValuePtr WithPoint(std::string text, Place place) const {
    auto value = WithPoint(std::move(text));
    if (value->type.precision > 38) Refuse(place, "a decimal has at most 38 digits", "a float is written with an exponent, as in `1.5e0`");
    return value;
  }

  // The digits that an int needs as a decimal. One that is written out needs only its own.
  static Type Exact(const Type& type) { return type.kind == Kind::Decimal ? type : Type{Kind::Decimal, type.optional, 19, 0}; }
  static Type Exact(const Value& value) {
    if (value.type.kind != Kind::Int || value.op != Op::Literal) return Exact(value.type);
    const auto digits = value.text.size() - (value.text[0] == '-');
    return {Kind::Decimal, false, static_cast<int>(digits), 0};
  }

  static ValuePtr ToDecimal(ValuePtr value, Type type) {
    type.optional = value->type.optional;
    if (value->op == Op::Literal || value->op == Op::Missing) return Make({.op = value->op, .type = type, .text = value->text});
    if (value->type.kind == Kind::Decimal && value->type.precision == type.precision && value->type.scale == type.scale) return value;
    return Make({.op = Op::ToDecimal, .type = type, .parts = {std::move(value)}});
  }

  static ValuePtr ToFloat(ValuePtr value, Place place) {
    if (value->type.kind == Kind::Float) return value;
    if (value->op == Op::Literal) return Float(value->text, place);
    if (value->op == Op::Missing) return Make({.op = Op::Missing, .type = {Kind::Float, true}});
    const Type type{Kind::Float, value->type.optional};
    return Make({.op = Op::ToFloat, .type = type, .parts = {std::move(value)}});
  }

  // Arithmetic on numbers that are written out is a number that is written out, such as the 3600 in `seconds / (60 * 60)`, which is
  // not 0. One without a result stays as it is, and is an error for the rows that ask for it.
  static ValuePtr Calculated(Value value) {
    if (!std::ranges::all_of(value.parts, [](const auto& part) { return part->op == Op::Literal && part->type.kind != Kind::Decimal; })) return Make(std::move(value));
    if (value.type.kind == Kind::Int) {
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
      return wrong ? Make(std::move(value)) : Literal(Kind::Int, std::to_string(result));
    }
    const auto number = [&](std::size_t i) { return NearestFloat(value.parts[i]->text); };
    const double result = value.op == Op::Minus ? -number(0) : value.op == Op::Add ? number(0) + number(1) : value.op == Op::Subtract ? number(0) - number(1) :
                          value.op == Op::Multiply ? number(0) * number(1) : number(1) == 0 ? HUGE_VAL : number(0) / number(1);
    if (!std::isfinite(result)) return Make(std::move(value));
    std::array<char, 32> text;
    return Literal(Kind::Float, std::string(text.data(), std::to_chars(text.data(), text.data() + text.size(), result).ptr));
  }

  ValuePtr Bind(const Node& node) {
    detail::CheckStack();
    switch (node.kind) {
      case Node::Kind::Int: return WholeNumber(node.text, node.place);
      case Node::Kind::Decimal: return WithPoint(node.text, node.place);
      case Node::Kind::Float: return Float(node.text, node.place);
      case Node::Kind::Text: return Literal(Kind::Text, node.text);
      case Node::Kind::Bool: return Literal(Kind::Bool, node.text);
      case Node::Kind::Missing: return Make({.op = Op::Missing, .type = {Kind::Missing, true}});
      case Node::Kind::Name: return Named(node.text, node.place);
      case Node::Kind::Column: return OfRow(node);
      case Node::Kind::Minus: {
        const auto& of = *node.parts[0];
        if (of.kind == Node::Kind::Int) return WholeNumber("-" + of.text, node.place);
        if (of.kind == Node::Kind::Decimal) return WithPoint("-" + of.text, of.place);
        if (of.kind == Node::Kind::Float) return Float("-" + of.text, of.place);
        auto value = Bind(of);
        if (!Number(value->type.kind)) Refuse(node.place, "a minus is for numbers, and this is " + Name(value->type.kind));
        const auto type = value->type;
        return Calculated({.op = Op::Minus, .type = type, .parts = {std::move(value)}});
      }
      case Node::Kind::Arithmetic: return Arithmetic(node);
      case Node::Kind::Compare: {
        static const std::map<std::string, Op, std::less<>> signs{
            {"==", Op::Equal}, {"!=", Op::NotEqual}, {"<", Op::Less}, {"<=", Op::LessEqual}, {">", Op::Greater}, {">=", Op::GreaterEqual}};
        return Compare(signs.at(node.text), Bind(*node.parts[0]), Bind(*node.parts[1]), node.place);
      }
      case Node::Kind::Same: {
        auto sides = Comparable({Bind(*node.parts[0]), Bind(*node.parts[1])}, node.place);
        return Make({.op = Op::Same, .type = {Kind::Bool, false}, .parts = std::move(sides)});
      }
      case Node::Kind::Like: {
        std::vector<ValuePtr> sides{Bind(*node.parts[0]), Bind(*node.parts[1])};
        for (std::size_t i = 0; i < 2; ++i)
          if (sides[i]->type.kind != Kind::Text) Refuse(node.parts[i]->place, "`like` compares texts, and this is " + Name(sides[i]->type.kind));
        const Type type{Kind::Bool, sides[0]->type.optional || sides[1]->type.optional};
        return Make({.op = Op::Like, .type = type, .parts = std::move(sides)});
      }
      case Node::Kind::In: {
        std::vector<ValuePtr> parts;
        for (const auto& part : node.parts) parts.push_back(Bind(*part));
        if (parts[0]->type.kind == Kind::Missing) Refuse(node.place, "nothing equals missing", "ask `is missing` or `is present`");
        parts = Comparable(std::move(parts), node.place);
        const Type type{Kind::Bool, std::ranges::any_of(parts, [](const auto& part) { return part->type.optional; })};
        return Make({.op = Op::In, .type = type, .parts = std::move(parts)});
      }
      case Node::Kind::Between: {
        const auto value = Bind(*node.parts[0]);
        std::vector<ValuePtr> bounds;
        if (!node.lower_word.empty()) bounds.push_back(Compare(node.lower_word == "from" ? Op::GreaterEqual : Op::Greater, value, Bind(*node.parts[1]), node.place));
        if (!node.upper_word.empty()) bounds.push_back(Compare(node.upper_word == "through" ? Op::LessEqual : Op::Less, value, Bind(*node.parts.back()), node.place));
        if (bounds.size() == 1) return bounds[0];
        detail::ChargePlanWork(value->nodes);  // It stands in both, and can hold others of its kind.
        const Type type{Kind::Bool, bounds[0]->type.optional || bounds[1]->type.optional};
        return Make({.op = Op::And, .type = type, .parts = std::move(bounds)});
      }
      case Node::Kind::IsMissing: case Node::Kind::IsPresent: case Node::Kind::Not: case Node::Kind::And: case Node::Kind::Or: {
        Asked asked;
        return Condition(node, asked);
      }
      case Node::Kind::If: {
        Asked asked;
        auto condition = Condition(*node.parts[0], asked);
        if (condition->type.optional)
          Refuse(node.parts[0]->place, "this condition can be missing, and then neither side is right", "write `(…) otherwise false`, or ask `is missing` first");
        const auto branch = [&](std::size_t i, Facts& facts) {
          const Knowing knowing(known_, std::move(facts));
          return Bind(*node.parts[i]);
        };
        std::vector<ValuePtr> values;
        values.push_back(branch(1, asked.yes));
        values.push_back(branch(2, asked.no));
        values = InOneType(std::move(values), node.place);
        const auto type = values[0]->type.With(values[0]->type.optional || values[1]->type.optional);
        return Make({.op = Op::If, .type = type, .parts = {std::move(condition), std::move(values[0]), std::move(values[1])}});
      }
      case Node::Kind::Otherwise: return Otherwise(node);
      case Node::Kind::Call: return Call(node);
      case Node::Kind::Rows:
        Refuse(node.place, "these are many rows, and one value is needed",
               "write one of its columns, such as `" + Example(above_[Above(node)], &node) + "." + above_[Above(node)].columns.front().name + "`");
    }
    Refuse(node.place, "this has no value");
  }

  // Values that are compared with the first one, each in a type in which that asks for what it says.
  static std::vector<ValuePtr> Comparable(std::vector<ValuePtr> values, Place place) {
    // What is written out takes the type of the column beside it. A column does not, because not every int is a float.
    const auto has = [&](Kind k) { return std::ranges::any_of(values, [&](const auto& value) { return value->type.kind == k && (k == Kind::Float || value->op != Op::Literal); }); };
    if (has(Kind::Float) && has(Kind::Int)) Refuse(place, "an int is compared with a float, and not every int is one", kWhichFloat);
    return InOneType(std::move(values), place, " cannot be compared");
  }

  static ValuePtr Compare(Op op, ValuePtr left, ValuePtr right, Place place) {
    if (left->type.kind == Kind::Missing || right->type.kind == Kind::Missing) Refuse(place, "nothing equals missing", "ask `is missing` or `is present`");
    auto sides = Comparable({std::move(left), std::move(right)}, place);
    const Type type{Kind::Bool, sides[0]->type.optional || sides[1]->type.optional};
    return Make({.op = op, .type = type, .parts = std::move(sides)});
  }

  static constexpr auto kWhichFloat = "write `float(x)` for the one that is no float";
  // A float beside a decimal of a column: neither has all values of the other. A decimal that is written out takes the type of the float.
  static void NoDecimal(const std::vector<ValuePtr>& values, Place place) {
    for (const auto& value : values)
      if (value->type.kind == Kind::Decimal && value->op != Op::Literal) Refuse(place, "a decimal and a float have no exact result together", "write `float(x)` for the decimal");
  }

  // Values of which one is chosen, or that are compared: all in the type that they have in common.
  static std::vector<ValuePtr> InOneType(std::vector<ValuePtr> values, Place place, const std::string& wrong = " have no type in common") {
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
      else if (common == Kind::Decimal) value = value->type.kind == Kind::Missing ? Make({.op = Op::Missing, .type = exact.With(true)}) : ToDecimal(std::move(value), exact);
      else if (value->type.kind == Kind::Missing) value = Make({.op = Op::Missing, .type = {*common, true}});
    }
    return values;
  }

  ValuePtr Otherwise(const Node& node) {
    if (!node.readings.empty()) {
      std::string texts;
      for (const auto& reading : node.readings)
        if (std::ranges::any_of(reading.parts, [&](const Node* part) { return Bind(*part)->type.optional; })) texts += (texts.empty() ? "`" : ", or `") + reading.text + "`";
      if (!texts.empty()) Refuse(node.place, "`otherwise` can be read in two ways here", "write " + texts);
    }
    auto values = InOneType({Bind(*node.parts[0]), Bind(*node.parts[1])}, node.place);
    if (!values[0]->type.optional) Refuse(node.place, "this is never missing, so `otherwise` has nothing to do", "leave it out");
    const auto type = values[0]->type.With(values[1]->type.optional);
    return Make({.op = Op::Otherwise, .type = type, .parts = std::move(values)});
  }

  ValuePtr Arithmetic(const Node& node) {
    auto left = Bind(*node.parts[0]), right = Bind(*node.parts[1]);
    for (const auto* side : {&left, &right}) {
      const auto kind = (*side)->type.kind;
      if (kind == Kind::Instant) NotYet(node.place, "arithmetic with an instant");
      if (!Number(kind))
        Refuse(node.place, "`" + node.text + "` is for numbers, and one side is " + Name(kind), kind == Kind::Text ? "texts are joined by `concat(a, b)`" : "");
    }
    const bool divides = node.text == "/";
    const auto any = [&](Kind kind) { return left->type.kind == kind || right->type.kind == kind; };
    const bool nonzero = right->op == Op::Literal && NearestFloat(right->text) != 0;
    Type type{divides || any(Kind::Float) ? Kind::Float : any(Kind::Decimal) ? Kind::Decimal : Kind::Int,
              left->type.optional || right->type.optional || (divides && !nonzero)};
    if (any(Kind::Float)) NoDecimal({left, right}, node.place);
    const auto op = divides ? Op::Divide : node.text == "+" ? Op::Add : node.text == "-" ? Op::Subtract : Op::Multiply;
    if (type.kind == Kind::Decimal) {
      const auto a = Exact(*left).scale, b = Exact(*right).scale;
      type.precision = 38;
      type.scale = op == Op::Multiply ? a + b : std::max(a, b);
      if (type.scale > 38)
        Refuse(node.place, "this product has " + std::to_string(type.scale) + " digits after the point, and a decimal has at most 38", "write `float(x)` for both sides");
    }
    if (type.kind != Kind::Float || (divides && any(Kind::Decimal) && !any(Kind::Float))) return Calculated({.op = op, .type = type, .parts = {std::move(left), std::move(right)}});
    return Calculated({.op = op, .type = type, .parts = {ToFloat(std::move(left), node.parts[0]->place), ToFloat(std::move(right), node.parts[1]->place)}});
  }

  ValuePtr OfRow(const Node& node) {
    const auto& of = *node.parts[0];
    if (const auto row = Row(of)) {
      const auto& other = Seen(*row);
      const auto column = other.Find(node.text);
      if (!column) Refuse(node.place, "'" + other.name + "' has no column '" + node.text + "'", "it has " + List(other.columns));
      return OfFound(*row, *column);
    }
    // Also if a column has that name, as in `trades = count()`: a value has no columns.
    if (of.kind == Node::Kind::Name && of.text == source_.name) {
      const auto column = source_.Find(node.text);
      if (!column) Refuse(node.place, "'" + source_.name + "' has no column '" + node.text + "'", "it has " + List(source_.columns));
      if (Grouped() && scope_ == Scope::Line && !(out_.Find(node.text) && !equations_.contains(node.text))) Unknown(node.text, node.place);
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
    static const std::map<std::string, Op, std::less<>> aggregates{{"count", Op::Count}, {"sum", Op::Sum}, {"mean", Op::Mean}, {"min", Op::Min}, {"max", Op::Max}};
    const auto aggregate = aggregates.find(node.text);
    if (aggregate == aggregates.end()) {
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
    if (scope_ == Scope::Member) Refuse(node.place, "an aggregate inside of another one", "give the inner one a name in a table of its own");
    if (scope_ == Scope::Filter) Refuse(node.place, "`where` chooses the rows of the groups, and `" + node.text + "` is about a whole group", "a condition on the finished groups will be written `having`");
    const auto op = aggregate->second;
    if (node.parts.size() > 1 || (node.parts.empty() && op != Op::Count)) Refuse(node.place, "`" + node.text + "` takes one value");
    if (node.parts.empty()) return Make({.op = Op::Count, .type = {Kind::Int, false}});
    auto of = [&] {
      const Inside members(*this, Scope::Member);
      return Bind(*node.parts[0]);
    }();
    if ((op == Op::Sum || op == Op::Mean) && !Number(of->type.kind) && of->type.kind != Kind::Missing)
      Refuse(node.parts[0]->place, "`" + node.text + "` is for numbers, and this is " + Name(of->type.kind), of->type.kind == Kind::Bool ? "`count()` in a table with `where` counts those that are true" : "");
    of = Finished(std::move(of), node.parts[0]->place);
    if (op == Op::Count) return Make({.op = op, .type = {Kind::Int, false}, .parts = {std::move(of)}});
    if (op == Op::Sum) {
      const Type type{of->type.kind, false, of->type.kind == Kind::Decimal ? 38 : 0, of->type.scale};
      return Make({.op = op, .type = type, .parts = {std::move(of)}});
    }
    // A group has a row. A single one for the whole table can be without any.
    auto type = of->type.With(of->type.optional || out_.kind == TableCore::Kind::OneGroup);
    if (op == Op::Mean) type = {Kind::Float, type.optional};
    return Make({.op = op, .type = type, .parts = {std::move(of)}});
  }

  const Table& table_;
  const Core& above_;
  const std::map<std::string, std::size_t>& places_;
  const Constants& constants_;
  const TableCore& source_;
  TableCore out_{};
  std::map<std::string_view, const Line*> defined_;  // The lines of the whole table that give a name a value, and
  std::set<std::string_view> kept_;                  // the names that it keeps one by one.
  std::map<std::string, std::size_t> equations_, rows_;  // The names above, with their step.
  std::size_t inherited_ = 0;  // The first so many columns have a role in the source.
  Scope scope_ = Scope::Line;
  std::map<Fact, std::size_t> known_, asked_by_where_;  // What is there, and how many say so. The second holds for every row that is left.
};

// The text of a value that the caller gives, if the type of the parameter has the same value.
std::optional<std::string> GivenText(const quixote::Value& value, const Type& type) {
  const auto& have = value.type();
  const bool whole = have.integer_bits() != 0;
  switch (type.kind) {
    case Kind::Bool: return have == quixote::Type::Boolean ? std::optional<std::string>(value.as_bool() ? "true" : "false") : std::nullopt;
    case Kind::Text: return have.is_text() ? std::optional<std::string>(value.as_string()) : std::nullopt;
    case Kind::Int:
      if (!whole || (have == quixote::Type::UInt64 && !std::in_range<int64_t>(value.as_uint64()))) return {};
      return value.ToString();
    case Kind::Decimal: {
      if (!whole && have.id() != TypeId::Decimal128) return {};
      auto text = value.ToString();
      if (text.find('.') != text.npos) text.erase(text.find_last_not_of('0') + 1);
      if (text.back() == '.') text.pop_back();
      const auto point = std::min(text.find('.'), text.size());
      const auto after = text.size() - std::min(point + 1, text.size()), start = text.find_first_not_of("-0");
      const auto before = start == text.npos || start > point ? 0 : point - start;
      return std::cmp_less_equal(after, type.scale) && std::cmp_less_equal(before, type.precision - type.scale) ? std::optional(text) : std::nullopt;
    }
    case Kind::Float: {
      if (!have.is_floating() && !whole) return {};
      const auto near = [&](auto number) -> std::optional<double> {  // The same number, if there is one.
        const auto out = static_cast<double>(number);
        return out < std::ldexp(1.0, std::numeric_limits<decltype(number)>::digits) && static_cast<decltype(number)>(out) == number ? std::optional(out) : std::nullopt;
      };
      const auto same = have.is_floating() ? std::optional(value.as_double()) : have == quixote::Type::UInt64 ? near(value.as_uint64()) : near(value.as_int64());
      if (!same) return {};
      const double number = *same;
      std::array<char, 32> text;
      return std::string(text.data(), std::to_chars(text.data(), text.data() + text.size(), number).ptr);
    }
    case Kind::Instant: {
      if (have.id() != TypeId::Timestamp || have.timezone().empty()) return {};
      int64_t ticks = value.as_int64();
      const int64_t units = have.unit() == TimeUnit::Second ? 1'000'000'000 : have.unit() == TimeUnit::Milli ? 1'000'000 : have.unit() == TimeUnit::Micro ? 1'000 : 1;
      return __builtin_mul_overflow(ticks, units, &ticks) ? std::nullopt : std::optional(std::to_string(ticks));
    }
    case Kind::Missing: break;
  }
  return {};
}

// The constants of a program, one after the other.
class ConstantChecker {
 public:
  ConstantChecker(const Program& program, const std::map<std::string, quixote::Value>& params) : program_(program), params_(params) {
    std::vector<std::string> known, lacking;
    std::set<std::string_view> names;
    std::optional<Place> first;
    for (const auto& constant : program.constants) {
      if (!constant.type) continue;
      known.push_back(constant.name);
      names.insert(constant.name);
      if (constant.value || params.contains(constant.name)) continue;
      lacking.push_back("'" + constant.name + "'");
      if (!first) first = constant.place;
    }
    for (const auto& [name, value] : params)
      if (!names.contains(name))
        Refuse({}, "there is a value for '" + name + "', and the program has no such parameter", known.empty() ? "it has none" : "it has " + sancho::List(known));
    if (first) Refuse(*first, "the program needs values for its parameters: " + sancho::List(lacking), "the caller gives them by name, or the program has one, as in `parameter least : float = 0`");
  }

  // Those above `line`.
  const TableChecker::Constants& Above(std::size_t line) {
    for (; next_ < program_.constants.size() && program_.constants[next_].place.line < line; ++next_) {
      const auto& constant = program_.constants[next_];
      detail::ChargePlanWork();
      TableChecker checker(nothing_, none_, places_, values_);
      auto value = constant.type ? Parameter(constant, checker) : checker.Constant(*constant.value);
      values_.emplace(constant.name, std::move(value));
    }
    return values_;
  }

 private:
  ValuePtr Parameter(const Constant& parameter, TableChecker& checker) {
    const auto type = TypeOf(*parameter.type);
    const auto given = params_.find(parameter.name);
    if (given == params_.end()) return checker.Default(parameter, type);
    if (given->second.is_null()) {
      if (!type.optional) Refuse(parameter.place, "no value is given for '" + parameter.name + "', and its type allows none", "write `" + Name(type) + "?`");
      return Make({.op = Op::Missing, .type = type});
    }
    auto text = GivenText(given->second, type);
    if (!text)
      Refuse(parameter.place, "the value for '" + parameter.name + "' is the " + given->second.type().ToString() + " " + given->second.ToString() + ", which is no " + Name(type), {}, ErrorCode::Type);
    return Make({.op = Op::Given, .type = type, .text = std::move(*text)});
  }

  const Program& program_;
  const std::map<std::string, quixote::Value>& params_;
  // Constants stand in no table, so there is nothing that they could read but each other.
  const Table nothing_{};
  const Core none_{TableCore{.kind = TableCore::Kind::Input, .name = {}, .place = {}}};
  const std::map<std::string, std::size_t> places_{{"", 0}};
  TableChecker::Constants values_;
  std::size_t next_ = 0;
};
}  // namespace

Core Check(const Program& program, const std::map<std::string, quixote::Value>& params) {
  Core core;
  std::map<std::string, std::size_t> places;
  ConstantChecker constants(program, params);
  for (const auto& input : program.inputs) {
    places[input.name] = core.size();
    core.push_back(CheckInput(input));
  }
  for (const auto& table : program.tables) {
    core.push_back(TableChecker(table, core, places, constants.Above(table.place.line)).Run());
    places[table.name] = core.size() - 1;
  }
  (void)constants.Above(std::size_t(-1));
  return core;
}
}  // namespace quixote::sancho
