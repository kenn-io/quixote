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
#include "decimal.h"
#include "plan_work.h"
#include "sancho/core.h"
#include "sancho/days.h"
#include "sancho/functions.h"
#include "sancho/known.h"
#include "sancho/values.h"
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
    case Type::Kind::Duration: return "duration";
    case Type::Kind::Date: return "date";
    case Type::Kind::TimeOfDay: return "time_of_day";
    case Type::Kind::Period: return "period";
    case Type::Kind::Decimal: return "decimal";
    case Type::Kind::Missing: return "missing";
  }
  return {};
}

std::string Name(const Type& type) {
  if (type.kind == Type::Kind::Decimal) return "decimal(" + std::to_string(type.precision) + ", " + std::to_string(type.scale) + ")";
  return Name(type.kind) + (type.zone.empty() ? "" : " in \"" + type.zone + "\"");
}

// A day that ends nowhere, because nobody says in which time zone it is one.
bool NoPlace(const Type& type) { return type.kind == Type::Kind::Date && type.zone.empty(); }
constexpr const char* kNoPlace = "nobody knows when this day has ended without its place";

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
using Op = Value::Op;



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
// All that a program can name in a row of the table.
std::string ListOf(const TableCore& table) {
  std::vector<std::string> names;
  for (const auto& [name, defined] : table.definitions) names.push_back(name);
  return List(table.columns) + (names.empty() ? "" : ", and defined: " + sancho::List(names));
}
const Defined* DefinedIn(const TableCore& table, std::string_view name) {
  const auto at = table.definitions.find(name);
  return at == table.definitions.end() ? nullptr : &at->second;
}

[[noreturn]] void OnlyMeasures(const Node& node) {
  Refuse(node.place, "only a measure takes a condition, and '" + node.text + "' is none", "a function takes one for the rows it goes over, as in `max(near.price where near.size > 1)`");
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
      if (c.type.kind != Kind::Instant && c.type.kind != Kind::Date) Refuse(of.type.place, "a time is an instant or a day in some place, and not " + Name(c.type.kind));
      if (NoPlace(c.type)) Refuse(of.type.place, kNoPlace, "write for example `time " + c.name + " : date in \"America/New_York\"`");
      if (c.type.optional) Refuse(of.type.place, "a time cannot be missing", "write the type without `?`");
      out.time = column;
      out.clock = true;
      return;
  }
}

Type TypeOf(const TypeName& type) {
  constexpr std::array kinds{Kind::Bool, Kind::Int, Kind::Decimal, Kind::Float, Kind::Text, Kind::Instant, Kind::Duration, Kind::Date, Kind::TimeOfDay};
  const auto kind = std::ranges::find(kinds, type.name, [](Kind k) { return Name(k); });
  if (kind == kinds.end()) {
    if (words::Has(words::kTypesLater, type.name)) NotYet(type.place, "the type " + type.name);
    Refuse(type.place, "there is no type '" + type.name + "'", "the types are bool, int, decimal(p, s), float, text, instant, date, date in \"America/New_York\", time_of_day, duration");
  }
  return {*kind, type.optional, type.precision, type.scale, type.zone.empty() ? "" : ZoneName(type.zone, type.zone_place)};
}

TableCore CheckInput(const Input& input) {
  TableCore out{.kind = TableCore::Kind::Input, .name = input.name, .place = input.place};
  for (const auto& c : input.columns) out.Add({c.name, TypeOf(c.type), c.place, {}});
  std::vector<bool> key(input.columns.size()), series(input.columns.size());
  for (const auto& role : input.roles) CheckRole(role, input.columns[role.column], key, series, out);
  if (input.known) {
    const auto& known = *input.known;
    const std::string time = out.time ? out.columns[*out.time].name : "";
    const bool later = known.kind == Node::Kind::Arithmetic && known.text == "+" && known.parts[1]->kind == Node::Kind::Duration;
    const auto& from = later ? *known.parts[0] : known;
    if (!out.time) Refuse(known.place, "'" + input.name + "' has no time from which this could count", "a line `time ts : instant` says when a row was");
    if (from.kind != Node::Kind::Name || from.text != time) Refuse(known.place, "this says how long after its time a row is known", "write for example `known " + time + " + 2 h`");
    if (later) out.delay = std::stoll(known.parts[1]->text);
  }
  return out;
}

// What the text of a table with parameters sees of the program: only what stands above that text, and not what stands above a use.
struct Sight {
  const Pattern* pattern = nullptr;  // Null for all other text, which sees everything above it.
  bool defining = false;  // Whether the text is a definition, which is about the table itself. Else it is about the source of that.
  const Seen* seen = nullptr;  // What the file sees that has the text, also further down.

  // The value or the table that the text calls so, by the name which that has inside. Null if there is none.
  const std::string* ValueOf(const std::string& name) const { return Find(pattern ? pattern->constants : *seen, name); }
  const std::string* TableOf(const std::string& name) const { return Find(pattern ? pattern->tables : *seen, name); }
  static const std::string* Find(const Seen& in, const std::string& name) {
    const auto at = in.find(name);
    return at == in.end() ? nullptr : &at->second;
  }
  // Whoever reads the text then does not know the columns of its source, nor how that is called where the text is used.
  bool SourceIsGiven() const { return pattern && pattern->Find(pattern->body.source); }
  // How the text calls the table that it is about. Nothing if it cannot: another file can have a table of its own with this name.
  std::string NameOf(const TableCore& source) const {
    if (pattern && defining) return Shown(pattern->name);
    if (SourceIsGiven()) return pattern->body.source;
    auto name = Shown(source.name);
    const auto* const table = TableOf(name);
    return table && *table == source.name ? name : "";
  }

  // What a name means that is no row of a condition around it and that the text does not make itself. All who ask that ask here. If the name stands
  // `before_dot`, it is a row, and values play no part.
  enum class Is : uint8_t { Source, OfSource, Value, Table, Nothing };
  Is Of(const std::string& name, Place place, const TableCore& source, bool before_dot, const std::map<std::string, ValuePtr>& constants, const std::map<std::string, std::size_t>& tables) const {
    const auto* defined = DefinedIn(source, name);
    const bool row = defined && defined->kind == Defined::Kind::Row;
    if (before_dot && name == NameOf(source)) {
      if (row) Refuse(place, "'" + name + "' is the table itself and also a row that is defined in it", "choose another name for the row");
      return Is::Source;
    }
    if (row || (!before_dot && (defined || source.Find(name)))) {
      NeedOneMeaning(name, place, source, row, constants, tables);
      return Is::OfSource;
    }
    if (!before_dot && Has(constants, ValueOf(name))) return Is::Value;
    return Has(tables, TableOf(name)) ? Is::Table : Is::Nothing;
  }

 private:
  template <class Above>
  static bool Has(const Above& above, const std::string* inside) { return inside && above.contains(*inside); }

  // Whoever reads the text would take the name for what stands above it, and not for something of a table that is given or that only another file has.
  void NeedOneMeaning(const std::string& name, Place place, const TableCore& source, bool row, const std::map<std::string, ValuePtr>& constants, const std::map<std::string, std::size_t>& tables) const {
    if (pattern ? !SourceIsGiven() || (defining && pattern->columns.contains(name)) : !NameOf(source).empty()) return;
    const bool value = Has(constants, ValueOf(name));
    if (!value && !Has(tables, TableOf(name))) return;
    const std::string what = value ? "value" : "table";
    Refuse(place, "'" + name + "' is a " + what + " above and also " + (row ? "defined in" : "a column of") + " '" + source.name + "'" + (pattern ? "" : " in " + LineOf(source.place, place)),
           pattern && row ? "choose another name for the " + what + ", or give the row a name with `let`"
                          : (pattern && !defining ? "write `" + pattern->body.source + "." + name + "` for the column, or " : "") + "choose another name for the " + what);
  }
};

// The rows of another table that a condition chooses from, or that a function goes over. There a name by itself is that of the current row, and a
// column of the rows has their name in front. Whoever means the rows and leaves that out would get an error about the wrong table, or no error at
// all where both have the column. This is for the messages.
struct ChosenRows {
  // What a name by itself is where it stands, and how else to write it. Empty if it is nothing there.
  struct Meant {
    std::string is, instead;
  };
  const TableCore& table;
  const Node& rows;   // Where they are written out, or their name.
  bool in_condition;  // Whether this is the condition of the rows themselves, where one of them has a name.

  static Meant Here(Sight::Is is, const Sight& sight, const TableCore& source, const std::string& name) {
    if (is == Sight::Is::Value) return {"a value of the program", "give that value another name"};
    if (is != Sight::Is::OfSource) return {};
    const auto own = sight.NameOf(source);
    return {"that of the current row", own.empty() ? "" : "`" + own + "." + name + "` for the current row"};
  }
  bool Have(const std::string& column) const { return table.Find(column) || DefinedIn(table, column); }
  [[noreturn]] void Refuse(const std::string& column, Place place, const Meant& meant) const;
};

// What stands in the text of a table with parameters and was of no use, or of use, for one table that is made with it: marks for later data,
// and each `otherwise`.
struct Needless {
  using At = std::pair<std::size_t, std::size_t>;
  static At Of(Place place) { return {place.line, place.column}; }
  std::set<At> needed;
  std::map<At, std::pair<Place, std::string>> needless;
};

class TableChecker {
 public:
  // How a program writes a name or a column of a row, or nothing for all else.
  static std::string Written(const Node& node) {
    if (node.kind == Node::Kind::Name || node.kind == Node::Kind::Constant || node.kind == Node::Kind::Table || node.kind == Node::Kind::Source) return node.text;
    const auto of = node.kind == Node::Kind::Column ? Written(*node.parts[0]) : "";
    return of.empty() ? "" : of + "." + node.text;
  }
  // For a message: what chooses the series or the key of `other`, in the words of `rows` as far as they are such names.
  static std::vector<std::string> Keys(const TableCore& other, const Node* rows) {
    std::vector<std::string> keys;
    if (rows) for (const auto& part : rows->parts) keys.push_back(Written(*part));
    const bool by_key = rows && rows->kind == Node::Kind::ByKey;
    if ((!by_key && keys.size() != other.series.size()) || std::ranges::find(keys, "") != keys.end()) {
      keys.clear();
      for (const auto s : by_key ? other.keys : other.series) keys.push_back(other.columns[s].name);
    }
    return keys;
  }
  // What goes over rows of its own.
  static bool HasItsOwn(const Node& node) {
    return node.kind == Node::Kind::Rows || node.kind == Node::Kind::ByKey ||
           (node.kind == Node::Kind::Call && (node.along || words::Has(words::kFunctionsOfRows, node.text) || node.text == "exists" || node.text == "prior" || node.text == "next"));
  }
  // The first place in a function where rows of another table are written out that it goes over.
  static const Node* RowsIn(const Node& node) {
    detail::CheckStack();
    if (node.kind == Node::Kind::Rows) return &node;
    for (const auto& part : node.parts)
      if (part->kind != Node::Kind::Call || !HasItsOwn(*part))
        if (const auto* rows = RowsIn(*part)) return rows;
    return node.condition ? RowsIn(*node.condition) : nullptr;
  }
  static bool IsFunction(const std::string& name) { return FindFunction(name) || words::Has(words::kFunctionsOfRows, name) || name == "exists" || name == "prior" || name == "next"; }
  using Constants = std::map<std::string, ValuePtr>;
  TableChecker(const Table& table, const Core& above, const std::map<std::string, std::size_t>& places, const Constants& constants, Uses& uses, Sight sight = {}, Needless* needless = nullptr)
      : table_(table), above_(above), places_(places), constants_(constants), uses_(uses), sight_(sight), needless_(needless), source_(above[places.at(table.source)]) {
    out_.kind = table.kind == Table::Kind::Rows ? TableCore::Kind::Rows :
                table.kind == Table::Kind::Groups ? TableCore::Kind::Groups : TableCore::Kind::OneGroup;
    out_.name = table.name;
    out_.place = table.place;
    out_.source = places.at(table.source);
    out_.hindsight = table.hindsight;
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
    else if (type.kind == Kind::Decimal && exact) value = ToDecimal(Keeps(std::move(value), parameter, type), type, parameter.value->place);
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
    if (!Grouped()) InheritRoles();
    if (table_.where) Where(*table_.where);
    if (Grouped()) GroupKeys();
    for (const auto& line : table_.lines) {
      if (line.kind == Line::Kind::Where) {
        if (line.hindsight) Refuse(line.place, "a `where` that looks ahead makes a whole table that does", "write `hindsight table " + table_.name + "`");
        if (Grouped() && !equations_.empty())
          Refuse(line.place, "`where` chooses the rows of the groups, so it stands above the lines that calculate", "for a condition on the finished groups write `having`");
        Where(*line.value);
        continue;
      }
      if (line.kind == Line::Kind::Keep) {
        const auto first = out_.columns.size();
        const auto measure = [&](const auto& kept) {
          const auto* defined = DefinedIn(source_, kept.first);
          if (!defined && !source_.Find(kept.first)) Unknown(kept.first, kept.second);
          return defined && defined->kind == Defined::Kind::Measure;
        };
        if (Grouped() && (line.all || !std::ranges::all_of(line.names, measure)))
          Refuse(line.place, "`keep` is for a table of rows, or for measures", "a group has many rows; write for example `price = max(price)`");
        if (line.all) KeepAll(line);
        else for (const auto& [name, place] : line.names) DefinedIn(source_, name) ? KeepDefined(name, place) : Keep(name, place);
        for (auto c = first; c < out_.columns.size(); ++c) {
          out_.columns[c].hindsight = line.hindsight;
          out_.columns[c].from_all = line.all;
        }
        continue;
      }
      if (line.kind == Line::Kind::Having) {
        Asked asked;
        out_.having.push_back({AtEnd(Condition(*line.value, asked)), line.value->place});
        continue;
      }
      if (line.kind == Line::Kind::Sort) {
        out_.sorted = true;
        for (const auto& [key, down] : line.keys) out_.sort.push_back({AtEnd(Finished(Bind(*key), key->place)), key->place, down});
        continue;
      }
      if (line.kind == Line::Kind::First) {
        out_.first = Size(*line.value, Kind::Int);
        out_.first_place = line.place;
        for (const auto& [name, place] : line.names) out_.for_each.push_back(ColumnHere(name, place));
        continue;
      }
      if (line.kind == Line::Kind::Only) {
        for (const auto& [name, place] : line.names) (void)ColumnHere(name, place);
        continue;
      }
      if (line.kind == Line::Kind::Let && line.value->kind == Node::Kind::Rows) {
        const auto many = Many(*line.value);
        Define(line);
        many_[line.name] = *many;
        continue;
      }
      if (line.kind == Line::Kind::Let) {
        if (const auto row = IsOnlyRow(*line.value) ? ByKey(*line.value, PlaceOf(*line.value), {}) : Row(*line.value)) {
          Define(line);
          rows_[line.name] = *row;
          continue;
        }
      }
      const auto value = Finished(Bind(*line.value), line.value->place);
      Define(line);
      equations_[line.name] = out_.steps.size();
      if (IsWritten(*line.value)) renames_.insert(out_.steps.size());
      if (line.kind == Line::Kind::Equation) out_.Add({line.name, value->type, line.place, Own(out_.steps.size(), value->type), line.hindsight});
      out_.steps.emplace_back(value);
    }
    if (out_.columns.empty())
      Refuse(table_.place, "the table '" + table_.name + "' has no columns", "write a line for each column, such as `paid = price * size`, or `keep price`");
    out_.at_most_one = out_.kind == TableCore::Kind::OneGroup || (!Grouped() && source_.at_most_one);
    out_.exactly_one = (out_.kind == TableCore::Kind::OneGroup || (!Grouped() && source_.exactly_one && out_.where.empty())) && out_.having.empty() && !out_.first;
    for (std::size_t s = 0; s < out_.steps.size(); ++s)
      if (const auto* lookup = std::get_if<Lookup>(&out_.steps[s])) NeedNoRows(*lookup, s);
    if (passes_) PassOn(source_, out_, [&](const std::string& name) {
      const auto here = out_.Find(name);
      return here && out_.columns[*here].value->op == Op::Source && out_.columns[*here].value->index == source_.Find(name);
    });
    // A `where` below a column says something about that one, too.
    for (auto& column : out_.columns) column.type.optional = column.type.optional && !known_.contains(FactOf(*column.value));
    return std::move(out_);
  }

  // A lookup is made once for each row of this table, before anything goes over rows of another one. So its keys and its cut cannot read those,
  // unless an aggregate goes over them. Its condition reads only its own.
  void NeedNoRows(const Lookup& lookup, std::size_t step) const {
    const auto need = [&](const ValuePtr& value, std::optional<std::size_t> inside) {
      if (value && ReadsRows(*value, inside)) NotYet(lookup.place, "a lookup for each row of another table", "look it up in that table first, as a column of its own, and read that one here");
    };
    for (const auto& key : lookup.keys) need(key, {});
    for (const auto* bound : {&lookup.lower, &lookup.upper, &lookup.known}) need(*bound, {});
    need(lookup.where, step);
  }
  bool ReadsRows(const Value& value, std::optional<std::size_t> inside) const {
    detail::CheckStack();
    if (value.op == Op::Found) {
      const auto* lookup = std::get_if<Lookup>(&out_.steps[value.step]);
      return lookup && lookup->many && value.step != inside;
    }
    if (value.window.kind == Window::Kind::Other) inside = value.step;
    return std::ranges::any_of(value.parts, [&](const auto& part) { return ReadsRows(*part, inside); });
  }

  // Checks the body of a definition by itself, for a row of the source or for all of its rows, and tells what it is.
  Defined::Kind Try(const Node& body, const std::string& name, bool measure) {
    if (!measure) InheritRoles();
    const bool row = !measure && Row(body);
    const auto value = row ? nullptr : Finished(Bind(body), body.place);
    // Also through a lookup, as in `last(quotes of last(sym) through max(ts)).bid`.
    const auto finds = [](const Step& step) {
      const auto* lookup = std::get_if<Lookup>(&step);
      const auto of_members = [](const ValuePtr& part) { return part && OfMembers(*part); };
      return lookup && (std::ranges::any_of(lookup->keys, of_members) || of_members(lookup->lower) || of_members(lookup->upper) || of_members(lookup->known) || of_members(lookup->where));
    };
    if (measure && !OfMembers(*value) && std::ranges::none_of(out_.steps, finds)) Refuse(body.place, "the measure '" + name + "' is no value of many rows", "a value of one row has a name by `define " + name + " = …`");
    for (std::size_t s = 0; s < out_.steps.size(); ++s)
      if (const auto* lookup = std::get_if<Lookup>(&out_.steps[s])) NeedNoRows(*lookup, s);
    return row ? Defined::Kind::Row : measure ? Defined::Kind::Measure : Defined::Kind::Value;
  }
  static bool OfMembers(const Value& value) {
    detail::CheckStack();
    return (Aggregates(value) && value.window.kind == Window::Kind::Members) || std::ranges::any_of(value.parts, [](const auto& part) { return OfMembers(*part); });
  }

  // Hands on each definition all of whose columns `stays`.
  static void PassOn(const TableCore& from, TableCore& to, const std::function<bool(const std::string&)>& stays) {
    for (const auto& [name, defined] : from.definitions)
      if (Fields(*defined.body, stays)) to.definitions.emplace(name, defined);
  }
  // Whether `stays` is true for each column that a body names.
  static bool Fields(const Node& node, const std::function<bool(const std::string&)>& stays) {
    detail::CheckStack();
    detail::ChargePlanWork();
    if (node.kind == Node::Kind::Field) return stays(node.text);
    const auto all = [&](const NodePtr& part) { return !part || Fields(*part, stays); };
    return std::ranges::all_of(node.parts, all) && all(node.lower) && all(node.upper) && all(node.known) && all(node.valid_for) && all(node.condition);
  }

  // `keep only`: another table with some columns of this one, which stands at `source` and has the same name. Its rows are the same, in
  // the same order.
  static TableCore Only(const TableCore& of, std::size_t source, const Line& line) {
    TableCore out{.kind = TableCore::Kind::Rows, .name = of.name, .place = of.place, .at_most_one = of.at_most_one, .exactly_one = of.exactly_one, .source = source, .sorted = of.sorted, .follows = of.sorted};
    const auto kept = [&](const std::vector<std::size_t>& columns) { return std::ranges::all_of(columns, [&](auto c) { return out.Find(of.columns[c].name).has_value(); }); };
    const auto places = [&](const std::vector<std::size_t>& columns) {
      std::vector<std::size_t> in;
      for (const auto c : columns) in.push_back(*out.Find(of.columns[c].name));
      return in;
    };
    for (const auto& [name, place] : line.names) {
      if (out.Find(name)) Refuse(place, "'" + name + "' stands here twice");
      const auto column = *of.Find(name);
      const auto type = of.columns[column].type;
      out.Add({name, type, of.columns[column].place, Make({.op = Op::Source, .type = type, .index = column})});
    }
    PassOn(of, out, [&](const std::string& name) { return out.Find(name).has_value(); });
    if (kept(of.keys)) out.keys = places(of.keys);
    if (!kept(of.series) || (of.time && !kept({*of.time})) || !kept(of.ties)) return out;  // Then it has no order that a program could use.
    out.series = places(of.series), out.ties = places(of.ties);
    if (of.time) out.time = places({*of.time})[0];
    out.clock = of.clock, out.delay = of.delay, out.period = of.period, out.hindsight = of.hindsight;
    if (out.clock && !out.hindsight)
      for (const auto& [name, place] : line.names) out.columns[*out.Find(name)].hindsight = of.columns[*of.Find(name)].hindsight;
    return out;
  }

 private:
  // The place of a column of this table.
  std::size_t ColumnHere(const std::string& name, Place place) const {
    const auto column = out_.Find(name);
    if (!column) Refuse(place, "there is no column '" + name + "' in this table", "it has " + List(out_.columns));
    return *column;
  }
  // Makes a value of the end of the table a step.
  ValuePtr AtEnd(const ValuePtr& value) {
    out_.steps.emplace_back(value);
    return Own(out_.steps.size() - 1, value->type);
  }

  // Where a name stands. A Member is one of the rows of a group, a Filter chooses them, and a Key puts them into groups.
  enum class Scope : uint8_t { Line, Member, Filter, Key };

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

  // `o` in `count(trades as o where o.price > price)`. It counts only in the text that has it: a definition that is written out there can
  // have an `o` of its own, and so can what the program gives to it.
  struct RowName {
    std::string text;
    std::uint32_t use;
    bool Is(const Node& node) const { return node.kind == Node::Kind::Name && node.text == text && node.place.use == use; }
  };
  struct Alias {
    RowName name;
    std::size_t step;
    const Node* rows;  // Where they are written out.
  };

  // While it lives, names mean those of a row of the group. What an `if` around it has asked was about the group, and not about
  // its rows. An error also has to leave things as they were, because each Knowing around it takes back what it has added.
  class Inside {
   public:
    Inside(TableChecker& checker, Scope scope)
        : checker_(checker), scope_(std::exchange(checker.scope_, scope)), known_(std::exchange(checker.known_, checker.asked_by_where_)),
          alias_(std::exchange(checker.alias_, {})), walking_(std::exchange(checker.walking_, {})),
          beyond_(std::exchange(checker.beyond_, alias_ ? std::optional(alias_->name) : checker.beyond_)), chosen_(std::exchange(checker.chosen_, nullptr)) {}
    ~Inside() {
      checker_.chosen_ = chosen_;
      checker_.alias_ = std::move(alias_);
      checker_.walking_ = walking_;
      checker_.beyond_ = std::move(beyond_);
      checker_.scope_ = scope_;
      checker_.known_ = std::move(known_);
    }
    Inside(const Inside&) = delete;
    Inside& operator=(const Inside&) = delete;

   private:
    TableChecker& checker_;
    const Scope scope_;
    std::map<Fact, std::size_t> known_;
    // The row of another table that stands beside the current one. A look along this table makes other rows the current one, and has none beside it.
    std::optional<Alias> alias_;
    const std::optional<std::size_t> walking_;
    std::optional<RowName> beyond_;
    const ChosenRows* const chosen_;
  };

  void Where(const Node& node) {
    if (along_) Refuse(node.place, "`where` chooses the rows, and a line above it already looks at other rows (line " + std::to_string(along_->line) + ")", "put `where` first, or choose in a table below: `table t: each row of " + table_.name + " where …`");
    Asked asked;
    {
      choosing_ = !Grouped();
      const Inside rows(*this, Grouped() ? Scope::Filter : Scope::Line);
      out_.where.push_back(Condition(node, asked));
      choosing_ = false;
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
    for (const auto* at = value.get(); at->op == Op::Source || at->op == Op::Key || at->op == Op::Own || at->op == Op::Found;) {
      out.insert(FactOf(*at));
      if (at->op == Op::Found) out.insert(RowThere(at->step));
      if (at->op != Op::Own) break;
      at = std::get<ValuePtr>(out_.steps[at->step]).get();  // Another name for the same.
    }
    return out;
  }
  static constexpr std::size_t kOfProgram = std::size_t(-2);  // The step of a constant that can be missing.
  static Fact RowThere(std::size_t lookup) { return {Op::Found, lookup, std::size_t(-1)}; }

  // A group key as a value of the group.
  ValuePtr OfKey(std::size_t key) const {
    const auto& column = out_.columns[key];
    return Known({.op = Op::Key, .type = column.type.With(column.type.optional && !known_.contains(FactOf(*column.value))), .index = key});
  }

  // A column of the row that a lookup has found.
  ValuePtr OfFound(std::size_t lookup, std::size_t column) const {
    const auto type = Seen(lookup).columns[column].type;
    if (Seen(lookup).exactly_one) return Make({.op = Op::Found, .type = type, .index = column, .step = lookup});
    return Known({.op = Op::Found, .type = type.With(type.optional || !known_.contains(RowThere(lookup))), .index = column, .step = lookup});
  }

  QUIXOTE_OWN_FRAME ValuePtr Condition(const Node& node, Asked& asked) {
    detail::CheckStack();
    switch (node.kind) {
      // Conditions nest as deep as a program likes, so what these make stands in frames that end before the next level begins.
      case Node::Kind::Not: return Negated(Condition(*node.parts[0], asked), asked);
      case Node::Kind::And: case Node::Kind::Or: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        const bool both = node.kind == Node::Kind::And;
        Asked right;
        auto a = Condition(*node.parts[0], asked);
        auto b = ConditionBehind(*node.parts[1], both ? asked.yes : asked.no, right);
        return Joined(both, std::move(a), std::move(b), asked, right);
      }();
      case Node::Kind::IsMissing: case Node::Kind::IsPresent: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        const auto& of = *node.parts[0];
        const auto row = Row(of);
        const auto value = row ? OfFound(*row, Always(Seen(*row))) : Finished(Bind(of), of.place);
        (node.kind == Node::Kind::IsPresent ? asked.yes : asked.no) = row ? Facts{RowThere(*row)} : There(value);
        auto missing = Make({.op = Op::IsMissing, .type = {Kind::Bool, false}, .parts = {value}});
        return node.kind == Node::Kind::IsMissing ? missing : Make({.op = Op::Not, .type = {Kind::Bool, false}, .parts = {std::move(missing)}});
      }();
      default: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        auto value = Bind(node);
        if (value->type.kind != Kind::Bool)
          Refuse(node.place, value->type.kind == Kind::Missing ? "a condition is true or false, and this is missing" : "a condition is true or false, and this is of the type " + Name(value->type));
        return value;
      }();
    }
  }
  QUIXOTE_OWN_FRAME static ValuePtr Negated(ValuePtr value, Asked& asked) {
    std::swap(asked.yes, asked.no);
    const auto type = value->type;
    return Make({.op = Op::Not, .type = type, .parts = {std::move(value)}});
  }
  // The right side of an `and` or `or`, which counts only if these facts hold.
  QUIXOTE_OWN_FRAME ValuePtr ConditionBehind(const Node& node, const Facts& facts, Asked& asked) {
    const Knowing knowing(known_, facts);
    return Condition(node, asked);
  }
  QUIXOTE_OWN_FRAME static ValuePtr Joined(bool both, ValuePtr a, ValuePtr b, Asked& asked, Asked& right) {
    auto either = Intersection(both ? asked.no : asked.yes, both ? right.no : right.yes);
    auto all = Union(std::move(both ? asked.yes : asked.no), std::move(both ? right.yes : right.no));
    asked = both ? Asked{std::move(all), std::move(either)} : Asked{std::move(either), std::move(all)};
    const Type type{Kind::Bool, a->type.optional || b->type.optional};
    return Make({.op = both ? Op::And : Op::Or, .type = type, .parts = {std::move(a), std::move(b)}});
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
    out_.delay = source_.delay;
    out_.period = source_.period;
    out_.sorted = out_.follows = source_.sorted;
    inherited_ = out_.columns.size();
  }

  void GroupKeys() {
    // Keys that are made from the time of the rows, and how much later than their time, or than the end of their period, the rows of such a group are known.
    std::vector<std::pair<std::size_t, AsTime>> moments;
    std::optional<std::size_t> chosen;
    for (const auto& key : table_.keys) {
      if (out_.Find(key.name)) Refuse(key.place, "the group key '" + key.name + "' is there twice");
      const auto value = [&] {
        const Inside rows(*this, Scope::Key);
        if (const auto* defined = DefinedIn(source_, key.name)) {
          if (!key.value) return Finished(Use(key.name, *defined, key.place), key.place);
          if (key.value->kind != Node::Kind::Name || key.value->text != key.name) Again(key.name, *defined, key.place);
        }
        if (key.value) return Finished(Bind(*key.value), key.value->place);
        const auto column = source_.Find(key.name);
        if (!column) Unknown(key.name, key.place);
        return OfSource(*column);
      }();
      const auto place = out_.columns.size();
      out_.Add({key.name, value->type, key.place, value});
      out_.keys.push_back(place);
      auto later = Later(*value);
      // Without a clock a day puts the groups in order if the program says so. Most dates are no time of their row.
      if (key.time && !later && !source_.clock && value->type.kind == Kind::Date && !value->type.optional) later = AsTime{};
      const bool has_later = later.has_value();
      if (later) moments.emplace_back(place, *std::move(later));
      if (!key.time) continue;
      if (!has_later && NoPlace(value->type)) Refuse(key.place, kNoPlace, "write for example `time " + key.name + " = date(…, \"America/New_York\")`");
      if (!has_later) Refuse(key.place, "'" + key.name + "' is not made from the time of '" + source_.name + "'", "a time is that of the rows, or for example `floor(" + (source_.time ? source_.columns[*source_.time].name : "ts") + ", 5 min)`");
      if (chosen) Refuse(key.place, "a table has one time");
      chosen = moments.size() - 1;
    }
    out_.ties = out_.keys;
    if (moments.size() > 1 && !chosen)
      Refuse(table_.keys[moments[1].first].place, "the keys '" + table_.keys[moments[0].first].name + "' and '" + table_.keys[moments[1].first].name + "' are both times",
             "write `time` in front of the one that puts the groups in order, as in `time " + table_.keys[moments[0].first].name + "`");
    if (moments.empty()) return;
    const auto& [time, later] = moments[chosen.value_or(0)];
    out_.time = time;
    out_.clock = source_.clock;
    if (source_.clock) {
      const auto delay = later.delay + source_.delay;
      if (delay > std::numeric_limits<int64_t>::max()) Refuse(table_.keys[time].place, "a group would be known more than 292 years after its beginning");
      out_.delay = static_cast<int64_t>(delay);
      out_.period = later.period;
    }
    for (const auto k : out_.keys)
      if (k != time) out_.series.push_back(k);
  }

  std::string HowToOrder(const TableCore& table) const {
    if (table.kind != TableCore::Kind::Groups || !above_[table.source].time) return "a line `time ts : instant` in the input says when a row was";
    const auto& time = above_[table.source].columns[*above_[table.source].time];
    return "a group key made from the time puts them in order, such as `" + (time.type.kind == Kind::Date ? "week = floor(" + time.name + ", 1 week)`" : "day = date(" + time.name + ", \"America/New_York\")`");
  }

  // A group key that gives the groups a time: how long after it the last row of a group can come, or after the end of its period.
  struct AsTime {
    detail::Int128 delay = 0;
    std::optional<Period> period = {};
  };
  std::optional<AsTime> Later(const Value& key) const {
    if (!source_.clock) return key.type.kind == Kind::Instant && !key.type.optional ? std::optional<AsTime>(AsTime{}) : std::nullopt;
    if (NoPlace(key.type)) return {};  // The same day ends elsewhere at another time.
    const auto is_time = [&](const Value& value) { return value.op == Op::Source && value.index == source_.time; };
    if (is_time(key)) return AsTime{0, source_.period};
    // The period of a row of the source ends so much after its time, and can reach over the end of the group.
    const auto rest = [&]() -> int64_t { return source_.period ? RestOfPeriod(*source_.period, source_.columns[*source_.time].type.kind == Kind::Instant) : 0; };
    if (IsDayOf(key) && is_time(*key.parts[0])) return AsTime{rest()};  // A day counts from its end, so all of it is there.
    if (FloorsToPeriod(key)) {
      const auto& of = *key.parts[0];
      if (!is_time(of) && !(IsDayOf(of) && is_time(*of.parts[0]))) return {};
      const auto period = PeriodOf(key);
      return AsTime{source_.period && !Divides(*source_.period, period) ? rest() : 0, period};
    }
    if (key.op == Op::Function && key.text == "floor" && key.parts.size() == 2 && key.parts[1]->type.kind == Kind::Duration && is_time(*key.parts[0]))
      return AsTime{detail::Int128{std::stoll(key.parts[1]->text)} + rest()};
    return {};
  }

  void Define(const Line& line) {
    const auto again = [&](const std::string& what) { Refuse(line.place, "'" + line.name + "' is already " + what, "choose another name"); };
    if (equations_.contains(line.name) || rows_.contains(line.name) || many_.contains(line.name)) again("defined in this table");
    if (out_.Find(line.name)) again("a column of this table");
    if (const auto* defined = DefinedIn(source_, line.name)) Again(line.name, *defined, line.place);
  }
  // Whoever reads the program would take the new value for the one that the source defines.
  [[noreturn]] void Again(const std::string& name, const Defined& defined, Place place) const {
    const bool measure = defined.kind == Defined::Kind::Measure;
    const bool column = Grouped() ? measure : defined.kind == Defined::Kind::Value;
    Refuse(place, "'" + name + "' is already " + (measure ? "a measure" : "defined") + " in '" + source_.name + "'", std::string("choose another name") + (column ? ", or write `keep " + name + "` for a column with that value" : ""));
  }

  // A column with the value of a definition or a measure, and its name.
  void KeepDefined(const std::string& name, Place place) {
    if (equations_.contains(name)) Refuse(place, "'" + name + "' is already a column of this table");
    const auto value = Finished(Use(name, *DefinedIn(source_, name), place), place);
    equations_[name] = out_.steps.size();
    if (value->parts.empty()) renames_.insert(out_.steps.size());
    out_.Add({name, value->type, place, Own(out_.steps.size(), value->type)});
    out_.steps.emplace_back(value);
  }

  // The body of a definition as if it stood at `place`, with the columns of the row or the rows `of`, or of the source without any. `also` is
  // one more condition for the aggregates of a measure.
  const Node& Expanded(const std::string& name, const Defined& defined, Place place, const Node* of, const Node* also = nullptr) {
    const auto field = [&](const Node& column, WrittenOut& out) {
      Node made{.kind = of ? Node::Kind::Column : Node::Kind::Field, .place = out.Moved(column.place), .text = column.text};
      if (of) made.parts.push_back(out.Given(*of));
      return WithDepth(std::move(made), most_levels_);
    };
    expanded_.push_back(WrittenOut(uses_, {std::make_shared<const std::string>(name), place}, most_levels_, true, field).Body(*defined.body, also, defined.kind == Defined::Kind::Measure ? of : nullptr));
    return *expanded_.back();
  }

  // The value of a definition or a measure for the current row of the source, or for the members of a group.
  ValuePtr Use(const std::string& name, const Defined& defined, Place place, const Node* also = nullptr) {
    const auto quoted = "'" + name + "'";
    if (defined.kind == Defined::Kind::Measure) {
      if (scope_ == Scope::Member) Refuse(place, quoted + " is a measure, which is about many rows itself, so no aggregate can stand around it");
      if (scope_ == Scope::Key) Refuse(place, "a group key is calculated for each row, and the measure " + quoted + " is about a whole group");
      if (scope_ == Scope::Filter) Refuse(place, "`where` chooses the rows of the groups, and the measure " + quoted + " is about a whole group", "for a condition on the finished groups write `having`");
      if (!Grouped()) Refuse(place, quoted + " is a measure, and needs many rows", "a table of groups has the rows of each group. For others write `let near = " + source_.name + " of …`, and then `near." + name + "`");
    } else if (Grouped() && scope_ == Scope::Line) {
      if (defined.kind == Defined::Kind::Value) Refuse(place, quoted + " has many values in a group", "write for example `max(" + name + ")`, or put it behind `by`");
      const auto& body = *defined.body;
      const auto* rows = body.kind == Node::Kind::Call ? body.parts[0].get() : &body;
      const auto table = places_.find(rows->text);
      Refuse(place, quoted + " is a row for each member of a group", "write for example `max(" + name + "." + (table == places_.end() ? "price" : above_[table->second].columns.back().name) + ")`");
    }
    if (defined.kind == Defined::Kind::Row) OneOfItsColumns(name, *Row(Expanded(name, defined, place, nullptr)), place);
    return Bind(Expanded(name, defined, place, nullptr, also));
  }
  [[noreturn]] void OneOfItsColumns(const std::string& name, std::size_t row, Place place) const {
    Refuse(place, "'" + name + "' is a row", "write one of its columns, such as `" + name + "." + Seen(row).columns.front().name + "`");
  }

  // Whether a body is missing whenever the columns of its row are: it only calculates with them.
  static bool OnlyCalculates(const Node& body) {
    const auto plain = [](const Node& node, bool& reads, const auto& self) -> bool {
      detail::CheckStack();
      switch (node.kind) {
        case Node::Kind::Field: reads = true; return true;
        case Node::Kind::Int: case Node::Kind::Decimal: case Node::Kind::Float: case Node::Kind::Text: case Node::Kind::Bool: case Node::Kind::Duration: case Node::Kind::Period:
        case Node::Kind::Date: case Node::Kind::Instant: case Node::Kind::TimeOfDay: case Node::Kind::Constant: return true;
        case Node::Kind::Call: if (!FindFunction(node.text) || node.text == "least" || node.text == "greatest") return false; break;
        case Node::Kind::Minus: case Node::Kind::Arithmetic: case Node::Kind::Compare: case Node::Kind::Like: break;
        default: return false;
      }
      return std::ranges::all_of(node.parts, [&](const auto& part) { return self(*part, reads, self); });
    };
    bool reads = false;
    return plain(body, reads, plain) && reads;
  }
  // The same for a body that is a row of another table. A key that is missing finds the row whose key is.
  bool OnlyFindsWithRow(const Node& body) const {
    detail::CheckStack();
    if (body.kind == Node::Kind::Column) return OnlyFindsWithRow(*body.parts[0]);
    const auto& rows = body.kind == Node::Kind::Call ? *body.parts[0] : body;
    const auto& other = above_[Above(rows)];
    const auto& to = rows.kind == Node::Kind::ByKey ? other.keys : other.series;
    for (std::size_t i = 0; i < std::min(to.size(), rows.parts.size()); ++i)
      if (!other.columns[to[i]].type.optional && OnlyCalculates(*rows.parts[i])) return true;
    return std::ranges::any_of(std::array{rows.lower.get(), rows.upper.get(), rows.known.get()}, [](const Node* bound) { return bound && OnlyCalculates(*bound); });
  }
  bool CanLack(std::size_t row) const { return !Seen(row).exactly_one && !known_.contains(RowThere(row)); }

  // What a definition says about the row of this step. Without the row it is missing, as a column of the row would be. So the body
  // can take for granted that the row is there, as it does where it stands.
  ValuePtr OfRowThere(std::size_t row, const Defined& defined, const Node& body, Place place) {
    if (!CanLack(row) || OnlyCalculates(*defined.body)) return Bind(body);
    std::vector<ValuePtr> values;
    {
      const Knowing knowing(known_, Facts{RowThere(row)});
      values.push_back(Bind(body));
    }
    auto lacks = Make({.op = Op::IsMissing, .type = {Kind::Bool, false}, .parts = {OfFound(row, Always(Seen(row)))}});
    values.push_back(Make({.op = Op::Missing, .type = {Kind::Missing, true}}));
    values = InOneType(std::move(values), place);
    const auto type = values[0]->type.With(true);
    return Make({.op = Op::If, .type = type, .parts = {Make({.op = Op::Not, .type = {Kind::Bool, false}, .parts = {std::move(lacks)}}), std::move(values[0]), std::move(values[1])}});
  }

  // The same for the row `of` of another table, or for the rows if they are `many`. `row` is its step if that is a row that can be missing.
  ValuePtr UseOf(const Node& node, const Defined& defined, const Node& of, std::optional<std::size_t> many, std::optional<std::size_t> row = {}) {
    const auto quoted = "'" + node.text + "'";
    if (defined.kind == Defined::Kind::Measure) {
      if (!many) Refuse(node.place, quoted + " is a measure of many rows, and this is one row");
      if (walking_ == many) Refuse(node.place, quoted + " is a measure, which is about many rows itself, so no aggregate can stand around it");
      if (of.kind != Node::Kind::Name) Refuse(node.place, "the rows need a name for a measure", "write for example `let near = …` above, and then `near." + node.text + "`");
    }
    if (defined.kind == Defined::Kind::Row) OneOfItsColumns(node.text, *Row(Expanded(node.text, defined, node.place, &of)), node.place);
    const auto& body = Expanded(node.text, defined, node.place, &of, node.condition.get());
    return row ? OfRowThere(*row, defined, body, node.place) : Bind(body);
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
    passes_ = true;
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
    if (many_.contains(name)) Refuse(place, "'" + name + "' are many rows", "write for example `count(" + name + ")` or `max(" + name + "." + Seen(many_.at(name)).columns.front().name + ")`");
    if (rows_.contains(name)) Refuse(place, "'" + name + "' is a row", "write one of its columns, such as `" + name + "." +
                                     Seen(rows_.at(name)).columns.front().name + "`");
    if (Grouped() && scope_ == Scope::Line && source_.Find(name))
      Refuse(place, "'" + name + "' has many values in a group", "write for example `max(" + name + ")`, or put it behind `by`");
    if (source_.name.empty()) Refuse(place, "there is no '" + name + "' above", "a value for the whole program can only name others above it");
    const bool null = name == "null" || name == "NULL" || name == "None";
    if (source_.kind == TableCore::Kind::Rows && !null) {
      const auto& before = above_[source_.source];
      if (DefinedIn(before, name))
        Refuse(place, "there is no '" + name + "' here", before.name == source_.name ? "'" + before.name + "' has it only if `keep only` keeps all columns that it needs"
                                                                                     : "'" + before.name + "' defines it, and '" + source_.name + "' hands on only what it has all columns for, with a line `keep all`");
      if (before.Find(name)) Refuse(place, "there is no '" + name + "' here", "'" + before.name + "' has it: " + (before.name == source_.name ? "leave it in the `keep only`" : "a line `keep " + name + "` in '" + source_.name + "' hands it on"));
    }
    Refuse(place, "there is no '" + name + "' here", null ? "write `missing`" : source_.name + " has " + ListOf(source_));
  }

  // The same for a name by itself, which can be meant for other rows.
  [[noreturn]] void NotHere(const std::string& name, Place place) const {
    if (chosen_ && chosen_->Have(name)) chosen_->Refuse(name, place, Here(name, place));
    Unknown(name, place);
  }

  // A name by itself, in the order in which whoever reads the table sees what has it: a line above, the source, the program.
  ValuePtr Named(const std::string& name, Place place) {
    if (place.use != table_.use) throw EngineError(ErrorCode::Internal, "'" + name + "' comes from another text and has no meaning in '" + table_.name + "'");
    if (IsOwn(name)) return OfThisTable(name, place);
    switch (sight_.Of(name, place, source_, false, constants_, places_)) {
      case Sight::Is::OfSource:
        if (const auto* defined = DefinedIn(source_, name)) return Use(name, *defined, place);
        if (!Grouped() || scope_ != Scope::Line) return OfSource(*source_.Find(name));
        NotHere(name, place);
      case Sight::Is::Value: return OfProgram(*sight_.ValueOf(name), place);
      case Sight::Is::Table: {
        if (chosen_ && chosen_->Have(name)) NotHere(name, place);
        const auto& inside = *sight_.TableOf(name);
        const auto& table = above_[places_.at(inside)];
        const auto column = table.columns.back().name;
        if (name == sight_.NameOf(source_)) Refuse(place, "'" + name + "' is the table itself, and one value is needed", "write one of its columns, such as `" + column + "`");
        if (table.at_most_one) Refuse(place, "'" + name + "' is a row, and one value is needed", "write one of its columns, such as `" + name + "." + column + "`");
        ManyRows(Node{.kind = Node::Kind::Table, .place = place, .text = inside}, "last");
      }
      case Sight::Is::Source: case Sight::Is::Nothing: break;
    }
    if (const auto* below = Sight::Find(*sight_.seen, name); below && constants_.contains(*below))
      Refuse(place, "there is no '" + name + "' here", "a value with this name stands below `" + sight_.pattern->name + "`, which knows only what is above it: move it up, or make it a parameter");
    NotHere(name, place);
  }

  // Whether a line above has this name, or a key of the groups where one value of a group is asked for.
  bool IsOwn(const std::string& name) const {
    if (equations_.contains(name) || rows_.contains(name) || many_.contains(name)) return true;
    const auto key = out_.Find(name);
    return Grouped() && key && *key < out_.keys.size() && (scope_ == Scope::Line || scope_ == Scope::Member);
  }
  ValuePtr OfThisTable(const std::string& name, Place place) {
    const auto equation = equations_.find(name);
    const auto key = out_.Find(name);
    if (scope_ == Scope::Line) {
      if (equation != equations_.end()) return Known({.op = Op::Own, .type = std::get<ValuePtr>(out_.steps[equation->second])->type, .step = equation->second});
      if (rows_.contains(name) || many_.contains(name)) NotHere(name, place);
      return OfKey(*key);
    }
    // A definition of the source can only have the name of a line or a key that is made from it, as in `by bucket`.
    if (const auto* defined = DefinedIn(source_, name)) return Use(name, *defined, place);
    const auto column = source_.Find(name);
    const bool line = equation != equations_.end() || rows_.contains(name) || many_.contains(name);
    if (!line && out_.columns[*key].value->op == Op::Source && out_.columns[*key].value->index == column) return OfSource(*column);
    // Whoever reads the program could take it for either.
    if (column) Refuse(place, "'" + name + "' can be the column of " + source_.name + " or the '" + name + "' above", "write `" + source_.name + "." + name + "`, or choose another name above");
    if (rows_.contains(name) || many_.contains(name)) NotHere(name, place);
    NotYet(place, "a value of the group inside of an aggregate");
  }

  // A constant or parameter.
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

  std::size_t PlaceOf(const Node& table) const { return places_.at(table.kind == Node::Kind::Name ? *sight_.TableOf(table.text) : table.text); }
  // The place of the table whose rows these are. The parser knows the name, but it can be that of this table.
  std::size_t Above(const Node& rows) const {
    const auto table = places_.find(rows.text);
    if (table == places_.end()) Refuse(rows.place, "the table '" + rows.text + "' looks into itself", "a table can only look into tables above it");
    return table->second;
  }

  // For a message: how to get a row of `other`, in the words of the program, so that it can be copied. `rows` is what stands there now.
  std::string Example(const TableCore& other, const Node* rows = nullptr, bool many = false) const {
    const auto keys = Keys(other, rows);
    const bool by_key = rows && rows->kind == Node::Kind::ByKey;
    std::string of;
    for (const auto& key : keys) of += (of.empty() ? "" : ", ") + key;
    const auto time = source_.time ? source_.columns[*source_.time].name : other.time ? other.columns[*other.time].name : "ts";
    // The day of a moment is not over yet.
    const std::string zone = other.time ? other.columns[*other.time].type.zone : "";
    const bool of_days = !zone.empty() && !(source_.time && source_.columns[*source_.time].type.kind == Kind::Date);
    const auto cut = of_days ? " before date(" + time + ", \"" + zone + "\")" : " through " + time;
    if (by_key) return other.name + "[" + of + "]" + cut;
    const bool all = rows ? rows->parts.empty() : keys.empty();
    const auto which = other.name + (all ? " as " + (rows ? rows->alias : "o") : keys.size() == 1 ? " of " + of : " of (" + of + ")") + (other.time ? cut : "");
    return many || (rows && all) ? which : "last(" + which + ")";
  }

  // The name of a table stands where one value is needed, or rows for a function.
  [[noreturn]] void ManyRows(const Node& table, const std::string& function, std::string column = {}) const {
    const auto& other = above_[PlaceOf(table)];
    if (column.empty()) column = other.columns.back().name;
    const auto example = other.series.empty() || function != "last" ? function + "((" + Example(other, nullptr, true) + ")." + column + ")" : Example(other) + "." + column;
    Refuse(table.place, "'" + table.text + "' is a table with many rows", "write for example `" + example + "`");
  }

  // What stands in front of a dot, or before `is present`, in the order in which whoever reads the table sees it. The row of a condition around it comes
  // before all of them, but only in front of a dot.
  enum class Front : uint8_t { Many, Row, OfSource, Source, Table, Nothing };
  Front Before(const Node& of) const {
    if (of.kind == Node::Kind::Source) return Front::Source;
    if (of.kind == Node::Kind::Table) return Front::Table;
    if (of.kind != Node::Kind::Name) return Front::Nothing;
    if (of.place.use != table_.use) {  // From another text there are only the rows of its own conditions, which are none of these.
      if ((alias_ && alias_->name.Is(of)) || (beyond_ && beyond_->Is(of))) return Front::Nothing;
      throw EngineError(ErrorCode::Internal, "'" + of.text + "' comes from another text and is no row in '" + table_.name + "'");
    }
    if (many_.contains(of.text)) return Front::Many;
    if (rows_.contains(of.text)) return Front::Row;
    switch (sight_.Of(of.text, of.place, source_, true, constants_, places_)) {
      case Sight::Is::Source: return Front::Source;
      case Sight::Is::OfSource: return Front::OfSource;
      case Sight::Is::Table: return Front::Table;
      case Sight::Is::Value: case Sight::Is::Nothing: break;
    }
    return Front::Nothing;
  }
  // The step that has this name. In a table of groups it is about a whole group, and has nothing for one of its rows.
  std::size_t StepOf(const std::map<std::string, std::size_t>& names, const Node& node, const char* hint) const {
    if (scope_ != Scope::Line) Refuse(node.place, "'" + node.text + "' was found for a whole group, and this is about each of its rows", hint);
    return names.at(node.text);
  }

  // Whether this is the name of a table with one row, by itself.
  bool IsOnlyRow(const Node& node) const {
    return node.kind == Node::Kind::Name && node.place.use == table_.use && !IsOwn(node.text) && sight_.Of(node.text, node.place, source_, false, constants_, places_) == Sight::Is::Table && above_[PlaceOf(node)].at_most_one;
  }
  // The step of the lookup, if `node` is one row of another table or a name for one.
  std::optional<std::size_t> Row(const Node& node) {
    if (node.kind == Node::Kind::Name) {
      const auto front = Before(node);
      if (front == Front::Row) return StepOf(rows_, node, "write the lookup itself here");
      return front == Front::OfSource ? std::optional(OfDefined(node, *DefinedIn(source_, node.text), nullptr)) : std::nullopt;
    }
    if (node.kind == Node::Kind::Column) return RowOfRow(node);
    if (node.kind == Node::Kind::ByKey) return ByKey(node, Above(node), node.parts);
    if (node.kind != Node::Kind::Call || node.parts.size() != 1 || node.parts[0]->kind != Node::Kind::Rows) return {};
    if (node.text != "last" && node.text != "first" && node.text != "single") return {};  // An aggregate of them is a value.
    if (node.text != "last") NotYet(node.place, "`" + node.text + "` of rows of another table");
    const auto choose = [&](const TableCore& other) { return "write `last((" + other.name + " … where …)." + other.columns.back().name + ")` for the last value of the rows that you choose"; };
    if (node.condition) NotYet(node.condition->place, "`where` for a single row of another table", choose(above_[Above(*node.parts[0])]));
    if (node.along) Refuse(node.place, "these are rows of another table, and a window goes along this one");
    const auto& rows = *node.parts[0];
    const auto place = Above(rows);
    if (!above_[place].time) NotYet(rows.place, "a lookup into a table without a time", HowToOrder(above_[place]));
    if (rows.valid) Refuse(rows.place, "`valid` is for many rows, and `last` takes one", "`last(" + Example(above_[place], &rows, true) + ")` is the one that is valid at its end");
    if (rows.condition) NotYet(rows.condition->place, "`where` for a single row of another table", choose(above_[place]));
    if (rows.parts.empty()) NotYet(rows.place, "a row of a whole table", "take a value of its rows: `last((" + Example(above_[place], &rows) + ")." + above_[place].columns.back().name + ")`");
    NeedSeries(rows, above_[place]);
    Lookup out{.table = place, .of_member = scope_ != Scope::Line, .place = node.place};
    LookupKeys(out, rows, above_[place].series);
    LookupCut(out, rows);
    return LookUp(std::move(out));
  }

  // The row that a definition finds for the row `of`, or for that of the source.
  std::size_t OfDefined(const Node& node, const Defined& defined, const Node* of) {
    if (node.condition) OnlyMeasures(node);
    if (!of && Grouped() && scope_ == Scope::Line) (void)Use(node.text, defined, node.place);
    return *Row(Expanded(node.text, defined, node.place, of));
  }
  // The same for a name behind a row, such as `t.quote`, where the table of `t` defines `quote`.
  std::optional<std::size_t> RowOfRow(const Node& node) {
    const auto rows = [&](const TableCore& table) { const auto* defined = DefinedIn(table, node.text); return defined && defined->kind == Defined::Kind::Row; };
    if (std::ranges::none_of(above_, rows)) return {};
    const auto& of = *node.parts[0];
    const bool name = of.kind == Node::Kind::Name || of.kind == Node::Kind::Table;
    const TableCore* table = nullptr;
    bool can_lack = false;
    if (alias_ && alias_->name.Is(of)) table = &Seen(alias_->step);
    else if (beyond_ && beyond_->Is(of)) return {};  // OfRow() says that it cannot be read here.
    else if (const auto many = Many(of)) table = &Seen(*many);
    else if (const auto row = Row(of)) table = &Seen(*row), can_lack = CanLack(*row);
    else if (Before(of) == Front::Source) return rows(source_) ? std::optional(OfDefined(node, *DefinedIn(source_, node.text), nullptr)) : std::nullopt;
    else if (Before(of) == Front::Table && above_[PlaceOf(of)].at_most_one) table = &above_[PlaceOf(of)], can_lack = !table->exactly_one;
    if (!table || !rows(*table)) return {};
    const auto& defined = *DefinedIn(*table, node.text);
    if (can_lack && !OnlyFindsWithRow(*defined.body))
      NotYet(node.place, "looking up '" + node.text + "' for a row that can be missing", "say first that the row is there" + (name ? ", with `where " + of.text + " is present`" : std::string()) + ", or write the lookup itself");
    return OfDefined(node, defined, &of);
  }

  void NeedSeries(const Node& rows, const TableCore& other) const {
    if (other.series.empty()) Refuse(rows.place, "'" + other.name + "' has no series", "a line `series sym : text` says which rows stand in one line");
    if (rows.parts.size() == other.series.size()) return;
    std::string all;
    for (const auto s : other.series) all += (all.empty() ? "" : ", ") + other.columns[s].name;
    const bool more = rows.parts.size() > other.series.size();
    Refuse(rows.place, "the series of '" + other.name + "' are " + all + ", and here are " + std::to_string(rows.parts.size()) + " values",
           more ? "for another column give the rows a name, as in `" + other.name + " of " + (other.series.size() > 1 ? "(" + all + ")" : all) + " as o … where o." + other.columns.back().name + " == " + other.columns.back().name + "`" : "write one for each of them");
  }

  // The step of many rows of another table, if `node` is that or a name for it.
  std::optional<std::size_t> Many(const Node& node) {
    const auto step = ManyRowsOf(node);
    return step && held_ && step == held_->first ? held_->second : step;
  }
  std::optional<std::size_t> ManyRowsOf(const Node& node) {
    if (node.kind == Node::Kind::Name) return Before(node) == Front::Many ? std::optional(StepOf(many_, node, "calculate this in a table of rows first")) : std::nullopt;
    if (node.kind != Node::Kind::Rows) return {};
    if (const auto seen = written_.find(&node); seen != written_.end()) return seen->second;
    if (scope_ != Scope::Line) NotYet(node.place, "an aggregate over another table for the members of a group");
    if (alias_ && node.condition) NotYet(node.place, "a lookup in a condition about other rows");
    const auto place = Above(node);
    Lookup out{.table = place, .many = true, .place = node.place};
    if (!node.parts.empty()) {
      NeedSeries(node, above_[place]);
      LookupKeys(out, node, above_[place].series);
    }
    LookupCut(out, node);
    if (out.example.starts_with("last(")) out.example = out.example.substr(5, out.example.size() - 6);  // Not one row, but all of them.
    // Its condition reads the rows, so they have to have their step before it.
    if (!node.condition) return written_[&node] = LookUp(std::move(out));
    const auto step = out_.steps.size();
    written_[&node] = step;
    out_.steps.emplace_back(std::move(out));
    if (node.place.use == table_.use && (rows_.contains(node.alias) || many_.contains(node.alias) || equations_.contains(node.alias) || node.alias == sight_.NameOf(source_))) Refuse(node.place, "'" + node.alias + "' already means something here", "choose another name for the row");
    const auto outer = std::exchange(alias_, Alias{{node.alias, node.place.use}, step, &node});
    const ChosenRows chosen{above_[place], node, true};
    const auto* const around = std::exchange(chosen_, &chosen);
    Asked asked;
    auto where = Condition(*node.condition, asked);
    Conditions(*node.condition);
    chosen_ = around;
    alias_ = outer;
    if (out_.steps.size() != step + 1) NotYet(node.condition->place, "a lookup in a condition about other rows");
    if (node.valid) ChoosesFirst(*where, step, node.condition->place);
    std::get<Lookup>(out_.steps[step]).where = std::move(where);
    for (const auto& fact : asked.yes) there_[step].insert(fact);
    return step;
  }

  // Whether a value reads the row of this step, and whether it reads the current one.
  static std::pair<bool, bool> Reads(const Value& value, std::size_t step) {
    detail::CheckStack();
    if (value.op == Op::Found) return {value.step == step, value.step != step};
    std::pair out{false, value.op == Op::Source || value.op == Op::Key || value.op == Op::Own || Aggregates(value) || LooksAlong(value)};
    for (const auto& part : value.parts) {
      const auto [other, current] = Reads(*part, step);
      out = {out.first || other, out.second || current};
    }
    return out;
  }
  // The valid row is the last one of those that a condition lets through. So this has to choose before anybody looks for it, and it can compare with
  // the current row only what a join looks for.
  static void ChoosesFirst(const Value& condition, std::size_t step, Place place, const std::string& beside = "`valid`") {
    detail::CheckStack();
    if (condition.op == Op::And) {
      for (const auto& part : condition.parts) ChoosesFirst(*part, step, place, beside);
      return;
    }
    if (const auto [other, current] = Reads(condition, step); !other || !current) return;
    if (condition.op == Op::Equal && condition.parts[0]->type.kind != Kind::Float && condition.parts[0]->type.kind != Kind::Decimal) {
      const auto a = Reads(*condition.parts[0], step), b = Reads(*condition.parts[1], step);
      if (a.first != a.second && b.first != b.second && a.first != b.first) return;
    }
    NotYet(place, "a condition that compares with the current row, beside " + beside + ",", "put it into the function, as in `min(near.bid where near.bid > price)`: it then chooses among the rows that are there");
  }

  // What a name by itself is here, for a message.
  ChosenRows::Meant Here(const std::string& name, Place place) const {
    if (rows_.contains(name) || many_.contains(name)) return {"a row above", ""};
    if (equations_.contains(name)) return {"that of the line above", "give that line another name"};
    if (IsOwn(name)) return {"the key of the group", "give that key another name"};
    const auto is = sight_.Of(name, place, source_, false, constants_, places_);
    if (is == Sight::Is::OfSource && Grouped()) return {"that of the rows of the group", ""};
    return ChosenRows::Here(is, sight_, source_, name);
  }
  // Whether a column of the chosen rows stands in it.
  bool About(const Node& node) const {
    detail::CheckStack();
    detail::ChargePlanWork();
    if (const auto of = of_rows_.find(&node); of != of_rows_.end() && of->second == &chosen_->rows) return true;
    return std::ranges::any_of(node.parts, [&](const auto& part) { return About(*part); });
  }
  // Each single condition in what is asked about the chosen rows reads one of their columns, and so does each argument of a function that goes over them.
  // One that does not is the same for all of them. If it has a name by itself that these rows have as well, that one was meant.
  void NeedRows(const Node& argument) const {
    if (Asks(argument)) return Conditions(argument);
    if (!About(argument)) NoName(argument);
    Parts(argument);
  }
  // Also if the body of a definition stands there by now.
  static bool IsName(const Node& node) { return node.kind == Node::Kind::Name || node.bare; }
  // Whether this is a condition, wherever it stands. A name can be one, too, but then only its place says so.
  bool Asks(const Node& node) const {
    using enum Node::Kind;
    if (IsName(node)) return false;
    switch (node.kind) {
      case Compare: case Same: case Like: case In: case Between: case IsMissing: case IsPresent: case Not: case And: case Or: return true;
      default: return true_or_false_.contains(&node);
    }
  }
  // `beside` says that a name can stand here: something about the rows decides whether it counts, as in `q.open otherwise open`. `asker` is what this
  // is a part of, if that is a value. A function that is written out there can compare what the program gives to it, as in `q.bid > larger(bid, ask)`, and
  // nobody sees that. So there only a name counts that stands in the same text as what asks.
  void Conditions(const Node& node, bool beside = false, const Node* asker = nullptr) const {
    detail::CheckStack();
    using enum Node::Kind;
    const auto part = [&](std::size_t i, bool can_stand) { Conditions(*node.parts[i], can_stand, asker ? &node : nullptr); };
    if (IsName(node)) {
      if (!beside) NoName(node, asker);
    } else if (node.kind == And || node.kind == Or || node.kind == Not) {
      for (std::size_t i = 0; i < node.parts.size(); ++i) part(i, false);
    } else if (node.kind == Otherwise) {
      part(0, beside);
      part(1, beside || About(*node.parts[0]));
    } else if (node.kind == If) {
      part(0, false);
      beside = beside || About(*node.parts[0]);
      part(1, beside);
      part(2, beside);
    } else {
      if (!About(node)) NoName(node, asker ? &node : nullptr);
      Parts(node);
    }
  }
  // The conditions in the parts of a value, such as `size > 100` in `q.bid * (1 if size > 100 else 2)`.
  void Parts(const Node& node) const {
    detail::CheckStack();
    if (HasItsOwn(node) || IsName(node)) return;
    for (std::size_t i = 0; i < node.parts.size(); ++i) {
      const auto& part = *node.parts[i];
      Asks(part) || (node.kind == Node::Kind::If && i == 0) ? Conditions(part, false, &node) : Parts(part);
    }
  }
  // Refuses a name by itself that the chosen rows have, too. With `text` only one that stands in the same text as that.
  void NoName(const Node& node, const Node* text = nullptr) const {
    detail::CheckStack();
    detail::ChargePlanWork();
    const auto counts = [&](Place place) { return !text || place.use == text->place.use; };
    if (node.bare && counts(node.bare->place)) chosen_->Refuse(node.bare->name, node.bare->place, {node.bare->is, node.bare->instead});
    if (node.kind == Node::Kind::Name && counts(node.place) && chosen_->Have(node.text)) chosen_->Refuse(node.text, node.place, Here(node.text, node.place));
    if (HasItsOwn(node) || (node.kind == Node::Kind::Column && node.parts[0]->kind == Node::Kind::Name)) return;
    for (const auto& part : node.parts) NoName(*part, text);
  }

  // The rows whose columns the arguments of an aggregate name, and where they stand first. An aggregate inside of them has its own.
  void Walked(const Node& node, std::optional<std::size_t>& found, const Node*& where) {
    detail::CheckStack();
    if (node.kind == Node::Kind::Column)
      if (const auto many = Many(*node.parts[0])) {
        if (found && *found != *many) Refuse(node.place, "these are different rows, and an aggregate goes along one of them", "calculate each by itself");
        if (!found) where = node.parts[0].get();
        found = many;
        return;
      }
    if (node.kind == Node::Kind::Call && (IsAggregate(node.text) || node.text == "exists")) return;
    for (const auto& part : node.parts) Walked(*part, found, where);
    if (node.condition) Walked(*node.condition, found, where);
  }

  // A column of the row that an aggregate goes along, or that a condition is about.
  ValuePtr OfWalked(std::size_t step, std::size_t column) const {
    return Known({.op = Op::Found, .type = Seen(step).columns[column].type, .index = column, .step = step});
  }

  // A column that has a value in each row of a table, if there is one: then a row was found if this is there.
  static std::size_t Always(const TableCore& table) {
    const auto column = std::ranges::find_if(table.columns, [](const auto& c) { return !c.type.optional; });
    return column == table.columns.end() ? 0 : static_cast<std::size_t>(column - table.columns.begin());
  }

  // The row of a table by its key: `customers[id]`, or `total` for the only row that a table has.
  std::size_t ByKey(const Node& node, std::size_t place, const std::vector<NodePtr>& keys) {
    const auto& other = above_[place];
    if (other.keys.empty() && !other.at_most_one)
      Refuse(node.place, "'" + other.name + "' has no key", other.kind == TableCore::Kind::Input ? "a line such as `key id : int` in the input says what there is only once" : "a table of groups has one, as in `each group of " + other.name + " by …`");
    std::string names;
    for (const auto key : other.keys) names += (names.empty() ? "" : ", ") + other.columns[key].name;
    if (keys.size() != other.keys.size()) Refuse(node.place, "the key of '" + other.name + "' has " + std::to_string(other.keys.size()) + " parts, and here are " + std::to_string(keys.size()), "write `" + other.name + "[" + names + "]`");
    if (!other.exactly_one && std::ranges::all_of(other.columns, [](const auto& c) { return c.type.optional; })) NotYet(node.place, "a lookup into a table where every column can be missing");
    Lookup out{.table = place, .by_key = true, .of_member = scope_ != Scope::Line, .place = node.place};
    if (!keys.empty()) LookupKeys(out, node, other.keys);
    if (node.kind == Node::Kind::ByKey) LookupCut(out, node);
    return LookUp(std::move(out));
  }

  // The step of a lookup. Two that are the same are one: `customers[id].name` and `customers[id].region` are of one row.
  std::size_t LookUp(Lookup lookup) {
    std::string text;
    constexpr std::size_t kMostNodes = 100;  // Nobody writes a longer one twice.
    std::size_t nodes = 0;
    const auto add = [&](const ValuePtr& value) {
      if (value) nodes += value->nodes;
      if (value && nodes <= kMostNodes) Describe(*value, text);
      text += ';';
    };
    for (const auto n : {lookup.table, std::size_t{lookup.by_key}, std::size_t{lookup.many}, std::size_t{lookup.of_member}, std::size_t{lookup.from}, std::size_t{lookup.through}, std::size_t{lookup.valid}, static_cast<std::size_t>(lookup.valid_for.value_or(0))}) text += std::to_string(n) + ',';
    for (const auto& key : lookup.keys) add(key);
    for (const auto* bound : {&lookup.lower, &lookup.upper, &lookup.known}) add(*bound);
    const auto step = out_.steps.size();
    if (nodes <= kMostNodes)
      if (const auto [same, added] = lookups_.emplace(std::move(text), step); !added) return same->second;
    out_.steps.emplace_back(std::move(lookup));
    return step;
  }
  // A text that is the same for values that are the same. In a branch behind `x is present`, `x` is another value than outside of it: there
  // a key that is missing plays no part, and here it finds the rows without one.
  static void Describe(const Value& value, std::string& out, bool can_be_missing = true) {
    detail::CheckStack();
    const auto& window = value.window;
    for (const auto n : {std::size_t{static_cast<uint8_t>(value.op)}, std::size_t{static_cast<uint8_t>(value.type.kind)}, std::size_t{can_be_missing && value.type.optional}, static_cast<std::size_t>(value.type.precision), static_cast<std::size_t>(value.type.scale), value.index, value.step,
                         value.text.size(), std::size_t{static_cast<uint8_t>(window.kind)}, static_cast<std::size_t>(window.length), std::size_t{window.full}, window.peers, std::size_t{value.filtered}})
      out += std::to_string(n) + ',';
    out += value.type.zone + ',' + value.text + '(';
    for (const auto& part : value.parts) Describe(*part, out, can_be_missing);
    out += ')';
  }

  // Whether this is a name such as `size` or `near.size`, and not calculated.
  static bool IsWritten(const Node& node) {
    return node.kind == Node::Kind::Column ? !node.condition && node.parts[0]->kind == Node::Kind::Name : node.kind == Node::Kind::Name || node.kind == Node::Kind::Field;
  }
  // For a message: rows of this table that have a name, and are those of the window if there is a way to write them.
  std::string NamedRows(const Window& window) const {
    using Rows = Window::Kind;
    const auto& time = source_.columns[*source_.time];
    const auto until = " through " + time.name;
    auto rows = Example(source_, nullptr, true);
    if (time.type.kind != Kind::Instant || !rows.ends_with(until)) return rows;
    // As one number, because a program writes no `1 min 30 s`.
    const auto nanoseconds = window.kind == Rows::LastTime || window.kind == Rows::NextTime ? window.length : 300'000'000'000;
    constexpr std::array<std::pair<const char*, int64_t>, 6> units{{{" h", 3'600'000'000'000}, {" min", 60'000'000'000}, {" s", 1'000'000'000}, {" ms", 1'000'000}, {" us", 1'000}, {" ns", 1}}};
    const auto [unit, size] = *std::ranges::find_if(units, [&](const auto& u) { return nanoseconds % u.second == 0; });
    const auto of = rows.substr(0, rows.size() - until.size()), length = std::to_string(nanoseconds / size) + unit;
    if (window.kind == Rows::NextTime) return of + " after " + time.name + until + " + " + length;
    return window.kind == Rows::History ? rows : of + " after " + time.name + " - " + length + until;
  }
  // Refuses a comparison by `sign` of two names for the same value of a row. It says at most whether the value is there, and whoever wrote it meant two rows.
  void NeedTwoValues(const Node& node, const Node& a, const Node& b, const Value& left, const Value& right, std::string_view sign) const {
    constexpr std::size_t kMostNodes = 100;  // As in LookUp().
    // Whoever writes a function or a table with parameters does not know what its names stand for, so there nothing is refused.
    if (node.place.use || !IsWritten(a) || !IsWritten(b) || left.nodes > kMostNodes || right.nodes > kMostNodes) return;
    // A line above can give a column another name. What the program has asked about it does not make it another value. Two definitions with one
    // calculation are two values, as two `let` are.
    const auto described = [&](const Value* value) {
      while (value->op == Op::Own && renames_.contains(value->step)) value = std::get<ValuePtr>(out_.steps[value->step]).get();
      std::string out;
      if ((value->parts.empty() || a.text == b.text) && Reads(*value, std::string::npos).second) Describe(*value, out, false);
      return out;
    };
    const auto one = described(&left);
    if (one.empty() || one != described(&right)) return;
    const auto& name = a.text;
    const auto example = "`near." + name + " " + std::string(sign) + " " + name + "`";
    std::string hint;
    if (window_) {
      hint = "both are of the same row in the window";
      if (!source_.series.empty() && source_.time) {
        using Rows = Window::Kind;
        const bool exact = window_->kind == Rows::LastTime || window_->kind == Rows::NextTime || window_->kind == Rows::History;
        hint += exact ? ". To compare that row with the current one, write " : ". Only rows around a time have a name, so that they can be compared with the current one: ";
        hint += "`let near = " + NamedRows(*window_) + "` above, and " + example + (window_->kind == Rows::NextTime ? ". That has no other rows of the same time" : ". That also has later rows of the same time") +
                (out_.where.empty() ? "" : ", and those that `where` leaves out");
      }
    } else if (a.kind == Node::Kind::Column && one.starts_with(std::to_string(static_cast<int>(Op::Found)) + ',')) {
      hint = "a name by itself is that of the current row, as in " + example;
    } else {
      const bool equal = sign == "==" || sign == "<=" || sign == ">=" || sign == "from" || sign == "through";
      if (equal && node.kind == Node::Kind::Between && !node.lower_word.empty() && !node.upper_word.empty())
        hint = "so this `" + std::string(sign) + "` leaves nothing out";  // The other bound can.
      else
        hint = sign == "same as" || (equal && !left.type.optional) ? "so this is always true" : equal ? "this only says whether the value is there. For that write `" + name + " is present`" : "so this is never true";
    }
    Refuse(node.place, "both sides are the same value", hint);
  }

  // The values that have to be the same as the columns `to` of the other table.
  void LookupKeys(Lookup& out, const Node& rows, const std::vector<std::size_t>& to) {
    const auto& other = above_[out.table];
    for (std::size_t i = 0; i < rows.parts.size(); ++i) {
      const auto key = Finished(Bind(*rows.parts[i]), rows.parts[i]->place);
      const auto& column = other.columns[to[i]];
      if (key->type.kind != column.type.kind && !(column.type.kind == Kind::Decimal && key->type.kind == Kind::Int))
        Refuse(rows.parts[i]->place, "'" + other.name + "." + column.name + "' is " + Name(column.type) + ", and this is " + Name(key->type));
      if (column.type.kind == Kind::Float) NotYet(rows.place, "a lookup by a float");
      if (!column.type.zone.empty() && !key->type.zone.empty() && column.type.zone != key->type.zone)
        Refuse(rows.parts[i]->place, "'" + other.name + "." + column.name + "' is a day in " + column.type.zone + ", and this is one in " + key->type.zone, "`date(d)` is d without its time zone");
      if (column.type.kind == Kind::Decimal && (key->type.kind != Kind::Decimal || key->type.precision != column.type.precision || key->type.scale != column.type.scale)) {
        const auto exact = Exact(*key);
        if (exact.scale > column.type.scale || exact.precision - exact.scale > column.type.precision - column.type.scale)
          NotYet(rows.parts[i]->place, "a lookup in " + Name(column.type) + " for a value of the type " + Name(key->type) + ", which has more digits,");
        out.keys.push_back(ToDecimal(key, column.type, rows.parts[i]->place));
        continue;
      }
      out.keys.push_back(key);
    }
  }

  void LookupCut(Lookup& out, const Node& rows) {
    const auto& other = above_[out.table];
    if (!rows.lower && !rows.upper && !rows.known) {
      out.example = Example(other, &rows);
      return;
    }
    if (!other.time) Refuse(rows.place, "the rows of '" + other.name + "' have no order that could be cut", HowToOrder(other));
    out.from = rows.from || rows.at, out.through = rows.through || rows.at;
    const auto& time = other.columns[*other.time];
    const auto moment = [&](const NodePtr& bound, const Type& type) -> ValuePtr {
      if (!bound) return {};
      auto value = Finished(Bind(*bound), bound->place);
      const auto what = &type == &time.type ? "'" + other.name + "." + time.name + "' is " : "a row of '" + other.name + "' is known at ";
      if (value->type.kind != type.kind)
        Refuse(bound->place, what + (type.kind == Kind::Date ? "a day" : "an instant") + ", and this is " + Name(value->type),
               type.kind == Kind::Date && value->type.kind == Kind::Instant ? "write for example `date(…, \"" + type.zone + "\")`" :
               type.kind == Kind::Instant && value->type.kind == Kind::Date ? "write for example `midnight(…, \"" + (value->type.zone.empty() ? "America/New_York" : value->type.zone) + "\")`" : "");
      if (!type.zone.empty() && !value->type.zone.empty() && value->type.zone != type.zone)
        Refuse(bound->place, what + "a day in " + type.zone + ", and this is one in " + value->type.zone, "a day begins and ends elsewhere at another time");
      return value;
    };
    out.lower = moment(rows.lower, time.type);
    out.upper = moment(rows.upper, time.type);
    if (rows.at) out.lower = out.upper;
    if (rows.known && !other.clock) Refuse(rows.known->place, "nothing says when a row of '" + other.name + "' is known", "it needs a time that is one, and not only an order");
    out.known = moment(rows.known, {Kind::Instant});
    out.example = Example(other, &rows);
    if (!rows.valid) return;
    // A row is valid until the next one of its series comes.
    if (rows.parts.empty() && !other.series.empty())
      Refuse(rows.place, "`valid` is about the rows of one series, and these are of all", "write `" + other.name + " of " + (other.series.size() == 1 ? other.columns[other.series[0]].name : "(…)") + " valid from …`");
    out.valid = true;
    if (!rows.valid_for) return;
    if (time.type.kind == Kind::Date) NotYet(rows.valid_for->place, "a limit for rows of days");
    if (const auto kind = Bind(*rows.valid_for)->type.kind; kind != Kind::Duration)
      Refuse(rows.valid_for->place, "how long a row is valid is a length of time, and this is " + Name(kind), "write for example `for up to 1 h`");
    out.valid_for = Size(*rows.valid_for, Kind::Duration);
  }

  static ValuePtr Finished(ValuePtr value, Place place) {
    if (value->type.kind == Kind::Missing) Refuse(place, "nothing here says of which type this is", "write it beside a value, as in `price if price > 0 else missing`");
    return value;
  }

  ValuePtr Bind(const Node& node) {
    detail::CheckStack();
    switch (node.kind) {
      case Node::Kind::Int: return WholeNumber(node.text, node.place);
      case Node::Kind::Decimal: return WithPoint(node.text, node.place);
      case Node::Kind::Float: return Float(node.text, node.place);
      case Node::Kind::Text: return Literal(Kind::Text, node.text);
      case Node::Kind::Duration: return Literal(Kind::Duration, node.text);
      case Node::Kind::Period: return Literal(Kind::Period, node.text);
      case Node::Kind::Date: return Literal(Kind::Date, node.text);
      case Node::Kind::Instant: return Literal(Kind::Instant, node.text);
      case Node::Kind::TimeOfDay: return Literal(Kind::TimeOfDay, node.text);
      case Node::Kind::Bool: return Literal(Kind::Bool, node.text);
      case Node::Kind::Missing: return Make({.op = Op::Missing, .type = {Kind::Missing, true}});
      case Node::Kind::Name: return Named(node.text, node.place);
      case Node::Kind::Field: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        const auto found = source_.Find(node.text);
        if (!found) throw EngineError(ErrorCode::Internal, "'" + source_.name + "' has no column '" + node.text + "' for a definition");
        const auto column = *found;
        if (!Grouped() || scope_ != Scope::Line) return OfSource(column);
        for (std::size_t k = 0; k < out_.keys.size(); ++k)
          if (const auto& value = *out_.columns[k].value; value.op == Op::Source && value.index == column) return OfKey(k);
        Refuse(node.place, "'" + node.text + "' has many values here", "one value of many rows is for example `max(" + node.text + ")`");
      }();
      case Node::Kind::Constant: return OfProgram(node.text, node.place);
      case Node::Kind::Table: case Node::Kind::Source: case Node::Kind::Parameter: throw EngineError(ErrorCode::Internal, "'" + node.text + "' stands for a value and is none");
      case Node::Kind::Column: return OfRow(node);
      case Node::Kind::Minus: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        const auto& of = *node.parts[0];
        if (of.kind == Node::Kind::Int) return WholeNumber("-" + of.text, node.place);
        if (of.kind == Node::Kind::Decimal) return WithPoint("-" + of.text, of.place);
        if (of.kind == Node::Kind::Float) return Float("-" + of.text, of.place);
        auto value = Bind(of);
        if (!Number(value->type.kind) && value->type.kind != Kind::Duration) Refuse(node.place, "a minus is for numbers, and this is " + Name(value->type.kind));
        const auto type = value->type;
        return Calculated({.op = Op::Minus, .type = type, .parts = {std::move(value)}, .place = node.place});
      }();
      case Node::Kind::Arithmetic: return Arithmetic(node);
      case Node::Kind::Compare: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        static const std::map<std::string, Op, std::less<>> signs{
            {"==", Op::Equal}, {"!=", Op::NotEqual}, {"<", Op::Less}, {"<=", Op::LessEqual}, {">", Op::Greater}, {">=", Op::GreaterEqual}};
        auto left = Bind(*node.parts[0]), right = Bind(*node.parts[1]);
        NeedTwoValues(node, *node.parts[0], *node.parts[1], *left, *right, node.text);
        return Compare(signs.at(node.text), std::move(left), std::move(right), node.place);
      }();
      case Node::Kind::Same: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        auto left = Bind(*node.parts[0]), right = Bind(*node.parts[1]);
        NeedTwoValues(node, *node.parts[0], *node.parts[1], *left, *right, "same as");
        auto sides = Comparable({std::move(left), std::move(right)}, node.place);
        return Make({.op = Op::Same, .type = {Kind::Bool, false}, .parts = std::move(sides)});
      }();
      case Node::Kind::Like: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        std::vector<ValuePtr> sides{Bind(*node.parts[0]), Bind(*node.parts[1])};
        for (std::size_t i = 0; i < 2; ++i)
          if (sides[i]->type.kind != Kind::Text) Refuse(node.parts[i]->place, "`like` compares texts, and this is " + Name(sides[i]->type.kind));
        const Type type{Kind::Bool, sides[0]->type.optional || sides[1]->type.optional};
        return Make({.op = Op::Like, .type = type, .parts = std::move(sides)});
      }();
      case Node::Kind::In: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        std::vector<ValuePtr> parts;
        for (const auto& part : node.parts) parts.push_back(Bind(*part));
        for (std::size_t i = 1; i < parts.size(); ++i) NeedTwoValues(node, *node.parts[0], *node.parts[i], *parts[0], *parts[i], "==");
        if (parts[0]->type.kind == Kind::Missing) Refuse(node.place, "nothing equals missing", "ask `is missing` or `is present`");
        parts = Comparable(std::move(parts), node.place);
        const Type type{Kind::Bool, std::ranges::any_of(parts, [](const auto& part) { return part->type.optional; })};
        return Make({.op = Op::In, .type = type, .parts = std::move(parts)});
      }();
      case Node::Kind::Between: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        const auto value = Bind(*node.parts[0]);
        std::vector<ValuePtr> bounds;
        const auto bound = [&](std::string_view word, const Node& at, Op op) {
          auto other = Bind(at);
          NeedTwoValues(node, *node.parts[0], at, *value, *other, word);
          bounds.push_back(Compare(op, value, std::move(other), node.place));
        };
        if (!node.lower_word.empty()) bound(node.lower_word, *node.parts[1], node.lower_word == "from" ? Op::GreaterEqual : Op::Greater);
        if (!node.upper_word.empty()) bound(node.upper_word, *node.parts.back(), node.upper_word == "through" ? Op::LessEqual : Op::Less);
        if (bounds.size() == 1) return bounds[0];
        detail::ChargePlanWork(value->nodes);  // It stands in both, and can hold others of its kind.
        const Type type{Kind::Bool, bounds[0]->type.optional || bounds[1]->type.optional};
        return Make({.op = Op::And, .type = type, .parts = std::move(bounds)});
      }();
      case Node::Kind::IsMissing: case Node::Kind::IsPresent: case Node::Kind::Not: case Node::Kind::And: case Node::Kind::Or: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        Asked asked;
        return Condition(node, asked);
      }();
      case Node::Kind::If: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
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
        if (type.kind == Kind::Bool) true_or_false_.insert(&node);
        return Make({.op = Op::If, .type = type, .parts = {std::move(condition), std::move(values[0]), std::move(values[1])}});
      }();
      case Node::Kind::Otherwise: return Otherwise(node);
      case Node::Kind::Call: return Call(node);
      case Node::Kind::ByKey: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        Refuse(node.place, "this is a row, and one value is needed", "write one of its columns: `" + node.text + "[…]." + above_[Above(node)].columns.front().name + "`");
      }();
      case Node::Kind::Rows: return [&]() QUIXOTE_OWN_FRAME -> ValuePtr {
        Refuse(node.place, "these are many rows, and one value is needed",
               "write one of its columns, such as `" + Example(above_[Above(node)], &node) + "." + above_[Above(node)].columns.front().name + "`");
      }();
    }
    Refuse(node.place, "this has no value");
  }

  QUIXOTE_OWN_FRAME ValuePtr Otherwise(const Node& node) {
    if (!node.readings.empty()) {
      std::string texts;
      for (const auto& reading : node.readings)
        if (std::ranges::any_of(reading.parts, [&](const Node* part) { return Bind(*part)->type.optional; })) texts += (texts.empty() ? "`" : ", or `") + reading.text + "`";
      if (!texts.empty()) Refuse(node.place, "`otherwise` can be read in two ways here", "write " + texts);
    }
    auto values = InOneType({Bind(*node.parts[0]), Bind(*node.parts[1])}, node.place);
    if (values[0]->type.kind == Kind::Bool) true_or_false_.insert(&node);  // Also if it is of no use here.
    if (needless_ && node.place.use == table_.use) {
      if (values[0]->type.optional) needless_->needed.insert(Needless::Of(node.place));
      else needless_->needless.try_emplace(Needless::Of(node.place), node.place, "`otherwise`");
    }
    if (!values[0]->type.optional && node.accepted) return values[0];
    if (!values[0]->type.optional) Refuse(node.place, "this is never missing, so `otherwise` has nothing to do", "leave it out");
    const auto type = values[0]->type.With(values[1]->type.optional);
    return Make({.op = Op::Otherwise, .type = type, .parts = std::move(values)});
  }

  static bool IsTime(Kind kind) { return kind == Kind::Instant || kind == Kind::Duration || kind == Kind::Date || kind == Kind::TimeOfDay || kind == Kind::Period; }

  // Arithmetic with a day.
  static ValuePtr OfDays(const Node& node, ValuePtr left, ValuePtr right) {
    const auto a = left->type.kind, b = right->type.kind;
    const bool plus = node.text == "+", minus = node.text == "-";
    if (plus && a == Kind::Period && b == Kind::Date) return OfDays(node, std::move(right), std::move(left));
    const bool optional = left->type.optional || right->type.optional;
    if ((plus || minus) && a == Kind::Date && b == Kind::Period) {
      if (right->op != Op::Literal) Refuse(node.parts[1]->place, "a number of days or months is written out here", "a `let` of the program can name it");
      const auto type = left->type.With(optional);
      return Make({.op = plus ? Op::Add : Op::Subtract, .type = type, .parts = {std::move(left), std::move(right)}, .place = node.place});
    }
    if (minus && a == Kind::Date && b == Kind::Date) return Calculated({.op = Op::Subtract, .type = {Kind::Int, optional}, .parts = InOneType({std::move(left), std::move(right)}, node.place)});
    const auto beside = [&](Kind x, Kind y) { return (a == x && b == y) || (a == y && b == x); };
    Refuse(node.place, Name(a) + " " + node.text + " " + Name(b) + " has no meaning",
           beside(Kind::Instant, Kind::Period) ? "a day begins and ends somewhere, and is not always 24 h: write `ts + 24 h`, or count from `date(ts, \"America/New_York\")`" :
           beside(Kind::Date, Kind::Duration) ? "a date is a whole day: write `date + 1 day`, or `midnight(date, \"America/New_York\") + 5 min`" :
           beside(Kind::Date, Kind::Int) ? "write a unit, as in `date + 1 day`" :
           beside(Kind::Date, Kind::TimeOfDay) ? "write `instant(date, 09:30, \"America/New_York\")` for the moment" : "");
  }

  // Arithmetic with a moment or a length of time.
  static ValuePtr OfTimes(const Node& node, ValuePtr left, ValuePtr right) {
    const auto a = left->type.kind, b = right->type.kind;
    const char sign = node.text[0];
    for (const auto kind : {Kind::Date, Kind::TimeOfDay, Kind::Period})
      if (a == kind || b == kind) return OfDays(node, std::move(left), std::move(right));
    const bool optional = left->type.optional || right->type.optional;
    const auto made = [&](Op op, Type type) { return Calculated({.op = op, .type = type, .parts = {left, right}, .place = node.place}); };
    if (sign == '+' && (b == Kind::Duration || (a == Kind::Duration && b == Kind::Instant)) && IsTime(a)) return made(Op::Add, {a == Kind::Duration ? b : a, optional});
    if (sign == '-' && IsTime(a) && b == Kind::Duration) return made(Op::Subtract, {a, optional});
    if (sign == '-' && a == Kind::Instant && b == Kind::Instant) return made(Op::Subtract, {Kind::Duration, optional});
    if (sign == '*' && ((a == Kind::Duration && b == Kind::Int) || (a == Kind::Int && b == Kind::Duration))) return made(Op::Multiply, {Kind::Duration, optional});
    if (sign == '*' && (a == Kind::Duration || b == Kind::Duration) && Number(a == Kind::Duration ? b : a)) NotYet(node.place, "a length of time that is multiplied by " + Name(a == Kind::Duration ? b : a));
    if (sign == '/' && a == Kind::Duration && b == Kind::Duration) return made(Op::Divide, {Kind::Float, optional || right->op != Op::Literal || right->text == "0"});
    const bool number = Number(a) || Number(b);
    Refuse(node.place, Name(a) + " " + node.text + " " + Name(b) + " has no meaning",
           sign == '/' && a == Kind::Duration ? "divide by a length, as in `gap / 1 s` for a number of seconds" : number && sign != '*' && sign != '/' ? "a length of time has a unit, as in `ts + 5 min`" : "");
  }

  QUIXOTE_OWN_FRAME ValuePtr Arithmetic(const Node& node) {
    auto left = Bind(*node.parts[0]), right = Bind(*node.parts[1]);
    if (IsTime(left->type.kind) || IsTime(right->type.kind)) return OfTimes(node, std::move(left), std::move(right));
    for (const auto* side : {&left, &right}) {
      const auto kind = (*side)->type.kind;
      if (!Number(kind))
        Refuse(node.place, "`" + node.text + "` is for numbers, and one side is " + Name(kind), kind == Kind::Text ? "texts are joined by `concat(a, b)`" : "");
    }
    if (node.text == "^") {
      // To a whole power from 0 on there is always a value.
      const bool always = right->op == Op::Literal && NearestFloat(right->text) >= 0 && NearestFloat(right->text) == std::trunc(NearestFloat(right->text));
      const Type type{Kind::Float, left->type.optional || !always};
      return Make({.op = Op::Power, .type = type, .parts = {ToFloat(std::move(left), node.parts[0]->place), ToFloat(std::move(right), node.parts[1]->place)}});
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
    if (type.kind != Kind::Float || (divides && any(Kind::Decimal) && !any(Kind::Float))) return Calculated({.op = op, .type = type, .parts = {std::move(left), std::move(right)}, .place = node.place});
    return Calculated({.op = op, .type = type, .parts = {ToFloat(std::move(left), node.parts[0]->place), ToFloat(std::move(right), node.parts[1]->place)}});
  }

  QUIXOTE_OWN_FRAME ValuePtr OfRow(const Node& node) {
    const auto& of = *node.parts[0];
    const auto defined_in = [&](const TableCore& table) {
      const auto* defined = DefinedIn(table, node.text);
      if (node.condition && (!defined || defined->kind != Defined::Kind::Measure)) OnlyMeasures(node);
      return defined;
    };
    const auto in = [&](std::size_t step) {
      const auto& other = Seen(step);
      const auto column = other.Find(node.text);
      if (!column) Refuse(node.place, "'" + other.name + "' has no column '" + node.text + "'", "it has " + ListOf(other));
      return *column;
    };
    if (beyond_ && beyond_->Is(of) && !(alias_ && alias_->name.Is(of)))
      Refuse(node.place, "'" + of.text + "' is a row of another table, and `prior`, `next` and windows go along the rows of this one", "calculate this in the other table first, as a column of its own, and read that one here");
    if (alias_ && alias_->name.Is(of)) {
      of_rows_[&node] = alias_->rows;
      if (const auto* defined = defined_in(Seen(alias_->step))) return UseOf(node, *defined, of, {});
      return OfWalked(alias_->step, in(alias_->step));
    }
    if (const auto many = Many(of)) {
      if (walking_ == many && !chosen_->in_condition) of_rows_[&node] = &chosen_->rows;
      const auto* defined = defined_in(Seen(*many));
      if (defined && (walking_ == many || defined->kind == Defined::Kind::Measure)) return UseOf(node, *defined, of, many);
      if (walking_ != many) Refuse(node.place, "these are many rows, and one value is needed", "write for example `max(" + (of.kind == Node::Kind::Name ? of.text : "rows") + "." + node.text + ")`, with a name for the rows by `let`");
      return OfWalked(*many, in(*many));
    }
    if (const auto row = Row(of)) {
      if (const auto* defined = defined_in(Seen(*row))) return UseOf(node, *defined, of, {}, row);
      return OfFound(*row, in(*row));
    }
    // Also if a column has that name, as in `trades = count()`: a value has no columns.
    if (Before(of) == Front::Source) {
      if (const auto* defined = defined_in(source_)) return Use(node.text, *defined, node.place, node.condition.get());
      const auto column = source_.Find(node.text);
      if (!column) Refuse(node.place, "'" + source_.name + "' has no column '" + node.text + "'", "it has " + ListOf(source_));
      if (!Grouped() || scope_ != Scope::Line) return OfSource(*column);
      for (std::size_t k = 0; k < out_.keys.size(); ++k)
        if (const auto& value = *out_.columns[k].value; value.op == Op::Source && value.index == *column) return OfKey(k);
      Unknown(node.text, node.place);
    }
    if (Before(of) == Front::Table) {
      const auto table = PlaceOf(of);
      const auto& other = above_[table];
      if (!other.at_most_one) ManyRows(of, "last", node.text);
      if (const auto* defined = defined_in(other)) return UseOf(node, *defined, of, {}, other.exactly_one ? std::nullopt : std::optional(ByKey(of, table, {})));
      const auto column = other.Find(node.text);
      if (!column) Refuse(node.place, "'" + other.name + "' has no column '" + node.text + "'", "it has " + ListOf(other));
      return OfFound(ByKey(of, table, {}), *column);
    }
    if (of.kind == Node::Kind::Name) (void)Named(of.text, of.place);
    Refuse(node.place, "only a row has columns", "a row is for example `last(quotes of sym through ts)`");
  }

  QUIXOTE_OWN_FRAME ValuePtr Call(const Node& node) {
    if (node.parts.size() == 1 && node.parts[0]->kind == Node::Kind::Rows && Row(node))
      Refuse(node.place, "this is a row, and one value is needed", "write one of its columns: `" + node.text + "(…)." + above_[places_.at(node.parts[0]->text)].columns.front().name + "`");
    if (node.text == "prior" || node.text == "next") return Neighbor(node);
    if (const auto* function = FindFunction(node.text)) {
      if (node.along || node.condition) Refuse(node.place, "`" + node.text + "` takes values of one row, and not many rows");
      const auto count = node.parts.size();
      if (count < function->least || count > function->most)
        Refuse(node.place, "`" + node.text + "` takes " + (function->most == 1 ? "one value" : function->least == function->most ? std::to_string(function->least) + " values" : "other values"),
               "write for example `" + std::string(function->form) + "`");
      Called call{node.text, node.place, {}, {}};
      for (const auto& part : node.parts) {
        call.arguments.push_back(Bind(*part));
        call.places.push_back(part->place);
      }
      auto value = function->check(std::move(call));
      if (value->type.kind == Kind::Bool) true_or_false_.insert(&node);
      return value;
    }
    // Inside of a mean over time a function goes over the rows as the program names them, and not over those with the valid one.
    const auto by_itself = [&](const auto& make) {
      const auto held = std::exchange(held_, {});
      auto value = make();
      held_ = held;
      return value;
    };
    if (node.text == "exists") return by_itself([&] { return Exists(node); });
    const auto& aggregates = kAggregates();
    const auto aggregate = aggregates.find(node.text);
    if (const auto* defined = aggregate == aggregates.end() && node.place.use == table_.use ? DefinedIn(source_, node.text) : nullptr) {
      const auto quoted = "'" + node.text + "'";
      if (defined->kind != Defined::Kind::Measure) Refuse(node.place, quoted + " is defined in '" + source_.name + "' and no function", "write `" + node.text + "`");
      if (!node.parts.empty() || node.along || !node.condition)
        Refuse(node.place, "the measure " + quoted + " takes only a condition", "write `" + node.text + "`, or for example `" + node.text + "(where price > 10)`");
      return Use(node.text, *defined, node.place, node.condition.get());
    }
    if (aggregate == aggregates.end()) {
      static const std::map<std::string, std::string, std::less<>> others{
          {"avg", "mean(x)"}, {"average", "mean(x)"}, {"stddev", "std(x)"}, {"percentile", "quantile(x, 0.9)"}, {"len", "length(x)"}, {"coalesce", "x otherwise y"}, {"ifnull", "x otherwise y"},
          {"lag", "prior(x)"}, {"shift", "prior(x)"}, {"lead", "next(x)"}, {"date_trunc", "floor(ts, 5 min)"}, {"time_bucket", "floor(ts, 5 min)"},
          {"row_number", "count(history of this)"}, {"cumsum", "sum(history of x)"}, {"cummax", "max(history of x)"}, {"cummin", "min(history of x)"}};
      if (const auto other = others.find(node.text); other != others.end()) Refuse(node.place, "there is no function '" + node.text + "'", "write `" + other->second + "`");
      if (words::Has(words::kFunctionsLater, node.text) ) NotYet(node.place, "the function `" + node.text + "`");
      if (node.condition && node.parts.empty() && !node.along && node.place.use == table_.use) Refuse(node.place, "'" + source_.name + "' has no measure '" + node.text + "'", "a function of the program takes values, and has a `where` in its body");
      Refuse(node.place, "there is no function '" + node.text + "'");
    }
    return by_itself([&] { return Aggregate(node, node.distinct ? Op::CountDistinct : aggregate->second); });
  }

  static const std::map<std::string, Op, std::less<>>& kAggregates() {
    static const std::map<std::string, Op, std::less<>> all{{"count", Op::Count}, {"sum", Op::Sum}, {"mean", Op::Mean}, {"min", Op::Min}, {"max", Op::Max},
                                                            {"median", Op::Quantile}, {"quantile", Op::Quantile}, {"std", Op::Std}, {"corr", Op::Corr}, {"any", Op::Any}, {"every", Op::Every},
                                                            {"first", Op::First}, {"last", Op::Last}, {"time_mean", Op::TimeMean}, {"arg_min", Op::ArgMin}, {"arg_max", Op::ArgMax}};
    return all;
  }
  static bool IsAggregate(const std::string& name) { return words::Has(words::kFunctionsOfRows, name); }

  // `exists(orders as o where o.cust == id)`: whether there is such a row.
  ValuePtr Exists(const Node& node) {
    const auto rows = node.parts.size() == 1 && !node.along ? Many(*node.parts[0]) : std::nullopt;
    if (!rows) Refuse(node.place, "`exists` takes rows of another table", "write for example `exists(orders as o where o.cust == id)`");
    auto count = Over(node, Op::Count, *rows, *node.parts[0], false);
    return Make({.op = Op::Greater, .type = {Kind::Bool, false}, .parts = {std::move(count), Literal(Kind::Int, "0")}});
  }

  // Refuses to look at other rows of this table where nobody knows yet which ones there are.
  void NeedOtherRows(const Node& node) {
    if (source_.name.empty()) Refuse(node.place, "`" + node.text + "` needs rows, and this is a value for the whole program");
    if (choosing_) Refuse(node.place, "`where` chooses the rows, so it cannot look at other rows yet", "calculate this in a column, and choose in a table below: `table t: each row of " + table_.name + " where …`");
    if (scope_ == Scope::Member) Refuse(node.place, "this looks along the rows of the table, and the aggregate around it goes along the members of a group", "make two tables of it");
    if (scope_ == Scope::Key) Refuse(node.place, "a group key is calculated for each row by itself", "calculate this in a table of its own first");
    if (scope_ == Scope::Filter) Refuse(node.place, "`where` chooses the rows of the groups, so it cannot look at other rows yet", "calculate this in a table of its own first");
    if (out_.kind == TableCore::Kind::OneGroup) Refuse(node.place, "this table has only one row");
    if (!along_) along_ = node.place;
  }
  void NeedOrder(const Node& node, Place place) const {
    if (!out_.time) Refuse(place, "the rows of '" + table_.name + "' have no order", "`" + node.text + "` needs one: " + HowToOrder(out_));
  }

  // A number of rows or a length of time that is the same everywhere.
  int64_t Size(const Node& node, Kind kind) {
    const auto value = Bind(node);
    if (kind == Kind::Duration && value->type.kind == Kind::Int && node.kind == Node::Kind::Name) Refuse(node.place, "'" + node.text + "' is a number", "write `" + node.text + " rows of`");
    if ((value->op != Op::Literal && value->op != Op::Given) || value->type.kind != kind)
      Refuse(node.place, kind == Kind::Int ? "the number of rows is a whole number that is the same for all rows" : "the length of time is the same for all rows",
             "write it out, or use a `let` or a parameter of the program");
    const auto size = std::stoll(value->text);
    if (size < 1) Refuse(node.place, kind == Kind::Int ? "a number of rows is at least 1" : "a length of time is more than 0 here");
    return size;
  }

  // `prior(x)` and `next(x)`, which can be some rows away.
  QUIXOTE_OWN_FRAME ValuePtr Neighbor(const Node& node) {
    if (node.parts.empty() || node.parts.size() > 2 || node.along || node.condition)
      Refuse(node.place, "`" + node.text + "` takes a value and a number of rows", "write for example `" + node.text + "(price)` or `" + node.text + "(price, 5)`");
    NeedOtherRows(node);
    NeedOrder(node, node.place);
    const auto distance = node.parts.size() == 2 ? Size(*node.parts[1], Kind::Int) : 1;
    auto of = [&] {
      const Inside other(*this, Scope::Line);
      return Finished(Bind(*node.parts[0]), node.parts[0]->place);
    }();
    const auto type = of->type.With(true);
    return Make({.op = node.text == "prior" ? Op::Prior : Op::Next, .type = type, .index = static_cast<std::size_t>(distance), .parts = {std::move(of)}});
  }

  Window Rows(const Node& node, const Along& along) {
    using Way = Along::Way;
    using Rows = Window::Kind;
    if (along.way == Way::Within) return {.kind = Rows::Within, .peers = along.peers.size()};
    NeedOrder(node, along.place);
    if (along.way == Way::History) return {.kind = Rows::History};
    const bool last = along.way != Way::Next;
    const auto length = Size(*along.size, along.rows ? Kind::Int : Kind::Duration);
    if (!along.rows && out_.columns[*out_.time].type.kind == Kind::Date)
      Refuse(along.place, "'" + out_.columns[*out_.time].name + "' is a day, and days are not all of one length", "count rows, as in `last 5 rows of`");
    return {.kind = along.rows ? (last ? Rows::LastRows : Rows::NextRows) : last ? Rows::LastTime : Rows::NextTime, .length = length, .full = along.way == Way::Last && along.rows};
  }

  // One value of many rows: the members of a group, or rows of this table.
  QUIXOTE_OWN_FRAME ValuePtr Aggregate(const Node& node, Op op) {
    const auto& name = node.text;
    const bool pair = Pair(node, op);
    if (!node.along && scope_ == Scope::Line) {
      const auto itself = node.parts.size() == 1 ? Many(*node.parts[0]) : node.over && op == Op::Count && node.parts.empty() ? Many(*node.over) : std::nullopt;
      if (itself && op != Op::Count) Refuse(node.place, "`" + name + "` takes values", "name a column of the rows, such as `" + name + "(" + (node.parts[0]->kind == Node::Kind::Name ? node.parts[0]->text : "rows") + "." + Seen(*itself).columns.front().name + ")`");
      auto rows = itself;
      const Node* where = node.parts.empty() ? node.over.get() : node.parts[0].get();
      if (!itself) {
        for (const auto& part : node.parts) Walked(*part, rows, where);
        if (rows && node.condition) Walked(*node.condition, rows, where);
        if (!rows && node.over) rows = Many(*node.over), where = node.over.get();  // As in `sum(1)`.
      }
      if (rows && !itself) NeedArguments(node, op);
      if (rows) return Over(node, op, *rows, *where, !itself);
    }
    if (op == Op::TimeMean)
      NotYet(node.place, node.along || !Grouped() ? "`time_mean` of rows of this table" : "`time_mean` of the rows of a group",
             "it begins with the row that was valid before the first one, so it takes rows of another table: `time_mean((quotes of sym from start before start + 1 min).bid)`");
    if (!node.along && !Grouped()) {
      // `market through ts` is a comparison, unless the program says that it means rows.
      const auto* rows = node.parts.empty() ? nullptr : node.parts[0].get();
      if (rows && rows->kind == Node::Kind::Column) rows = rows->parts[0].get();
      if (rows && rows->kind == Node::Kind::Between) rows = rows->parts[0].get();
      const bool table = rows && (rows->kind == Node::Kind::Table || rows->kind == Node::Kind::Source || (rows->kind == Node::Kind::Name && sight_.TableOf(rows->text) && places_.contains(*sight_.TableOf(rows->text))));
      if (table) ManyRows(*rows, name);
      if ((op == Op::Min || op == Op::Max) && node.parts.size() > 1) Refuse(node.place, "`" + name + "` is for many rows", std::string("write `") + (op == Op::Min ? "least" : "greatest") + "(a, b)` for values of one row");
      const std::string x = pair ? (op == Op::Quantile ? "price, 0.9" : "price, size") : "price";
      Refuse(node.place, "`" + name + "` needs many rows", "write for example `" + name + "(last 20 rows of " + x + ")` or `" + name + "(history of " + x + ")`; a table of groups has the rows of each group");
    }
    Window window;
    if (node.along) {
      NeedOtherRows(node);
      window = Rows(node, *node.along);
    } else {
      if (scope_ == Scope::Member) Refuse(node.place, "an aggregate inside of another one", "give the inner one a name in a table of its own");
      if (scope_ == Scope::Key) Refuse(node.place, "a group key is calculated for each row, and `" + name + "` is about a whole group");
      if (scope_ == Scope::Filter) Refuse(node.place, "`where` chooses the rows of the groups, and `" + name + "` is about a whole group", "for a condition on the finished groups write `having`");
    }
    NeedArguments(node, op);
    // The current row stands in every window that does not look forward, and each group has a row. A single one for the whole table can be
    // without any.
    using Rows = Window::Kind;
    const bool some = !window.full && !node.condition && window.kind != Rows::NextRows && window.kind != Rows::NextTime && (node.along || out_.kind != TableCore::Kind::OneGroup);
    // Each row in turn is the current one. What the program has asked about this row says nothing about the others.
    const Inside others(*this, node.along ? Scope::Line : Scope::Member);
    const auto* const outer = std::exchange(window_, node.along ? &window : nullptr);
    auto value = Aggregated(node, op, window, 0, some, true);
    window_ = outer;
    return value;
  }

  // Whether an aggregate takes two arguments. A median is a quantile that has its share by itself.
  static bool Pair(const Node& node, Op op) { return op == Op::ArgMin || op == Op::ArgMax || op == Op::Corr || node.text == "quantile"; }

  static void NeedArguments(const Node& node, Op op) {
    const bool pair = Pair(node, op);
    if (node.parts.size() <= (pair ? 2 : 1) && (node.parts.size() == (pair ? 2 : 1) || op == Op::Count)) return;
    if (op == Op::Quantile && pair) Refuse(node.place, "`quantile` takes a value and a number from 0 to 1", "write for example `quantile(price, 0.9)`, which 90% of the prices are below");
    if (op == Op::Corr) Refuse(node.place, "`corr` takes two values", "write for example `corr(price, size)`");
    Refuse(node.place, "`" + node.text + "` takes " + (pair ? "two values" : "one value"), pair ? "`" + node.text + "(price, size)` is the price where the size is " + (op == Op::ArgMin ? "smallest" : "largest") : "");
  }

  // How many of the values lie below a quantile, as the program writes it.
  std::string Share(const Node& node) {
    const auto value = Bind(node);
    if ((value->op != Op::Literal && value->op != Op::Given) || !Number(value->type.kind))
      Refuse(node.place, "the second value of `quantile` is a number that is the same for all rows", "write it out, or use a `let` or a parameter of the program");
    if (const auto share = NearestFloat(value->text); !(share >= 0 && share <= 1))
      Refuse(node.place, "the second value of `quantile` is a number from 0 to 1", "write for example `quantile(price, 0.9)`, which 90% of the prices are below");
    return value->text;
  }

  // The same over rows of another table, which stand at `where`. The current row stays as it is.
  ValuePtr Over(const Node& node, Op op, std::size_t rows, const Node& where, bool values) {
    if (op == Op::TimeMean) held_ = {rows, WithValid(node, rows)}, rows = held_->second;
    const ChosenRows chosen{Seen(rows), where, false};
    const auto* const around = std::exchange(chosen_, &chosen);
    const auto outer = std::exchange(walking_, rows);
    Facts there;
    if (const auto facts = there_.find(rows); facts != there_.end()) there = facts->second;
    const Knowing knowing(known_, std::move(there));
    auto out = Aggregated(node, op, {.kind = Window::Kind::Other}, rows, false, values);
    // The share of a quantile is the same for all rows in any case.
    for (std::size_t i = 0; values && i < (node.text == "quantile" ? 1 : node.parts.size()); ++i) NeedRows(*node.parts[i]);
    if (node.condition) Conditions(*node.condition);
    walking_ = outer;
    chosen_ = around;
    return out;
  }
  // The step of the same rows with the one that is valid at the start, which a mean over time needs in any case.
  std::size_t WithValid(const Node& node, std::size_t step) {
    auto lookup = std::get<Lookup>(out_.steps[step]);
    const auto& other = above_[lookup.table];
    if (!other.time) Refuse(node.place, "`time_mean` counts how long each value holds, and the rows of '" + other.name + "' have no time", HowToOrder(other));
    if (other.columns[*other.time].type.kind == Kind::Date) NotYet(node.place, "`time_mean` of rows of days");
    if (!lookup.upper) Refuse(node.place, "`time_mean` needs an end of the rows, because the last value holds until then", "write for example `" + Example(other, nullptr, true) + "`");
    if (lookup.keys.empty() && !other.series.empty())
      Refuse(node.place, "`time_mean` is about the rows of one series, and these are of all", "write `" + other.name + " of " + (other.series.size() == 1 ? other.columns[other.series[0]].name : "(…)") + " …`");
    if (lookup.where) ChoosesFirst(*lookup.where, step, node.place, "`time_mean`");
    if (!lookup.lower || lookup.valid) return step;
    lookup.valid = true;
    if (!lookup.where) return LookUp(std::move(lookup));
    const auto held = out_.steps.size();
    lookup.where = AtStep(lookup.where, step, held);
    out_.steps.emplace_back(std::move(lookup));
    // The condition lets the same rows through, so what it has asked holds for these as well.
    if (const auto asked = there_.find(step); asked != there_.end())
      for (auto [op, of, column] : Facts(asked->second)) there_[held].insert({op, op == Op::Found && of == step ? held : of, column});
    return held;
  }
  // The same value where the rows of step `from` are those of step `to`.
  static ValuePtr AtStep(const ValuePtr& value, std::size_t from, std::size_t to) {
    detail::CheckStack();
    detail::ChargePlanWork();
    auto moved = *value;
    moved.nodes = Value{}.nodes;  // Make() adds those of the parts.
    for (auto& part : moved.parts) part = AtStep(part, from, to);
    if (moved.op == Op::Found && moved.step == from) moved.step = to;
    return Make(std::move(moved));
  }

  // `some` says whether there is a row for sure. Without `values` the arguments are the rows themselves.
  ValuePtr Aggregated(const Node& node, Op op, Window window, std::size_t step, bool some, bool values) {
    const auto& name = node.text;
    // Every row belongs to some others, also one for which the condition is not true.
    std::vector<ValuePtr> peers;
    if (node.along)
      for (const auto& peer : node.along->peers) peers.push_back(Finished(Bind(*peer), peer->place));
    Asked asked;
    auto condition = node.condition ? Condition(*node.condition, asked) : nullptr;
    const Knowing knowing(known_, asked.yes);
    std::vector<ValuePtr> parts;
    const bool quantile = op == Op::Quantile, of_floats = quantile || op == Op::Std || op == Op::Corr || op == Op::TimeMean;
    if (values)
      for (const auto& part : node.parts)
        if (!quantile || parts.empty()) parts.push_back(Finished(Bind(*part), part->place));
    auto share = !quantile ? "" : node.parts.size() == 1 ? "0.5" : Share(*node.parts[1]);
    Type type{op == Op::Any || op == Op::Every ? Kind::Bool : Kind::Int};
    if (type.kind == Kind::Bool) {
      if (parts[0]->type.kind != Kind::Bool) Refuse(node.parts[0]->place, "`" + name + "` takes a condition, and this is " + Name(parts[0]->type.kind), "write for example `" + name + "(size > 100)`");
    } else if (op != Op::Count && op != Op::CountDistinct) {
      const auto of = parts[0]->type;
      for (std::size_t i = 0; i < (of_floats ? parts.size() : op == Op::Sum || op == Op::Mean ? 1 : 0); ++i) {
        const auto kind = parts[i]->type.kind;
        if (op != Op::Sum && op != Op::Mean && kind == Kind::Duration) NotYet(node.place, "`" + name + "` of lengths of time", "it takes numbers, such as `gap / 1 s`");
        if (!Number(kind) && kind != Kind::Duration)
          Refuse(node.parts[i]->place, "`" + name + "` is for numbers, and this is " + Name(kind), kind == Kind::Bool ? "`count(where …)` counts the rows for which it is true" : "");
        if (of_floats) parts[i] = ToFloat(std::move(parts[i]), node.parts[i]->place);
      }
      type = of_floats || (op == Op::Mean && of.kind != Kind::Duration) ? Type{Kind::Float} : op == Op::Mean ? of.With(false) : op == Op::Sum ? Type{of.kind, false, of.kind == Kind::Decimal ? 38 : 0, of.scale} : of.With(false);
    }
    const bool optional = std::ranges::any_of(parts, [](const auto& part) { return part->type.optional; });
    type.optional = OfNothing(op) ? window.full : !some || optional || op == Op::Std || op == Op::Corr || op == Op::TimeMean;
    std::ranges::move(peers, std::back_inserter(parts));
    const bool filtered = condition != nullptr;
    if (filtered) parts.push_back(std::move(condition));
    return Make({.op = op, .type = type, .step = step, .text = std::move(share), .parts = std::move(parts), .window = window, .filtered = filtered, .place = node.place});
  }

  const Table& table_;
  const Core& above_;
  const std::map<std::string, std::size_t>& places_;
  const Constants& constants_;
  Uses& uses_;
  const Sight sight_;
  Needless* const needless_;
  const std::size_t most_levels_ = MostLevels();
  const TableCore& source_;
  TableCore out_{};
  std::map<std::string_view, const Line*> defined_;  // The lines of the whole table that give a name a value, and
  std::set<std::string_view> kept_;                  // the names that it keeps one by one.
  std::map<std::string, std::size_t> lookups_;           // Their steps.
  std::map<std::string, std::size_t> many_;              // The names above for many rows, with their step.
  std::map<const Node*, std::size_t> written_;           // The steps of those without a name.
  std::map<std::size_t, Facts> there_;                   // What a condition has asked about them.
  std::optional<std::size_t> walking_;                   // Along which ones an aggregate goes.
  const Window* window_ = nullptr;                       // The window of this table that one goes along.
  std::set<std::size_t> renames_;                        // The lines that only give a value another name.
  std::optional<Alias> alias_;                          // The row that a condition is about.
  std::optional<std::pair<std::size_t, std::size_t>> held_;  // In a mean over time: the step of its rows, and that of the same rows with the valid one.
  const ChosenRows* chosen_ = nullptr;                  // The rows of the function or the condition around, and
  std::map<const Node*, const Node*> of_rows_;          // the columns of such rows, with where these stand.
  std::set<const Node*> true_or_false_;                 // Each `otherwise`, `if` and function whose value is that.
  std::optional<RowName> beyond_;                       // Its name, where a look along this table hides it.
  std::map<std::string, std::size_t> equations_, rows_;  // The names above, with their step.
  std::size_t inherited_ = 0;  // The first so many columns have a role in the source.
  Scope scope_ = Scope::Line;
  bool choosing_ = false;       // Whether this is the `where` of a table of rows.
  std::optional<Place> along_;  // The first place that looks at other rows of this table.
  bool passes_ = false;         // Whether it hands on the definitions of its source.
  std::vector<NodePtr> expanded_;  // What stands for definitions. `written_` knows some of these by their address.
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
      const auto exactly = [&](auto number) -> std::optional<double> {  // The same number, if there is one.
        const auto out = static_cast<double>(number);
        return out < std::ldexp(1.0, std::numeric_limits<decltype(number)>::digits) && static_cast<decltype(number)>(out) == number ? std::optional(out) : std::nullopt;
      };
      const auto same = have.is_floating() ? std::optional(value.as_double()) : have == quixote::Type::UInt64 ? exactly(value.as_uint64()) : exactly(value.as_int64());
      if (!same) return {};
      const double number = *same;
      std::array<char, 32> text;
      return std::string(text.data(), std::to_chars(text.data(), text.data() + text.size(), number).ptr);
    }
    case Kind::Instant: case Kind::Duration: {
      if (type.kind == Kind::Duration ? !have.is_duration() : have.id() != TypeId::Timestamp || have.timezone().empty()) return {};
      int64_t ticks = value.as_int64();
      const int64_t units = have.unit() == TimeUnit::Second ? 1'000'000'000 : have.unit() == TimeUnit::Milli ? 1'000'000 : have.unit() == TimeUnit::Micro ? 1'000 : 1;
      return __builtin_mul_overflow(ticks, units, &ticks) ? std::nullopt : std::optional(std::to_string(ticks));
    }
    case Kind::Date: return have.is_date() ? std::optional(std::to_string(have == quixote::Type::Date32 ? value.as_int64() : value.as_int64() / 86'400'000)) : std::nullopt;
    case Kind::TimeOfDay: {
      if (!have.is_time()) return {};
      const int64_t units = have.unit() == TimeUnit::Second ? 1'000'000'000 : have.unit() == TimeUnit::Milli ? 1'000'000 : have.unit() == TimeUnit::Micro ? 1'000 : 1;
      return std::to_string(value.as_int64() * units);
    }
    case Kind::Period: case Kind::Missing: break;
  }
  return {};
}

void ChosenRows::Refuse(const std::string& column, Place place, const Meant& meant) const {
  const auto& name = rows.kind == Node::Kind::Name ? rows.text : in_condition ? rows.alias : "";
  std::string theirs = "write `" + name + "." + column + "`";
  if (name.empty()) {
    std::string of;
    const auto keys = TableChecker::Keys(table, &rows);
    for (const auto& key : keys) of += (of.empty() ? "" : ", ") + key;
    theirs = "name the rows, as in `" + table.name + (keys.size() > 1 ? " of (" + of + ")" : keys.empty() ? "" : " of " + of) + " as o … where o." + column + " …`";
  }
  if (meant.is.empty()) sancho::Refuse(place, "there is no '" + column + "' here", "'" + table.name + "' has it: " + theirs);
  const bool list = name.empty() && meant.instead.starts_with('`');
  sancho::Refuse(place, "'" + column + "' is " + meant.is + " here, and '" + table.name + "' has '" + column + "' as well",
                 theirs + (name.empty() ? "" : " for its rows") + (meant.instead.empty() ? "" : (list ? ", or write " : ", or ") + meant.instead));
}

// The constants of a program, one after the other.
class ConstantChecker {
 public:
  ConstantChecker(const Program& program, Uses& uses, const std::map<std::string, quixote::Value>& params) : program_(program), uses_(uses), params_(params) {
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
        Refuse(program.start, "there is a value for '" + name + "', and the program has no such parameter", known.empty() ? "it has none" : "it has " + sancho::List(known));
    if (first) Refuse(*first, "the program needs values for its parameters: " + sancho::List(lacking), "the caller gives them by name, or the program has one, as in `parameter least : float = 0`");
  }

  // Those above `line`.
  const TableChecker::Constants& Above(std::size_t line) {
    for (; next_ < program_.constants.size() && program_.constants[next_].place.line < line; ++next_) {
      const auto& constant = program_.constants[next_];
      detail::ChargePlanWork();
      TableChecker checker(nothing_, none_, places_, values_, uses_, {.seen = &program_.seen[constant.file]});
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
  Uses& uses_;
  const std::map<std::string, quixote::Value>& params_;
  // Constants stand in no table, so there is nothing that they could read but each other.
  const Table nothing_{};
  const Core none_{TableCore{.kind = TableCore::Kind::Input, .name = {}, .place = {}}};
  const std::map<std::string, std::size_t> places_{{"", 0}};
  TableChecker::Constants values_;
  std::size_t next_ = 0;
};
// Gives each name in a text its one meaning: in the body of a definition of this table, or in what is given to a table that is made from it.
// So nothing at the place where it is written out can change it.
class Meaning {
 public:
  enum class Of : uint8_t { Definition, Measure, Argument };
  Meaning(const Core& above, const TableCore& table, const std::map<std::string, std::size_t>& places, const TableChecker::Constants& constants, const std::string& name, Of kind, Sight sight, Uses& uses)
      : above_(above), table_(table), places_(places), constants_(constants), name_(name), kind_(kind), sight_(sight), uses_(uses) {}

  void Settle(NodePtr& at) {
    detail::CheckStack();
    auto& node = *at;
    if (node.kind == Node::Kind::Name) return Name(at, false);
    if (node.kind == Node::Kind::Column) {
      auto& of = *node.parts[0];
      if (of.kind == Node::Kind::Name && IsAlias(of.text)) {
        if (node.condition) Settle(node.condition);
        return;
      }
      if (of.kind == Node::Kind::Name || of.kind == Node::Kind::Table || of.kind == Node::Kind::Source) return Front(at);
    }
    // `vwap(where size > 1)`. A function with that name comes first, as in a table.
    if (node.kind == Node::Kind::Call && node.condition && node.parts.empty() && !node.along && !TableChecker::IsFunction(node.text))
      if (const auto* defined = DefinedIn(table_, node.text); defined && defined->kind == Defined::Kind::Measure) return Name(at, true);
    const auto what = std::string(kind_ == Of::Measure ? "a measure is about its own rows" : "a definition is about one row");
    if (kind_ != Of::Argument && (node.along || (node.kind == Node::Kind::Call && (node.text == "prior" || node.text == "next"))))
      Refuse(node.along ? node.along->place : node.place, what + ", and this looks at those around it", "calculate it in a table, as a column of its own");
    if (kind_ == Of::Definition && OverItsRows(node))
      Refuse(node.place, "`" + node.text + "` needs many rows, and " + what, "a value of many rows has a name by `measure " + name_ + " = …`");
    // What stands for the series of rows or in a cut is none of their columns.
    const bool own = TableChecker::HasItsOwn(node), of_rows = node.kind == Node::Kind::Rows;
    const auto* const rows = own && !node.along && node.kind != Node::Kind::ByKey ? TableChecker::RowsIn(node) : nullptr;
    const auto other = rows ? places_.find(rows->text) : places_.end();
    std::optional<ChosenRows> chosen;
    if (other != places_.end()) chosen.emplace(ChosenRows{above_[other->second], *rows, of_rows});
    const auto* const around = chosen_;
    if (own) chosen_ = chosen && !of_rows ? &*chosen : nullptr;
    for (auto& part : node.parts) Settle(part);
    if (node.along) {
      if (node.along->size) Settle(node.along->size);
      for (auto& peer : node.along->peers) Settle(peer);
    }
    for (auto* bound : {&node.upper, &node.lower, &node.known, &node.valid_for})
      if (*bound) Settle(*bound);
    if (node.condition) {
      if (chosen && of_rows) chosen_ = &*chosen;
      if (!node.alias.empty()) aliases_.push_back(node.alias);
      Settle(node.condition);
      if (!node.alias.empty()) aliases_.pop_back();
    }
    chosen_ = around;
  }

 private:
  bool IsAlias(const std::string& name) const { return std::ranges::find(aliases_, name) != aliases_.end(); }

  // A name by itself is never that of a row in a condition. That one has a dot behind it. With `its` it is that of a column or a definition of
  // the table and of nothing else.
  void Name(NodePtr& at, bool its) {
    auto& node = *at;
    const auto* defined = DefinedIn(table_, node.text);
    const auto is = !its ? sight_.Of(node.text, node.place, table_, false, constants_, places_) : defined || table_.Find(node.text) ? Sight::Is::OfSource : Sight::Is::Nothing;
    std::shared_ptr<const Bare> bare;
    if (!its && chosen_ && chosen_->Have(node.text)) {
      auto here = ChosenRows::Here(is, sight_, table_, node.text);
      if (here.is.empty()) chosen_->Refuse(node.text, node.place, here);
      bare = std::make_shared<const Bare>(Bare{node.text, node.place, std::move(here.is), std::move(here.instead)});
    }
    if (node.condition) {
      if (!defined || defined->kind != Defined::Kind::Measure) OnlyMeasures(node);
      Settle(node.condition);
    }
    switch (is) {
      case Sight::Is::OfSource: case Sight::Is::Value:
        if (is == Sight::Is::OfSource && defined) WriteOut(node, *defined);
        else if (is == Sight::Is::OfSource) node.kind = Node::Kind::Field;
        else node.kind = Node::Kind::Constant, node.text = *sight_.ValueOf(node.text);
        node.bare = std::move(bare);
        return;
      case Sight::Is::Table: if (node.text == sight_.NameOf(table_)) break; return OnlyRow(node);
      case Sight::Is::Source: case Sight::Is::Nothing: break;
    }
    if (node.text == name_ && kind_ != Of::Argument) Refuse(node.place, "'" + node.text + "' uses itself", "a definition can only use those above it");
    if (node.text == sight_.NameOf(table_))
      Refuse(node.place, "'" + node.text + "' is the table itself, and one value is needed", "write one of its columns, such as `" + table_.columns.front().name + "`");
    const auto other = kind_ == Of::Argument && sight_.pattern ? ". This is a default, so write for example `" + name_ + ": …` where `" + sight_.pattern->name + "` is used" : std::string();
    Refuse(node.place, "there is no '" + node.text + "' in '" + table_.name + "' above", table_.name + " has " + ListOf(table_) + other);
  }
  // The body of a definition of this table in the place of its name.
  void WriteOut(Node& node, const Defined& defined) {
    if (defined.kind == Defined::Kind::Measure && kind_ == Of::Definition)
      Refuse(node.place, "the measure '" + node.text + "' is about many rows, and a definition is about one row", "a value of many rows has a name by `measure " + name_ + " = …`");
    const auto field = [](const Node& column, WrittenOut& out) {
      return std::make_shared<Node>(Node{.kind = Node::Kind::Field, .place = out.Moved(column.place), .text = column.text});
    };
    auto body = WrittenOut(uses_, {std::make_shared<const std::string>(node.text), node.place}, MostLevels(), true, field).Body(*defined.body, node.condition.get());
    body->bracketed = true;
    node = std::move(*body);  // It stays where it is, because the readings of an `otherwise` know it by its address.
  }
  // A table above by itself is its only row.
  void OnlyRow(Node& node) const {
    if (node.kind == Node::Kind::Name) node.text = *sight_.TableOf(node.text);
    if (!above_[places_.at(node.text)].at_most_one) Refuse(node.place, "'" + node.text + "' is a table with many rows", "write one of them, such as `last(" + node.text + " of sym through ts)`, or `" + node.text + "[id]`");
    node.kind = Node::Kind::ByKey;
  }

  // `T.price`, or `quote.bid` where the table defines `quote`, or `total.volume` for a table with one row.
  void Front(NodePtr& at) {
    auto& of = *at->parts[0];
    const auto is = of.kind == Node::Kind::Source ? Sight::Is::Source : of.kind == Node::Kind::Table ? Sight::Is::Table : sight_.Of(of.text, of.place, table_, true, constants_, places_);
    if (is == Sight::Is::Source) {
      // It says of which table the column is, so nothing else that has the name `price` counts.
      at->parts.clear();
      at->kind = Node::Kind::Name;
      return Name(at, true);
    }
    if (at->condition) Settle(at->condition);
    if (is == Sight::Is::OfSource) return WriteOut(of, *DefinedIn(table_, of.text));
    if (is == Sight::Is::Table) return OnlyRow(of);
    Name(at->parts[0], false);  // It is no row, so this says what it is, or that there is no such name.
  }

  const Core& above_;
  const TableCore& table_;
  const std::map<std::string, std::size_t>& places_;
  const TableChecker::Constants& constants_;
  const std::string& name_;
  const Of kind_;
  const Sight sight_;
  Uses& uses_;
  std::vector<std::string> aliases_;  // Names of rows in the conditions around.
  const ChosenRows* chosen_ = nullptr;  // Those that a name by itself can be meant for.
};
}  // namespace

Core Check(Program program, Uses& uses, const std::map<std::string, quixote::Value>& params) {
  Core core;
  std::map<std::string, std::size_t> places;
  ConstantChecker constants(program, uses, params);
  // Gives a table its definitions. Each can use those above it.
  const auto define = [&](std::size_t of, std::size_t file, std::vector<Definition>& definitions, const Table* made = nullptr, Needless* needless = nullptr) {
    const auto* pattern = made ? made->pattern.get() : nullptr;
    const Sight sight{.pattern = pattern, .defining = true, .seen = &program.seen[pattern ? pattern->file : file]};
    for (auto& definition : definitions) {
      detail::ChargePlanWork();
      const auto& [name, place, measure, body] = definition;
      const auto& table = core[of];
      if (table.Find(name)) Refuse(place, "'" + name + "' is a column of '" + table.name + "'", "choose another name");
      if (const auto* defined = DefinedIn(table, name))
        Refuse(place, "'" + name + "' is already defined " + (defined->place.line < table.place.line ? "in '" + core[table.source].name + "', and `keep all` hands it on" : "above"), "choose another name");
      const auto& known = constants.Above(place.line);
      Meaning(core, table, places, known, name, measure ? Meaning::Of::Measure : Meaning::Of::Definition, sight, uses).Settle(definition.body);
      NeedSettled(*definition.body, name);
      const Table itself{.name = table.name, .place = table.place, .kind = measure ? Table::Kind::OneGroup : Table::Kind::Rows, .source = table.name, .use = made ? made->use : 0};
      const auto kind = TableChecker(itself, core, places, known, uses, sight, needless).Try(*body, name, measure);
      core[of].definitions.emplace(name, Defined{kind, place, std::move(definition.body)});
    }
  };
  // Writes out a table that is made with parameters. Names in what is given are those of the table that it is made from.
  const auto write = [&](Table& table) {
    const auto& pattern = *table.pattern;
    const auto tables = TablesOf(pattern, table.given);
    std::vector<NodePtr> arguments;
    std::vector<bool> own;  // Whether it stands at the use, and not as a default in the pattern.
    for (std::size_t i = 0; i < pattern.parameters.size(); ++i) {
      own.push_back(table.given[i] != nullptr);
      const auto by_default = [](const Node& parameter, WrittenOut& out) { return out.Given(parameter); };
      arguments.push_back(table.given[i] ? std::move(table.given[i])
                                         : WrittenOut(uses, {std::make_shared<const std::string>(pattern.name), table.pattern_place}, MostLevels(), true, by_default, &tables).Body(*pattern.parameters[i].value));
    }
    const auto* source = pattern.Find(pattern.body.source);
    const auto& of = core[places.at(source ? arguments[static_cast<std::size_t>(source - pattern.parameters.data())]->text : pattern.body.source)];
    for (std::size_t i = 0; i < arguments.size(); ++i) {
      const auto& parameter = pattern.parameters[i];
      if (parameter.table) continue;
      Meaning(core, of, places, constants.Above(table.place.line), parameter.name, Meaning::Of::Argument, Sight{.pattern = own[i] ? nullptr : &pattern, .seen = &program.seen[own[i] ? table.file : pattern.file]}, uses).Settle(arguments[i]);
      NeedSettled(*arguments[i], parameter.name);
    }
    return WriteTable(table, arguments, uses);
  };
  std::map<std::size_t, std::pair<const Pattern*, std::vector<Needless>>> needless;  // By the line of the pattern.
  std::size_t given = 0;
  for (const auto& input : program.inputs) {
    places[input.name] = core.size();
    core.push_back(CheckInput(input));
    Settle(core.back(), core);
  }
  for (auto& table : program.tables) {
    for (; given < program.inputs.size() && program.inputs[given].place.line < table.place.line; ++given) define(given, program.inputs[given].file, program.inputs[given].definitions);
    std::vector<Place> marks;
    Needless* unused = nullptr;
    if (table.pattern) {
      table = write(table);
      auto& [pattern, tables] = needless[table.pattern->place.line];
      pattern = table.pattern.get();
      unused = &tables.emplace_back();
    }
    auto checked = TableChecker(table, core, places, constants.Above(table.place.line), uses, {.pattern = table.pattern.get(), .seen = &program.seen[table.pattern ? table.pattern->file : table.file]}, unused).Run();
    if (unused && table.hindsight && !checked.clock) marks.push_back(table.pattern->place);
    Settle(checked, core, unused ? &marks : nullptr);
    for (const auto place : marks) unused->needless.try_emplace(Needless::Of(place), place, "`hindsight`");
    core.push_back(std::move(checked));
    if (!table.lines.empty() && table.lines.back().kind == Line::Kind::Only) {
      auto picked = TableChecker::Only(core.back(), core.size() - 1, table.lines.back());
      Settle(picked, core);
      core.push_back(std::move(picked));
    }
    places[table.name] = core.size() - 1;
    define(core.size() - 1, table.file, table.definitions, &table, unused);
  }
  // What is of no use for one table can be right for another one. But something has to need it.
  for (const auto& [line, made] : needless) {
    const auto& [pattern, tables] = made;
    for (const auto& [at, what] : tables.front().needless) {
      const auto lacks = [&](const Needless& of) { return of.needless.contains(at) && !of.needed.contains(at); };
      if (!std::ranges::all_of(tables, lacks)) continue;
      auto place = what.first;
      place.use = 0;
      Refuse(place, "no table that is made with `" + pattern->name + "` needs this " + what.second, what.second == "`otherwise`" ? "the value before it is never missing: leave it out" : "leave out the mark");
    }
  }
  for (; given < program.inputs.size(); ++given) define(given, program.inputs[given].file, program.inputs[given].definitions);
  (void)constants.Above(std::size_t(-1));
  for (const auto& column : core.back().columns)
    if (column.type.kind == Kind::Period) Refuse(column.place, "'" + column.name + "' is a number of days or months, and a result has none");
  return core;
}
}  // namespace quixote::sancho
