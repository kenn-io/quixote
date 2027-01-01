// SPDX-License-Identifier: MIT
#include "sancho/plan.h"

#include <algorithm>
#include <charconv>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include "expression.h"
#include "plan_work.h"
#include "query.h"
#include "sancho/functions.h"
#include "scan.h"
#include "stack_guard.h"

namespace quixote::sancho {
namespace {
using Op = Value::Op;
using Kind = Type::Kind;
using Names = std::vector<std::string>;

// Rows with a name for each column of the table that something reads, and an empty one for each other column.
struct Rows {
  Query query;
  Names names;
  // What puts rows in order which are the same in OrderOf(), or all rows of a table with `sort by`. If this is empty, they stand in that
  // order, or nobody asks for it.
  std::vector<SortKey> place = {};
  bool numbered = false;  // Whether the last part of `place` is a number of its own for each row. Else rows can be the same there, too, and
                          // stand in their order.
};

// What something reads of a table.
struct Needs {
  bool rows = false;
  std::vector<bool> columns, steps;
  bool ordered = false;  // Whether some step reads the members of a group in their order, or
  bool along = false;    // other rows of the table itself.
  bool order = false;    // Whether the order matters of rows that are the same in OrderOf().
};

// Whether it depends on the order of the members of a group.
bool Orders(const Value& value) { return value.op >= Op::First && value.op <= Op::ArgMax && value.window.kind == Window::Kind::Members; }

template <class F>
void Walk(const Value& value, const F& visit) {
  detail::CheckStack();
  visit(value);
  for (const auto& part : value.parts) Walk(*part, visit);
}

// Whether an aggregate along rows of the table itself is the same for any order of them.
bool AnyOrder(const Value& value) { return value.window.kind == Window::Kind::Within && value.op < Op::First; }

// The columns that put the rows of a table in order. Rows that are the same in them, or all if there are none, come in the
// order of the source.
std::vector<std::size_t> OrderOf(const TableCore& table) {
  auto order = table.series;
  if (table.time) order.push_back(*table.time);
  std::vector<bool> there(table.columns.size());
  for (const auto column : order) there[column] = true;
  for (const auto column : table.ties)
    if (!there[column]) order.push_back(column);
  detail::ChargePlanWork(there.size());
  return order;
}

// Whether a table of rows has all of the order of its source. `keep only` can leave a part of it out.
bool KeepsOrder(const TableCore& table, const TableCore& source) { return OrderOf(table).size() == OrderOf(source).size(); }

// What the last table needs of each one. All that a table or a step reads stands above it.
std::vector<Needs> FindNeeds(const Core& core) {
  std::vector<Needs> needs;
  for (const auto& table : core) needs.push_back({false, std::vector<bool>(table.columns.size()), std::vector<bool>(table.steps.size())});
  needs.back().rows = needs.back().order = true;
  needs.back().columns.assign(core.back().columns.size(), true);
  for (auto t = core.size(); t-- > 0;) {
    const auto& table = core[t];
    auto& own = needs[t];
    if (!own.rows || table.kind == TableCore::Kind::Input) continue;
    needs[table.source].rows = true;
    const auto read = [&](const ValuePtr& root) {
      Walk(*root, [&](const Value& value) {
        if (value.op == Op::Source) needs[table.source].columns[value.index] = true;
        if (value.op == Op::Own || value.op == Op::Found || OfOther(value)) own.steps[value.step] = true;
        if (OfOther(value) && value.op >= Op::First) {
          const auto other = std::get<Lookup>(table.steps[value.step]).table;
          needs[other].order = true;
          for (const auto column : OrderOf(core[other])) needs[other].columns[column] = true;
        }
        if (value.op == Op::Found) needs[std::get<Lookup>(table.steps[value.step]).table].columns[value.index] = true;
        own.along = own.along || LooksAlong(value);
        own.order = own.order || (LooksAlong(value) && !AnyOrder(value));
        if (!Orders(value) || own.ordered) return;
        own.ordered = needs[table.source].order = true;
        for (const auto column : OrderOf(core[table.source])) needs[table.source].columns[column] = true;
      });
    };
    for (std::size_t c = 0; c < table.columns.size(); ++c)
      if (own.columns[c]) read(table.columns[c].value);
    if (table.kind == TableCore::Kind::Groups)
      for (const auto key : table.keys) read(table.columns[key].value);
    for (const auto& condition : table.where) read(condition);
    for (const auto* ends : {&table.having, &table.sort})
      for (const auto& end : *ends) read(end.value);
    for (const auto column : table.for_each) read(table.columns[column].value);
    own.order = own.order || table.first;
    for (auto s = table.steps.size(); s-- > 0;) {
      if (!own.steps[s]) continue;
      if (const auto* value = std::get_if<ValuePtr>(&table.steps[s])) {
        read(*value);
        continue;
      }
      const auto& lookup = std::get<Lookup>(table.steps[s]);
      for (const auto& key : lookup.keys) read(key);
      for (const auto& bound : {lookup.lower, lookup.upper, lookup.known, lookup.where})
        if (bound) read(bound);
      auto& other = needs[lookup.table];
      other.rows = true;
      if (lookup.many) {
        if (!lookup.keys.empty())
          for (const auto column : core[lookup.table].series) other.columns[column] = true;
        if (lookup.lower || lookup.upper || lookup.known) other.columns[*core[lookup.table].time] = true;
        if (!lookup.valid) continue;
        other.order = true;  // Of several rows with one time the last one is valid.
        for (const auto column : OrderOf(core[lookup.table])) other.columns[column] = true;
        continue;
      }
      if (lookup.by_key) {
        for (const auto column : core[lookup.table].keys) other.columns[column] = true;
        if (lookup.lower || lookup.upper || lookup.known) other.columns[*core[lookup.table].time] = true;
        continue;
      }
      other.order = true;
      for (const auto column : OrderOf(core[lookup.table])) other.columns[column] = true;
    }
    if (own.along || own.order)
      for (const auto column : OrderOf(table)) read(table.columns[column].value);
    if (!own.order || table.kind != TableCore::Kind::Rows) continue;
    needs[table.source].order = true;
    for (const auto column : OrderOf(core[table.source])) needs[table.source].columns[column] = true;
  }
  return needs;
}

class Planner {
 public:
  Planner(sql::PlannerState& catalog, const ProgramText& text, const Core& core)
      : catalog_(catalog), text_(text), core_(core), needs_(FindNeeds(core)), done_(core.size()) {}

  Query Run() {
    for (std::size_t t = 0; t < core_.size(); ++t) {
      if (!needs_[t].rows) continue;
      catalog_.statement.Check();
      done_[t] = core_[t].kind == TableCore::Kind::Input ? ReadInput(core_[t], needs_[t]) : Compute(core_[t], needs_[t]);
    }
    const auto& table = core_.back();
    auto query = done_.back()->query;
    const auto &names = done_.back()->names;
    const auto& place = done_.back()->place;
    std::vector<SortKey> order;
    if (!table.sorted)
      for (const auto column : OrderOf(table)) order.push_back({names[column]});
    order.insert(order.end(), place.begin(), place.end());
    if (!order.empty()) query = query.Sort(std::move(order));
    std::vector<Expr> columns;
    Schema schema;
    for (std::size_t c = 0; c < names.size(); ++c) {
      const auto& type = table.columns[c].type;
      // Inside both are numbers of nanoseconds.
      const bool clock = type.kind == Kind::TimeOfDay, length = type.kind == Kind::Duration;
      const auto shown = clock ? quixote::Type::Time(TimeUnit::Nano) : length ? quixote::Type::Duration(TimeUnit::Nano) : TypeOf(type);
      const auto value = clock ? Col(names[c]).Cast(quixote::Type::Timestamp(TimeUnit::Nano)) : Col(names[c]);
      columns.push_back(clock || length ? value.Cast(shown) : value);
      schema.fields.push_back({table.columns[c].name, shown, type.optional, {}});
    }
    return detail::QueryAccess::WithSchema(query.Select(std::move(columns)), std::move(schema));
  }

 private:
  static quixote::Type TypeOf(const Type& type) {
    switch (type.kind) {
      case Kind::Bool: return quixote::Type::Boolean;
      case Kind::Int: case Kind::Duration: case Kind::TimeOfDay: return quixote::Type::Int64;
      case Kind::Date: return quixote::Type::Date32;
      case Kind::Float: return quixote::Type::Float64;
      case Kind::Text: return quixote::Type::Utf8;
      case Kind::Instant: return quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
      case Kind::Decimal: return quixote::Type::Decimal128(type.precision, type.scale);
      case Kind::Period: case Kind::Missing: break;
    }
    throw EngineError(ErrorCode::Internal, "Sancho has planned a column of the type " + Name(type));
  }

  // A name that no other column has.
  std::string Fresh() { return "s" + std::to_string(next_name_++); }

  // Not even an empty query without columns loses its rows.
  static std::vector<Expr> OrOne(std::vector<Expr> columns, std::string name) {
    if (columns.empty()) columns.push_back(Lit(true).Alias(std::move(name)));
    return columns;
  }

  // What to write for a column of the type `type`, which does not fit.
  static std::string OtherType(const quixote::Type& type, const Column& column) {
    if (column.type.kind == Kind::Float && type.integer_bits())
      return "not every number of 64 bits is a float: write `" + column.name + " : int`, and `float(" + column.name + ")` where a float is needed";
    if (type.id() == TypeId::Decimal128) {
      const auto exact = "write `" + column.name + " : decimal(" + std::to_string(type.precision()) + ", " + std::to_string(type.scale()) + ")`";
      return column.type.kind == Kind::Float ? "not every decimal is a float: " + exact + ", and `float(" + column.name + ")` where a float is needed" : exact;
    }
    if (column.type.kind == Kind::Date && type.id() == TypeId::Timestamp)
      return "write `" + column.name + " : instant`, and `date(" + column.name + ", \"America/New_York\")` for the day in some place";
    if (type.is_date()) return "write `" + column.name + " : date`";
    if (type.is_duration()) return "write `" + column.name + " : duration`";
    if (column.type.kind == Kind::Duration && type.integer_bits()) return "write `" + column.name + " : int`, and for example `" + column.name + " * 1 s` where the length is needed";
    if (column.type.kind == Kind::Decimal && type.integer_bits()) return "write `" + column.name + " : int`";
    if (column.type.kind == Kind::Decimal && type.is_floating()) return "not every float is a decimal: write `" + column.name + " : float`";
    return {};
  }

  // Whether each value of the type has the same value in the type of the input. Nothing is rounded.
  static bool Fits(const quixote::Type& type, const Column& column) {
    switch (column.type.kind) {
      case Kind::Bool: return type == quixote::Type::Boolean;
      case Kind::Int: return type.integer_bits() != 0;
      case Kind::Float: return type.is_floating() || (type.integer_bits() && type.integer_bits() <= 32);
      case Kind::Text: return type.is_text();
      case Kind::Instant: return type.id() == TypeId::Timestamp && !type.timezone().empty();
      case Kind::Decimal: {
        const auto before = column.type.precision - column.type.scale;
        if (type.id() == TypeId::Decimal128) return type.scale() <= column.type.scale && type.precision() - type.scale() <= before;
        const auto bits = type.integer_bits();
        return bits && before >= (bits == 8 ? 3 : bits == 16 ? 5 : bits == 32 ? 10 : type == quixote::Type::UInt64 ? 20 : 19);
      }
      case Kind::Date: return type.is_date();
      case Kind::TimeOfDay: return type.is_time();
      case Kind::Duration: return type.is_duration();
      case Kind::Period: case Kind::Missing: break;
    }
    return false;
  }

  [[noreturn]] static void RefuseType(const quixote::Type& type, const Column& column, const std::string& shown, bool no_values) {
    if (no_values)
      Refuse(column.place, shown + " is a " + type.ToString() + " without any value in the data, which is no " + Name(column.type), "write `" + Name(column.type) + "?` if the values can be missing", ErrorCode::Type);
    if (column.type.kind == Kind::Instant && type.id() == TypeId::Timestamp)
      // Not a CAST: that has microseconds, and then a row can find another one that is only later.
      Refuse(column.place, shown + " is a " + type.ToString() + ", which names no moment without its time zone",
             "if it is UTC, a view in SQL can say so: `\"" + column.name + "\" AT TIME ZONE 'UTC'`", ErrorCode::Type);
    Refuse(column.place, shown + " is a " + type.ToString() + " in the data, which is no " + Name(column.type), OtherType(type, column), ErrorCode::Type);
  }

  // Nanoseconds since midnight. The engine has no number for a time of day, but for a difference in microseconds.
  static Expr SinceMidnight(const Expr& time, const quixote::Type& type) {
    if (type.unit() == TimeUnit::Nano) {
      const auto stamp = LitUtf8("1970-01-01 ").Concat(time.Cast(quixote::Type::Utf8));
      return stamp.Cast(quixote::Type::Timestamp(TimeUnit::Nano)).Cast(quixote::Type::Int64);
    }
    return time.DateDiff("microsecond", LitTicks(0, type)).Multiply(Lit(int64_t{1000}));
  }

  Rows ReadInput(const TableCore& input, const Needs& needs) {
    const auto found = sql::FindNamedTable(catalog_, Shown(input.name), text_.At(input.place.line, input.place.column));
    if (!found) Refuse(input.place, "there is no table '" + input.name + "'", "register it in the session, or give it with the call");
    const auto visible = [](const sql::ColumnRef& column) { return !column.hidden && !column.second_name; };
    std::vector<Expr> checks, columns;
    std::map<std::string_view, std::vector<const sql::ColumnRef*>> by_name;
    for (const auto& column : found->columns)
      if (visible(column)) by_name[column.name].push_back(&column);
    std::vector<bool> needed(input.columns.size());  // Then the type cannot say otherwise.
    for (const auto key : input.keys) needed[key] = true;
    if (input.time) needed[*input.time] = true;
    Rows out{found->query, Names(input.columns.size())};
    for (std::size_t c = 0; c < input.columns.size(); ++c) {
      const auto& column = input.columns[c];
      const auto shown = input.name + "." + column.name;
      const auto same = by_name.find(column.name);
      if (same == by_name.end()) {
        Names all;
        for (const auto& other : found->columns)
          if (visible(other)) all.push_back(other.name);
        Refuse(column.place, "the table '" + input.name + "' has no column '" + column.name + "'", "it has " + List(all));
      }
      if (same->second.size() > 1)
        Refuse(column.place, "the table '" + input.name + "' has several columns '" + column.name + "'");
      const auto* const at = same->second.front();
      // The type of a column without any value says nothing. PyArrow has one for that, and pandas makes numbers of it.
      using detail::NoValues;
      auto known = at->untyped_null || (at->unreadable && at->unreadable->no_values) ? NoValues::OfType : NoValues::Unknown;
      if (at->unreadable && known == NoValues::Unknown) Refuse(column.place, at->unreadable->why, {}, ErrorCode::NotImplemented);
      const bool fits = known == NoValues::Unknown && Fits(at->type, column);
      if (!fits && known == NoValues::Unknown) known = detail::QueryAccess::HasNoValues(found->query, at->physical);
      if (!fits && known != NoValues::OfType && !(known == NoValues::InRows && column.type.optional)) RefuseType(at->type, column, shown, known == NoValues::InRows);
      if (!needs.columns[c]) continue;
      if (!fits) {
        if (!column.type.optional)  // Then there may be no row.
          checks.push_back(detail::ExprAccess::Assert(Lit(false), Message(column.place, shown + " has no value in the data, and its type allows none to be missing",
                                                                          needed[c] ? "" : "write `" + Name(column.type) + "?`")));
        out.names[c] = Fresh();
        columns.push_back(LitNull(TypeOf(column.type)).Alias(out.names[c]));
        continue;
      }
      auto value = Col(at->physical);  // The texts of these checks say their place themselves.
      if (at->nullable && !column.type.optional && !detail::QueryAccess::HasNoNulls(found->query, at->physical))
        checks.push_back(detail::ExprAccess::Assert(value.IsNotNull(), Message(column.place, "a value of " + shown + " is missing, and its type allows none",
                                                                             needed[c] ? "" : "write `" + Name(column.type) + "?`")));
      if (column.type.kind == Kind::Int && at->type == quixote::Type::UInt64)
        checks.push_back(detail::ExprAccess::Assert(value.IsNull().Or(value.LessEqual(Lit(std::numeric_limits<int64_t>::max()))),
                                                    Message(column.place, "a value of " + shown + " does not fit an int", "the largest one is 9223372036854775807")));
      const detail::PlaceScope here(PlaceOf(text_, column.place));
      if (column.type.kind == Kind::TimeOfDay) value = SinceMidnight(value, at->type);
      else if (column.type.kind == Kind::Duration) value = value.Cast(quixote::Type::Duration(TimeUnit::Nano)).Cast(quixote::Type::Int64);
      else if (at->type != TypeOf(column.type)) value = value.Cast(TypeOf(column.type));
      out.names[c] = Fresh();
      columns.push_back(value.Alias(out.names[c]));
    }
    if (!checks.empty()) out.query = out.query.Filter(sql::FoldBalanced(std::move(checks), &Expr::And));
    out.query = out.query.Select(OrOne(std::move(columns), Fresh()));
    return out;
  }

  // Whether a column is there, or comes with the next query, behind a pass that follows it, or with a query that follows the passes.
  enum class Waits : uint8_t { No, Query, Pass, After };
  // Aggregates along rows of a table. The first columns say which rows belong together. In them the rows stand in the order of the table.
  struct Pass {
    Names together;
    bool series;           // Whether that is the series.
    bool ordered = false;  // Whether something in it depends on the order of the rows.
    std::vector<detail::FramedExpressions> calls = {};
  };

  // All operators that are made while a PlaceScope with this lives fail there.
  static detail::Place PlaceOf(const ProgramText& text, Place place) {
    return {place.line ? &text : nullptr, ProgramText::Packed(place)};
  }

  // What aggregates ask of rows of another table, with the names of the columns for the join.
  struct Other {
    Names found, left, right;       // `found` are the columns of the other table.
    std::vector<Expr> columns;      // What the join reads there, and
    std::vector<SortKey> place;     // what puts its rows in order.
    std::vector<const Value*> inner, both;  // The parts of the condition that read only such a row, or the current one as well.
    std::string lower, upper, known;
    std::vector<const Value*> values;
    bool needs_join = false;        // Whether a key is of a type that the window join does not take.
  };

  // The rows of one table while its steps are computed.
  struct Work {
    const TableCore& table;
    const ProgramText& text;
    Query query;
    const Needs& needs;
    std::vector<SortKey> place;         // As in Rows, with
    bool numbered;                      // this.
    Names source;                       // The names of the columns of the source. In a group nobody reads them but its aggregates.
    std::vector<Names> steps;           // The name of each value, and of each column that a lookup has found.
    std::vector<Expr> pending = {};     // Values that no query computes yet, and then
    std::vector<Pass> passes = {};      // what is asked of other rows, which can read what is pending, and then
    std::map<std::size_t, Other> others = {};  // of the rows of other tables, by their step, and
    std::vector<Expr> after = {};       // values that read all of these.
    std::string row = {};               // The column with a number for each row, if there is one.
    std::vector<Waits> waits = {};      // Of each step.
    bool only_found = false;            // Whether nobody needs the rows for which the next lookup by a key finds nothing.
    std::map<const Value*, std::string> aggregates = {};  // Of a group, or along rows of this table.
    std::set<std::pair<const Value*, std::size_t>> can_fail = {};  // Arguments that are missing where they fail, because JoinOther() looks for the error.
    std::set<const Value*> asked = {};  // Those of the passes.
    std::string number = {};            // Of a row in its series, if something asked for it.
    Names keys = {};                    // Of a group.
  };

  // The rows for which all conditions are true. One after the other, also the parts of an `and`: rows that one of them drops compute
  // nothing for the next one, and look up nothing.
  void Where(Work& work) {
    for (const auto& condition : work.table.where) {
      std::vector<const Value*> ready;  // The parts for which everything is computed.
      const auto keep = [&] {
        for (const auto* part : ready) AskAlong(work, *part), Settle(work, *part);
        Flush(work);
        std::vector<Expr> all;
        for (const auto* part : ready) all.push_back(Compile(work, *part));
        work.query = work.query.Filter(sql::FoldBalanced(std::move(all), &Expr::And));
        ready.clear();
      };
      for (const auto* part : PartsOf(*condition)) {
        const auto steps = StepsFor(*part, work);
        if (!steps.empty() && !ready.empty()) keep();
        for (const auto s : steps) {
          work.only_found = Rejects(work.table, *condition, s);
          Take(work, s);
          work.only_found = false;
        }
        ready.push_back(part);
      }
      keep();
    }
  }

  // The parts of an `and`, in their order.
  static std::vector<const Value*> PartsOf(const Value& condition) {
    std::vector<const Value*> out, left{&condition};
    while (!left.empty()) {
      const auto* at = left.back();
      left.pop_back();
      if (at->op == Op::And) left.push_back(at->parts[1].get()), left.push_back(at->parts[0].get());
      else out.push_back(at);
    }
    return out;
  }

  // Whether a value is missing in each row for which the lookup in this step has found nothing.
  static bool MissingWithout(const TableCore& table, const Value& value, std::size_t lookup) {
    detail::CheckStack();
    const auto any = [&] { return std::ranges::any_of(value.parts, [&](const auto& part) { return MissingWithout(table, *part, lookup); }); };
    switch (value.op) {
      case Op::Found: return value.step == lookup;
      case Op::Own: {
        const auto& step = std::get<ValuePtr>(table.steps[value.step]);
        return step->nodes < kMostKeys && MissingWithout(table, *step, lookup);
      }
      case Op::ToFloat: case Op::ToDecimal: case Op::Minus: case Op::Add: case Op::Subtract: case Op::Multiply: case Op::Divide:
      case Op::Equal: case Op::NotEqual: case Op::Less: case Op::LessEqual: case Op::Greater: case Op::GreaterEqual: case Op::Like: case Op::Not: return any();
      case Op::In: return MissingWithout(table, *value.parts[0], lookup);
      default: return false;
    }
  }
  // Whether a condition is true in none of these rows. So a join can leave them out at once, and a filter can go below it.
  static bool Rejects(const TableCore& table, const Value& condition, std::size_t lookup) {
    detail::CheckStack();
    const auto part = [&](std::size_t i) { return Rejects(table, *condition.parts[i], lookup); };
    if (condition.op == Op::And) return part(0) || part(1);
    if (condition.op == Op::Or) return part(0) && part(1);
    if (condition.op == Op::Not && condition.parts[0]->op == Op::IsMissing) return MissingWithout(table, *condition.parts[0]->parts[0], lookup);
    return MissingWithout(table, condition, lookup);
  }

  static bool OfMember(const TableCore& table, std::size_t step) {
    const auto* lookup = std::get_if<Lookup>(&table.steps[step]);
    return lookup && lookup->of_member;
  }

  Rows Compute(const TableCore& table, const Needs& needs) {
    const auto& source = *done_[table.source];
    Work work{table, text_, source.query, needs, source.place, source.numbered, source.names, std::vector<Names>(table.steps.size())};
    work.waits.resize(table.steps.size());
    if (table.kind != TableCore::Kind::Rows) {
      Group(work, needs);
    } else {
      if (const auto& of = core_[table.source]; needs.order && !of.sorted && !KeepsOrder(table, of)) {
        std::vector<SortKey> before;
        for (const auto column : OrderOf(of)) before.push_back({source.names[column]});
        work.place.insert(work.place.begin(), before.begin(), before.end());
      }
      Where(work);
    }
    for (std::size_t s = 0; s < table.steps.size(); ++s)
      if (needs.steps[s] && work.steps[s].empty() && !OfMember(table, s)) Take(work, s);
    Flush(work);
    End(work);
    Rows out{std::move(work.query), Names(table.columns.size())};
    std::vector<Expr> columns;
    detail::ChargePlanWork(table.columns.size());
    for (std::size_t c = 0; c < table.columns.size(); ++c) {
      if (!needs.columns[c]) continue;
      out.names[c] = Fresh();
      columns.push_back((c < work.keys.size() ? Col(work.keys[c]) : Compile(work, *table.columns[c].value)).Alias(out.names[c]));
    }
    if (needs.order)
      for (const auto& key : work.place) {
        out.place.push_back({Fresh(), key.descending});
        columns.push_back(Col(key.name).Alias(out.place.back().name));
        out.numbered = work.numbered;
      }
    out.query = out.query.Select(OrOne(std::move(columns), Fresh()));
    return out;
  }

  static constexpr std::size_t kMostKeys = 16;

  // `having`, `sort by` and `first`.
  void End(Work& work) {
    const auto& table = work.table;
    std::vector<Expr> having;  // All of them are calculated already.
    for (const auto& condition : table.having) having.push_back(Compile(work, *condition.value));
    if (!having.empty()) work.query = work.query.Filter(sql::FoldBalanced(std::move(having), &Expr::And));
    if (!work.needs.order) return;
    Names each;
    for (const auto column : table.for_each) each.push_back(OfTable(work, column));
    KeepPlace(work, each);
    std::vector<SortKey> order;
    for (const auto& key : table.sort) order.push_back({PlainThere(work, *key.value), key.down});
    if (!table.follows)
      for (const auto column : OrderOf(table)) order.push_back({OfTable(work, column)});
    order.insert(order.end(), work.place.begin(), work.place.end());
    if (table.first && table.for_each.empty()) {
      const auto rows = order.empty() ? work.query : work.query.Sort(order);
      work.query = rows.Limit(static_cast<uint64_t>(*table.first));
      if (!table.sorted) ForgetPlace(work);
    } else if (table.first) {
      const auto number = Fresh();
      work.query = work.query.Window(std::move(each), order, {RowNumber().Alias(number)}).Filter(Col(number).LessEqual(Lit(*table.first)));
    }
    if (!table.sorted) return;
    work.place = std::move(order);
    if (work.place.size() <= kMostKeys) return;
    // Tables that are sorted one after the other would take more and more columns along.
    const auto number = Fresh();
    work.query = work.query.Window({}, work.place, {RowNumber().Alias(number)});
    work.place = {{number}};
    work.numbered = true;
  }

  // Before a window puts the rows with the same values in `together` side by side. For rows that are the same in all that puts them in
  // order, somebody has to remember how they stood. Those with one series and time have the same values there, but not always in other columns.
  void KeepPlace(Work& work, const Names& together) {
    if (!work.needs.order || work.numbered) return;
    std::set<std::string> order;
    for (const auto column : OrderOf(work.table)) order.insert(OfTable(work, column));
    if (std::ranges::all_of(together, [&](const auto& name) { return order.contains(name); })) return;
    work.place.push_back({Fresh()});
    work.numbered = true;
    work.query = work.query.Window({}, {}, {RowNumber().Alias(work.place.back().name)});
  }

  // The steps that a condition needs and nobody has taken yet, in their order.
  static std::set<std::size_t> StepsFor(const Value& condition, const Work& work) {
    std::set<std::size_t> out;
    std::vector<const Value*> left{&condition};
    while (!left.empty()) {
      const auto* root = left.back();
      left.pop_back();
      Walk(*root, [&](const Value& value) {
        if ((value.op != Op::Own && value.op != Op::Found && !OfOther(value)) || !work.steps[value.step].empty() || !out.insert(value.step).second) return;
        const auto& step = work.table.steps[value.step];
        if (const auto* own = std::get_if<ValuePtr>(&step)) left.push_back(own->get());
        else {
          const auto& lookup = std::get<Lookup>(step);
          for (const auto& key : lookup.keys) left.push_back(key.get());
          for (const auto* bound : {&lookup.lower, &lookup.upper, &lookup.known, &lookup.where})
            if (*bound) left.push_back(bound->get());
        }
      });
    }
    return out;
  }

  // An aggregate that depends on the order of the rows. Those that are the same in all of `order` stand in the order of the input.
  static Expr InOrder(const Work& work, const Value& value, const std::vector<SortKey>& order) {
    const bool last = value.op == Op::Last;
    std::vector<detail::ExprAccess::OrderKey> keys;
    for (const auto& key : order) keys.push_back({Col(key.name), key.descending != last, last});
    if (keys.empty()) keys.push_back({Lit(int64_t{0})});  // Without a key the engine takes any row.
    const auto of = Argument(work, value, 0);
    if (value.op == Op::ArgMin || value.op == Op::ArgMax)
      return detail::ExprAccess::ArgExtreme(of, Argument(work, value, 1), value.op == Op::ArgMax, {}, std::move(keys));
    return detail::ExprAccess::OrderedAggregate(detail::Op::FirstKept, of, std::move(keys), last ? "last" : "first", 1, {}, last);
  }
  // The order in which `first` and `last` take rows of a table from several series: by the time if there is one, and else as the table gives them,
  // like those of one time.
  static std::vector<SortKey> OrderInTime(const Work& work, const TableCore& table, const Names& names, const std::vector<SortKey>& place) {
    auto order = OrderOfRows(table, names, place);
    if (table.time) order.insert(order.begin(), {There(work, names, *table.time)});
    return order;
  }
  // The order of the rows of a table, whose columns have these names.
  static std::vector<SortKey> OrderOfRows(const TableCore& table, const Names& names, const std::vector<SortKey>& place) {
    std::vector<SortKey> order;
    if (!table.sorted)
      for (const auto column : OrderOf(table)) order.push_back({names[column]});
    order.insert(order.end(), place.begin(), place.end());
    return order;
  }

  // Makes one step a column, or leaves it to the next query.
  void Take(Work& work, std::size_t s) {
    const auto& step = work.table.steps[s];
    if (const auto* lookup = std::get_if<Lookup>(&step)) {
      if (lookup->many) return;  // Its aggregates ask for it.
      (this->*(lookup->by_key ? &Planner::JoinByKey : &Planner::Join))(work, *lookup, work.steps[s]);
      return;
    }
    const auto& value = *std::get<ValuePtr>(step);
    AskAlong(work, value);
    if (auto name = Plain(work, value)) {
      work.steps[s] = {std::move(*name)};
      work.waits[s] = WaitsFor(work, value);
      return;
    }
    Settle(work, value, Waits::After);
    auto waits = Waits::No;
    Walk(value, [&](const Value& part) { waits = std::max(waits, WaitsFor(work, part)); });
    work.steps[s] = {Fresh()};
    (waits == Waits::No ? work.pending : work.after).push_back(Compile(work, value).Alias(work.steps[s][0]));
    work.waits[s] = waits == Waits::No ? Waits::Query : Waits::After;
  }

  static Waits WaitsFor(const Work& work, const Value& value) {
    return value.op == Op::Own ? work.waits[value.step] : work.asked.contains(&value) ? Waits::Pass : Waits::No;
  }

  // Asks for all that `value` reads of other rows of this table.
  void AskAlong(Work& work, const Value& value) {
    detail::CheckStack();
    for (const auto& part : value.parts) AskAlong(work, *part);
    if (OfOther(value)) AskOther(work, value);
    if (!LooksAlong(value) || work.aggregates.contains(&value)) return;
    using Rows = Window::Kind;
    const auto& window = value.window;
    const detail::PlaceScope here(PlaceOf(work.text, value.place));
    // A pass can read what the query before it computes, but not what it computes itself.
    Settle(work, value, Waits::Pass);
    const auto part = [&](std::size_t i) { return Compile(work, *value.parts[i]); };
    bool series = window.kind != Rows::Within;
    Names together;
    if (!series) {
      const auto first = Arguments(value);
      for (auto i = first; i < first + window.peers; ++i) {
        auto name = Plain(work, *value.parts[i]);
        if (!name) {
          Settle(work, *value.parts[i]);
          name = Fresh();
          work.pending.push_back(part(i).Alias(*name));
        }
        together.push_back(std::move(*name));
      }
    }
    Names line;
    for (const auto s : work.table.series) line.push_back(OfTable(work, s));
    if (series) together = line;
    else if (together == line && work.needs.order) series = true;  // One pass for both.
    const auto ask = [&](const Expr& what, std::string name, WindowFrame frame) {
      auto pass = std::ranges::find_if(work.passes, [&](const Pass& p) { return p.series == series && p.together == together; });
      if (pass == work.passes.end()) pass = work.passes.insert(pass, {together, series});
      pass->ordered = pass->ordered || series || !AnyOrder(value);
      pass->calls.push_back({{what.Alias(std::move(name))}, std::move(frame)});
    };
    if (window.full && work.number.empty()) ask(RowNumber(), work.number = Fresh(), {});
    const auto name = work.aggregates[&value] = Fresh();
    work.asked.insert(&value);
    if (value.op == Op::Prior || value.op == Op::Next) {
      const auto distance = static_cast<int64_t>(value.index);
      ask(value.op == Op::Prior ? part(0).Lag(distance) : part(0).Lead(distance), name, {});
      return;
    }
    using Unit = WindowFrame::Unit;
    WindowFrame frame{Unit::Rows, {}, 0};
    switch (window.kind) {
      case Rows::LastRows: frame.start = 1 - window.length; break;
      case Rows::NextRows: frame.start = 1, frame.end = window.length; break;
      // A frame takes in what lies exactly at its beginning. It stops at the current row, also among others of the same time.
      case Rows::LastTime: frame = {Unit::Range, {1 - window.length, "nanosecond"}, 0, WindowFrame::Exclude::Following}; break;
      case Rows::NextTime: frame = {Unit::Range, 0, {window.length, "nanosecond"}, WindowFrame::Exclude::Preceding}; break;
      case Rows::Within: frame.end = {}; break;
      case Rows::History: case Rows::Members: break;
    }
    ask(AggregateOf(work, value), name, std::move(frame));
  }

  // An argument of an aggregate, which is missing where its condition is not true. So such a row does not count, and an error in it neither.
  // A count of rows has `true` in its place.
  static Expr Argument(const Work& work, const Value& value, std::size_t i) {
    const bool rows = !Arguments(value);
    auto of = rows ? Lit(true) : Compile(work, *value.parts[i]);
    if (value.filtered) of = Where(work, *value.parts.back(), std::move(of), rows ? quixote::Type::Boolean : TypeOf(value.parts[i]->type));
    return work.can_fail.contains({&value, i}) ? detail::ExprAccess::OrNull(std::move(of)) : of;
  }

  // `of` where the condition is true, or nothing. The first part of an `and` that is not true settles it, also if it is missing.
  static Expr Where(const Work& work, const Value& condition, Expr of, const quixote::Type& type) {
    detail::CheckStack();
    if (condition.op == Op::And) return Where(work, *condition.parts[0], Where(work, *condition.parts[1], std::move(of), type), type);
    return IfElse(Compile(work, condition), std::move(of), LitNull(type));
  }

  static Expr AggregateOf(const Work& work, const Value& value) {
    if (!Arguments(value) && !value.filtered) return CountRows();
    const auto of = Argument(work, value, 0);
    switch (value.op) {
      case Op::Count: return of.Count();
      case Op::CountDistinct: return of.CountDistinct();
      // How many rows settle it. Compile() makes true or false of the number.
      case Op::Any: case Op::Every: return IfElse(value.op == Op::Any ? of : of.Not(), Lit(true), LitNull(quixote::Type::Boolean)).Count();
      case Op::Sum: return of.Sum();
      case Op::Mean: return (value.type.kind == Kind::Duration ? of.Cast(quixote::Type::Duration(TimeUnit::Nano)) : of).Avg();
      case Op::Min: return of.Min();
      case Op::Max: return of.Max();
      case Op::Quantile: return of.QuantileCont(NearestFloat(value.text));
      case Op::Std: return of.StddevSamp();
      case Op::Corr: return detail::ExprAccess::CorrIfVaried(of, Argument(work, value, 1));
      case Op::First: return of.FirstValue(true);
      case Op::Last: return of.LastValue(true);
      case Op::TimeMean: return of.TimeMean();
      default: return detail::ExprAccess::ArgExtreme(of, Argument(work, value, 1), value.op == Op::ArgMax, {}, {});
    }
  }

  // The name of a column of this table whose value is there. It is a step, a column of the source, or a group key.
  static std::string OfTable(const Work& work, std::size_t column) {
    return column < work.keys.size() ? work.keys[column] : PlainThere(work, *work.table.columns[column].value);
  }

  // Computes what waits, beside the columns that are there.
  void Flush(Work& work) {
    if (work.pending.empty() && work.passes.empty() && work.others.empty()) return;
    Compute(work, work.pending);
    for (auto& [step, other] : work.others) JoinOther(work, step, other);
    work.others.clear();
    Names order, inside;  // Inside of a series the first columns are the same.
    // The members of a group have no passes, and not the columns of the table either. Without a time the rows stand as they come.
    const bool follows = work.table.follows;
    if (!work.passes.empty() && (!follows || work.table.time)) {
      for (const auto column : OrderOf(work.table)) order.push_back(OfTable(work, column));
      inside.assign(order.begin() + static_cast<std::ptrdiff_t>(work.table.series.size()), order.end());
    }
    // A pass gives the rows out sorted by its columns.
    std::ranges::stable_partition(work.passes, std::not_fn(&Pass::series));
    for (auto& pass : work.passes) {
      // The engine makes several steps of a window, each with all columns.
      detail::ChargePlanWork(4 * (work.query.schema().fields.size() + pass.calls.size()));
      KeepPlace(work, pass.together);
      // A length of time goes by the time alone.
      const bool lengths = std::ranges::any_of(pass.calls, [](const auto& call) { return call.frame.exclude != WindowFrame::Exclude::None; });
      const bool placed = pass.series && !work.place.empty() && lengths;
      if (placed) work.query = work.query.Sort(work.place);
      std::vector<SortKey> keys;
      if (pass.ordered) {
        // Over several series `first` and `last` go by the time, and take those of one time as the table gives them.
        const auto time = !pass.series && work.table.time ? OfTable(work, *work.table.time) : "";
        if (!time.empty()) keys.push_back({time});
        if (time.empty() || !follows)
          for (const auto& name : pass.series ? inside : order)
            if (name != time) keys.push_back({name});
        if (!placed) keys.insert(keys.end(), work.place.begin(), work.place.end());
      }
      work.query = detail::QueryAccess::Window(work.query, std::move(pass.together), std::move(keys), std::move(pass.calls));
      if (pass.series && !follows) ForgetPlace(work);  // Else they are given out in another order than they stand in now.
    }
    Compute(work, work.after);
    work.passes.clear();
    work.asked.clear();
    work.waits.assign(work.waits.size(), Waits::No);
  }

  // The rows stand in the order of the table now.
  static void ForgetPlace(Work& work) {
    work.place.clear();
    work.numbered = false;
  }

  static void Compute(Work& work, std::vector<Expr>& values) {
    if (values.empty()) return;
    std::vector<Expr> columns;
    detail::ChargePlanWork(work.query.schema().fields.size());
    for (const auto& field : work.query.schema().fields) columns.push_back(Col(field.name));
    std::ranges::move(values, std::back_inserter(columns));
    values.clear();
    work.query = work.query.Select(std::move(columns));
  }

  // Before `value` reads a step that waits so long or longer. So each step is computed once, however many others read it.
  void Settle(Work& work, const Value& value, Waits longest = Waits::Query) {
    Walk(value, [&](const Value& part) {
      if (WaitsFor(work, part) >= longest) Flush(work);
    });
  }

  // The name of a column that has to be there. If it is not, the checker has let something through that nobody can compute here. Then this is an
  // error, and not the end of the process.
  static const std::string& There(const Work& work, const Names& names, std::size_t at) {
    if (at < names.size() && !names[at].empty()) return names[at];
    Nothing(work);
  }
  static const std::string& AggregateThere(const Work& work, const Value& value) {
    const auto name = work.aggregates.find(&value);
    if (name == work.aggregates.end()) Nothing(work);
    return name->second;
  }
  [[noreturn]] static void Nothing(const Work& work) {
    throw EngineError(ErrorCode::Internal, Message(work.table.place, "the table '" + work.table.name + "' reads a value that nobody has computed. This is a fault of Quixote"));
  }
  static std::string PlainThere(const Work& work, const Value& value) {
    auto name = Plain(work, value);
    if (!name) Nothing(work);
    return *std::move(name);
  }

  // The name of the column that has `value`, if there is one.
  static std::optional<std::string> Plain(const Work& work, const Value& value) {
    if (LooksAlong(value) && (value.window.full || value.op == Op::Sum)) return {};
    if (OfOther(value) && OfNothing(value.op)) return {};
    if (value.op == Op::Mean && value.type.kind == Kind::Duration) return {};  // It is no number of nanoseconds yet.
    switch (value.op) {
      case Op::Source: return There(work, work.source, value.index);
      case Op::Key: return There(work, work.keys, value.index);
      case Op::Own: return There(work, work.steps.at(value.step), 0);
      case Op::Found: return There(work, work.steps.at(value.step), value.index);
      case Op::Sum:
        // The engine has no sum of nothing, and here that is 0.
        if (value.parts[0]->type.optional || value.filtered || work.table.kind == TableCore::Kind::OneGroup) return {};
        [[fallthrough]];
      case Op::Count: case Op::CountDistinct: case Op::Mean: case Op::Min: case Op::Max: case Op::Quantile: case Op::Std: case Op::Corr:
      case Op::First: case Op::Last: case Op::TimeMean: case Op::ArgMin: case Op::ArgMax:
      case Op::Prior: case Op::Next:
        if (const auto name = work.aggregates.find(&value); name != work.aggregates.end()) return name->second;
        return {};
      default: return {};
    }
  }

  // Computes what the values of a lookup read.
  void SettleLookup(Work& work, const Lookup& lookup) {
    auto reads = lookup.keys;
    for (const auto& bound : {lookup.lower, lookup.upper, lookup.known})
      if (bound) reads.push_back(bound);
    for (const auto& value : reads) AskAlong(work, *value);
    for (const auto& value : reads) Settle(work, *value);
  }

  // Gives the columns of a found row new names, as the same table can be there several times.
  std::vector<Expr> Found(const Names& names, Names& found) {
    std::vector<Expr> columns;
    detail::ChargePlanWork(names.size());
    for (const auto& name : names) {
      found.push_back(name.empty() ? "" : Fresh());
      if (!name.empty()) columns.push_back(Col(name).Alias(found.back()));
    }
    return columns;
  }

  // Makes a found row missing where `there` is not true.
  static void Unless(Work& work, const Names& found, const Expr& there) {
    const std::set<std::string_view> own(found.begin(), found.end());
    std::vector<Expr> all;
    detail::ChargePlanWork(work.query.schema().fields.size());
    for (const auto& field : work.query.schema().fields)
      all.push_back(own.contains(field.name) ? IfElse(there, Col(field.name), LitNull(field.type)).Alias(field.name) : Col(field.name));
    work.query = work.query.Select(std::move(all));
  }

  // Whether nobody has to look for a second row with the same key.
  bool OneForEachKey(const TableCore& table) const {
    const auto* at = &table;
    while (at->kind == TableCore::Kind::Rows) at = &core_[at->source];  // They have the key of their source.
    return at->kind != TableCore::Kind::Input;
  }

  // One more key for a join, whose sides somebody has to calculate first.
  void Pair(Work& work, const Expr& mine, const Expr& theirs, std::vector<Expr>& columns, Names& left, Names& right) {
    left.push_back(Fresh()), right.push_back(Fresh());
    work.pending.push_back(mine.Alias(left.back()));
    columns.push_back(theirs.Alias(right.back()));
  }

  // The names of the values of a lookup, and of the columns `to` of the other table that have to be the same. `columns` are what the join
  // reads there.
  void KeysOf(Work& work, const Lookup& lookup, const std::vector<std::size_t>& to, const Names& found, std::vector<Expr>& columns, Names& left, Names& right) {
    const auto& other = core_[lookup.table];
    for (std::size_t k = 0; k < lookup.keys.size(); ++k) {
      const auto& key = *lookup.keys[k];
      const auto& type = other.columns[to[k]].type;
      // The as-of join takes no decimals. Those of one type are the same if their texts are.
      const bool written = !lookup.by_key && type.kind == Kind::Decimal;
      const auto whole = [&](const Expr& side) { return written ? side.Cast(quixote::Type::Utf8) : side; };
      if (!written && (!key.type.optional || !type.optional)) {
        left.push_back(Named(work, key));
        right.push_back(There(work, found, to[k]));
        continue;
      }
      // A join finds nothing for a missing key, but missing is the same as missing here. So such a key goes in two parts.
      const auto mine = Compile(work, key), theirs = Col(There(work, done_[lookup.table]->names, to[k]));
      if (!key.type.optional || !type.optional) {
        Pair(work, whole(mine), whole(theirs), columns, left, right);
        continue;
      }
      const auto nothing = Constant({.op = Op::Literal, .type = type, .text = type.kind == Kind::Bool ? "false" : type.kind == Kind::Text ? "" : "0"});
      Pair(work, whole(Coalesce({mine, nothing})), whole(Coalesce({theirs, nothing})), columns, left, right);
      Pair(work, mine.IsNull(), theirs.IsNull(), columns, left, right);
    }
  }

  void JoinByKey(Work& work, const Lookup& lookup, Names& found) {
    const auto& other = core_[lookup.table];
    const auto& rows = *done_[lookup.table];
    SettleLookup(work, lookup);
    detail::ChargePlanWork(4 * work.query.schema().fields.size());
    Names left, right;
    auto columns = Found(rows.names, found);
    KeysOf(work, lookup, other.keys, found, columns, left, right);
    if (lookup.keys.empty()) Pair(work, Lit(true), Lit(true), columns, left, right);
    const Names bounds{lookup.lower ? Named(work, *lookup.lower) : "", lookup.upper ? Named(work, *lookup.upper) : "", lookup.known ? Named(work, *lookup.known) : ""};
    Flush(work);
    auto joined = work.query.Join(rows.query.Select(std::move(columns)), left, right, work.only_found ? JoinType::Inner : JoinType::Left);
    if (!OneForEachKey(other)) {
      std::string names;
      for (const auto key : other.keys) names += (names.empty() ? "" : ", ") + other.columns[key].name;
      joined = detail::QueryAccess::OnePartner(joined, Message(lookup.place, "'" + other.name + "' has several rows with this key", "`key " + names + "` in the input says that there is only one"));
    }
    work.query = work.needs.order || work.needs.ordered ? detail::QueryAccess::KeepOrder(joined) : joined;
    std::vector<Expr> cut;
    if (lookup.lower || lookup.upper || lookup.known) {
      const auto time = Col(There(work, found, *other.time));
      if (lookup.lower) cut.push_back(lookup.from ? time.GreaterEqual(Col(bounds[0])) : time.Greater(Col(bounds[0])));
      if (lookup.upper) cut.push_back(lookup.through ? time.LessEqual(Col(bounds[1])) : time.Less(Col(bounds[1])));
      if (lookup.known) cut.push_back(time.LessEqual(LatestKnown(other, Col(bounds[2]))));
      Unless(work, found, sql::FoldBalanced(std::move(cut), &Expr::And));
    }
  }

  // The name of a column with this value. The next query computes it, if there is none.
  std::string Named(Work& work, const Value& value) {
    if (auto name = Plain(work, value)) return *name;
    auto name = Fresh();
    work.pending.push_back(Compile(work, value).Alias(name));
    return name;
  }

  // Missing if no moment is so early.
  static Expr Earlier(const Expr& time, int64_t by) {
    if (!by) return time;
    const auto moment = quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
    const auto earlier = time.Cast(quixote::Type::Int64).Subtract(Lit(by)).Cast(moment);
    return by < 0 ? earlier : IfElse(time.Less(LitTicks(std::numeric_limits<int64_t>::min() + by, moment)), LitNull(moment), earlier);
  }

  // The latest time that a row of the table can have if it is known by a moment.
  static Expr LatestKnown(const TableCore& table, const Expr& by) {
    const auto& type = table.columns[*table.time].type;
    const auto end = Earlier(by, table.delay);
    if (table.period) return LastEndedPeriod(end, *table.period, type.kind == Kind::Instant);
    return type.kind == Kind::Date ? LastEndedDay(end, type.zone) : end;
  }

  // Whether a value reads the row of this lookup, and whether it reads the current one.
  static std::pair<bool, bool> Reads(const Value& value, std::size_t step) {
    bool other = false, current = false;
    Walk(value, [&](const Value& part) {
      if (part.op == Op::Found && part.step == step) other = true;
      else if (part.op == Op::Found || part.op == Op::Source || part.op == Op::Key || part.op == Op::Own || Aggregates(part) || LooksAlong(part)) current = true;
    });
    return {other, current};
  }

  // Asks for an aggregate over rows of another table.
  void AskOther(Work& work, const Value& value) {
    if (work.aggregates.contains(&value)) return;
    const auto& lookup = std::get<Lookup>(work.table.steps[value.step]);
    const auto& table = core_[lookup.table];
    const auto& rows = *done_[lookup.table];
    for (const auto& part : value.parts) Settle(work, *part, Waits::Pass);
    if (!work.others.contains(value.step)) {
      SettleLookup(work, lookup);
      const auto conditions = lookup.where ? PartsOf(*lookup.where) : std::vector<const Value*>{};
      for (const auto* condition : conditions) AskAlong(work, *condition), Settle(work, *condition);
      Other other;
      other.columns = Found(rows.names, other.found);
      for (const auto& key : rows.place) {
        other.place.push_back({Fresh(), key.descending});
        other.columns.push_back(Col(key.name).Alias(other.place.back().name));
      }
      KeysOf(work, lookup, table.series, other.found, other.columns, other.left, other.right);
      for (const auto* condition : conditions) {
        const auto [reads_other, reads_current] = Reads(*condition, value.step);
        if (!reads_current) {
          other.inner.push_back(condition);
          continue;
        }
        // Where two values have to be equal, the join looks for them.
        const auto of = [&](std::size_t i) { return Reads(*condition->parts[i], value.step); };
        const std::pair mine{false, true}, theirs{true, false};
        if (condition->op != Op::Equal || !((of(0) == mine && of(1) == theirs) || (of(0) == theirs && of(1) == mine))) {
          other.both.push_back(condition);
          continue;
        }
        const std::size_t outer = of(0) == mine ? 0 : 1;
        const auto kind = condition->parts[0]->type.kind;
        other.needs_join = other.needs_join || kind == Kind::Decimal || kind == Kind::Float;
        const auto current = Compile(work, *condition->parts[outer]);
        work.steps[value.step] = rows.names;
        const auto there = Compile(work, *condition->parts[1 - outer]);
        work.steps[value.step].clear();
        Pair(work, current, there, other.columns, other.left, other.right);
      }
      if (lookup.lower) other.lower = Named(work, *lookup.lower);
      if (lookup.upper) other.upper = Named(work, *lookup.upper);
      if (lookup.known) other.known = Named(work, *lookup.known);
      work.others.emplace(value.step, std::move(other));
    }
    work.aggregates[&value] = Fresh();
    work.asked.insert(&value);
    work.others.at(value.step).values.push_back(&value);
  }

  // A moment as another one and so many nanoseconds.
  static std::pair<const Value*, int64_t> Apart(const Work& work, const Value& value) {
    int64_t length = 0;
    const auto* at = &value;
    while (true) {
      if (at->op == Op::Own) at = std::get<ValuePtr>(work.table.steps[at->step]).get();
      else if ((at->op != Op::Add && at->op != Op::Subtract) || at->parts[1]->type.kind != Kind::Duration || !Known(*at->parts[1])) return {at, length};
      else {
        const auto by = WholeNumber(at->parts[1]->text);
        if (at->op == Op::Add ? __builtin_add_overflow(length, by, &length) : __builtin_sub_overflow(length, by, &length)) return {&value, 0};
        at = at->parts[0].get();
      }
    }
  }

  // The times around one moment of the current row that a cut lets through, if it is of that kind.
  struct Around {
    const Value* moment = nullptr;
    TimeRange range = {};
    std::optional<FrameBound> held_until = {};
  };
  std::optional<Around> AroundOne(const Work& work, const Lookup& lookup) const {
    Around out;
    int64_t start = 0;
    if (const auto& other = core_[lookup.table]; other.columns[*other.time].type.kind == Kind::Date || (other.period && lookup.known)) return {};
    const auto same = [&](const Value* a) {
      if (!out.moment) out.moment = a;
      const auto& b = *out.moment;
      return (a->op == Op::Source || a->op == Op::Key || a->op == Op::Found) && a->op == b.op && a->index == b.index && a->step == b.step;
    };
    if (lookup.lower) {
      const auto [moment, by] = Apart(work, *lookup.lower);
      if (!same(moment)) return {};
      out.range.start = {by, "nanosecond"}, out.range.include_start = lookup.from;
      out.range.valid_at_start = lookup.valid, start = by;
      if (lookup.valid_for) out.range.valid_for = {*lookup.valid_for, "nanosecond"};
    }
    std::optional<int64_t> end;
    if (lookup.upper) {
      const auto [moment, by] = Apart(work, *lookup.upper);
      if (!same(moment)) return {};
      end = by, out.range.include_end = lookup.through;
    }
    if (lookup.known) {
      auto [moment, by] = Apart(work, *lookup.known);
      if (!same(moment) || __builtin_sub_overflow(by, core_[lookup.table].delay, &by)) return {};
      if (lookup.valid && by < start) return {};  // Among the rows that are known by then one is still valid at the start.
      // Until the end nobody knows of a later row, so for a mean over time the last value holds until then.
      if (end) out.held_until = {*end, "nanosecond"};
      if (!end || by < *end) end = by, out.range.include_end = true;
    }
    if (end) out.range.end = {*end, "nanosecond"};
    return out;
  }

  // The same for any other cut, whose moments are columns by now.
  std::optional<TimeRange> Between(const Lookup& lookup, const Other& other) const {
    // The row that is valid at a start is one that is known by then. So these cuts would need an end for each, and a third one until which the last row holds.
    if (lookup.known && (lookup.valid || std::ranges::any_of(other.values, [](const Value* value) { return value->op == Op::TimeMean; }))) return {};
    TimeRange out;
    if (lookup.lower) out.start = Col(other.lower), out.include_start = lookup.from, out.valid_at_start = lookup.valid;
    if (lookup.valid_for) out.valid_for = {*lookup.valid_for, "nanosecond"};
    if (lookup.upper) out.end = Col(other.upper), out.include_end = lookup.through;
    if (lookup.known) {
      const auto known = LatestKnown(core_[lookup.table], Col(other.known));
      out.end = lookup.upper ? BothEnds(core_[lookup.table], Col(other.upper), lookup.through, known) : known, out.include_end = true;
    }
    return out;
  }
  // The last time that both ends of a cut let through. The moment before a time is the last one that is less. If one of them is missing, so are both.
  static Expr BothEnds(const TableCore& table, const Expr& upper, bool through, const Expr& known) {
    const auto last = through ? upper : table.columns[*table.time].type.kind == Kind::Date ? upper.DateAddDays(Lit(int64_t{-1})) : Earlier(upper, 1);
    return IfElse(known.Less(last), known, IfElse(known.IsNull(), known, last));
  }

  // Adds the aggregates over rows of another table.
  void JoinOther(Work& work, std::size_t step, Other& other) {
    const auto& lookup = std::get<Lookup>(work.table.steps[step]);
    const auto& table = core_[lookup.table];
    const detail::PlaceScope here(PlaceOf(work.text, lookup.place));
    detail::ChargePlanWork(4 * work.query.schema().fields.size());
    work.steps[step] = other.found;
    auto rows = done_[lookup.table]->query.Select(OrOne(std::move(other.columns), Fresh()));
    // What reads only such a row is computed for all of them, before anybody knows which ones the rows of this table ask for. So a value is missing where it
    // fails, and the rows for which one does are in `failed`. There are seldom any, and the values in the join stay as they are.
    std::vector<Expr> inner, not_dropped, can_fail;
    const auto input = detail::BindInput(rows.schema());
    const auto fails = [&](const Expr& value) {
      if (detail::ExprAccess::Get(value).op == detail::Op::Column) return false;
      detail::ChargePlanWork(input.schema.fields.size());
      if (!detail::CanFailOnAnyRow(*detail::BindSelect(input, {value.Alias("")}).values[0])) return false;
      can_fail.push_back(value);
      return true;
    };
    for (const auto* condition : other.inner) {
      auto holds = Compile(work, *condition);
      const bool can = fails(holds);
      not_dropped.push_back(can ? detail::ExprAccess::OrNull(holds).Or(detail::ExprAccess::Fails(holds)) : holds);
      inner.push_back(can ? detail::ExprAccess::OrNull(holds) : holds);
    }
    const auto all_rows = rows;
    if (!inner.empty()) rows = rows.Filter(sql::FoldBalanced(std::move(inner), &Expr::And));
    // They come by their time alone, and those of one time in the order of the table.
    auto order = OrderOfRows(table, other.found, other.place);
    if (const auto* time = table.time ? &other.found[*table.time] : nullptr; time && !time->empty()) order.insert(order.begin(), {*time});
    // Without a window or a number for each row the groups are those of the other table, also ones that no row asks for. A sum that does not
    // fit an int is no error there: the row that asks for it makes it one.
    const auto aggregates = [&](bool window, bool every_group = false) {
      std::vector<Expr> out;
      for (const auto* value : other.values) {
        if (value->op == Op::TimeMean && !window) continue;  // See JoinOverTime().
        const detail::PlaceScope there(PlaceOf(work.text, value->place));
        if (every_group && value->op == Op::Sum && value->type.kind == Kind::Int) {
          out.push_back(Argument(work, *value, 0).Cast(quixote::Type::Decimal128(19, 0)).Sum().Alias(AggregateThere(work, *value)));
          continue;
        }
        out.push_back((value->op >= Op::First && !window ? InOrder(work, *value, order) : AggregateOf(work, *value)).Alias(AggregateThere(work, *value)));
      }
      return out;
    };
    const bool cut = lookup.lower || lookup.upper || lookup.known;
    const bool alone = other.both.empty() && std::ranges::all_of(other.values, [&](const Value* value) { return std::ranges::none_of(value->parts, [&](const auto& part) { return Reads(*part, step).second; }); });
    const auto around = cut && alone && !other.needs_join ? AroundOne(work, lookup) : std::nullopt;
    const auto between = cut && alone && !other.needs_join && !around ? Between(lookup, other) : std::nullopt;
    const bool grouped = around || between || (!cut && alone);  // Else the arguments are computed behind a join, for the rows that somebody asks for.
    for (const auto* value : other.values)
      for (std::size_t i = 0; grouped && i < std::max<std::size_t>(Arguments(*value), value->filtered); ++i)
        if (fails(Argument(work, *value, i))) work.can_fail.insert({value, i});
    const auto keys = std::pair(other.left, other.right);
    const auto join = [&](const Query& with, const Names& left, const Names& right, JoinType type = JoinType::Left, std::optional<Expr> condition = {}) {
      const auto out = work.query.Join(with, left, right, type, std::move(condition));
      work.query = work.needs.order || work.needs.ordered ? detail::QueryAccess::KeepOrder(out) : out;
    };
    // Whether the time of such a row lies in the cut.
    const auto in_cut = [&](bool from_start) {
      std::vector<Expr> out;
      if (!cut) return out;
      const auto time = Col(There(work, other.found, *table.time));
      if (lookup.upper) out.push_back(lookup.through ? time.LessEqual(Col(other.upper)) : time.Less(Col(other.upper)));
      if (lookup.known) out.push_back(time.LessEqual(LatestKnown(table, Col(other.known))));
      if (lookup.lower && from_start) out.push_back(lookup.from ? time.GreaterEqual(Col(other.lower)) : time.Greater(Col(other.lower)));
      return out;
    };
    if (around || between) {
      // The engine keeps rows of one time as they come, which matters for the first and the last one. The columns of the join are the same in all.
      std::erase_if(order, [&](const SortKey& key) { return key.name == other.found[*table.time] || std::ranges::find(other.right, key.name) != other.right.end(); });
      if (!order.empty() && (lookup.valid || std::ranges::any_of(other.values, [](const Value* value) { return value->op >= Op::First; }))) rows = rows.Sort(order);
      const auto moment = around ? PlainThere(work, *around->moment) : "";
      work.query = detail::QueryAccess::WindowJoin(work.query, rows, other.left, other.right, moment, There(work, other.found, *table.time), aggregates(true),
                                                   around ? around->range : *between, around ? around->held_until : std::nullopt);
    } else if (!cut && alone) {
      if (other.left.empty()) {
        // One result for all rows.
        auto total = rows.GroupBy({}, aggregates(false, true));
        const auto mine = OnlyKey(work.query), theirs = OnlyKey(total);
        join(total, {mine}, {theirs});
      } else {
        std::vector<Expr> keys;
        Names names;
        for (const auto& name : other.right) keys.push_back(Col(name).Alias(names.emplace_back(Fresh())));
        join(rows.GroupBy(std::move(keys), aggregates(false, true)), other.left, names);
      }
    } else {
      // The join gives the matches of a row in the order of the values that it looks up, so whoever asks for the first one needs the places from before.
      const bool by_place = std::ranges::any_of(other.values, [](const Value* value) { return value->op >= Op::First; });
      const auto number_of_row = lookup.valid || by_place ? Fresh() : std::string();
      if (lookup.valid) rows = rows.Sort(order);
      if (!number_of_row.empty()) rows = rows.Window({}, {}, {RowNumber().Alias(number_of_row)});
      if (by_place) order.push_back({number_of_row});
      if (other.left.empty()) {
        // Each row with all rows of the other table.
        other.left.push_back(OnlyKey(work.query));
        other.right.push_back(OnlyKey(rows));
      }
      if (work.row.empty()) work.query = work.query.Window({}, {}, {RowNumber().Alias(work.row = Fresh())});
      auto conditions = in_cut(!lookup.valid);
      if (lookup.valid) {
        const auto time = Col(There(work, other.found, *table.time));
        const auto [valid, first] = ValidAt(work, lookup, other, rows, number_of_row);
        // None is earlier than `first`. The condition behind that says which of them count, and the join cannot look up an `or`.
        conditions.push_back(time.GreaterEqual(Col(first)));
        conditions.push_back((lookup.from ? time.GreaterEqual(Col(other.lower)) : time.Greater(Col(other.lower))).Or(Col(number_of_row).Equal(Col(valid))));
      }
      for (const auto* condition : other.both) conditions.push_back(Compile(work, *condition));
      // The join looks up a range among its conditions, and compares only those rows of the other table. It would not see one in a filter above it.
      std::optional<Expr> chosen;
      if (!conditions.empty()) chosen = sql::FoldBalanced(std::move(conditions), &Expr::And);
      auto both = work.query.Join(rows, other.left, other.right, JoinType::Inner, std::move(chosen));
      if (auto values = aggregates(false); !values.empty()) {
        const auto number = Fresh();
        join(both.GroupBy({Col(work.row).Alias(number)}, std::move(values)), {work.row}, {number});
      }
      if (std::ranges::any_of(other.values, [](const Value* value) { return value->op == Op::TimeMean; })) JoinOverTime(work, lookup, other, both, order);
    }
    if (!can_fail.empty()) {
      // A row of this table that asks for one of these ends the query with the error. Each of the others stays. For the row that is valid at the start, those
      // before it count as well.
      std::vector<Expr> any, errors;
      for (const auto& value : can_fail) {
        any.push_back(detail::ExprAccess::Fails(value));
        errors.push_back(value.IsNull().And(value.IsNotNull()));  // That is false, unless the value fails.
      }
      auto failed = all_rows.Filter(sql::FoldBalanced(std::move(any), &Expr::Or));
      if (!not_dropped.empty()) failed = failed.Filter(sql::FoldBalanced(std::move(not_dropped), &Expr::And));
      auto conditions = in_cut(!lookup.valid);
      for (const auto* condition : other.both) conditions.push_back(Compile(work, *condition));
      conditions.push_back(sql::FoldBalanced(std::move(errors), &Expr::Or));
      join(failed, keys.first, keys.second, JoinType::LeftAnti, sql::FoldBalanced(std::move(conditions), &Expr::And));
    }
    work.steps[step].clear();
  }

  // Adds the means over time, where `both` has the rows that a cut lets through beside each row of this table. They become a series for each of these rows,
  // which begins at its start.
  void JoinOverTime(Work& work, const Lookup& lookup, const Other& other, const Query& both, const std::vector<SortKey>& order) {
    const auto begin = Col(There(work, other.found, *core_[lookup.table].time)), until = Col(other.upper);
    const auto row = Fresh(), time = Fresh(), added = Fresh(), runs_out = Fresh();
    std::vector<Expr> columns{Col(work.row).Alias(row), (lookup.lower ? Greatest({begin, Col(other.lower)}) : begin).Alias(time), Lit(false).Alias(added)}, means;
    const auto moment = quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
    if (lookup.valid_for) {
      // A value that is not too old at the end needs no other row for that. No time is so late that this one would not fit.
      const auto least = LitTicks(std::numeric_limits<int64_t>::min() + *lookup.valid_for, moment);
      columns.push_back(IfElse(begin.Less(Earlier(Greatest({until, least}), *lookup.valid_for)), Earlier(begin, -*lookup.valid_for), LitNull(moment)).Alias(runs_out));
    }
    Names values;
    for (const auto* value : other.values) {
      if (value->op != Op::TimeMean) continue;
      const detail::PlaceScope there(PlaceOf(work.text, value->place));
      columns.push_back(Argument(work, *value, 0).Alias(values.emplace_back(Fresh())));
      means.push_back(Col(values.back()).TimeMean().Alias(AggregateThere(work, *value)));
    }
    std::vector<SortKey> in_order{{time}, {added}};
    for (const auto& key : order) {
      const auto name = Fresh();
      columns.push_back(Col(key.name).Alias(name));
      in_order.push_back({name, key.descending});
    }
    auto rows = both.Select(std::move(columns));
    if (lookup.valid_for) {
      // From then on until the next row comes the value is missing.
      const auto next = Fresh();
      const auto names = rows.schema().fields;
      auto old = rows.Window({row}, in_order, {Col(time).Lead().Alias(next)}).Filter(Col(runs_out).Less(Col(next)).Or(Col(next).IsNull().And(Col(runs_out).IsNotNull())));
      std::vector<Expr> of_old;
      for (const auto& field : names) of_old.push_back((field.name == row ? Col(row) : field.name == time ? Col(runs_out) : field.name == added ? Lit(true) : LitNull(field.type)).Alias(field.name));
      rows = rows.UnionAll(old.Select(std::move(of_old)));
    }
    TimeRange range;
    range.end = {0, "nanosecond"};
    work.query = work.query.WindowJoin(rows.Sort(std::move(in_order)), {work.row}, {row}, other.upper, time, std::move(means), std::move(range));
  }

  // Adds two columns. One has the number of the row that is valid where a cut begins: the last one up to then that is known. The other one has its time, or that
  // where the cut begins if there is no such row or it does not count. This way the join computes nothing of it for each pair. `rows` are in their order.
  std::pair<std::string, std::string> ValidAt(Work& work, const Lookup& lookup, const Other& other, const Query& rows, const std::string& number) {
    const auto& table = core_[lookup.table];
    auto start = Col(other.lower);
    if (lookup.upper && !lookup.through) {
      // `before` leaves out the rows of its time, also where the cut begins at the same one.
      const auto end = Col(other.upper), last = table.columns[*table.time].type.kind == Kind::Date ? end.DateAddDays(Lit(int64_t{-1})) : Earlier(end, 1);
      start = IfElse(start.Equal(end), last, start);
    }
    if (lookup.known) {
      const auto known = LatestKnown(table, Col(other.known));
      start = IfElse(known.Less(start), known, IfElse(known.IsNull(), known, start));
    }
    Names keys;
    const auto time = Fresh(), valid = Fresh();
    std::vector<Expr> columns{Col(number).Alias(valid), Col(There(work, other.found, *table.time)).Alias(time)};
    for (const auto& key : other.right) columns.push_back(Col(key).Alias(keys.emplace_back(Fresh())));
    const auto until = Add(work.query, std::move(start));
    work.query = work.query.AsofJoin(rows.Select(std::move(columns)), other.left, std::move(keys), until, time);
    std::optional<Expr> counts;
    if (lookup.upper) counts = Col(other.lower).LessEqual(Col(other.upper));
    if (lookup.valid_for) {
      // A beginning that has no earlier time so far away lets in all rows before it.
      const auto least = LitTicks(std::numeric_limits<int64_t>::min() + *lookup.valid_for, quixote::Type::Timestamp(TimeUnit::Nano, "UTC"));
      auto is_new = Col(time).GreaterEqual(Earlier(Greatest({Col(other.lower), least}), *lookup.valid_for));
      counts = counts ? counts->And(std::move(is_new)) : std::move(is_new);
    }
    const auto since = Coalesce({Col(time), Col(other.lower)});
    return {valid, Add(work.query, counts ? IfElse(std::move(*counts), since, Col(other.lower)) : since)};
  }

  // Adds a column, and gives its name.
  std::string Add(Query& query, const Expr& value) {
    std::vector<Expr> columns;
    for (const auto& field : query.schema().fields) columns.push_back(Col(field.name));
    auto name = Fresh();
    columns.push_back(value.Alias(name));
    query = query.Select(std::move(columns));
    return name;
  }
  // The same for all rows, so that a join finds them all.
  std::string OnlyKey(Query& query) { return Add(query, Lit(true)); }

  void Join(Work& work, const Lookup& lookup, Names& found) {
    const auto& other = core_[lookup.table];
    const auto& rows = *done_[lookup.table];
    SettleLookup(work, lookup);
    // The name of a column with this value, which the join needs. The next query computes it.
    const auto column = [&](const Expr& value) {
      const auto name = Fresh();
      work.pending.push_back(value.Alias(name));
      return name;
    };
    const auto named = [&](const Value& value) { return Named(work, value); };
    Names left, right;
    auto columns = Found(rows.names, found);
    KeysOf(work, lookup, other.series, found, columns, left, right);
    const auto lower = lookup.lower ? named(*lookup.lower) : "";
    bool through = lookup.through;
    const auto upper = [&] {
      const bool days = other.columns[*other.time].type.kind == Kind::Date;
      if (!lookup.known) {
        if (lookup.upper) return named(*lookup.upper);
        through = true;  // The last one of all.
        return column(days ? Lit(std::chrono::sys_days(std::chrono::days(std::numeric_limits<int32_t>::max()))) : LitTicks(std::numeric_limits<int64_t>::max(), quixote::Type::Timestamp(TimeUnit::Nano, "UTC")));
      }
      // The same is asked several times of the last day that has ended, so it is computed once.
      const auto by = named(*lookup.known);
      Flush(work);
      const auto known = LatestKnown(other, Col(by));
      if (!lookup.upper) {
        through = true;
        return column(known);
      }
      through = true;
      return column(BothEnds(other, Compile(work, *lookup.upper), lookup.through, known));
    }();
    Flush(work);
    detail::ChargePlanWork(4 * work.query.schema().fields.size());
    const auto right_rows = rows.place.empty() ? rows.query : rows.query.Sort(rows.place);  // Of several with one time the last one counts.
    work.query = work.query.AsofJoin(right_rows.Select(std::move(columns)), std::move(left), std::move(right), upper, There(work, found, *other.time), {.strict = !through});
    if (!lookup.lower) return;
    // The last row up to a time is no row of the cut if it is too early.
    const auto time = Col(There(work, found, *other.time));
    Unless(work, found, lookup.from ? time.GreaterEqual(Col(lower)) : time.Greater(Col(lower)));
  }

  void Group(Work& work, const Needs& needs) {
    std::vector<Expr> keys, aggregates;
    Work inside{work.table, work.text, work.query, work.needs, std::exchange(work.place, {}), std::exchange(work.numbered, false), std::exchange(work.source, {}), std::vector<Names>(work.table.steps.size())};
    inside.waits.resize(work.table.steps.size());
    Where(inside);
    for (std::size_t s = 0; s < work.table.steps.size(); ++s)
      if (needs.steps[s] && inside.steps[s].empty() && OfMember(work.table, s)) Take(inside, s);
    Flush(inside);
    for (const auto key : work.table.keys) {
      work.keys.push_back(Fresh());
      keys.push_back(Compile(inside, *work.table.columns[key].value).Alias(work.keys.back()));
    }
    // Inside of one series they stand by the time already.
    const auto& source = core_[work.table.source];
    const bool one = !source.sorted && std::ranges::all_of(source.series, [&](auto s) {
      return std::ranges::any_of(work.table.keys, [&](auto k) { const auto& key = *work.table.columns[k].value; return key.op == Op::Source && key.index == s; });
    });
    const auto order = !needs.ordered ? std::vector<SortKey>{} : one ? OrderOfRows(source, inside.source, inside.place) : OrderInTime(inside, source, inside.source, inside.place);
    for (std::size_t s = 0; s < work.table.steps.size(); ++s) {
      if (!needs.steps[s]) continue;
      const auto collect = [&](const Value& value) {
        if (!Aggregates(value) || LooksAlong(value) || OfOther(value)) return;
        const auto name = work.aggregates[&value] = Fresh();
        const detail::PlaceScope here(PlaceOf(work.text, value.place));
        aggregates.push_back((Orders(value) ? InOrder(inside, value, order) : AggregateOf(inside, value)).Alias(name));
      };
      if (const auto* value = std::get_if<ValuePtr>(&work.table.steps[s])) {
        Walk(**value, collect);
        continue;
      }
      const auto& lookup = std::get<Lookup>(work.table.steps[s]);
      if (lookup.of_member) continue;
      for (const auto& key : lookup.keys) Walk(*key, collect);
      for (const auto* bound : {&lookup.lower, &lookup.upper, &lookup.known, &lookup.where})
        if (*bound) Walk(**bound, collect);
    }
    if (aggregates.empty()) aggregates.push_back(CountRows().Alias(Fresh()));
    work.query = inside.query.GroupBy(std::move(keys), std::move(aggregates));
  }

  static bool Known(const Value& value) { return value.op == Op::Literal || value.op == Op::Given; }

  static Expr Compile(const Work& work, const Value& value) {
    detail::CheckStack();
    if (const auto name = Plain(work, value)) return Col(*name);
    const detail::PlaceScope here(PlaceOf(work.text, value.place));
    const auto part = [&](std::size_t i) { return Compile(work, *value.parts[i]); };
    // An int beside a decimal is one as well.
    const auto side = [&](std::size_t i) {
      const auto& of = *value.parts[i];
      if (of.type.kind == Kind::Instant) return part(i).Cast(quixote::Type::Int64);  // As a number of nanoseconds.
      if (value.type.kind != Kind::Decimal || of.type.kind != Kind::Int) return part(i);
      return Known(of) ? LitDecimal(of.text) : part(i).Cast(quixote::Type::Decimal128(19, 0));
    };
    switch (value.op) {
      case Op::Literal: case Op::Given: return Constant(value);
      case Op::ToFloat: return part(0).Cast(quixote::Type::Float64);
      case Op::ToDecimal: return part(0).Cast(TypeOf(value.type));
      case Op::Minus: return part(0).Negate();
      case Op::Add: case Op::Subtract:
        if (value.type.kind == Kind::Date) return AddDays(part(0), value.parts[1]->text, value.op == Op::Add ? 1 : -1);
        if (value.parts[0]->type.kind == Kind::Date) return part(0).DateDiffDays(part(1));
        return Exact(value.op == Op::Add ? side(0).Add(side(1)) : side(0).Subtract(side(1)), value.type);
      case Op::Multiply: return Exact(side(0).Multiply(side(1)), value.type);
      case Op::Power: return PlanPower(value, part(0), part(1));
      case Op::Divide: {
        const auto &a = *value.parts[0], &b = *value.parts[1];
        const auto unit = std::max(a.type.scale, b.type.scale);
        const auto divisor = InUnits(part(1), b.type, unit);
        // Only a divisor that is written out is never 0.
        return InUnits(part(0), a.type, unit).Divide(b.op == Op::Literal && NearestFloat(b.text) != 0 ? divisor : NullIf(divisor, Lit(0.0)));
      }
      case Op::Equal: return part(0).Equal(part(1));
      case Op::NotEqual: return part(0).NotEqual(part(1));
      case Op::Less: return part(0).Less(part(1));
      case Op::LessEqual: return part(0).LessEqual(part(1));
      case Op::Greater: return part(0).Greater(part(1));
      case Op::GreaterEqual: return part(0).GreaterEqual(part(1));
      case Op::Like: return part(0).Like(part(1));
      case Op::Same: return detail::ExprAccess::IsDistinctFrom(part(0), part(1), true);
      case Op::In: {
        const auto kind = value.parts[0]->type.kind;
        const std::span members(value.parts.begin() + 1, value.parts.end());
        // The engine can look for what is written out in the dictionaries and bounds of a file.
        if ((kind == Kind::Int || kind == Kind::Text) && std::ranges::all_of(members, [](const auto& m) { return Known(*m) || m->op == Op::Missing; })) {
          std::vector<InValue> list;
          for (const auto& m : members) list.push_back(m->op == Op::Missing ? InValue(std::monostate{}) : kind == Kind::Int ? InValue(WholeNumber(m->text)) : InValue(m->text));
          return part(0).IsIn(std::move(list));
        }
        std::vector<Expr> others;
        for (std::size_t i = 1; i < value.parts.size(); ++i) others.push_back(part(i));
        return detail::ExprAccess::InExprs(part(0), std::move(others));
      }
      case Op::IsMissing: return part(0).IsNull();
      case Op::Not: return part(0).Not();
      case Op::And: return part(0).And(part(1));
      case Op::Or: return part(0).Or(part(1));
      case Op::If: return IfElse(part(0), part(1), part(2));
      case Op::Otherwise: return Coalesce({part(0), part(1)});
      case Op::Function: {
        std::vector<Expr> parts;
        for (std::size_t i = 0; i < value.parts.size(); ++i) parts.push_back(part(i));
        return FindFunction(value.text)->plan(value, std::move(parts));
      }
      case Op::Count: case Op::CountDistinct: case Op::Any: case Op::Every: case Op::Sum: case Op::Mean: case Op::Min: case Op::Max: case Op::Quantile: case Op::Std: case Op::Corr:
      case Op::First: case Op::Last: case Op::TimeMean: case Op::ArgMin: case Op::ArgMax: {
        auto out = Col(AggregateThere(work, value));
        if ((OfOther(value) && value.op == Op::Sum && value.type.kind == Kind::Int) || (value.op == Op::Mean && value.type.kind == Kind::Duration)) out = out.Cast(quixote::Type::Int64);
        const bool any = value.op == Op::Any, settled = any || value.op == Op::Every;
        if (OfNothing(value.op)) out = Coalesce({out, Constant({.op = Op::Literal, .type = settled ? Type{Kind::Int} : value.type, .text = "0"})});
        if (settled) out = any ? out.Greater(Lit(int64_t{0})) : out.Equal(Lit(int64_t{0}));
        return value.window.full ? IfElse(Col(work.number).GreaterEqual(Lit(value.window.length)), out, LitNull(TypeOf(value.type))) : out;
      }
      case Op::Missing: return LitNull(TypeOf(value.type));
      default: throw EngineError(ErrorCode::Internal, "Sancho has planned a value before what it reads");
    }
  }

  // The engine gives the sum or product of two decimals no more digits than it can need. Here it always has 38. A moment was a number.
  static Expr Exact(Expr value, const Type& type) { return type.kind == Kind::Decimal || type.kind == Kind::Instant ? value.Cast(TypeOf(type)) : value; }

  // A number as so many units of 10^-scale, as a float. So 0.3 / 0.1 is 3 / 1. The float next to 0.3 is not quite that, but ten times it
  // is next to 3. That holds below 2^51. Above, the last digits of a quotient can differ, and no number is too large.
  static Expr InUnits(Expr value, const Type& type, int scale) {
    if (type.kind != Kind::Float) value = value.Cast(quixote::Type::Float64);
    return scale ? value.Multiply(Lit(NearestFloat("1e" + std::to_string(scale)))).Round() : value;
  }

  static int64_t WholeNumber(const std::string& text) {
    int64_t number = 0;
    std::from_chars(text.data(), text.data() + text.size(), number);
    return number;
  }

  static Expr Constant(const Value& value) {
    switch (value.type.kind) {
      case Kind::Bool: return Lit(value.text == "true");
      case Kind::Int: case Kind::Duration: case Kind::TimeOfDay: return Lit(WholeNumber(value.text));
      case Kind::Date: return Lit(std::chrono::sys_days(std::chrono::days(WholeNumber(value.text))));
      case Kind::Period: return Lit(int64_t{0});  // Whoever takes it reads the text.
      case Kind::Decimal: return LitDecimal(value.text).Cast(TypeOf(value.type));
      case Kind::Float: return Lit(NearestFloat(value.text));
      case Kind::Text: return LitUtf8(value.text);
      case Kind::Instant: return LitTicks(WholeNumber(value.text), TypeOf(value.type));
      default: throw EngineError(ErrorCode::Internal, "Sancho has planned a literal of the type " + Name(value.type.kind));
    }
  }

  sql::PlannerState& catalog_;
  const ProgramText& text_;
  const Core& core_;
  const std::vector<Needs> needs_;
  std::vector<std::optional<Rows>> done_;
  std::size_t next_name_ = 0;
};
}  // namespace

Query Plan(sql::PlannerState& catalog, const ProgramText& text, const Core& core) { return Planner(catalog, text, core).Run(); }
}  // namespace quixote::sancho
