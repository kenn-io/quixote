// SPDX-License-Identifier: MIT
#include "sancho/plan.h"

#include <algorithm>
#include <charconv>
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
};

// What something reads of a table.
struct Needs {
  bool rows = false;
  std::vector<bool> columns, steps;
  bool ordered = false;  // Whether some step reads the members of a group in their order.
};

bool Aggregates(const Value& value) { return value.op >= Op::Count && value.op <= Op::ArgMax; }
// Whether it depends on the order of the members.
bool Orders(const Value& value) { return value.op >= Op::First && value.op <= Op::ArgMax; }

template <class F>
void Walk(const Value& value, const F& visit) {
  detail::CheckStack();
  visit(value);
  for (const auto& part : value.parts) Walk(*part, visit);
}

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

// What the last table needs of each one. All that a table or a step reads stands above it.
std::vector<Needs> FindNeeds(const Core& core) {
  std::vector<Needs> needs;
  for (const auto& table : core) needs.push_back({false, std::vector<bool>(table.columns.size()), std::vector<bool>(table.steps.size()), false});
  needs.back().rows = true;
  needs.back().columns.assign(core.back().columns.size(), true);
  for (auto t = core.size(); t-- > 0;) {
    const auto& table = core[t];
    auto& own = needs[t];
    if (!own.rows || table.kind == TableCore::Kind::Input) continue;
    needs[table.source].rows = true;
    const auto read = [&](const ValuePtr& root) {
      Walk(*root, [&](const Value& value) {
        if (value.op == Op::Source) needs[table.source].columns[value.index] = true;
        if (value.op == Op::Own || value.op == Op::Found) own.steps[value.step] = true;
        if (value.op == Op::Found) needs[std::get<Lookup>(table.steps[value.step]).table].columns[value.index] = true;
        if (!Orders(value) || own.ordered) return;
        own.ordered = true;
        for (const auto column : OrderOf(core[table.source])) needs[table.source].columns[column] = true;
      });
    };
    for (std::size_t c = 0; c < table.columns.size(); ++c)
      if (own.columns[c]) read(table.columns[c].value);
    if (table.kind == TableCore::Kind::Groups)
      for (const auto key : table.keys) read(table.columns[key].value);
    for (const auto& condition : table.where) read(condition);
    for (auto s = table.steps.size(); s-- > 0;) {
      if (!own.steps[s]) continue;
      if (const auto* value = std::get_if<ValuePtr>(&table.steps[s])) {
        read(*value);
        continue;
      }
      const auto& lookup = std::get<Lookup>(table.steps[s]);
      for (const auto& key : lookup.keys) read(key);
      for (const auto& bound : {lookup.lower, lookup.upper, lookup.known})
        if (bound) read(bound);
      needs[lookup.table].rows = true;
      for (const auto column : OrderOf(core[lookup.table])) needs[lookup.table].columns[column] = true;
    }
  }
  return needs;
}

class Planner {
 public:
  Planner(sql::PlannerState& catalog, const sql::SqlText& text, const Core& core)
      : catalog_(catalog), text_(text), core_(core), needs_(FindNeeds(core)), done_(core.size()) {}

  Query Run() {
    for (std::size_t t = 0; t < core_.size(); ++t) {
      if (!needs_[t].rows) continue;
      catalog_.statement.Check();
      done_[t] = core_[t].kind == TableCore::Kind::Input ? ReadInput(core_[t], needs_[t]) : Compute(core_[t], needs_[t]);
    }
    const auto& table = core_.back();
    auto [query, names] = *done_.back();
    std::vector<SortKey> order;
    for (const auto column : OrderOf(table)) order.push_back({names[column]});
    if (!order.empty()) query = query.Sort(std::move(order));
    std::vector<Expr> columns;
    Schema schema;
    for (std::size_t c = 0; c < names.size(); ++c) {
      columns.push_back(Col(names[c]));
      schema.fields.push_back({table.columns[c].name, TypeOf(table.columns[c].type), table.columns[c].type.optional, {}});
    }
    return detail::QueryAccess::WithSchema(query.Select(std::move(columns)), std::move(schema));
  }

 private:
  static quixote::Type TypeOf(const Type& type) {
    switch (type.kind) {
      case Kind::Bool: return quixote::Type::Boolean;
      case Kind::Int: case Kind::Duration: return quixote::Type::Int64;
      case Kind::Float: return quixote::Type::Float64;
      case Kind::Text: return quixote::Type::Utf8;
      case Kind::Instant: return quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
      case Kind::Decimal: return quixote::Type::Decimal128(type.precision, type.scale);
      case Kind::Missing: break;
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
    if (column.type.kind == Kind::Decimal && type.integer_bits()) return "write `" + column.name + " : int`";
    if (column.type.kind == Kind::Decimal && type.is_floating()) return "not every float is a decimal: write `" + column.name + " : float`";
    return {};
  }

  // Whether each value of the type has the same value in the type of the input. Nothing is rounded.
  static bool Fits(const quixote::Type& type, const Column& column, const std::string& shown) {
    switch (column.type.kind) {
      case Kind::Bool: return type == quixote::Type::Boolean;
      case Kind::Int: return type.integer_bits() != 0;
      case Kind::Float: return type.is_floating() || (type.integer_bits() && type.integer_bits() <= 32);
      case Kind::Text: return type.is_text();
      case Kind::Instant:
        if (type.id() != TypeId::Timestamp) return false;
        if (type.timezone().empty())
          // Not a CAST: that has microseconds, and then a row can find another one that is only later.
          Refuse(column.place, shown + " is a " + type.ToString() + ", which names no moment without its time zone",
                 "if it is UTC, a view in SQL can say so: `\"" + column.name + "\" AT TIME ZONE 'UTC'`", ErrorCode::Type);
        return true;
      case Kind::Decimal: {
        const auto before = column.type.precision - column.type.scale;
        if (type.id() == TypeId::Decimal128) return type.scale() <= column.type.scale && type.precision() - type.scale() <= before;
        const auto bits = type.integer_bits();
        return bits && before >= (bits == 8 ? 3 : bits == 16 ? 5 : bits == 32 ? 10 : type == quixote::Type::UInt64 ? 20 : 19);
      }
      case Kind::Duration: case Kind::Missing: break;
    }
    return false;
  }

  Rows ReadInput(const TableCore& input, const Needs& needs) {
    const auto found = sql::FindNamedTable(catalog_, input.name, text_.At(input.place.line, input.place.column));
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
      if (at->unreadable) Refuse(column.place, at->unreadable->why, {}, ErrorCode::NotImplemented);
      if (!Fits(at->type, column, shown))
        Refuse(column.place, shown + " is a " + at->type.ToString() + " in the data, which is no " + Name(column.type), OtherType(at->type, column), ErrorCode::Type);
      if (!needs.columns[c]) continue;
      auto value = Col(at->physical);
      if (at->nullable && !column.type.optional && !detail::QueryAccess::HasNoNulls(found->query, at->physical))
        checks.push_back(detail::ExprAccess::Assert(value.IsNotNull(), Message(column.place, "a value of " + shown + " is missing, and its type allows none",
                                                                             needed[c] ? "" : "write `" + Name(column.type) + "?`")));
      if (column.type.kind == Kind::Int && at->type == quixote::Type::UInt64)
        checks.push_back(detail::ExprAccess::Assert(value.IsNull().Or(value.LessEqual(Lit(std::numeric_limits<int64_t>::max()))),
                                                    Message(column.place, "a value of " + shown + " does not fit an int", "the largest one is 9223372036854775807")));
      if (at->type != TypeOf(column.type)) value = value.Cast(TypeOf(column.type));
      out.names[c] = Fresh();
      columns.push_back(value.Alias(out.names[c]));
    }
    if (!checks.empty()) out.query = out.query.Filter(sql::FoldBalanced(std::move(checks), &Expr::And));
    out.query = out.query.Select(OrOne(std::move(columns), Fresh()));
    return out;
  }

  // The rows of one table while its steps are computed.
  struct Work {
    const TableCore& table;
    Query query;
    Names source;                       // The names of the columns of the source. In a group nobody reads them but its aggregates.
    std::vector<Names> steps;           // The name of each value, and of each column that a lookup has found.
    std::vector<Expr> pending = {};     // Values that no query computes yet.
    std::vector<bool> waits = {};       // The steps they belong to.
    std::map<const Value*, std::string> aggregates = {};
    Names keys = {};                    // Of a group.
  };

  Rows Compute(const TableCore& table, const Needs& needs) {
    const auto& source = *done_[table.source];
    Work work{table, source.query, source.names, std::vector<Names>(table.steps.size())};
    work.waits.resize(table.steps.size());
    if (table.kind != TableCore::Kind::Rows) {
      Group(work, needs);
    } else {
      // One after the other: rows that a condition drops compute nothing for the next one, and look up nothing.
      for (const auto& condition : table.where) {
        for (const auto s : StepsFor(*condition, work)) Take(work, s);
        Settle(work, *condition);
        Flush(work);
        work.query = work.query.Filter(Compile(work, *condition));
      }
    }
    for (std::size_t s = 0; s < table.steps.size(); ++s)
      if (needs.steps[s] && work.steps[s].empty()) Take(work, s);
    Flush(work);
    Rows out{std::move(work.query), Names(table.columns.size())};
    std::vector<Expr> columns;
    detail::ChargePlanWork(table.columns.size());
    for (std::size_t c = 0; c < table.columns.size(); ++c) {
      if (!needs.columns[c]) continue;
      out.names[c] = Fresh();
      columns.push_back((c < work.keys.size() ? Col(work.keys[c]) : Compile(work, *table.columns[c].value)).Alias(out.names[c]));
    }
    out.query = out.query.Select(OrOne(std::move(columns), Fresh()));
    return out;
  }

  // The steps that a condition needs and nobody has taken yet, in their order.
  static std::set<std::size_t> StepsFor(const Value& condition, const Work& work) {
    std::set<std::size_t> out;
    std::vector<const Value*> left{&condition};
    while (!left.empty()) {
      const auto* root = left.back();
      left.pop_back();
      Walk(*root, [&](const Value& value) {
        if ((value.op != Op::Own && value.op != Op::Found) || !work.steps[value.step].empty() || !out.insert(value.step).second) return;
        const auto& step = work.table.steps[value.step];
        if (const auto* own = std::get_if<ValuePtr>(&step)) left.push_back(own->get());
        else {
          const auto& lookup = std::get<Lookup>(step);
          for (const auto& key : lookup.keys) left.push_back(key.get());
          for (const auto* bound : {&lookup.lower, &lookup.upper, &lookup.known})
            if (*bound) left.push_back(bound->get());
        }
      });
    }
    return out;
  }

  // An aggregate that depends on the order of the members. Those that are the same in all of this stand in the order of the input.
  Expr InOrder(const Work& inside, const Value& value, const Expr& of) const {
    const bool last = value.op == Op::Last;
    std::vector<detail::ExprAccess::OrderKey> order;
    for (const auto column : OrderOf(core_[inside.table.source])) order.push_back({Col(inside.source[column]), last, last});
    if (order.empty()) order.push_back({Lit(int64_t{0})});  // Without a key the engine takes any row.
    if (value.op == Op::ArgMin || value.op == Op::ArgMax)
      return detail::ExprAccess::ArgExtreme(of, Compile(inside, *value.parts[1]), value.op == Op::ArgMax, {}, std::move(order));
    return detail::ExprAccess::OrderedAggregate(detail::Op::FirstKept, of, std::move(order), last ? "last" : "first", 1, {}, last);
  }

  static Expr Conditions(const Work& work, const TableCore& table) {
    std::vector<Expr> all;
    for (const auto& condition : table.where) all.push_back(Compile(work, *condition));
    return sql::FoldBalanced(std::move(all), &Expr::And);
  }

  // Makes one step a column, or leaves it to the next query.
  void Take(Work& work, std::size_t s) {
    const auto& step = work.table.steps[s];
    if (const auto* lookup = std::get_if<Lookup>(&step)) {
      Join(work, *lookup, work.steps[s]);
      return;
    }
    const auto& value = *std::get<ValuePtr>(step);
    Settle(work, value);
    if (auto name = Plain(work, value)) {
      work.steps[s] = {std::move(*name)};
      return;
    }
    work.steps[s] = {Fresh()};
    work.pending.push_back(Compile(work, value).Alias(work.steps[s][0]));
    work.waits[s] = true;
  }

  // Computes what waits, beside the columns that are there.
  static void Flush(Work& work) {
    if (work.pending.empty()) return;
    std::vector<Expr> columns;
    detail::ChargePlanWork(work.query.schema().fields.size());
    for (const auto& field : work.query.schema().fields) columns.push_back(Col(field.name));
    std::ranges::move(work.pending, std::back_inserter(columns));
    work.pending.clear();
    work.waits.assign(work.waits.size(), false);
    work.query = work.query.Select(std::move(columns));
  }

  // Before `value` reads a step that waits. So each step is computed once, however many others read it.
  static void Settle(Work& work, const Value& value) {
    Walk(value, [&](const Value& part) {
      if (part.op == Op::Own && work.waits[part.step]) Flush(work);
    });
  }

  // The name of the column that has `value`, if there is one.
  static std::optional<std::string> Plain(const Work& work, const Value& value) {
    switch (value.op) {
      case Op::Source: return work.source[value.index];
      case Op::Key: return work.keys[value.index];
      case Op::Own: return work.steps[value.step][0];
      case Op::Found: return work.steps[value.step][value.index];
      case Op::Sum:
        // The engine has no sum of nothing, and here that is 0.
        if (value.parts[0]->type.optional || work.table.kind == TableCore::Kind::OneGroup) return {};
        [[fallthrough]];
      case Op::Count: case Op::Mean: case Op::Min: case Op::Max: case Op::First: case Op::Last: case Op::ArgMin: case Op::ArgMax:
        if (const auto name = work.aggregates.find(&value); name != work.aggregates.end()) return name->second;
        return {};
      default: return {};
    }
  }

  void Join(Work& work, const Lookup& lookup, Names& found) {
    const auto& other = core_[lookup.table];
    const auto& rows = *done_[lookup.table];
    for (const auto& key : lookup.keys) Settle(work, *key);
    for (const auto* bound : {&lookup.lower, &lookup.upper, &lookup.known})
      if (*bound) Settle(work, **bound);
    // The name of a column with this value, which the join needs. The next query computes it.
    const auto column = [&](const Expr& value) {
      const auto name = Fresh();
      work.pending.push_back(value.Alias(name));
      return name;
    };
    const auto named = [&](const Value& value) {
      auto name = Plain(work, value);
      return name ? *name : column(Compile(work, value));
    };
    Names left, right;
    for (const auto& key : lookup.keys) left.push_back(named(*key));
    const auto lower = lookup.lower ? named(*lookup.lower) : "";
    bool through = lookup.through;
    const auto upper = [&] {
      const auto moment = quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
      const auto earlier = [&](const Value& value, int64_t by) {
        const auto time = Compile(work, value);
        return by ? time.Cast(quixote::Type::Int64).Subtract(Lit(by)).Cast(moment) : time;
      };
      if (!lookup.known) {
        if (lookup.upper) return named(*lookup.upper);
        through = true;  // The last one of all.
        return column(LitTicks(std::numeric_limits<int64_t>::max(), moment));
      }
      // A row is known `delay` after its time. So it is one at most so long before that.
      const auto known = earlier(*lookup.known, other.delay);
      if (!lookup.upper) {
        through = true;
        return column(known);
      }
      // Both bounds in one. The moment before a time is the last one that is less. If a bound is missing, so are both.
      const auto last = earlier(*lookup.upper, lookup.through ? 0 : 1);
      through = true;
      return column(IfElse(known.Less(last), known, IfElse(known.IsNull(), known, last)));
    }();
    Flush(work);
    // The same input can be there several times.
    std::vector<Expr> columns;
    detail::ChargePlanWork(work.query.schema().fields.size() + rows.names.size());
    for (const auto& name : rows.names) {
      found.push_back(name.empty() ? "" : Fresh());
      if (!name.empty()) columns.push_back(Col(name).Alias(found.back()));
    }
    for (const auto s : other.series) right.push_back(found[s]);
    work.query = work.query.AsofJoin(rows.query.Select(std::move(columns)), std::move(left), std::move(right), upper, found[*other.time], {.strict = !through});
    if (!lookup.lower) return;
    // The last row up to a time is no row of the cut if it is too early.
    const auto time = Col(found[*other.time]);
    const auto late = lookup.from ? time.GreaterEqual(Col(lower)) : time.Greater(Col(lower));
    const std::set<std::string_view> own(found.begin(), found.end());
    std::vector<Expr> all;
    detail::ChargePlanWork(work.query.schema().fields.size());
    for (const auto& field : work.query.schema().fields)
      all.push_back(own.contains(field.name) ? IfElse(late, Col(field.name), LitNull(field.type)).Alias(field.name) : Col(field.name));
    work.query = work.query.Select(std::move(all));
  }

  void Group(Work& work, const Needs& needs) {
    std::vector<Expr> keys, aggregates;
    const Work inside{work.table, work.query, std::exchange(work.source, {}), {}};
    for (const auto key : work.table.keys) {
      work.keys.push_back(Fresh());
      keys.push_back(Compile(inside, *work.table.columns[key].value).Alias(work.keys.back()));
    }
    if (!work.table.where.empty()) work.query = work.query.Filter(Conditions(inside, work.table));
    for (std::size_t s = 0; s < work.table.steps.size(); ++s) {
      if (!needs.steps[s]) continue;
      Walk(*std::get<ValuePtr>(work.table.steps[s]), [&](const Value& value) {
        if (!Aggregates(value)) return;
        const auto name = work.aggregates[&value] = Fresh();
        if (value.parts.empty()) {
          aggregates.push_back(CountRows().Alias(name));
          return;
        }
        const auto of = Compile(inside, *value.parts[0]);
        if (Orders(value)) {
          aggregates.push_back(InOrder(inside, value, of).Alias(name));
          return;
        }
        aggregates.push_back((value.op == Op::Count ? of.Count() : value.op == Op::Sum ? of.Sum() : value.op == Op::Mean ? of.Avg() :
                              value.op == Op::Min ? of.Min() : of.Max()).Alias(name));
      });
    }
    if (aggregates.empty()) aggregates.push_back(CountRows().Alias(Fresh()));
    work.query = work.query.GroupBy(std::move(keys), std::move(aggregates));
  }

  static bool Known(const Value& value) { return value.op == Op::Literal || value.op == Op::Given; }

  static Expr Compile(const Work& work, const Value& value) {
    detail::CheckStack();
    if (const auto name = Plain(work, value)) return Col(*name);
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
      case Op::Add: return Exact(side(0).Add(side(1)), value.type);
      case Op::Subtract: return Exact(side(0).Subtract(side(1)), value.type);
      case Op::Multiply: return Exact(side(0).Multiply(side(1)), value.type);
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
      case Op::Sum: return Coalesce({Col(work.aggregates.at(&value)), Constant({.op = Op::Literal, .type = value.type, .text = "0"})});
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
      case Kind::Int: case Kind::Duration: return Lit(WholeNumber(value.text));
      case Kind::Decimal: return LitDecimal(value.text).Cast(TypeOf(value.type));
      case Kind::Float: return Lit(NearestFloat(value.text));
      case Kind::Text: return LitUtf8(value.text);
      case Kind::Instant: return LitTicks(WholeNumber(value.text), TypeOf(value.type));
      default: throw EngineError(ErrorCode::Internal, "Sancho has planned a literal of the type " + Name(value.type.kind));
    }
  }

  sql::PlannerState& catalog_;
  const sql::SqlText& text_;
  const Core& core_;
  const std::vector<Needs> needs_;
  std::vector<std::optional<Rows>> done_;
  std::size_t next_name_ = 0;
};
}  // namespace

Query Plan(sql::PlannerState& catalog, const sql::SqlText& text, const Core& core) { return Planner(catalog, text, core).Run(); }
}  // namespace quixote::sancho
