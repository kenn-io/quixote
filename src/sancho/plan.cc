// SPDX-License-Identifier: MIT
#include "sancho/plan.h"

#include <algorithm>
#include <charconv>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "expression.h"
#include "plan_work.h"
#include "query.h"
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
};

bool Aggregates(const Value& value) { return value.op == Op::Count || value.op == Op::Min || value.op == Op::Max; }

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
  for (const auto& table : core) needs.push_back({false, std::vector<bool>(table.columns.size()), std::vector<bool>(table.steps.size())});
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
      });
    };
    for (std::size_t c = 0; c < table.columns.size(); ++c)
      if (own.columns[c]) read(table.columns[c].value);
    if (table.kind == TableCore::Kind::Groups)
      for (const auto key : table.keys) read(table.columns[key].value);
    for (auto s = table.steps.size(); s-- > 0;) {
      if (!own.steps[s]) continue;
      if (const auto* value = std::get_if<ValuePtr>(&table.steps[s])) {
        read(*value);
        continue;
      }
      const auto& lookup = std::get<Lookup>(table.steps[s]);
      for (const auto& key : lookup.keys) read(key);
      read(lookup.upper);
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
      schema.fields.push_back({table.columns[c].name, TypeOf(table.columns[c].type.kind), table.columns[c].type.optional, {}});
    }
    return detail::QueryAccess::WithSchema(query.Select(std::move(columns)), std::move(schema));
  }

 private:
  static quixote::Type TypeOf(Kind kind) {
    switch (kind) {
      case Kind::Bool: return quixote::Type::Boolean;
      case Kind::Int: return quixote::Type::Int64;
      case Kind::Float: return quixote::Type::Float64;
      case Kind::Text: return quixote::Type::Utf8;
      case Kind::Instant: return quixote::Type::Timestamp(TimeUnit::Nano, "UTC");
      case Kind::Decimal: break;
    }
    throw EngineError(ErrorCode::Internal, "Sancho has planned a column of the type decimal");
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
    if (column.type.kind == Kind::Float && type.id() == TypeId::Decimal128) return "not every decimal is a float; in SQL, a view with `CAST(" + column.name + " AS DOUBLE)` rounds it";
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
          Refuse(column.place, shown + " is a " + type.ToString() + ", which names no moment without its time zone",
                 "if it is UTC, a view in SQL can say so: `CAST(" + column.name + " AS TIMESTAMP WITH TIME ZONE)`", ErrorCode::Type);
        return true;
      case Kind::Decimal: break;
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
      if (at->unreadable) Refuse(column.place, *at->unreadable, {}, ErrorCode::NotImplemented);
      if (!Fits(at->type, column, shown))
        Refuse(column.place, shown + " is a " + at->type.ToString() + " in the data, which is no " + Name(column.type.kind), OtherType(at->type, column), ErrorCode::Type);
      if (!needs.columns[c]) continue;
      auto value = Col(at->physical);
      if (at->nullable && !column.type.optional)
        checks.push_back(detail::ExprAccess::Assert(value.IsNotNull(), Message(column.place, "a value of " + shown + " is missing, and its type allows none",
                                                                             needed[c] ? "" : "write `" + Name(column.type.kind) + "?`")));
      if (column.type.kind == Kind::Int && at->type == quixote::Type::UInt64)
        checks.push_back(detail::ExprAccess::Assert(value.IsNull().Or(value.LessEqual(Lit(std::numeric_limits<int64_t>::max()))),
                                                    Message(column.place, "a value of " + shown + " does not fit an int", "the largest one is 9223372036854775807")));
      if (at->type != TypeOf(column.type.kind)) value = value.Cast(TypeOf(column.type.kind));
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
    Names source;                       // The names of the columns of the source, and in a group those of its keys.
    std::vector<Names> steps;           // The name of each value, and of each column that a lookup has found.
    std::vector<Expr> pending = {};     // Values that no query computes yet.
    std::vector<bool> waits = {};       // The steps they belong to.
    std::map<const Value*, std::string> aggregates = {};
  };

  Rows Compute(const TableCore& table, const Needs& needs) {
    const auto& source = *done_[table.source];
    Work work{table, source.query, source.names, std::vector<Names>(table.steps.size())};
    work.waits.resize(table.steps.size());
    if (table.kind != TableCore::Kind::Rows) Group(work, needs);
    for (std::size_t s = 0; s < table.steps.size(); ++s) {
      if (!needs.steps[s]) continue;
      if (const auto* value = std::get_if<ValuePtr>(&table.steps[s])) {
        Settle(work, **value);
        if (auto name = Plain(work, **value)) {
          work.steps[s] = {std::move(*name)};
          continue;
        }
        work.steps[s] = {Fresh()};
        work.pending.push_back(Compile(work, **value).Alias(work.steps[s][0]));
        work.waits[s] = true;
      } else {
        Join(work, std::get<Lookup>(table.steps[s]), work.steps[s]);
      }
    }
    Flush(work);
    Rows out{std::move(work.query), Names(table.columns.size())};
    std::vector<Expr> columns;
    detail::ChargePlanWork(table.columns.size());
    for (std::size_t c = 0; c < table.columns.size(); ++c) {
      if (!needs.columns[c]) continue;
      out.names[c] = Fresh();
      columns.push_back(Compile(work, *table.columns[c].value).Alias(out.names[c]));
    }
    out.query = out.query.Select(OrOne(std::move(columns), Fresh()));
    return out;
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
      case Op::Own: return work.steps[value.step][0];
      case Op::Found: return work.steps[value.step][value.index];
      case Op::Count: case Op::Min: case Op::Max:
        if (const auto name = work.aggregates.find(&value); name != work.aggregates.end()) return name->second;
        return {};
      default: return {};
    }
  }

  void Join(Work& work, const Lookup& lookup, Names& found) {
    const auto& other = core_[lookup.table];
    const auto& rows = *done_[lookup.table];
    for (const auto& key : lookup.keys) Settle(work, *key);
    Names left, right;
    for (const auto& key : lookup.keys) {
      auto name = Plain(work, *key);
      if (!name) {
        name = Fresh();
        work.pending.push_back(Compile(work, *key).Alias(*name));
      }
      left.push_back(std::move(*name));
    }
    Settle(work, *lookup.upper);
    Flush(work);
    // The same input can be there several times.
    std::vector<Expr> columns;
    detail::ChargePlanWork(work.query.schema().fields.size() + rows.names.size());
    for (const auto& name : rows.names) {
      found.push_back(name.empty() ? "" : Fresh());
      if (!name.empty()) columns.push_back(Col(name).Alias(found.back()));
    }
    for (const auto column : other.series) right.push_back(found[column]);
    work.query = work.query.AsofJoin(rows.query.Select(std::move(columns)), std::move(left), std::move(right), *Plain(work, *lookup.upper),
                                     found[*other.time], {.strict = !lookup.through});
  }

  void Group(Work& work, const Needs& needs) {
    std::vector<Expr> keys, aggregates;
    const Names members = std::exchange(work.source, Names(work.source.size()));
    for (const auto key : work.table.keys) {
      const auto column = work.table.columns[key].value->index;
      work.source[column] = Fresh();
      keys.push_back(Col(members[column]).Alias(work.source[column]));
    }
    const Work inside{work.table, work.query, members, {}};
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
        aggregates.push_back((value.op == Op::Count ? of.Count() : value.op == Op::Min ? of.Min() : of.Max()).Alias(name));
      });
    }
    if (aggregates.empty()) aggregates.push_back(CountRows().Alias(Fresh()));
    work.query = work.query.GroupBy(std::move(keys), std::move(aggregates));
  }

  static Expr Compile(const Work& work, const Value& value) {
    detail::CheckStack();
    if (const auto name = Plain(work, value)) return Col(*name);
    const auto part = [&](std::size_t i) { return Compile(work, *value.parts[i]); };
    switch (value.op) {
      case Op::Literal: return Constant(value);
      case Op::ToFloat: return part(0).Cast(quixote::Type::Float64);
      case Op::Minus: return part(0).Negate();
      case Op::Add: return part(0).Add(part(1));
      case Op::Subtract: return part(0).Subtract(part(1));
      case Op::Multiply: return part(0).Multiply(part(1));
      default: throw EngineError(ErrorCode::Internal, "Sancho has planned a value before what it reads");
    }
  }

  static Expr Constant(const Value& value) {
    switch (value.type.kind) {
      case Kind::Bool: return Lit(value.text == "true");
      case Kind::Int: {
        int64_t number = 0;
        std::from_chars(value.text.data(), value.text.data() + value.text.size(), number);
        return Lit(number);
      }
      case Kind::Float: return Lit(NearestFloat(value.text));
      case Kind::Text: return LitUtf8(value.text);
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
