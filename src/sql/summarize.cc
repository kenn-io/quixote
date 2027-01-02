// SPDX-License-Identifier: MIT
// SUMMARIZE: one row for each column of a query, with what its values have in common.
#include <functional>

#include "scan.h"
#include "sql/planner_internal.h"
#include "sql/rewrite.h"

namespace quixote::sql {
namespace {
// Calls over the rows of the query, all at the place of the statement.
class Summary {
 public:
  explicit Summary(Position pos) : pos_(pos) {}

  ExprAst Call(std::string name, std::vector<ExprAst> args, bool distinct = false) const {
    auto call = Node(ExprKind::Call, pos_, std::move(name));
    call.args.assign(std::make_move_iterator(args.begin()), std::make_move_iterator(args.end()));
    call.flag = distinct;
    SetNesting(call);
    return call;
  }
  ExprAst Of(std::string name, const ColumnRef& column, bool distinct = false) const {
    return Call(std::move(name), {PhysicalColumn(column.physical, pos_)}, distinct);
  }
  ExprAst Rows() const { return Call("count", {Node(ExprKind::Star, pos_)}); }
  ExprAst Binary(std::string op, ExprAst left, ExprAst right) const {
    auto out = Node(ExprKind::Binary, pos_, std::move(op));
    out.args = {std::move(left), std::move(right)};
    SetNesting(out);
    return out;
  }
  ExprAst Cast(ExprAst value, const Type& type) const { return CastTo(std::move(value), type, pos_); }
  ExprAst Text(ExprAst value) const { return Cast(std::move(value), Type::Utf8); }
  ExprAst Text(const std::string& text) const { return Node(ExprKind::String, pos_, text); }
  ExprAst Null(const Type& type) const { return Cast(Node(ExprKind::Null, pos_), type); }

  // Adds a column with one value for each column of the query.
  void Add(const std::string& name, const Type& type, const std::vector<const ColumnRef*>& columns,
           const std::function<ExprAst(const ColumnRef&)>& value) {
    std::vector<ExprAst> values;
    values.reserve(columns.size());
    for (const auto* column : columns) values.push_back(value(*column));
    SelectItemAst item;
    auto list = Call("list_value", std::move(values));
    if (columns.empty()) list = Cast(std::move(list), Type::List(type));  // Nothing else gives it a type.
    item.expr = Call("unnest", {std::move(list)});
    item.alias = name;
    select.items.push_back(std::move(item));
  }

  SelectAst select;

 private:
  Position pos_;
};
}  // namespace

Relation PlanSummary(PlannerState& st, Relation rows, Position pos) {
  std::vector<const ColumnRef*> columns;
  for (const auto& c : rows.columns)
    if (!c.hidden && !c.second_name) columns.push_back(&c);
  // A short statement can ask for thousands of columns, and each takes a few expressions.
  constexpr size_t kTextOfAColumn = 400;
  st.plan_work.AllowText(kTextOfAColumn * columns.size());

  Summary s(pos);
  s.select.pos = pos;
  const auto known = [](const ColumnRef& c) { return !c.unreadable; };
  const auto number = [&](const ColumnRef& c) { return known(c) && IsNumeric(c.type); };
  s.Add("column_name", Type::Utf8, columns, [&](const ColumnRef& c) { return s.Text(c.name); });
  s.Add("column_type", Type::Utf8, columns, [&](const ColumnRef& c) { return s.Text(c.unreadable ? c.unreadable->type + " (cannot be read)" : c.type.ToString()); });
  for (const std::string fn : {"min", "max"}) {
    // Lists, structs and maps have no text yet.
    s.Add(fn, Type::Utf8, columns, [&](const ColumnRef& c) { return known(c) && !c.type.is_nested() ? s.Text(s.Of(fn, c)) : s.Null(Type::Utf8); });
  }
  s.Add("approx_unique", Type::Int64, columns, [&](const ColumnRef& c) { return known(c) ? s.Of("count", c, true) : s.Null(Type::Int64); });
  s.Add("avg", Type::Utf8, columns, [&](const ColumnRef& c) {
    return number(c) ? s.Text(s.Cast(s.Of("avg", c), Type::Float64)) : known(c) && c.type.is_duration() ? s.Text(s.Of("avg", c)) : s.Null(Type::Utf8);
  });
  s.Add("std", Type::Utf8, columns, [&](const ColumnRef& c) { return number(c) ? s.Text(s.Of("stddev_samp", c)) : s.Null(Type::Utf8); });
  s.Add("count", Type::Int64, columns, [&](const ColumnRef&) { return s.Rows(); });
  const auto percent = Type::Decimal128(9, 2);
  s.Add("null_percentage", percent, columns, [&](const ColumnRef& c) {
    if (!known(c)) return s.Null(percent);
    auto nulls = s.Binary("*", Node(ExprKind::Number, pos, "100"), s.Binary("-", s.Rows(), s.Of("count", c)));
    return s.Cast(s.Binary("/", std::move(nulls), s.Call("nullif", {s.Rows(), Node(ExprKind::Number, pos, "0")})), percent);
  });
  s.select.from = PlannedTable(std::move(rows), pos);
  QueryAst query;
  query.pos = pos;
  query.body = std::move(s.select);
  SetNesting(query);
  return PlanQuery(st, query);
}
}  // namespace quixote::sql
