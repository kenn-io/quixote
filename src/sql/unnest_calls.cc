// SPDX-License-Identifier: MIT
// unnest(list): a row for each element of a list, in a SELECT list, in a key of GROUP BY and in FROM.
//
// A call in an expression is bound to a column, and the list goes on a list of the SELECT. One plan step
// then adds all these columns at once, so that the lists of a row go side by side. As in DuckDB and
// PostgreSQL that is after windows and QUALIFY, and before DISTINCT, ORDER BY and LIMIT. The calls in the
// keys of GROUP BY have a step of their own before the groups.
//
// In FROM the step works on the rows of the tables to its left, so there is no join.
#include <algorithm>
#include <utility>

#include "query.h"
#include "sql/planner_internal.h"

namespace quixote::sql {
namespace {
constexpr const char* kPlaces =
    "unnest is not allowed here; it can stand in the SELECT list, GROUP BY, ORDER BY and FROM, but not inside an "
    "aggregate, a window function or another unnest. Call it in a subquery in FROM";

// The list that a call takes apart.
BoundVal BindList(PlannerState& st, const std::string& fn, const ExprAst& arg, const std::vector<ColumnRef>& cols,
                  GroupEnv* group_env, std::vector<WindowBinding>* windows) {
  const UnnestScope none(st, nullptr);
  auto list = BindExpr(st, arg, cols, group_env, windows);
  if (list.is_untyped_null) return CoerceTo(st, std::move(list), Type::List(Type::Int32), arg.pos);
  if (list.type.id() == TypeId::kStruct)
    Fail(arg.pos, fn + " of a struct is not supported; name its fields, as in (value).a, (value).b", ErrorCode::NotImplemented);
  if (!list.type.is_list()) Fail(arg.pos, fn + " requires a list, got " + list.type.ToString(), ErrorCode::Type);
  return list;
}

// `rel` with a row for each element of the lists, and a column for each list. A list is an expression
// over the columns of `rel`, under the name of its new column.
void Expand(Relation& rel, std::vector<Expr> lists, std::vector<std::string> names, bool keep_empty = false,
            std::string position = {}) {
  std::vector<Expr> columns;
  for (const auto& c : rel.columns) columns.push_back(Col(c.physical));
  for (auto& list : lists) columns.push_back(std::move(list));
  rel.query = detail::QueryAccess::Unnest(rel.query.Select(std::move(columns)), std::move(names), keep_empty, std::move(position));
  for (auto& dependency : rel.keys) dependency.unique = false;  // rows repeat now
}
}  // namespace

BoundVal BindUnnestCall(PlannerState& st, const ExprAst& ast, const std::vector<ColumnRef>& cols, GroupEnv* group_env,
                        std::vector<WindowBinding>* windows) {
  const auto fn = detail::FoldAscii(ast.text);
  if (!st.unnest_calls) Fail(ast.pos, kPlaces);
  if (ast.args.size() != 1 || !ast.arg_names.empty() || ast.flag || ast.flag2 || ast.filter || !ast.order_flags.empty())
    Fail(ast.pos, fn + " takes one list and nothing else, as in unnest(tags)");
  auto& calls = *st.unnest_calls;
  // The same call twice is one column.
  auto found = std::ranges::find_if(calls, [&](const UnnestCall& c) { return AstStructurallyEqual(c.written, ast, &cols); });
  if (found == calls.end()) {
    const auto list = BindList(st, fn, ast.args[0], cols, group_env, windows);
    const auto physical = st.FreshCol("__un");
    // The elements of [NULL] or [?] have no type either. But a column cannot change that of a part of its values.
    auto element = ElementOf(list, Col(physical));
    element.whole = st.whole_parts;
    element.untyped_parts = nullptr;
    calls.push_back({ast, physical, list.expr.Alias(physical), std::move(element)});
    found = calls.end() - 1;
  }
  st.whole_parts &= found->element.whole;
  return found->element;
}

void ApplyUnnestCalls(Relation& rel, std::vector<UnnestCall> calls, DomainRows* rows) {
  if (calls.empty()) return;
  if (rows) rows->single = false;
  std::vector<Expr> lists;
  std::vector<std::string> names;
  for (auto& call : calls) {
    lists.push_back(std::move(call.list));
    names.push_back(call.physical);
  }
  Expand(rel, std::move(lists), std::move(names));
  for (const auto& call : calls)
    rel.columns.push_back({"", "", call.physical, detail::FoldAscii(call.physical), call.physical, call.element.type, true, true, false, call.element.whole});
}

bool IsUnnest(const TableRefAst& ref) { return ref.kind == TableRefKind::TableFunc && ref.name == "unnest"; }
std::string UnnestName(const TableRefAst& ref) { return ref.series.empty() ? "unnest" : ref.series; }

Relation PlanUnnest(PlannerState& st, const TableRefAst& ref, Relation left, bool keep_empty) {
  CheckTableFunctionSchema(st, ref);
  if (ref.func_args.size() != 1) Fail(ref.pos, "unnest in FROM takes one list");
  const auto& written = ref.func_args[0];
  RefuseHostCalls(st, written, "a table function");
  const ExprAst arg = ContainsSubquery(written) ? DecorrelateScalarSubqueries(st, left, written) : written;
  auto list = BindList(st, "unnest", arg, left.columns, nullptr, nullptr);

  // An alias also names the column. The name of the function still finds it, as a second name.
  const std::string function = UnnestName(ref);
  const std::string qualifier = ref.alias.empty() ? function : ref.alias;
  std::vector<std::string> names = ref.column_aliases;
  const size_t count = ref.with_ordinality ? 2 : 1;
  if (names.size() > count)
    Fail(ref.pos, "column alias list has " + std::to_string(names.size()) + " names, expected " + std::to_string(count));
  if (names.empty()) names.push_back(qualifier);
  if (names.size() < count) names.push_back("ordinality");

  const auto physical = st.FreshCol("__un");
  const auto position = ref.with_ordinality ? st.FreshCol("__un") : std::string();
  const auto element = list.type.value_field().type;
  const bool whole = list.whole;
  std::vector<Expr> lists;
  lists.push_back(std::move(list.expr).Alias(physical));
  Expand(left, std::move(lists), {physical}, keep_empty, position);
  const auto add = [&](const std::string& name, const std::string& column, const Type& type) {
    left.columns.push_back({qualifier, detail::FoldAscii(qualifier), name, detail::FoldAscii(name), column, type, true, false, false, whole});
  };
  add(names[0], physical, element);
  if (ref.column_aliases.empty() && detail::FoldAscii(names[0]) != function) {
    const auto second = st.FreshCol("__un");
    std::vector<Expr> columns;
    for (const auto& c : left.columns) columns.push_back(Col(c.physical));
    columns.push_back(Col(physical).Alias(second));
    if (ref.with_ordinality) columns.push_back(Col(position));
    left.query = left.query.Select(std::move(columns));
    add(function, second, element);
    left.columns.back().second_name = true;
  }
  if (ref.with_ordinality) add(names[1], position, Type::Int64);
  return left;
}

// Every row of `left` with the elements that meet the condition of the join, or once with nulls.
static Relation LeftJoinUnnest(PlannerState& st, const TableRefAst& join, const TableRefAst& unnest, Relation left) {
  // Number the rows of `left`, and join the elements that are left back to them. Both sides read the
  // same query, so that it runs once and a row has the same number on both.
  const auto row = st.FreshCol("__row"), key = st.FreshCol("__row");
  left.query = left.query.Window({}, {}, {RowNumber().Alias(row)});
  Relation all = left;
  all.columns.push_back({"", "", row, detail::FoldAscii(row), row, Type::Int64, false, true});
  all = PlanUnnest(st, unnest, std::move(all), false);
  auto condition = CoerceTo(st, BindExpr(st, *join.on, all.columns, nullptr, nullptr, Type::Boolean), Type::Boolean, join.on->pos);
  std::vector<Expr> matched{Col(row).Alias(key)}, columns;
  for (const auto& c : left.columns) columns.push_back(Col(c.physical));
  for (auto& c : all.columns) {
    if (c.hidden || std::ranges::find(left.columns, c.physical, &ColumnRef::physical) != left.columns.end()) continue;
    matched.push_back(Col(c.physical));
    columns.push_back(Col(c.physical));
    c.nullable = true;
    left.columns.push_back(c);
  }
  const auto elements = all.query.Filter(std::move(condition.expr)).Select(std::move(matched));
  left.query = left.query.Join(elements, {row}, {key}, JoinType::Left).Select(std::move(columns));
  for (auto& dependency : left.keys) dependency.unique = false;
  return left;
}

Relation PlanUnnestJoin(PlannerState& st, const TableRefAst& join, const TableRefAst& unnest, Relation left,
                        std::vector<ExprAst>& above) {
  const bool outer = join.join_type == JoinType::Left;
  const bool alone = join.right.get() == &unnest;
  if (outer && !alone) Fail(join.pos, "LEFT JOIN of a join that starts with unnest(...) is not supported", ErrorCode::NotImplemented);
  const bool always = !join.on || (join.on->kind == ExprKind::Boolean && join.on->flag);
  if (outer && !always) return LeftJoinUnnest(st, join, unnest, std::move(left));
  if (join.on && !outer)
    for (auto& p : Conjuncts(*join.on)) above.push_back(std::move(p));
  // As for any table before a comma, these names mean nothing in the joins behind it.
  const std::vector<ColumnRef> before = alone ? std::vector<ColumnRef>() : left.columns;
  Relation rel = PlanUnnest(st, unnest, std::move(left), outer);
  if (alone) return rel;
  // a, unnest(...) JOIN b is a, (unnest(...) JOIN b), but the rows are the same the other way round.
  for (size_t i = 0; i < before.size(); ++i) {
    rel.columns[i].folded_name.clear();
    rel.columns[i].folded_qualifier.clear();
  }
  {
    const OuterScope scope(st, before, "from a table before the comma; write CROSS JOIN instead of the comma");
    rel = PlanFromClause(st, WithFirstTable(*join.right, PlannedTable(std::move(rel), unnest.pos)).get());
  }
  const auto from_left = [&](const ColumnRef& c) {
    return std::ranges::find(before, c.physical, &ColumnRef::physical) != before.end();
  };
  for (auto& c : rel.columns) {
    if (!from_left(c)) continue;
    const auto& known = *std::ranges::find(before, c.physical, &ColumnRef::physical);
    c.folded_name = known.folded_name;
    c.folded_qualifier = known.folded_qualifier;
  }
  // A column that USING merged comes before the others of its join, but not before those of `a`.
  std::ranges::stable_partition(rel.columns, from_left);
  return rel;
}
}  // namespace quixote::sql
