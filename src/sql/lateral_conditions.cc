// SPDX-License-Identifier: MIT
// Conditions on the columns of a LATERAL subquery, moved into its WHERE. In
//
//   FROM t, LATERAL (SELECT u.a, u.b FROM u WHERE u.a < t.a) l WHERE l.b = 2
//
// the subquery is planned for the distinct values of t.a, and its rows are then joined back to t. Without an equality it
// makes all pairs of these values with u. With `u.b = 2` in its own WHERE, few rows of u are left to pair.
//
// A condition moves only if this cannot change the answer: it cannot fail, the subquery neither counts nor picks its rows, and
// each output that it reads is a constant, a column of the tables in the subquery, or one of `t`. A condition that reads `t`
// itself stays above. It would make the subquery read more columns of t, which can have far more distinct values. One on a
// calculation stays above, too. The subquery would do it for each row of its table, and can have an equality with `t` or a
// range that leaves few of them. That took up to eleven times as long.
#include <algorithm>
#include <utility>

#include "expression.h"
#include "query.h"
#include "sql/join_order.h"
#include "sql/planner_internal.h"
#include "sql/rewrite.h"

namespace quixote::sql {
namespace {

// The columns of FROM, if they do not read the outer query, which has the columns `outer`.
const std::vector<ColumnRef>* FromOf(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer) {
  auto& facts = st.FactsOf(query);
  if (facts.parts_read_outer == true) return nullptr;
  if (!facts.from) {
    OuterScope scope(st, outer, *query, true);
    const CteScope ctes = scope.PlanCtes(*query);
    auto planned = scope.PlanFromAlone(query);
    if (!planned) return nullptr;
    facts.from = std::move(planned->columns);
  }
  return &*facts.from;
}

// A name for `column` in the WHERE of a query with the tables `from`. None if it has no name of its own.
std::optional<ExprAst> NameOf(const std::vector<ColumnRef>& from, const ColumnRef& column) {
  const auto* found = ResolveColumn(from, column.qualifier, column.name, {}, true);
  if (!found || found->physical != column.physical || column.unreadable || column.untyped_null || !column.untyped_params.empty()) return std::nullopt;
  ExprAst out;
  out.kind = ExprKind::Column;
  out.qualifier = column.qualifier;
  out.text = column.name;
  return out;
}

const ColumnRef* ColumnOf(const std::vector<ColumnRef>& from, const ExprAst& ast) {
  if (ast.kind != ExprKind::Column) return nullptr;
  if (ast.physical.empty()) return ResolveColumn(from, ast.qualifier, ast.text, ast.pos, true);
  const auto found = std::ranges::find(from, ast.physical, &ColumnRef::physical);
  return found == from.end() ? nullptr : &*found;
}

// Values that are equal and still differ, such as 0.0 and -0.0. A condition can tell them apart, so it must not choose
// which of them stands for the others.
bool EqualValuesAreTheSame(const Type& type) {
  return !type.is_nested() && type.id() != TypeId::Float32 && type.id() != TypeId::Float64;
}

// What WHERE writes for an output of its SELECT: the name of a column, or a constant.
struct Inside {
  ExprAst expr;
  bool constant = false;
};

struct Output {
  ColumnRef column;
  std::vector<Inside> inside;  // for each SELECT of a set operation, from left to right; empty if no condition can go there
};

// A CAST declares the type. For a DECIMAL without a fraction, `//` can tell that from a very large whole number.
bool CastKeepsTheValue(const Type& type) {
  return !type.is_nested() && (type.id() != TypeId::Decimal128 || type.scale() != 0);
}

// Sets the type of an output and what WHERE writes for it, if a condition on it can go there. `item` stands for it in a SELECT.
void WriteInside(PlannerState& st, Output& output, const ExprAst& item, const std::vector<ColumnRef>& from, const std::vector<ColumnRef>& outer) {
  auto& column = output.column;
  if (IsStandaloneExpr(item)) {
    try {
      const auto value = BindExpr(st, item, {});
      column.type = value.type;
      column.whole = value.whole;
      column.untyped_null = value.is_untyped_null && IsPureUntypedNullExpr(value.expr);
    } catch (const EngineError&) {  // comes again when the subquery is planned
      return;
    }
    // A constant takes the type of what it meets, and the column of a subquery does not.
    if (column.untyped_null) output.inside.push_back({item, true});
    else if (CastKeepsTheValue(column.type)) output.inside.push_back({CastTo(item, column.type, item.pos), true});
    return;
  }
  const auto* source = ColumnOf(from, item);
  std::optional<ExprAst> name;
  if (source) {
    name = NameOf(from, *source);
  } else if (item.kind == ExprKind::Column && item.physical.empty() && !ScopeHas(from, item)) {
    source = ResolveColumn(outer, item.qualifier, item.text, item.pos, true);
    // Without a table, the name could be that of an output. With one, it could be a field of a struct.
    if (source && !source->qualifier.empty()) name = NameOf(outer, *source);
    if (name && ScopeHas(from, *name)) name.reset();
  }
  if (!name) return;
  column.type = source->type;
  column.nullable = source->nullable;
  column.whole = source->whole;
  output.inside.push_back({std::move(*name)});
}

// A bare NULL in one part of a set operation has the type of the other part.
void TypeNull(Output& null, const Output& other) {
  if (!null.column.untyped_null || other.column.untyped_null) return;
  if (!CastKeepsTheValue(other.column.type)) null.inside.clear();
  for (auto& i : null.inside) i.expr = CastTo(std::move(i.expr), other.column.type, i.expr.pos);
  null.column.type = other.column.type;
  null.column.whole = other.column.whole;
  null.column.untyped_null = false;
}

std::optional<std::vector<Output>> OutputsOf(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer) {
  detail::CheckStack(query->nesting);
  if (query->limit || query->offset) return std::nullopt;
  std::vector<Output> out;
  if (const auto* op = std::get_if<SetOpAst>(&query->body)) {
    if (op->by_name || !query->ctes.empty()) return std::nullopt;
    auto left = OutputsOf(st, op->left, outer);
    if (!left) return std::nullopt;
    auto right = OutputsOf(st, op->right, outer);
    if (!right || left->size() != right->size()) return std::nullopt;
    for (size_t i = 0; i < left->size(); ++i) {
      auto& l = (*left)[i];
      auto& r = (*right)[i];
      TypeNull(l, r);
      TypeNull(r, l);
      // `//` keeps the fraction for a declared DECIMAL, and not for a whole number that needs one.
      const bool both = !l.inside.empty() && !r.inside.empty() && l.column.type == r.column.type &&
                        IsWhole(l.column.type, l.column.whole) == IsWhole(r.column.type, r.column.whole) &&
                        (op->kind == SetOpKind::UnionAll || EqualValuesAreTheSame(l.column.type));
      if (both) std::ranges::move(r.inside, std::back_inserter(l.inside));
      else l.inside.clear();
      l.column.nullable = l.column.nullable || r.column.nullable;
    }
    return left;
  }
  const auto* sel = std::get_if<SelectAst>(&query->body);
  if (!sel || !sel->from || sel->qualify || !sel->distinct_on.empty() || !sel->grouping_sets.empty() || !sel->windows.empty() ||
      ContainsUnnest(*sel, query->order_by)) {
    return std::nullopt;
  }
  const bool grouped = !sel->group_by.empty() || sel->group_by_all;
  // Without GROUP BY, an aggregate makes one group of all rows. HAVING does it, too.
  if (!grouped && sel->having) return std::nullopt;
  for (const auto& o : query->order_by)
    if (ContainsWindow(o.expr) || (!grouped && ContainsAggregate(o.expr))) return std::nullopt;
  const auto* from = FromOf(st, query, outer);
  if (!from) return std::nullopt;
  auto items = ExpandSelectStars(sel->items, *from);
  for (const auto& item : items) {
    if (ContainsWindow(item.expr) || (!grouped && ContainsAggregate(item.expr))) return std::nullopt;
    out.emplace_back().column.name = OutputName(item, *from);
  }
  ResolveItemAliases(items, *from);
  // GROUP BY ALL without a column to group by makes one group of all rows, and of no rows too.
  if (grouped && sel->group_by.empty() && std::ranges::none_of(items, [&](const auto& item) { return ColumnOf(*from, item.expr) != nullptr; })) return std::nullopt;
  for (size_t i = 0; i < items.size(); ++i) {
    WriteInside(st, out[i], items[i].expr, *from, outer);
    // Below GROUP BY, a plain column has one value for each group, so it does not matter whether rows or groups are tested.
    if ((grouped || sel->distinct) && !EqualValuesAreTheSame(out[i].column.type)) out[i].inside.clear();
  }
  return out;
}

// Puts what the WHERE of a SELECT writes for an output in the place of each number of one in `ast`.
void WriteOutputs(ExprAst& ast, const std::vector<Output>& outputs, size_t select, bool only_constants) {
  detail::CheckStack(ast.nesting);
  if (ast.kind == ExprKind::Column) {
    const auto& inside = outputs[std::stoul(ast.physical)].inside[select];
    if (only_constants && !inside.constant) return;
    const auto pos = ast.pos;
    ast = ExprAst(inside.expr);
    ast.pos = pos;
    return;
  }
  uint32_t depth = 0;
  for (auto& a : ast.args) {
    WriteOutputs(a, outputs, select, only_constants);
    depth = std::max(depth, a.ast_depth);
  }
  ast.ast_depth = std::max(ast.ast_depth, depth + 1);
  SetNesting(ast);
}

// The same query with `conditions` in the WHERE of each SELECT. They name the outputs by their numbers.
std::shared_ptr<QueryAst> WithConditions(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ExprAst>& conditions,
                                         const std::vector<Output>& outputs, size_t& select) {
  auto out = std::make_shared<QueryAst>(*query);
  if (auto* op = std::get_if<SetOpAst>(&out->body)) {
    op->left = WithConditions(st, op->left, conditions, outputs, select);
    op->right = WithConditions(st, op->right, conditions, outputs, select);
  } else {
    auto& sel = std::get<SelectAst>(out->body);
    std::vector<ExprAst> terms;
    if (sel.where) terms.push_back(std::move(*sel.where));
    for (const auto& condition : conditions) WriteOutputs(terms.emplace_back(condition), outputs, select, false);
    sel.where = CombineTerms("and", std::move(terms));
    ++select;
  }
  SetNesting(*out);
  auto facts = st.FactsOf(query);  // FROM is the same
  st.FactsOf(out) = std::move(facts);
  return out;
}

bool CannotFail(PlannerState& st, const std::vector<ColumnRef>& columns, const ExprAst& condition) {
  const auto bound = CoerceTo(st, BindExpr(st, condition, columns, nullptr, nullptr, Type::Boolean), Type::Boolean, condition.pos);
  return IsNonThrowingBound(columns, bound.expr);
}

}  // namespace

LateralConditions MoveConditionsInto(PlannerState& st, const TableRefAst& lateral, const std::vector<ColumnRef>& left, const WhereConjuncts& where) {
  LateralConditions out{lateral.subquery, {}};
  if (st.inferred_params) return out;  // binding records the types of parameters
  const auto outputs = OutputsOf(st, lateral.subquery, left);
  if (!outputs || std::ranges::none_of(*outputs, [](const auto& o) { return !o.inside.empty(); })) return out;
  auto columns = left;
  for (size_t i = 0; i < outputs->size(); ++i) {
    auto c = (*outputs)[i].column;
    c.qualifier = lateral.alias;
    c.folded_qualifier = detail::FoldAscii(c.qualifier);
    if (i < lateral.column_aliases.size()) c.name = lateral.column_aliases[i];
    c.folded_name = detail::FoldAscii(c.name);
    c.physical = std::to_string(i);
    columns.push_back(std::move(c));
  }
  std::vector<ExprAst> inside;
  for (const auto& condition : where(columns)) {
    if (ContainsSubquery(condition)) continue;
    std::vector<size_t> reads;
    bool all = true;
    ExprAst numbered = condition;
    ForEachColumn(numbered, [&](ExprAst& c) {
      const auto* column = c.physical.empty() ? ResolveColumn(columns, c.qualifier, c.text, c.pos, true) : nullptr;
      const auto place = column ? static_cast<size_t>(column - columns.data()) : 0;
      if (!column || place < left.size() || (*outputs)[place - left.size()].inside.empty()) {
        all = false;
        return;
      }
      reads.push_back(place - left.size());
      c.physical = column->physical;
    });
    if (!all || reads.empty()) continue;
    try {
      bool safe = CannotFail(st, columns, numbered);
      // Also with the constants in it. A part of a long text is there for each row then.
      const auto& written = (*outputs)[reads.front()].inside;
      for (size_t i = 0; safe && i < written.size(); ++i) {
        if (std::ranges::none_of(reads, [&](size_t output) { return (*outputs)[output].inside[i].constant; })) continue;
        ExprAst with_constants = numbered;
        WriteOutputs(with_constants, *outputs, i, true);
        safe = CannotFail(st, columns, with_constants);
      }
      if (!safe) continue;
    } catch (const EngineError&) {  // comes again above the join
      continue;
    }
    inside.push_back(std::move(numbered));
    out.moved.push_back({condition, std::move(reads)});
  }
  if (inside.empty()) return out;
  size_t select = 0;
  out.subquery = WithConditions(st, lateral.subquery, inside, *outputs, select);
  return out;
}

}  // namespace quixote::sql
