// SPDX-License-Identifier: MIT
// Conditions on the columns of a LATERAL subquery, moved into its WHERE. In
//
//   FROM t, LATERAL (SELECT u.a, u.b FROM u WHERE u.a < t.a) l WHERE l.b = 2
//
// the subquery is planned for the distinct values of t.a, and its rows are then joined back to t. Without an equality it
// makes all pairs of these values with u. With `u.b = 2` in its own WHERE, few rows of u are left to pair.
//
// A condition moves only if this cannot change the answer: it reads nothing but plain columns of the tables in the
// subquery, cannot fail, and the subquery neither counts nor picks its rows. A condition that also reads `t` stays above.
// It would make the subquery read more columns of t, which can have far more distinct values.
#include <algorithm>
#include <utility>

#include "expression.h"
#include "query.h"
#include "sql/join_order.h"
#include "sql/planner_internal.h"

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

// An output of a subquery: its name, and for a plain column of the tables in the subquery also how WHERE names it.
struct Output {
  ColumnRef column;
  std::vector<ExprAst> inside;  // for each SELECT of a set operation, from left to right; empty if no condition can go there
};

std::optional<std::vector<Output>> OutputsOf(PlannerState& st, const std::shared_ptr<QueryAst>& query, const std::vector<ColumnRef>& outer) {
  detail::CheckStack(query->nesting);
  if (query->limit || query->offset) return std::nullopt;
  std::vector<Output> out;
  if (const auto* op = std::get_if<SetOpAst>(&query->body)) {
    if (op->by_name || !query->ctes.empty()) return std::nullopt;
    auto left = OutputsOf(st, op->left, outer);
    if (!left) return std::nullopt;
    const auto right = OutputsOf(st, op->right, outer);
    if (!right || left->size() != right->size()) return std::nullopt;
    for (size_t i = 0; i < left->size(); ++i) {
      auto& l = (*left)[i];
      const auto& r = (*right)[i];
      // `//` keeps the fraction for a declared DECIMAL, and not for a whole number that needs one.
      const bool both = !l.inside.empty() && !r.inside.empty() && l.column.type == r.column.type && l.column.whole == r.column.whole &&
                        (op->kind == SetOpKind::UnionAll || EqualValuesAreTheSame(l.column.type));
      if (both) l.inside.insert(l.inside.end(), r.inside.begin(), r.inside.end());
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
  const auto items = ExpandSelectStars(sel->items, *from);
  for (size_t i = 0; i < items.size(); ++i) {
    const auto& item = items[i];
    if (ContainsWindow(item.expr) || (!grouped && ContainsAggregate(item.expr))) return std::nullopt;
    Output output;
    output.column.name = OutputName(item, *from);
    if (const auto* column = ColumnOf(*from, item.expr)) {
      output.column.type = column->type;
      output.column.nullable = column->nullable;
      output.column.whole = column->whole;
      // Below GROUP BY, a plain column has one value for each group, so it does not matter whether rows or groups are tested.
      if ((!grouped && !sel->distinct) || EqualValuesAreTheSame(column->type))
        if (auto name = NameOf(*from, *column)) output.inside.push_back(std::move(*name));
    }
    out.push_back(std::move(output));
  }
  return out;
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
    for (auto condition : conditions) {
      ForEachColumn(condition, [&](ExprAst& c) {
        const auto pos = c.pos;
        c = outputs[std::stoul(c.physical)].inside[select];
        c.pos = pos;
      });
      terms.push_back(std::move(condition));
    }
    sel.where = CombineTerms("and", std::move(terms));
    ++select;
  }
  SetNesting(*out);
  auto facts = st.FactsOf(query);  // FROM is the same
  st.FactsOf(out) = std::move(facts);
  return out;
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
      const auto bound = CoerceTo(st, BindExpr(st, numbered, columns, nullptr, nullptr, Type::Boolean), Type::Boolean, condition.pos);
      if (!IsNonThrowingBound(columns, bound.expr)) continue;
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
