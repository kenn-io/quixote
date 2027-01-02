// SPDX-License-Identifier: MIT
#pragma once
#include <set>
#include <vector>

#include "expression.h"
#include "sql/planner_internal.h"

namespace quixote::sql {

// Checks whether a bound boolean Expr is guaranteed non-throwing on `cols`. An integer overflow does not count if
// `overflow` says that it may stay hidden: then the answer only decides in which order rows meet conditions, and a
// condition on several tables leaves the planner as free as one that cannot fail.
bool IsNonThrowingBound(const std::vector<ColumnRef>& cols, const Expr& expr,
                        detail::Overflow overflow = detail::Overflow::Fails);
// Whether the expression makes a new text for each row, as substring and trim do.
bool ComputesText(const std::vector<ColumnRef>& cols, const Expr& expr);

// Checks whether a bound scalar Expr (of any type) is guaranteed non-throwing on `cols`.
bool IsNonThrowingScalarBound(const std::vector<ColumnRef>& cols, const Expr& expr,
                              detail::Overflow overflow = detail::Overflow::Fails);

// The two sides of an ordinary equality as the keys of a join, where one that overflows has no partner. See ExprAccess::LookUpKey.
std::pair<Expr, Expr> LookUpKeys(const std::vector<ColumnRef>& left_cols, Expr left, const std::vector<ColumnRef>& right_cols, Expr right);

// True if appending a filter onto `query` cannot discard rows ahead of any potentially
// throwing computation in `query`'s top stage (BindFilter merges predicates before values).
bool CanSafelyPushFilterOntoLeaf(const Query& query);

// Whether anything that a query computes can fail, apart from an integer that overflows: that is no error if nobody needs the result.
// What is not known here counts as if it could.
bool CanFailInside(const Query& query);

// Swap left/right join orientation while preserving query semantics.
JoinType FlipJoinType(JoinType type);
// Whether a join should keep `left` in memory and read `right`, because it is smaller. `both` has the columns of the condition, if there is one.
// A condition that can fail does not prevent that: both orders test it on the same pairs, those with equal keys. But a semi or anti join stops at
// the first match. And the keys of the side in memory drop rows of the other one, maybe before an integer overflows there. So that this error does
// not come back, the order stays as written if `left` has any such calculation.
bool KeepLeft(const PlannerState& st, const Query& left, const Query& right, JoinType type,
              const std::vector<ColumnRef>& both = {}, const std::optional<Expr>& condition = {});

struct MultiLeafPred {
  ExprAst ast;
  std::set<size_t> deps;
  bool synthetic_key_only = false;  // extracted from OR disjunction (must keep original OR too)
  bool consumed = false;
  std::set<size_t> lhs_deps;
  std::set<size_t> rhs_deps;
};

// What the conditions over several tables allow for an inner join of `leaves`: nothing that could bring an error which the written order does
// not have, only filters taken from an OR, as one of them can fail, or also another order of the joins.
enum class JoinFreedom { None, Filters, All };
// `with_subqueries` are the other conditions, as `x * 2 IN (SELECT ...)` can also filter a table before it is joined.
JoinFreedom FreedomOf(PlannerState& st, const std::vector<MultiLeafPred>& multi, const std::vector<ExprAst>& with_subqueries,
                      const std::vector<Relation>& leaves);

struct OrLeafFilters {
  std::vector<ExprAst> filters;
};

// Given a multi-leaf top-level OR disjunction, extract sound non-throwing single-leaf
// filters (common conjuncts factored out + per-arm leaf disjunction) for each leaf.
// The caller must keep the original OR predicate as a residual filter.
std::vector<OrLeafFilters> ExtractOrLeafFilters(PlannerState& st,
                                                const ExprAst& or_pred,
                                                const std::vector<Relation>& leaves);

// Puts keys in the place of `a IS NOT DISTINCT FROM b` where no ordinary equalities connect the two inputs; see KeysWithNulls.
void JoinByKeysWithNulls(std::vector<MultiLeafPred>& conditions, const std::vector<Relation>& leaves);

// Cost-based DPccp join ordering (N <= 12) with equivalence-class transitive closure
// and greedy fallback (N > 12). When `preserve_from_order` is true (e.g. a multi-leaf
// predicate can throw), keeps original FROM-clause connected left-deep order.
Relation OrderAndExecuteInnerJoins(PlannerState& st,
                                   std::vector<Relation> leaves,
                                   std::vector<MultiLeafPred> multi,
                                   std::vector<ExprAst>& leftover_preds,
                                   bool preserve_from_order = false);

}  // namespace quixote::sql
