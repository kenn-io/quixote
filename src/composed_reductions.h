// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <vector>
#include "expression.h"

namespace quixote::detail {
// A reduction can stand inside of another expression, as in sum(p * s) / sum(s). Then the reductions are computed first, each
// different one once, and a projection above them makes the values.
struct ComposedReductions {
  std::vector<Expr> reductions;  // With names that begin with `prefix`, which no other column has.
  std::vector<Expr> values;      // One for each expression. A reduction is the column at `first` plus its place among them.
  std::string prefix;
};
// `is_reduction` says which operators those are. `other` is called with the name of each column that stands outside of all of them.
// `taken` are names that the reductions cannot have.
ComposedReductions SplitReductions(const std::vector<Expr>& expressions, size_t first, bool (*is_reduction)(Op),
                                   const std::function<bool(const std::string&)>& taken, const std::function<void(const ExprNode&)>& other);

// Whether such an operator stands anywhere in an expression.
bool Contains(const ExprNode& node, bool (*is_reduction)(Op));
// Whether a reduction stands inside of one of these expressions that is none itself.
bool ComposesReductions(const std::vector<Expr>& expressions, bool (*is_reduction)(Op));

// BindGroupBy() for such expressions, or BindSelect() without `keys`.
BoundPlan BindComposedReductions(const BoundPlan& input, const std::vector<Expr>* keys, const std::vector<Expr>& expressions);
}  // namespace quixote::detail
