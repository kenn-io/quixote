// SPDX-License-Identifier: MIT
#include "composed_reductions.h"
#include <algorithm>
#include <array>
#include <span>
#include <utility>
#include "plan_work.h"
#include "stack_guard.h"

namespace quixote::detail {
namespace {
const ExprNode& WithoutNames(const ExprNode& node) {
  const auto* inner = &node;
  while (inner->op == Op::Alias) inner = inner->left.get();
  return *inner;
}

// Whether two expressions say the same, wherever they stand in a text.
bool SameExpression(const ExprNode& a, const ExprNode& b) {
  CheckStack();
  ChargePlanWork();
  const auto same = [](const TreePtr<const ExprNode>& x, const TreePtr<const ExprNode>& y) {
    return x == y || (x && y && SameExpression(*x, *y));
  };
  return a.op == b.op && a.name == b.name && a.value == b.value && a.type == b.type && a.decimal == b.decimal && a.length == b.length &&
         a.host == b.host && a.fields.size() == b.fields.size() &&
         (a.membership == b.membership || (a.membership && b.membership && *a.membership == *b.membership)) &&
         same(a.left, b.left) && same(a.right, b.right) && same(a.otherwise, b.otherwise) &&
         std::ranges::equal(a.fields, b.fields, [&](const auto& x, const auto& y) { return x.first == y.first && same(x.second, y.second); });
}

}  // namespace

bool Contains(const ExprNode& node, bool (*is_reduction)(Op)) {
  CheckStack();
  ChargePlanWork();
  if (is_reduction(node.op)) return true;
  for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
    if (child && Contains(*child, is_reduction)) return true;
  return std::ranges::any_of(node.fields, [&](const auto& field) { return Contains(*field.second, is_reduction); });
}

bool ComposesReductions(const std::vector<Expr>& expressions, bool (*is_reduction)(Op)) {
  return std::ranges::any_of(expressions, [&](const Expr& e) {
    const auto& node = WithoutNames(ExprAccess::Get(e));
    return !is_reduction(node.op) && Contains(node, is_reduction);
  });
}

ComposedReductions SplitReductions(const std::vector<Expr>& expressions, size_t first, bool (*is_reduction)(Op),
                                   const std::function<bool(const std::string&)>& taken, const std::function<void(const ExprNode&)>& other) {
  ComposedReductions result;
  result.prefix = "__reduction";
  while (taken(result.prefix)) result.prefix += '_';
  std::vector<const ExprNode*> known;
  const auto split = [&](const auto& self, const TreePtr<const ExprNode>& node) -> TreePtr<const ExprNode> {
    CheckStack();
    ChargePlanWork();
    if (is_reduction(node->op)) {
      size_t at = 0;
      while (at < known.size() && !SameExpression(*known[at], *node)) ++at;
      if (at == known.size()) {
        known.push_back(node.get());
        result.reductions.push_back(ExprAccess::Share(node).Alias(result.prefix + std::to_string(at)));
      }
      return ExprAccess::Node(ExprAccess::ColumnAt(first + at));
    }
    if (node->op == Op::Column) other(*node);
    auto made = *node;
    bool changed = false;
    const auto replace = [&](TreePtr<const ExprNode>& child) {
      if (!child) return;
      auto part = self(self, child);
      changed |= part != child;
      child = std::move(part);
    };
    replace(made.left);
    replace(made.right);
    replace(made.otherwise);
    for (auto& [name, field] : made.fields) replace(field);
    if (!changed) return node;
    return std::make_shared<const ExprNode>(std::move(made));
  };
  for (const auto& expression : expressions) result.values.push_back(ExprAccess::Share(split(split, ExprAccess::Node(expression))));
  return result;
}

BoundPlan BindComposedReductions(const BoundPlan& input, const std::vector<Expr>* keys, const std::vector<Expr>& expressions) {
  if (!std::ranges::all_of(expressions, [](const Expr& e) { return Contains(ExprAccess::Get(e), IsReduction); }))
    throw EngineError(ErrorCode::Invalid, keys ? "grouped values must be reductions" : "cannot mix reductions and row expressions in select");
  const size_t first = keys ? keys->size() : 0;
  std::vector<const ExprNode*> columns;  // outside of all reductions
  const auto taken = [&](const std::string& prefix) {
    const auto has = [&](const Expr& e) { return ExprAccess::Get(e).name.starts_with(prefix); };
    // A key without an alias can have the name of a column, too: a cast to the type that it has already.
    return std::ranges::any_of(input.schema.fields, [&](const Field& f) { return f.name.starts_with(prefix); }) ||
           std::ranges::any_of(expressions, has) || (keys && std::ranges::any_of(*keys, has));
  };
  const auto parts = SplitReductions(expressions, first, IsReduction, taken, [&](const ExprNode& column) { columns.push_back(&column); });
  const auto reduced = keys ? BindGroupBy(input, *keys, parts.reductions) : BindSelect(input, parts.reductions);
  const auto names = std::span(reduced.schema.fields).first(first);
  for (const auto* column : columns) {
    if (!keys) throw EngineError(ErrorCode::Invalid, "cannot mix reductions and row expressions in select");
    if (column->value || std::ranges::find(names, column->name, &Field::name) == names.end())
      throw EngineError(ErrorCode::Invalid, "'" + column->name + "' is neither a key of the grouping nor inside of an aggregate");
  }
  auto above = BindInput(reduced.schema);
  above.upstream = std::make_shared<BoundPlan>(reduced);
  // An expression without a name of its own is called by what it says.
  if (std::ranges::any_of(expressions, [](const Expr& e) { return ExprAccess::Get(e).op != Op::Alias; }))
    for (size_t i = 0; i < parts.reductions.size(); ++i)
      above.schema.fields[first + i].name =
          BindSelect(input, {ExprAccess::Share(ExprAccess::Get(parts.reductions[i]).left)}).schema.fields.front().name;
  above.hidden = parts.reductions.size();
  std::vector<Expr> outputs;
  for (size_t i = 0; i < first; ++i) outputs.push_back(ExprAccess::ColumnAt(i));
  outputs.insert(outputs.end(), parts.values.begin(), parts.values.end());
  return BindSelect(above, outputs);
}
}  // namespace quixote::detail
