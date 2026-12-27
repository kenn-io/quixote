// SPDX-License-Identifier: MIT
#include "late_overflow.h"
#include "join.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include <algorithm>
#include <ranges>
#include <unordered_map>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

// Whether the stage computes its values for each row that passes its conditions, and does nothing else.
bool IsProjection(const BoundPlan& stage) {
  return !stage.aggregate && stage.distinct == BoundPlan::Distinct::None && !stage.ExtendsRows() && !stage.single_row &&
         !stage.row_limit && stage.order.empty() && !stage.emit_row_position;
}

// Whether the value is null for a row that a join adds with nulls in all columns.
bool IsNullOfNulls(const BoundExpr& e) {
  CheckStack();
  switch (e.op) {
    case Op::Column: return true;
    case Op::Add: case Op::Subtract: case Op::Multiply: return IsNullOfNulls(*e.left) || IsNullOfNulls(*e.right);
    case Op::Negate: case Op::Cast: return IsNullOfNulls(*e.left);
    default: return false;
  }
}

ExprPtr ColumnAt(const Field& field, size_t column) {
  return std::make_shared<const BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, column});
}

// The expression with others in the place of its columns.
ExprPtr Replace(const ExprPtr& expr, const std::vector<ExprPtr>& columns, bool nullable, ExprCopies& copies) {
  CheckStack();
  if (!expr) return {};
  if (expr->op == Op::Column) return columns[expr->column];
  if (const auto known = copies.find(expr.get()); known != copies.end()) return known->second;
  auto copy = std::make_shared<BoundExpr>(*expr);
  copy->nullable = copy->nullable || nullable;
  copy->left = Replace(expr->left, columns, nullable, copies);
  copy->right = Replace(expr->right, columns, nullable, copies);
  copy->otherwise = Replace(expr->otherwise, columns, nullable, copies);
  for (auto& field : copy->fields) field = Replace(field, columns, nullable, copies);
  copies.emplace(expr.get(), copy);
  return copy;
}

class Mover {
 public:
  JoinChild Run(const JoinChild& part) {
    CheckStack();
    if (!part.input->join && !part.input->set_op && !shared_.contains(part.input->shared.get())) return part;
    const auto [input, columns] = Rebuild(part.input);
    if (input == part.input) return part;
    return {input, columns.empty() ? part.plan : Above(part.plan, part.input->schema, columns)};
  }

  // The same for a part that several readers share. Each of them then computes what can overflow for itself. It has to
  // come before all of its readers.
  void RunShared(SharedProducer& part) {
    auto side = Take(Run({part.input, part.plan}), std::vector<bool>(part.plan->schema.fields.size()), 0, true, false);
    part.input = side.child.input;
    part.plan = side.child.plan;
    if (!side.moved.empty()) shared_.emplace(part.result.get(), std::move(side));
  }

 private:
  // An input in a new form, and what its columns are now as expressions over the new ones. None if they are the same.
  struct Rebuilt {
    TreePtr<Input> input;
    std::vector<ExprPtr> columns;
  };

  // One side of a join. A value that moves leaves a null, and the columns that it reads come after the others.
  struct Side {
    JoinChild child;
    std::vector<ExprPtr> moved;  // For each column that the side had: its value over the new columns, or null if it stays.
    size_t had = 0;
  };

  Rebuilt Rebuild(const TreePtr<Input>& input) {
    if (const auto known = done_.find(input.get()); known != done_.end()) return known->second.second;
    auto out = input->join ? RebuildJoin(input) : input->set_op ? RebuildSet(input) : RebuildShared(input);
    done_.emplace(input.get(), std::pair{input, out});  // Keeps the address in use.
    return out;
  }

  Rebuilt RebuildSet(const TreePtr<Input>& input) {
    const auto& plan = *input->set_op;
    auto left = Run(plan.left), right = Run(plan.right);
    if (left.input == plan.left.input && right.input == plan.right.input) return {input, {}};
    return {std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), plan.kind)), {}};
  }

  Rebuilt RebuildShared(const TreePtr<Input>& input) {
    const auto& side = shared_.at(input->shared.get());
    auto schema = input->schema;
    for (size_t c = 0; c < side.moved.size(); ++c) schema.fields[c].nullable |= side.moved[c] != nullptr;
    for (const auto& field : side.child.plan->schema.fields | std::views::drop(side.had)) schema.fields.push_back(field);
    auto columns = Columns(side, schema, 0, false);
    return {std::make_shared<Input>(std::move(schema), input->shared), std::move(columns)};
  }

  // What each column that the side had is now. The first of its columns has the number `first` in the schema.
  static std::vector<ExprPtr> Columns(const Side& side, const Schema& schema, size_t first, bool nulls) {
    std::vector<ExprPtr> places, columns;
    for (size_t c = 0; c < side.child.plan->schema.fields.size(); ++c) places.push_back(ColumnAt(schema.fields[first + c], first + c));
    ExprCopies copies;
    for (size_t c = 0; c < side.had; ++c)
      columns.push_back(!side.moved.empty() && side.moved[c] ? Replace(side.moved[c], places, nulls, copies) : places[c]);
    return columns;
  }

  Rebuilt RebuildJoin(const TreePtr<Input>& input) {
    const auto& join = *input->join;
    const auto type = join.type;
    const bool only_left = type == JoinType::LeftSemi || type == JoinType::LeftAnti;
    const bool only_right = type == JoinType::RightSemi || type == JoinType::RightAnti;
    auto new_left = Run(join.left), new_right = Run(join.right);
    const size_t left_columns = join.left.plan->schema.fields.size();
    std::vector<bool> stays(left_columns + join.right.plan->schema.fields.size());
    for (const auto key : join.left_keys) stays[key] = true;
    for (const auto key : join.right_keys) stays[left_columns + key] = true;
    if (join.filter)
      for (const auto& predicate : join.filter->predicates) VisitColumnRefs(*predicate, [&](size_t c) { stays[c] = true; });
    const bool plain = !join.asof && join.output_columns.empty();
    auto left = Take(std::move(new_left), stays, 0, plain && !only_right, type == JoinType::Right || type == JoinType::Full);
    auto right = Take(std::move(new_right), stays, left_columns, plain && !only_left, type == JoinType::Left || type == JoinType::Full);
    const bool moves = !left.moved.empty() || !right.moved.empty();
    if (!moves && left.child.input == join.left.input && right.child.input == join.right.input) return {input, {}};

    auto plan = std::make_shared<JoinPlan>(join);
    plan->left = left.child;
    plan->right = right.child;
    if (!moves) return {std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan))), {}};
    const auto& new_left_fields = left.child.plan->schema.fields;
    const size_t more = new_left_fields.size() - left_columns;
    const bool left_nulls = type == JoinType::Right || type == JoinType::Full, right_nulls = type == JoinType::Left || type == JoinType::Full;
    // The columns of both sides, where the new ones follow those of their side.
    const auto mark = [](Schema& schema, const Side& side, size_t first) {
      for (size_t c = 0; c < side.moved.size(); ++c) schema.fields[first + c].nullable |= side.moved[c] != nullptr;
    };
    const auto widen = [&](Schema both) {
      mark(both, left, 0);
      mark(both, right, left_columns);
      auto left_new = new_left_fields | std::views::drop(left_columns);
      for (size_t i = 0; i < more; ++i) {
        auto field = left_new[i];
        field.nullable = field.nullable || left_nulls;
        both.fields.insert(both.fields.begin() + static_cast<std::ptrdiff_t>(left_columns + i), std::move(field));
      }
      for (auto field : right.child.plan->schema.fields | std::views::drop(right.had)) {
        field.nullable = field.nullable || right_nulls;
        both.fields.push_back(std::move(field));
      }
      return both;
    };
    const auto append = [&](Schema one, const Side& side) {
      mark(one, side, 0);
      for (const auto& field : side.child.plan->schema.fields | std::views::drop(side.had)) one.fields.push_back(field);
      return one;
    };
    if (!join.combined.fields.empty()) plan->combined = widen(join.combined);
    if (join.filter) {
      auto filter = BindInput(plan->combined);
      for (const auto& predicate : join.filter->predicates)
        filter.predicates.push_back(RemapColumns(predicate, [&](size_t c) { return c < left_columns ? c : c + more; }));
      plan->filter = std::move(filter);
    }
    const auto grown = [&](const Schema& schema) {
      return only_left ? append(schema, left) : only_right ? append(schema, right) : widen(schema);
    };
    plan->schema = grown(join.schema);
    auto schema = grown(input->schema);

    std::vector<ExprPtr> columns;
    const auto add = [&](const Side& side, size_t first, bool nulls) {
      std::ranges::move(Columns(side, schema, first, nulls), std::back_inserter(columns));
    };
    if (!only_right) add(left, 0, left_nulls);
    if (!only_left) add(right, only_right ? 0 : new_left_fields.size(), right_nulls);
    return {std::make_shared<Input>(std::move(schema), std::shared_ptr<const JoinPlan>(std::move(plan))), std::move(columns)};
  }

  Side Take(JoinChild child, const std::vector<bool>& stays, size_t first, bool allowed, bool nulls) {
    const auto& stage = *child.plan;
    Side side{std::move(child), {}, stage.schema.fields.size()};
    if (!allowed || !IsProjection(stage)) return side;
    std::shared_ptr<BoundPlan> plan;
    for (size_t c = 0; c < side.had; ++c) {
      const auto& value = stage.values[c];
      if (stays[first + c] || !OnlyOverflows(*value) || value->type.is_nested() || (nulls && !IsNullOfNulls(*value))) continue;
      if (!plan) {
        plan = std::make_shared<BoundPlan>(stage);
        side.moved.resize(side.had);
      }
      side.moved[c] = RemapColumns(value, [&](const ExprPtr& column) {
        const auto same = [&](const auto& e) { return e->op == Op::Column && e->column == column->column; };
        const auto at = std::ranges::find_if(plan->values, same) - plan->values.begin();
        if (at == std::ssize(plan->values)) {
          plan->values.push_back(column);
          // No user can write such a name.
          plan->schema.fields.push_back({std::string("\0read", 5) + std::to_string(names_++), column->type, column->nullable, {}});
        }
        return static_cast<size_t>(at);
      });
      plan->values[c] = std::make_shared<const BoundExpr>(BoundExpr{Op::TypedNull, value->type, true});
      plan->schema.fields[c].nullable = true;
    }
    if (plan) side.child.plan = std::move(plan);
    return side;
  }

  // The plan of a reader, over the new columns of its input.
  static std::shared_ptr<const BoundPlan> Above(const std::shared_ptr<const BoundPlan>& plan, const Schema& schema, const std::vector<ExprPtr>& columns) {
    CheckStack();
    auto copy = std::make_shared<BoundPlan>(*plan);
    if (plan->upstream) {
      copy->upstream = Above(plan->upstream, schema, columns);
      return copy;
    }
    ExprCopies copies;
    for (auto& predicate : copy->predicates) predicate = Replace(predicate, columns, false, copies);
    if (IsProjection(*plan)) {
      for (auto& value : copy->values) value = Replace(value, columns, false, copies);
      return copy;
    }
    // Any other step reads its input by the numbers of columns, or is faster with columns than with expressions.
    auto below = std::make_shared<BoundPlan>();
    below->schema = schema;
    below->values = columns;
    below->predicates = std::move(copy->predicates);
    copy->predicates.clear();
    copy->upstream = std::move(below);
    return copy;
  }

  std::unordered_map<const Input*, std::pair<TreePtr<Input>, Rebuilt>> done_;
  std::unordered_map<const SharedResult*, Side> shared_;
  size_t names_ = 0;
};

// The rounds of a recursion can read a shared part, and nobody rewrites them here.
bool HasRecursion(const Input& input) {
  CheckStack();
  if (input.join) return HasRecursion(*input.join->left.input) || HasRecursion(*input.join->right.input);
  if (input.set_op) return HasRecursion(*input.set_op->left.input) || HasRecursion(*input.set_op->right.input);
  return input.iterate != nullptr;
}
}  // namespace

void ComputeOverflowsAboveJoins(JoinChild& root, std::vector<SharedProducer>& producers) {
  if (!root.input->join && !root.input->set_op && producers.empty()) return;
  if (HasRecursion(*root.input) || std::ranges::any_of(producers, [](const auto& part) { return HasRecursion(*part.input); })) return;
  Mover mover;
  for (auto& producer : producers) mover.RunShared(producer);
  root = mover.Run(root);
}
}  // namespace quixote::detail
