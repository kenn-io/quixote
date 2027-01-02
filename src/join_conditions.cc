// SPDX-License-Identifier: MIT
#include "join_conditions.h"
#include "iterate.h"
#include "join.h"
#include "kernels.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include <algorithm>
#include <memory_resource>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;
using Exprs = JoinConditions::Exprs;

// Whether only rows of one side come out.
bool OneSided(JoinType type) {
  return type == JoinType::LeftSemi || type == JoinType::LeftAnti || type == JoinType::RightSemi || type == JoinType::RightAnti;
}

void AddConjuncts(const ExprPtr& expr, Exprs& out) {
  CheckStack();
  if (expr->op != Op::And) return out.push_back(expr);
  AddConjuncts(expr->left, out);
  AddConjuncts(expr->right, out);
}

// Whether a condition that reads no column and cannot fail is true.
bool Holds(const ExprPtr& condition) {
  BoundPlan test;
  test.predicates.push_back(condition);
  std::pmr::monotonic_buffer_resource memory;
  KernelScratch scratch(&memory);
  std::pmr::vector<uint32_t> selection(&memory);
  return SelectRows(scratch, test, {}, 0, 1, selection, nullptr).size() == 1;
}

// Whether the stage only drops rows and computes columns of each row that is left.
bool IsPlain(const BoundPlan& stage) {
  return !stage.aggregate && !stage.ExtendsRows() && !stage.single_row && !stage.row_limit && !stage.emit_row_position && stage.order.empty() &&
         stage.distinct == BoundPlan::Distinct::None;
}

// Whether a side may get a condition at all. A plain stage takes it itself, as its filter or in its key: the join hands its keys down to a
// scan through one stage, but not through another one behind it. So whatever the stage computes comes after the condition then, or only for
// the rows that pass, and a column that nobody reads goes. Nothing of that may fail, or the error would go along. Only an integer that
// overflows may, like everywhere. What another stage computes is there before the condition.
bool TakesCondition(const BoundPlan& stage) {
  const auto safe = [](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::AllMayHide); };
  return !IsPlain(stage) || (std::ranges::all_of(stage.values, safe) && std::ranges::all_of(stage.predicates, safe));
}

// Whether the conditions read no column that the stage computes. It would compute it twice.
bool ReadStored(const BoundPlan& stage, const Exprs& conditions) {
  bool stored = true;
  for (const auto& condition : conditions)
    VisitColumnRefs(*condition, [&](size_t c) { stored = stored && (stage.values[c]->op == Op::Column || stage.values[c]->op == Op::Literal); });
  return stored;
}

// The last stage of a side, or a new one behind it, and how it computes the columns that it gives.
struct LastStage {
  LastStage(const JoinChild& side, bool behind) {
    if (!behind) {
      plan = std::make_shared<BoundPlan>(*side.plan);
    } else {
      plan = std::make_shared<BoundPlan>(BindInput(side.plan->schema));
      plan->upstream = side.plan;
    }
    columns = plan->values;
  }
  ExprPtr Over(const ExprPtr& expr) {
    ExprCopies copies;
    return ReplaceColumns(expr, columns, false, copies);
  }
  std::shared_ptr<BoundPlan> plan;
  Exprs columns;
};

JoinChild WithFilter(const JoinChild& side, const Exprs& conditions) {
  if (conditions.empty()) return side;
  LastStage last(side, !IsPlain(*side.plan));
  for (const auto& condition : conditions) last.plan->predicates.push_back(last.Over(condition));
  return {side.input, std::move(last.plan)};
}

std::string UnusedName(const Schema& a, const Schema& b) {
  std::string name = "__key";
  const auto used = [&](const Schema& schema) { return std::ranges::find(schema.fields, name, &Field::name) != schema.fields.end(); };
  while (used(a) || used(b)) name += '_';
  return name;
}

// The key that is best to compute once more: a number, and a text only if there is nothing else.
size_t KeyFor(const Schema& schema, const std::vector<size_t>& keys) {
  const auto cost = [&](size_t column) {
    const auto& type = schema.fields[column].type;
    return type.has_byte_offsets() ? 3 : type.id() == TypeId::Decimal128 ? 2 : type.is_floating() ? 1 : 0;
  };
  return static_cast<size_t>(std::ranges::min_element(keys, {}, cost) - keys.begin());
}

// Gives the join a new key in place of one of `left` or right.
void ChangeKey(JoinPlan& join, bool left, const Exprs& conditions) {
  auto& side = left ? join.left : join.right;
  auto& keys = left ? join.left_keys : join.right_keys;
  auto& key = keys[KeyFor(side.plan->schema, keys)];
  const size_t old_left = join.left.plan->schema.fields.size(), added = side.plan->schema.fields.size();
  const Field field{UnusedName(join.combined, side.plan->schema), side.plan->schema.fields[key].type, true, {}};
  LastStage last(side, !IsPlain(*side.plan) || !ReadStored(*side.plan, conditions));
  auto chosen = std::make_shared<BoundExpr>(BoundExpr{Op::IfElse, field.type, true});
  chosen->left = last.Over(AllOf(conditions));
  chosen->right = last.columns[key];
  chosen->otherwise = std::make_shared<BoundExpr>(BoundExpr{Op::TypedNull, field.type, true});
  last.plan->values.push_back(std::move(chosen));
  last.plan->schema.fields.push_back(field);
  side.plan = std::move(last.plan);
  key = added;
  if (!left) {
    join.combined.fields.push_back(field);
    return;
  }
  join.combined.fields.insert(join.combined.fields.begin() + static_cast<std::ptrdiff_t>(old_left), field);
  if (OneSided(join.type)) return;
  // The right columns have moved, and the new one does not come out.
  if (join.output_columns.empty())
    for (size_t c = 0; c < join.schema.fields.size(); ++c) join.output_columns.push_back(c);
  for (auto& c : join.output_columns) c += c >= old_left;
}

void SetPairs(JoinPlan& join, const Exprs& pairs, size_t old_left) {
  const size_t moved = join.left.plan->schema.fields.size() - old_left;
  if (pairs.empty()) {
    join.filter.reset();
    if (OneSided(join.type)) join.combined = {};  // As for one that never had a condition.
    return;
  }
  auto filter = BindInput(join.combined);
  for (const auto& condition : pairs) filter.predicates.push_back(RemapColumns(condition, [&](size_t c) { return c < old_left ? c : c + moved; }));
  join.filter = std::move(filter);
}

// What the new keys may take. Each context makes a batch of them, whatever the limit is: up to 32,768 keys, built and copied, and what the
// condition says about each row. A query that runs with little memory would fail for them. The join needs none to test its pairs.
struct KeyRoom {
  uint64_t for_a_side, left;
  bool Take(uint64_t sides) {
    if (!sides || sides * for_a_side > left) return false;
    left -= sides * for_a_side;
    return true;
  }
};

class Rewriter {
 public:
  // Without room there are filters, and else keys, as many as fit into it.
  explicit Rewriter(std::optional<KeyRoom> room) : room_(room) {}
  JoinChild Visit(const JoinChild& part) { return {VisitInput(part.input), part.plan}; }
  void Visit(std::vector<SharedProducer>& producers) {
    for (auto& producer : producers) producer.input = VisitInput(producer.input);
  }

 private:
  TreePtr<Input> VisitInput(const TreePtr<Input>& input) {
    CheckStack();
    if (!input->join && !input->set_op && !input->iterate) return input;
    // Readers that compute a part again, each for itself, have it as one input here.
    if (const auto known = done_.find(input.get()); known != done_.end()) return known->second.second;
    TreePtr<Input> out = input;
    if (const auto* set_op = input->set_op.get()) {
      auto left = Visit(set_op->left), right = Visit(set_op->right);
      if (left.input != set_op->left.input || right.input != set_op->right.input)
        out = std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), set_op->kind));
    } else if (input->iterate) {
      auto recursion = std::make_shared<IteratePlan>(*input->iterate);
      recursion->seed = Visit(recursion->seed);
      Visit(recursion->inputs);
      Visit(recursion->round.producers);
      recursion->round.root = Visit(recursion->round.root);
      out = std::make_shared<Input>(input->schema, std::shared_ptr<const IteratePlan>(std::move(recursion)));
    } else {
      out = VisitJoin(input);
    }
    done_.emplace(input.get(), std::pair{input, out});  // Keeps the address in use.
    return out;
  }

  TreePtr<Input> VisitJoin(const TreePtr<Input>& input) {
    const auto& join = *input->join;
    auto left = Visit(join.left), right = Visit(join.right);
    auto conditions = SortConditions(join);
    const bool filters = !room_ && (conditions.settled || !conditions.left_filter.empty() || !conditions.right_filter.empty());
    const bool keys = room_ && room_->Take(!conditions.left_key.empty() + !conditions.right_key.empty());
    if (!filters && !keys && left.input == join.left.input && right.input == join.right.input) return input;
    auto plan = std::make_shared<JoinPlan>(join);
    plan->left = std::move(left);
    plan->right = std::move(right);
    const size_t old_left = join.left.plan->schema.fields.size();
    if (filters) {
      plan->left = WithFilter(plan->left, conditions.left_filter);
      plan->right = WithFilter(plan->right, conditions.right_filter);
      // Those for the keys wait for the second time.
      auto rest = std::move(conditions.pairs);
      rest.insert(rest.begin(), conditions.left_key.begin(), conditions.left_key.end());
      for (const auto& condition : conditions.right_key) rest.push_back(RemapColumns(condition, [&](size_t c) { return c + old_left; }));
      SetPairs(*plan, rest, old_left);
    } else if (keys) {
      if (!conditions.left_key.empty()) ChangeKey(*plan, true, conditions.left_key);
      if (!conditions.right_key.empty()) ChangeKey(*plan, false, conditions.right_key);
      SetPairs(*plan, conditions.pairs, old_left);
    }
    return std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan)));
  }

  std::optional<KeyRoom> room_;
  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_;
};

void Rewrite(JoinChild& root, std::vector<SharedProducer>& producers, std::optional<KeyRoom> room) {
  Rewriter rewriter(room);
  root = rewriter.Visit(root);
  rewriter.Visit(producers);
}
}  // namespace

JoinConditions SortConditions(const JoinPlan& join) {
  JoinConditions out;
  if (!join.filter) return out;
  Exprs all;
  for (const auto& predicate : join.filter->predicates) AddConjuncts(predicate, all);
  const auto type = join.type;
  // Without a key there is nothing to leave out, and the join tests runs of rows. An as-of join takes another partner for one that is gone.
  if (join.left_keys.empty() || join.asof || join.one_partner) {
    out.pairs = std::move(all);
    return out;
  }
  // The sides of which no row comes out alone.
  const bool left_drops = type != JoinType::Left && type != JoinType::Full && type != JoinType::LeftAnti;
  const bool right_drops = type != JoinType::Right && type != JoinType::Full && type != JoinType::RightAnti;
  const bool left_takes = TakesCondition(*join.left.plan), right_takes = TakesCondition(*join.right.plan);
  const size_t left_columns = join.left.plan->schema.fields.size();
  for (auto& condition : all) {
    bool left = false, right = false;
    VisitColumnRefs(*condition, [&](size_t c) { (c < left_columns ? left : right) = true; });
    if ((left && right) || !IsNonThrowingScanExpr(*condition)) {
      out.pairs.push_back(std::move(condition));
      continue;
    }
    if (!left && !right && Holds(condition)) {
      out.settled = true;
      continue;
    }
    // One that reads no table can go to either. Without the right rows, nobody has to read the left ones.
    const bool to_right = right || (!left && (right_drops || !left_drops));
    if (!(to_right ? right_takes : left_takes)) {
      out.pairs.push_back(std::move(condition));
      continue;
    }
    if (right) condition = RemapColumns(condition, [&](size_t c) { return c - left_columns; });
    (to_right ? right_drops ? out.right_filter : out.right_key : left_drops ? out.left_filter : out.left_key).push_back(std::move(condition));
  }
  return out;
}

void FilterBelowJoins(JoinChild& root, std::vector<SharedProducer>& producers) { Rewrite(root, producers, {}); }
void LeaveKeysOut(JoinChild& root, std::vector<SharedProducer>& producers, size_t contexts, uint64_t limit) {
  Rewrite(root, producers, KeyRoom{contexts << 20, limit / 4});
}
}  // namespace quixote::detail
