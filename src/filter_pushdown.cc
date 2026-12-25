// SPDX-License-Identifier: MIT
#include "filter_pushdown.h"
#include "column_pruning.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include "window.h"
#include <algorithm>
#include <map>
#include <optional>
#include <utility>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

// A condition that rows of some part of the plan have to pass later on.
struct Condition {
  ExprPtr expr;
  bool below_grouping;  // Only then is a copy worth its time. Others are where the planner wanted them.
};
using Conditions = std::vector<Condition>;

// A part of the plan with copies in it, and which conditions have one.
struct Placed {
  JoinChild part;
  std::vector<bool> taken;
};

bool CanSkip(const std::vector<ExprPtr>& exprs) {
  return std::ranges::all_of(exprs, [](const auto& e) { return IsNonThrowingScanExpr(*e); });
}

// The condition over other columns, where `column` tells the new number of each, or none if it has no such column.
template <class F>
std::optional<ExprPtr> Over(const ExprPtr& condition, const F& column) {
  bool all = true;
  VisitColumnRefs(*condition, [&](size_t c) { all = all && column(c); });
  if (!all) return {};
  return RemapColumns(condition, [&](size_t c) { return *column(c); });
}

void AddConjuncts(const ExprPtr& expr, Conditions& out) {
  CheckStack();
  if (expr->op != Op::And) return out.push_back({expr, false});
  AddConjuncts(expr->left, out);
  AddConjuncts(expr->right, out);
}

class Pusher {
 public:
  JoinChild Run(const JoinChild& part) { return Place(part, {}).part; }

 private:
  // Every row that a condition drops may be left out of this part. Nothing in the part that such a row could
  // make fail may be skipped, so that a query fails with and without the copies.
  Placed Place(const JoinChild& part, const Conditions& conditions) {
    CheckStack();
    if (!conditions.empty()) return PlaceNew(part, conditions);
    // Parts that several readers compute again are one part here.
    const auto key = std::pair<const void*, const void*>{part.input.get(), part.plan.get()};
    if (const auto known = done_.find(key); known != done_.end()) return {known->second.second, {}};
    auto placed = PlaceNew(part, conditions);
    done_.emplace(key, std::pair{part, placed.part});  // The part keeps its addresses from being used again.
    return placed;
  }

  Placed PlaceNew(const JoinChild& part, const Conditions& conditions) {
    const auto& stage = *part.plan;
    Conditions below;
    std::vector<size_t> place(conditions.size(), SIZE_MAX);  // Where each one is in `below`.
    for (size_t i = 0; i < conditions.size(); ++i) {
      if (auto condition = Below(stage, conditions[i])) {
        place[i] = below.size();
        below.push_back(std::move(*condition));
      }
    }
    const size_t from_above = below.size();
    const bool computes = !stage.ExtendsRows() && !stage.single_row && !stage.row_limit && stage.order.empty();
    // One that runs further down runs before these.
    const bool deeper = CanSkip(stage.predicates);
    if (computes && deeper)
      for (const auto& predicate : stage.predicates) AddConjuncts(predicate, below);
    Placed under;
    if (stage.upstream) under = Place({part.input, stage.upstream}, deeper ? below : Conditions{});
    else under = PlaceInInput(part.input, deeper ? below : Conditions{});
    under.taken.resize(below.size());

    auto predicates = stage.predicates;
    for (size_t i = 0; i < from_above; ++i) {
      if (!below[i].below_grouping || under.taken[i] || !computes) continue;
      under.taken[i] = true;
      // The query can say it of both sides of a join, and then it comes twice.
      const auto& expr = below[i].expr;
      if (std::ranges::none_of(predicates, [&](const auto& p) { return BoundExprEqual(p, expr); })) predicates.push_back(expr);
    }
    Placed out{{under.part.input, part.plan}, std::vector<bool>(conditions.size())};
    for (size_t i = 0; i < conditions.size(); ++i) out.taken[i] = place[i] != SIZE_MAX && under.taken[place[i]];
    if (predicates.size() == stage.predicates.size() && (!stage.upstream || under.part.plan == stage.upstream)) return out;
    auto plan = std::make_shared<BoundPlan>(stage);
    plan->predicates = std::move(predicates);
    if (stage.upstream) plan->upstream = under.part.plan;
    out.part.plan = std::move(plan);
    return out;
  }

  // The condition on the rows that the stage reads. None if it says something else there.
  static std::optional<Condition> Below(const BoundPlan& stage, const Condition& condition) {
    if (stage.ExtendsRows() || stage.single_row || stage.row_limit) return {};
    if (!stage.order.empty()) return condition;
    const bool groups = stage.aggregate || stage.distinct != BoundPlan::Distinct::None;
    if (stage.aggregate ? GroupingCanFail(stage) : !CanSkip(stage.values)) return {};
    const auto& columns = stage.aggregate ? stage.keys : stage.values;
    auto expr = Over(condition.expr, [&](size_t c) -> std::optional<size_t> {
      // Only a column costs nothing to look at twice. A group of floating-point numbers can have both zeros,
      // and shows one of them.
      if (c >= columns.size() || columns[c]->op != Op::Column) return {};
      if (groups && (columns[c]->type.is_floating() || columns[c]->type.is_nested())) return {};
      return columns[c]->column;
    });
    if (!expr) return {};
    return Condition{std::move(*expr), condition.below_grouping || groups};
  }

  Placed PlaceInInput(const TreePtr<Input>& input, const Conditions& conditions) {
    Placed out{{input, nullptr}, std::vector<bool>(conditions.size())};
    if (input->join) PlaceInJoin(*input->join, conditions, out);
    else if (input->set_op) PlaceInSetOperation(*input->set_op, conditions, out);
    return out;
  }

  void PlaceInSetOperation(const SetPlan& plan, const Conditions& conditions, Placed& out) {
    const bool all = plan.kind == SetKind::UnionAll;
    auto left = Place(plan.left, all ? conditions : Conditions{}), right = Place(plan.right, all ? conditions : Conditions{});
    if (all) for (size_t i = 0; i < conditions.size(); ++i) out.taken[i] = left.taken[i] && right.taken[i];
    if (Same(left.part, plan.left) && Same(right.part, plan.right)) return;
    out.part.input = std::make_shared<Input>(out.part.input->schema,
        std::make_shared<const SetPlan>(std::move(left.part), std::move(right.part), plan.kind));
  }

  void PlaceInJoin(const JoinPlan& join, const Conditions& conditions, Placed& out) {
    const size_t left_columns = join.left.plan->schema.fields.size();
    const auto type = join.type;
    const bool only_right = type == JoinType::RightSemi || type == JoinType::RightAnti;
    // A side whose rows without a partner get nulls beside them has no row that the other side can do without.
    const bool left_free = type != JoinType::Right && type != JoinType::Full && !only_right;
    const bool right_free = type == JoinType::Inner || type == JoinType::Cross || type == JoinType::Right || only_right;
    Conditions left, right;
    std::vector<std::pair<bool, size_t>> place(conditions.size(), {false, SIZE_MAX});
    // The join tests fewer pairs then.
    if (!join.filter || CanSkip(join.filter->predicates)) {
      for (size_t i = 0; i < conditions.size(); ++i) {
        const auto in = [&](bool is_right) {
          return Over(conditions[i].expr, [&](size_t c) -> std::optional<size_t> {
            if (!join.output_columns.empty()) c = join.output_columns.at(c);
            else if (only_right) c += left_columns;
            if ((c >= left_columns) != is_right) return {};
            return is_right ? c - left_columns : c;
          });
        };
        if (auto expr = left_free ? in(false) : std::nullopt) {
          place[i] = {false, left.size()};
          left.push_back({std::move(*expr), conditions[i].below_grouping});
        } else if (auto expr = right_free && !join.asof ? in(true) : std::nullopt) {
          place[i] = {true, right.size()};
          right.push_back({std::move(*expr), conditions[i].below_grouping});
        }
      }
    }
    // Rows whose keys no row of the other side can have never meet one, and they can come from a grouping as well.
    // This also holds for NOT IN, since the query counts the nulls among the keys beside the join.
    if ((!join.filter || CanSkip(join.filter->predicates)) && !join.asof) {
      const auto from_left = Known(*join.left.plan, left), from_right = Known(*join.right.plan, right);
      if (type == JoinType::Inner || type == JoinType::Left || type == JoinType::LeftSemi || type == JoinType::LeftAnti)
        AddOnKeys(from_left, *join.left.plan, join.left_keys, *join.right.plan, join.right_keys, right);
      if (type == JoinType::Inner || type == JoinType::Right || only_right)
        AddOnKeys(from_right, *join.right.plan, join.right_keys, *join.left.plan, join.left_keys, left);
    }
    auto new_left = Place(join.left, left), new_right = Place(join.right, right);
    for (size_t i = 0; i < conditions.size(); ++i)
      if (const auto [is_right, at] = place[i]; at != SIZE_MAX) out.taken[i] = (is_right ? new_right : new_left).taken[at];
    if (Same(new_left.part, join.left) && Same(new_right.part, join.right)) return;
    auto plan = std::make_shared<JoinPlan>(join);
    plan->left = std::move(new_left.part);
    plan->right = std::move(new_right.part);
    out.part.input = std::make_shared<Input>(out.part.input->schema, std::shared_ptr<const JoinPlan>(std::move(plan)));
  }

  // Conditions that hold for every row that a plan gives: those of its stages, and `later` ones for all that matter.
  static std::vector<ExprPtr> Known(const BoundPlan& plan, const Conditions& later) {
    std::vector<ExprPtr> known;
    if (plan.upstream && !plan.ExtendsRows()) known = Known(*plan.upstream, {});
    if (plan.order.empty() && !plan.row_limit && !plan.single_row && !plan.ExtendsRows()) {
      Conditions own;
      for (const auto& predicate : plan.predicates) AddConjuncts(predicate, own);
      for (auto& condition : own) known.push_back(std::move(condition.expr));
      const auto& columns = plan.aggregate ? plan.keys : plan.values;
      std::vector<ExprPtr> out;
      for (const auto& condition : known) {
        const auto moved = Over(condition, [&](size_t c) -> std::optional<size_t> {
          const auto at = std::ranges::find_if(columns, [&](const auto& e) { return e->op == Op::Column && e->column == c; });
          if (at == columns.end() || (*at)->type.is_floating()) return {};
          return at - columns.begin();
        });
        if (moved && IsNonThrowingScanExpr(**moved)) out.push_back(*moved);
      }
      known = std::move(out);
    }
    for (const auto& condition : later) known.push_back(condition.expr);
    return known;
  }

  // Adds the conditions that read keys of one side alone, for the keys of the other side that have to equal them.
  static void AddOnKeys(const std::vector<ExprPtr>& known, const BoundPlan& plan, const std::vector<size_t>& keys,
                        const BoundPlan& other_plan, const std::vector<size_t>& other_keys, Conditions& out) {
    for (const auto& condition : known) {
      auto other = Over(condition, [&](size_t c) -> std::optional<size_t> {
        const auto key = std::ranges::find_if(keys, [&](size_t k) { return IsKeyAlias(plan, c, k); });
        if (key == keys.end() || plan.schema.fields[c].type.is_floating()) return {};
        const auto other_key = other_keys[key - keys.begin()];
        // An expression over a column without nulls does not look for any.
        if (!plan.schema.fields[c].nullable && other_plan.schema.fields[other_key].nullable) return {};
        return other_key;
      });
      if (other) out.push_back({std::move(*other), false});
    }
  }

  static bool Same(const JoinChild& a, const JoinChild& b) { return a.input == b.input && a.plan == b.plan; }

  std::map<std::pair<const void*, const void*>, std::pair<JoinChild, JoinChild>> done_;
};
}  // namespace

void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers) {
  if (producers.empty() && !root.plan->upstream && !root.input->join && !root.input->set_op) return;
  Pusher pusher;
  root = pusher.Run(root);
  for (auto& producer : producers) {
    auto part = pusher.Run({producer.input, producer.plan});
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}
}  // namespace quixote::detail
