// SPDX-License-Identifier: MIT
#include "filter_pushdown.h"
#include "column_pruning.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include "window.h"
#include <algorithm>
#include <optional>
#include <ranges>
#include <unordered_map>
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
// A condition without any column stays where it is. It says nothing about a key, and an aggregate without keys gives
// a row also for an input that has none.
template <class F>
std::optional<ExprPtr> Over(const ExprPtr& condition, const F& column) {
  bool any = false, all = true;
  VisitColumnRefs(*condition, [&](size_t c) {
    any = true;
    all = all && column(c);
  });
  if (!any || !all) return {};
  return RemapColumns(condition, [&](size_t c) { return *column(c); });
}

// Whether a copy of the condition is worth its time. It is tested for every row instead of every group, and nobody
// knows how many rows it drops. So it has to be one that mostly drops nearly all, or that takes next to no time.
// With a copy of s <> 'x' or s LIKE '%x%', a grouping by text took up to half as long again.
bool PaysOff(const BoundExpr& expr) {
  CheckStack();
  const auto plain = [](const BoundExpr& e) {
    return !e.type.has_byte_offsets() && !e.type.is_nested() && (e.op == Op::Column || e.op == Op::Literal);
  };
  switch (expr.op) {
    case Op::Equal: case Op::IsIn: case Op::IsNull: return true;
    case Op::Less: case Op::LessEqual: return plain(*expr.left) && plain(*expr.right);
    case Op::Between: return plain(*expr.left) && plain(*expr.right) && plain(*expr.otherwise);
    case Op::And: case Op::Or: return PaysOff(*expr.left) && PaysOff(*expr.right);
    default: return false;
  }
}

void AddConjuncts(const ExprPtr& expr, Conditions& out) {
  CheckStack();
  if (expr->op == Op::And) {
    AddConjuncts(expr->left, out);
    AddConjuncts(expr->right, out);
  } else if (PaysOff(*expr)) {
    out.push_back({expr, false});
  }
}

class Pusher {
 public:
  JoinChild Run(const JoinChild& part) { return Place(part, {}).part; }

 private:
  // What a stage does with the conditions from above.
  struct Step {
    std::shared_ptr<const BoundPlan> stage;
    std::vector<size_t> place;  // Where each of them is in `below`, or SIZE_MAX if it stops here.
    Conditions below;           // Those that hold for the rows that the stage reads, and then its own.
    size_t from_above;
  };

  // Every row that a condition drops may be left out of this part. Nothing in the part that such a row could
  // make fail may be skipped, so that a query fails with and without the copies.
  Placed Place(const JoinChild& part, Conditions conditions) {
    CheckStack();
    std::vector<Step> steps;
    for (auto stage = part.plan; stage; stage = stage->upstream) {
      Step step{stage, std::vector<size_t>(conditions.size(), SIZE_MAX), {}, 0};
      for (size_t i = 0; i < conditions.size() && (i || LetsThrough(*stage)); ++i) {
        if (auto condition = Below(*stage, conditions[i])) {
          step.place[i] = step.below.size();
          step.below.push_back(std::move(*condition));
        }
      }
      step.from_above = step.below.size();
      // One that runs further down runs before the conditions here.
      const bool deeper = CanSkip(stage->predicates);
      if (deeper && Computes(*stage))
        for (const auto& predicate : stage->predicates) AddConjuncts(predicate, step.below);
      conditions = deeper ? step.below : Conditions{};
      steps.push_back(std::move(step));
    }
    auto placed = PlaceInInput(part.input, conditions);
    for (const auto& step : std::views::reverse(steps)) AddCopies(step, placed);
    return placed;
  }

  // Adds the copies that did not get any further than this stage. `placed` is the part below it, and with it after.
  static void AddCopies(const Step& step, Placed& placed) {
    auto taken = std::move(placed.taken);
    taken.resize(step.below.size());
    auto predicates = step.stage->predicates;
    for (size_t i = 0; i < step.from_above; ++i) {
      if (!step.below[i].below_grouping || taken[i] || !Computes(*step.stage)) continue;
      taken[i] = true;
      // The query can say it of both sides of a join, and then it comes twice.
      const auto& expr = step.below[i].expr;
      if (std::ranges::none_of(predicates, [&](const auto& p) { return BoundExprEqual(p, expr); })) predicates.push_back(expr);
    }
    placed.taken.assign(step.place.size(), false);
    for (size_t i = 0; i < step.place.size(); ++i) placed.taken[i] = step.place[i] != SIZE_MAX && taken[step.place[i]];
    const auto below = std::exchange(placed.part.plan, step.stage);
    if (predicates.size() == step.stage->predicates.size() && below == step.stage->upstream) return;
    auto plan = std::make_shared<BoundPlan>(*step.stage);
    plan->predicates = std::move(predicates);
    plan->upstream = below;
    placed.part.plan = std::move(plan);
  }

  // Whether the stage tests its conditions on the rows that it reads, and computes with those that pass.
  static bool Computes(const BoundPlan& stage) {
    return !stage.ExtendsRows() && !stage.single_row && !stage.row_limit && stage.order.empty();
  }

  // Whether the stage gives the same for the rows that stay if others are missing, and cannot fail for these.
  static bool LetsThrough(const BoundPlan& stage) {
    if (stage.ExtendsRows() || stage.single_row || stage.row_limit) return false;
    if (!stage.order.empty()) return true;
    if (!stage.aggregate) return CanSkip(stage.values);
    return !stage.keys.empty() && !GroupingCanFail(stage) && std::ranges::none_of(stage.values, SumCanOverflow);
  }

  // Whether a sum fails if it gets too large. Whole numbers wrap instead, and doubles become infinite. For a decimal
  // it takes a trillion rows of the largest values, unless its type has more digits than that leaves.
  static bool SumCanOverflow(const std::shared_ptr<const BoundExpr>& value) {
    const auto op = BaseAggregateOp(value->op);
    return op == Op::Sum && value->type.id() == TypeId::Decimal128 &&
           (value->left->type.id() != TypeId::Decimal128 || value->left->type.precision() + 12 > value->type.precision());
  }

  // The condition on the rows that the stage reads. None if it says something else there.
  static std::optional<Condition> Below(const BoundPlan& stage, const Condition& condition) {
    if (!stage.order.empty()) return condition;
    const bool groups = stage.aggregate || stage.distinct != BoundPlan::Distinct::None;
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
    // Readers that compute a part again, each for itself, have it as one input here.
    const auto known = conditions.empty() ? done_.find(input.get()) : done_.end();
    if (known != done_.end()) return {{known->second.second, nullptr}, {}};
    Placed out{{input, nullptr}, std::vector<bool>(conditions.size())};
    if (input->join) PlaceInJoin(*input->join, conditions, out);
    else if (input->set_op) PlaceInSetOperation(*input->set_op, conditions, out);
    if (conditions.empty()) done_.emplace(input.get(), std::pair{input, out.part.input});  // Keeps the address in use.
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
    std::vector<const BoundPlan*> stages;
    for (const auto* stage = &plan; stage && !stage->ExtendsRows(); stage = stage->upstream.get()) stages.push_back(stage);
    std::vector<ExprPtr> known;
    for (const auto* stage : std::views::reverse(stages)) {
      if (stage->single_row) known.clear();  // It gives a row of nulls if it gets none.
      if (!Computes(*stage)) continue;  // It passes the columns on.
      Conditions own;
      for (const auto& predicate : stage->predicates) AddConjuncts(predicate, own);
      for (auto& condition : own) known.push_back(std::move(condition.expr));
      const auto& columns = stage->aggregate ? stage->keys : stage->values;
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

  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_;
};
}  // namespace

namespace {
bool Tests(const BoundPlan* stage) {
  for (; stage; stage = stage->upstream.get())
    if (!stage->predicates.empty()) return true;
  return false;
}

// Whether there is a grouping below a condition. `tested` says that one is above this part. Most plans have none, and
// small queries notice what it takes to look for a place for each condition.
bool GroupsBelowCondition(const JoinChild& part, bool tested) {
  CheckStack();
  // To group a few rows takes no longer than to look at them.
  if (part.input->table && part.input->table->num_rows() < 64) return false;
  for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
    if (tested && (stage->aggregate || stage->distinct != BoundPlan::Distinct::None)) return true;
    tested = tested || !stage->predicates.empty();
  }
  if (const auto* join = part.input->join.get())
    return GroupsBelowCondition(join->left, tested || Tests(join->right.plan.get())) ||
           GroupsBelowCondition(join->right, tested || Tests(join->left.plan.get()));
  if (const auto* both = part.input->set_op.get())
    return GroupsBelowCondition(both->left, tested) || GroupsBelowCondition(both->right, tested);
  return false;
}
}  // namespace

void PushFiltersBelowGroupings(JoinChild& root, std::vector<SharedProducer>& producers) {
  if (!GroupsBelowCondition(root, false) &&
      std::ranges::none_of(producers, [](const auto& p) { return GroupsBelowCondition({p.input, p.plan}, false); })) return;
  Pusher pusher;
  root = pusher.Run(root);
  for (auto& producer : producers) {
    auto part = pusher.Run({producer.input, producer.plan});
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}
}  // namespace quixote::detail
