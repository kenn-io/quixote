// SPDX-License-Identifier: MIT
#include "semi_joins.h"
#include "decimal.h"
#include "query.h"
#include "scan_predicate.h"
#include "stack_guard.h"
#include <algorithm>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <utility>

namespace quixote::detail {
namespace {
// `once` says that whoever reads a part only asks which rows it has, and not how often it has each of them.
class Rewriter {
 public:
  JoinChild Visit(const JoinChild& part, bool once) {
    CheckStack();
    for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) once = Below(*stage, once);
    return {VisitInput(part.input, once), part.plan};
  }

  // The same for a part that several readers share, after all of them.
  JoinChild VisitShared(const JoinChild& part, const SharedResult* result) {
    const auto found = once_.find(result);
    return Visit(part, !recursion_ && found != once_.end() && found->second);
  }

 private:
  // The same for the rows that a stage reads.
  static bool Below(const BoundPlan& stage, bool once) {
    if (stage.ExtendsRows() || stage.single_row || stage.row_limit || stage.emit_row_position) return false;
    if (!stage.order.empty()) return once;
    if (stage.distinct != BoundPlan::Distinct::None) return true;
    if (!stage.aggregate) return once;
    return std::ranges::all_of(stage.values, [](const auto& value) {
      return value->op == Op::Min || value->op == Op::Max || value->op == Op::CountDistinct;
    });
  }

  // Whether a file has more rows than its keys have values. Nothing if the statistics do not tell.
  static std::optional<bool> KeysRepeat(const JoinChild& part, std::vector<size_t> keys) {
    for (const auto* stage = part.plan.get(); stage; stage = stage->upstream.get()) {
      if (stage->ExtendsRows() || stage->aggregate || stage->distinct != BoundPlan::Distinct::None || stage->single_row || stage->row_limit)
        return {};
      if (!stage->order.empty()) continue;
      for (auto& key : keys) {
        const auto& value = *stage->values.at(key);
        if (value.op != Op::Column) return {};
        key = value.column;
      }
    }
    const auto& input = *part.input;
    if (!input.scan) return {};
    std::vector<bool> wanted(input.schema.fields.size());
    for (const auto key : keys) wanted[key] = true;
    const auto known = input.scan->EstimateScan({}, wanted);
    if (!known) return {};
    // Exact, because ids can be so large that a double takes hundreds of them for one value.
    const UInt128 rows = known->total_rows;
    UInt128 values = 1;
    for (const auto key : keys) {
      const auto& column = known->columns.at(key);
      if (!column.has_total_bounds) return {};
      const auto last = static_cast<uint64_t>(column.total_max_int) - static_cast<uint64_t>(column.total_min_int);
      values = std::min(rows, values * (UInt128{last} + 1));
    }
    return values < rows;
  }

  TreePtr<Input> VisitInput(const TreePtr<Input>& input, bool once) {
    if (input->shared) {
      const auto [at, first] = once_.try_emplace(input->shared.get(), once);
      at->second = at->second && once;
    }
    if (input->iterate) recursion_ = true;
    if (!input->join && !input->set_op) return input;
    // Readers that compute a part again, each for itself, have it as one input here.
    auto& done = done_[once];
    if (const auto known = done.find(input.get()); known != done.end()) return known->second.second;
    auto out = input->join ? VisitJoin(input, once) : VisitSetOperation(input, once);
    done.emplace(input.get(), std::pair{input, out});  // Keeps the address in use.
    return out;
  }

  TreePtr<Input> VisitSetOperation(const TreePtr<Input>& input, bool once) {
    const auto& plan = *input->set_op;
    once = plan.kind == SetKind::Intersect || plan.kind == SetKind::Except || (plan.kind == SetKind::UnionAll && once);
    auto left = Visit(plan.left, once), right = Visit(plan.right, once);
    if (left.input == plan.left.input && right.input == plan.right.input) return input;
    return std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), plan.kind));
  }

  TreePtr<Input> VisitJoin(const TreePtr<Input>& input, bool once) {
    const auto& join = *input->join;
    const size_t left_columns = join.left.plan->schema.fields.size();
    auto type = join.type;
    auto output = join.output_columns;
    // A semi-join does not test its condition on all pairs, so one that can fail has to stay.
    if (once && type == JoinType::Inner && !join.asof && !join.one_partner && !join.left_keys.empty() && !output.empty() &&
        (!join.filter || std::ranges::all_of(join.filter->predicates, [](const auto& e) { return IsNonThrowingScanExpr(*e, Overflow::MayHide); }))) {
      if (std::ranges::all_of(output, [&](size_t c) { return c < left_columns; })) {
        // With one partner for each row, an inner join gives the same, and only its hash table is built on several
        // threads. A further condition can look at several partners in any case.
        if (join.filter || KeysRepeat(join.right, join.right_keys).value_or(false)) type = JoinType::LeftSemi;
      } else if (std::ranges::all_of(output, [&](size_t c) { return c >= left_columns; }) &&
                 KeysRepeat(join.left, join.left_keys).value_or(true)) {
        type = JoinType::RightSemi;
        for (auto& c : output) c -= left_columns;
      }
    }
    const bool asks_right = type == JoinType::LeftSemi || type == JoinType::LeftAnti;
    const bool asks_left = type == JoinType::RightSemi || type == JoinType::RightAnti;
    auto left = Visit(join.left, !join.asof && (once || asks_left)), right = Visit(join.right, !join.asof && !join.one_partner && (once || asks_right));
    if (type == join.type && left.input == join.left.input && right.input == join.right.input) return input;
    auto plan = std::make_shared<JoinPlan>(join);
    plan->type = type;
    plan->output_columns = std::move(output);
    plan->left = std::move(left);
    plan->right = std::move(right);
    return std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan)));
  }

  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_[2];
  std::unordered_map<const SharedResult*, bool> once_;
  bool recursion_ = false;  // Its rounds can read any shared part, and nobody looks into them here.
};
}  // namespace

void UseSemiJoins(JoinChild& root, std::vector<SharedProducer>& producers) {
  Rewriter rewriter;
  root = rewriter.Visit(root, false);
  // A part comes before those that read it.
  for (auto& producer : std::views::reverse(producers)) {
    auto part = rewriter.VisitShared({producer.input, producer.plan}, producer.result.get());
    producer.input = std::move(part.input);
  }
}
}  // namespace quixote::detail
