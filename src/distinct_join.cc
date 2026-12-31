// SPDX-License-Identifier: MIT
#include "distinct_join.h"

#include <algorithm>
#include <chrono>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>

#include "column_pruning.h"
#include "distinct_steps.h"
#include "group_look.h"
#include "join.h"
#include "query.h"
#include "scan.h"
#include "shared_subplan.h"
#include "stack_guard.h"

namespace quixote::detail {
namespace {
constexpr size_t kMostArguments = 3;

bool IsKey(const BoundPlan& stage, const BoundExpr& count) {
  return std::ranges::any_of(stage.keys, [&](const auto& key) { return BoundExprEqual(key, count.left); });
}

// Whether equal keys are the same, and NULL can have a value that stands for it. The key of a list, a struct or a map is a BLOB here.
bool CanJoinBy(const Type& type) {
  return type.integer_bits() || type == Type::Boolean || type.has_byte_offsets() || type == Type::Date32 || type.id() == TypeId::Timestamp ||
         type.id() == TypeId::Decimal128;
}
Expr KeyWithoutNull(Expr key, const Type& type) {
  const auto none = type.has_byte_offsets() ? LitUtf8("").Cast(type) : type == Type::Boolean ? Lit(false) :
                    type == Type::Date32 ? Lit(std::chrono::sys_days{}) : type.has_unit() ? LitTicks(0, type) : Lit(int64_t{0}).Cast(type);
  return Coalesce({std::move(key), none});
}

// Every grouping reads the keys and the columns of the filters again. In a file, these may have so many bytes for each row.
bool IsCheapToReadAgain(const BoundPlan& stage, const Input& input) {
  if (!input.scan || input.scan->IsInMemory()) return true;
  constexpr double kMostBytes = 16;
  BoundPlan keys{{}, stage.keys, stage.predicates};
  for (size_t k = 0; k < stage.keys.size(); ++k) keys.schema.fields.push_back({"k" + std::to_string(k), stage.keys[k]->type, true, {}});
  keys.upstream = stage.upstream;
  std::vector<size_t> columns;
  const auto wanted = ColumnsFor(input, keys);
  for (size_t c = 0; c < wanted.size(); ++c) if (wanted[c]) columns.push_back(c);
  const auto costs = input.scan->CostsOf(columns);
  if (!costs || !costs->rows) return false;
  double bytes = 0;
  for (const auto& column : costs->columns) bytes += column.plain;
  return bytes <= kMostBytes * costs->rows;
}

// Whether a LIMIT above ends the grouping as soon as it has a few groups, for each stage from the last one on.
template <class Visit>
void VisitStages(const BoundPlan& plan, const Visit& visit) {
  bool limited = false;
  for (const auto* stage = &plan; stage; stage = stage->upstream.get()) {
    limited |= stage->row_limit.has_value();
    visit(*stage, limited);
    limited &= !stage->aggregate && !stage->ExtendsRows() && !stage->single_row && stage->order.empty() && stage->distinct == BoundPlan::Distinct::None;
  }
}

class Rewriter {
 public:
  explicit Rewriter(const StageChoices& choices) : choices_(choices) {}
  JoinChild Visit(const JoinChild& part) {
    CheckStack();
    JoinChild out{VisitInput(part.input), part.plan};
    std::vector<const BoundPlan*> chosen;
    VisitStages(*part.plan, [&](const BoundPlan& stage, bool limited) {
      if (stage.aggregate && !limited && choices_.InTwoSteps(stage)) chosen.push_back(&stage);
    });
    // The lowest one reads the input. Those above read groups, and not many of these.
    if (!chosen.empty())
      if (const auto parts = GroupingsByArgument(*chosen.back(), *out.input); !parts.empty()) return Join(out, *chosen.back(), parts);
    return out;
  }

 private:
  TreePtr<Input> VisitInput(const TreePtr<Input>& input) {
    if (!input->join && !input->set_op) return input;
    if (const auto known = done_.find(input.get()); known != done_.end()) return known->second.second;
    auto out = input;
    if (const auto& join = input->join) {
      auto left = Visit(join->left), right = Visit(join->right);
      if (left.plan != join->left.plan || right.plan != join->right.plan || left.input != join->left.input || right.input != join->right.input) {
        auto plan = std::make_shared<JoinPlan>(*join);
        plan->left = std::move(left), plan->right = std::move(right);
        out = std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan)));
      }
    } else {
      const auto& set = *input->set_op;
      auto left = Visit(set.left), right = Visit(set.right);
      if (left.plan != set.left.plan || right.plan != set.right.plan || left.input != set.left.input || right.input != set.right.input)
        out = std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), set.kind));
    }
    done_.emplace(input.get(), std::pair{input, out});  // Keeps the address in use.
    return out;
  }

  static JoinChild Join(const JoinChild& part, const BoundPlan& stage, const std::vector<BoundPlan>& groupings) {
    const auto name = [](size_t grouping, size_t column) { return "g" + std::to_string(grouping) + "_" + std::to_string(column); };
    const size_t keys = stage.keys.size();
    JoinChild joined;
    std::vector<std::string> left_keys;
    for (size_t g = 0; g < groupings.size(); ++g) {
      auto grouping = std::make_shared<BoundPlan>(groupings[g]);
      for (size_t c = 0; c < grouping->schema.fields.size(); ++c) grouping->schema.fields[c].name = name(g, c);
      std::vector<Expr> columns;
      for (const auto& field : grouping->schema.fields) columns.push_back(Col(field.name));
      std::vector<std::string> join_keys;
      if (groupings.size() > 1)
        for (size_t k = 0; k < keys; ++k) {
          const auto& field = grouping->schema.fields[k];
          if (!field.nullable) {
            join_keys.push_back(field.name);
            continue;
          }
          columns.push_back(KeyWithoutNull(Col(field.name), field.type).Alias(field.name + "_value"));
          columns.push_back(Col(field.name).IsNull().Alias(field.name + "_null"));
          join_keys.push_back(field.name + "_value");
          join_keys.push_back(field.name + "_null");
        }
      JoinChild next{part.input, std::make_shared<const BoundPlan>(BindSelect(*grouping, columns))};
      if (!g) {
        joined = std::move(next);
        left_keys = std::move(join_keys);
        continue;
      }
      // Each part has all groups, also those without a value to count. So every row has one partner.
      const auto join = BindJoin(std::move(joined), std::move(next), left_keys, join_keys, JoinType::Inner, {}, "_again", {});
      joined = {std::make_shared<Input>(join->schema, join), std::make_shared<const BoundPlan>(BindInput(join->schema))};
    }
    // The columns in their old order.
    std::vector<Expr> columns;
    for (size_t k = 0; k < keys; ++k) columns.push_back(Col(name(0, k)));
    std::vector<size_t> next(groupings.size(), keys);
    for (const auto& value : stage.values) {
      if (value->op == Op::CountDistinct && IsKey(stage, *value)) {
        const auto key = std::ranges::find_if(stage.keys, [&](const auto& k) { return BoundExprEqual(k, value->left); }) - stage.keys.begin();
        columns.push_back(Col(name(0, static_cast<size_t>(key))).IsNotNull().Cast(Type::Int64));
        continue;
      }
      size_t g = 0;
      if (value->op == Op::CountDistinct)
        while (!BoundExprEqual(Argument(groupings[g]), value->left)) ++g;
      columns.push_back(Col(name(g, next[g]++)));
    }
    auto select = std::make_shared<BoundPlan>(BindSelect(*joined.plan, columns));
    select->schema = stage.schema;
    JoinChild out{joined.input, Above(*part.plan, stage, std::move(select))};
    std::vector<SharedProducer> none;
    PruneColumns(out, none);
    return out;
  }

  static const std::shared_ptr<const BoundExpr>& Argument(const BoundPlan& grouping) {
    return (*std::ranges::find(grouping.values, Op::CountDistinct, &BoundExpr::op))->left;
  }

  // The stages above `stage`, with another one in its place.
  static std::shared_ptr<const BoundPlan> Above(const BoundPlan& plan, const BoundPlan& stage, std::shared_ptr<const BoundPlan> by) {
    std::vector<const BoundPlan*> above;
    for (const auto* next = &plan; next != &stage; next = next->upstream.get()) above.push_back(next);
    for (const auto* next : std::views::reverse(above)) {
      auto copy = std::make_shared<BoundPlan>(*next);
      copy->upstream = std::move(by);
      by = std::move(copy);
    }
    return by;
  }

  const StageChoices& choices_;
  std::unordered_map<const Input*, std::pair<TreePtr<Input>, TreePtr<Input>>> done_;
};
}  // namespace

std::vector<BoundPlan> GroupingsByArgument(const BoundPlan& stage, const Input& input) {
  if (!stage.aggregate || stage.keys.empty() || (!input.table && !input.scan)) return {};
  std::vector<std::shared_ptr<const BoundExpr>> arguments;
  bool counts_key = false;
  for (const auto& value : stage.values) {
    if (value->op != Op::CountDistinct) continue;
    if (IsKey(stage, *value)) counts_key = true;
    else if (std::ranges::none_of(arguments, [&](const auto& known) { return BoundExprEqual(known, value->left); })) arguments.push_back(value->left);
  }
  if (arguments.empty() || arguments.size() > kMostArguments || (arguments.size() == 1 && !counts_key)) return {};
  if (arguments.size() > 1 && (!std::ranges::all_of(stage.keys, [](const auto& key) { return CanJoinBy(key->type); }) ||
                               (input.scan && input.scan->ReadsHostFiles()) || !IsCheapToReadAgain(stage, input))) return {};
  for (const auto* below = stage.upstream.get(); below; below = below->upstream.get()) if (below->ExtendsRows() || below->aggregate || below->row_limit) return {};
  std::vector<BoundPlan> out;
  const auto keys = static_cast<std::ptrdiff_t>(stage.keys.size());
  for (const auto& argument : arguments) {
    auto& grouping = out.emplace_back(stage);
    grouping.values.clear();
    grouping.schema.fields.erase(grouping.schema.fields.begin() + keys, grouping.schema.fields.end());
    for (size_t v = 0; v < stage.values.size(); ++v) {
      const auto& value = stage.values[v];
      const bool own = value->op == Op::CountDistinct ? BoundExprEqual(value->left, argument) : &argument == &arguments.front();
      if (!own) continue;
      grouping.values.push_back(value);
      grouping.schema.fields.push_back(stage.schema.fields[static_cast<size_t>(keys) + v]);
    }
    if (DistinctInTwoSteps(grouping, input).empty()) return {};
  }
  return out;
}

void JoinDistinctCounts(JoinChild& root, std::vector<SharedProducer>& producers, const StageChoices& choices) {
  Rewriter rewriter(choices);
  root = rewriter.Visit(root);
  for (auto& producer : producers) {
    auto part = rewriter.Visit({producer.input, producer.plan});
    producer.input = std::move(part.input);
    producer.plan = std::move(part.plan);
  }
}
}  // namespace quixote::detail
