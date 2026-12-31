// SPDX-License-Identifier: MIT
#include "struct_fields.h"
#include "column_pruning.h"
#include "iterate.h"
#include "stack_guard.h"
#include <algorithm>
#include <array>
#include <map>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <unordered_set>

namespace quixote::detail {
namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

bool HasStructs(const Schema& schema) {
  return std::ranges::any_of(schema.fields, [](const Field& field) { return field.type.id() == TypeId::kStruct; });
}

// The field that an expression takes out of a column.
std::optional<FieldPath> PathOf(const BoundExpr& expr) {
  FieldPath found;
  const auto* part = &expr;
  for (; part->op == Op::StructField; part = part->left.get()) found.path.push_back(part->column);
  if (part->op != Op::Column || found.path.empty()) return {};
  found.column = part->column;
  std::ranges::reverse(found.path);
  return found;
}

// What a stage reads of the structs below it.
class Reads {
 public:
  // `alone` says that the scan does more with a column of its own than to hand it on.
  void Add(const BoundExpr& expr, bool alone) {
    CheckStack();
    if (!seen_[alone].insert(&expr).second) return;  // Expressions share the parts that they repeat.
    if (auto field = PathOf(expr)) {
      auto& list = alone && !expr.type.is_nested() ? alone_ : others_;
      if (std::ranges::find(list, *field) == list.end()) list.push_back(std::move(*field));
      return;
    }
    if (expr.op == Op::Column && expr.type.is_nested()) whole_.insert(expr.column);
    for (const auto* part : {&expr.left, &expr.right, &expr.otherwise}) if (*part) Add(**part, alone);
    for (const auto& part : expr.fields) Add(*part, alone);
  }
  // Those that are worth a column. If somebody reads a whole struct, the others inside of it are there already.
  std::vector<FieldPath> Fields() const {
    auto fields = alone_;
    for (const auto& field : others_) {
      const bool there = whole_.contains(field.column) || std::ranges::any_of(others_, [&](const auto& other) { return IsInside(field, other); });
      if (!there && std::ranges::find(fields, field) == fields.end()) fields.push_back(field);
    }
    return fields;
  }

 private:
  static bool IsInside(const FieldPath& field, const FieldPath& other) {
    return field.column == other.column && field.path.size() > other.path.size() && std::equal(other.path.begin(), other.path.end(), field.path.begin());
  }
  std::vector<FieldPath> alone_, others_;
  std::unordered_set<size_t> whole_;
  std::array<std::unordered_set<const BoundExpr*>, 2> seen_;
};

// Puts the columns that a scan has for some fields in the place of these.
class Replacement {
 public:
  // The columns begin at `first`.
  Replacement(const std::vector<FieldPath>& fields, const Schema& schema, size_t first) : fields_(fields), schema_(schema), first_(first) {}
  // The expression itself if it takes none of the fields.
  ExprPtr In(const ExprPtr& expr) {
    CheckStack();
    if (!expr) return expr;
    if (const auto known = done_.find(expr.get()); known != done_.end()) return known->second;
    auto result = expr;
    const auto path = PathOf(*expr);
    if (const auto at = path ? std::ranges::find(fields_, *path) : fields_.end(); at != fields_.end()) {
      result = Column(expr, first_ + static_cast<size_t>(at - fields_.begin()));
    } else {
      const ExprPtr left = In(expr->left), right = In(expr->right), otherwise = In(expr->otherwise);
      std::vector<TreePtr<const BoundExpr>> parts;
      for (const auto& part : expr->fields) parts.emplace_back(In(part));
      if (left != expr->left || right != expr->right || otherwise != expr->otherwise || parts != expr->fields) {
        auto copy = std::make_shared<BoundExpr>(*expr);
        copy->left = left;
        copy->right = right;
        copy->otherwise = otherwise;
        copy->fields = std::move(parts);
        result = std::move(copy);
      }
    }
    done_.emplace(expr.get(), result);
    return result;
  }
  void In(std::vector<ExprPtr>& expressions) {
    for (auto& expr : expressions) expr = In(expr);
  }

 private:
  ExprPtr Column(const ExprPtr& field, size_t column) const {
    const auto& type = schema_.fields[column].type;
    // The structs around a nested field have nothing else in them.
    if (field->type.is_nested() && field->op == Op::StructField) {
      auto copy = std::make_shared<BoundExpr>(*field);
      copy->column = 0;
      copy->left = Column(field->left, column);
      return copy;
    }
    return std::make_shared<BoundExpr>(BoundExpr{Op::Column, type, field->nullable, column});
  }
  const std::vector<FieldPath>& fields_;
  const Schema& schema_;
  const size_t first_;
  std::unordered_map<const BoundExpr*, ExprPtr> done_;
};

// The plan with another stage in place of its first one, which gives the same columns.
std::shared_ptr<const BoundPlan> WithFirstStage(const BoundPlan& top, std::shared_ptr<const BoundPlan> first) {
  std::vector<const BoundPlan*> above;
  for (const auto* stage = &top; stage->upstream; stage = stage->upstream.get()) above.push_back(stage);
  for (const auto* stage : std::views::reverse(above)) {
    auto copy = std::make_shared<BoundPlan>(*stage);
    copy->upstream = std::move(first);
    first = std::move(copy);
  }
  return first;
}

using Needed = std::unordered_map<const BoundPlan*, std::vector<uint8_t>>;

// Whether the query wants only the rows with the first values of this column of the first stage.
bool IsKeyOfTopK(const std::vector<const BoundPlan*>& stages, size_t column) {
  return stages.size() > 2 && stages[2]->row_limit && std::ranges::find(stages[1]->order, column, &BoundPlan::OrderKey::column) != stages[1]->order.end();
}

JoinChild ReadAlone(const JoinChild& child, const Needed& needed) {
  const auto& schema = child.input->schema;
  std::vector<const BoundPlan*> stages;
  for (const auto* stage = child.plan.get(); stage; stage = stage->upstream.get()) stages.push_back(stage);
  std::ranges::reverse(stages);
  const auto* stage = stages.front();
  if (!HasStructs(schema) || stage->ExtendsRows() || !stage->order.empty()) return child;
  // Row groups and pages can be left out by the bounds of a condition, or by those of the key of a top-K.
  Reads reads;
  for (const auto& condition : stage->predicates) reads.Add(*condition, true);
  const auto& wanted = needed.at(child.plan.get());
  const auto add = [&](const ExprPtr& value, size_t column) { if (wanted[column]) reads.Add(*value, IsKeyOfTopK(stages, column)); };
  for (size_t k = 0; k < stage->keys.size(); ++k) add(stage->keys[k], k);
  for (size_t v = 0; v < stage->values.size(); ++v) add(stage->values[v], stage->keys.size() + v);
  const auto fields = reads.Fields();
  if (fields.empty()) return child;
  auto scan = child.input->scan->WithFields(fields);
  if (!scan) return child;

  auto input = std::make_shared<Input>(*child.input);
  const auto width = schema.fields.size();
  input->schema.fields.insert(input->schema.fields.end(), scan->schema().fields.begin() + static_cast<ptrdiff_t>(width), scan->schema().fields.end());
  input->scan = std::move(scan);
  auto first = std::make_shared<BoundPlan>(*stage);
  Replacement replace(fields, input->schema, width);
  replace.In(first->predicates);
  replace.In(first->keys);
  replace.In(first->values);
  return {std::move(input), WithFirstStage(*child.plan, std::move(first))};
}

// Most queries have no structs, and nothing else is done for these.
bool ReadsStructs(const JoinChild& child) {
  CheckStack();
  const auto in = [](const SharedProducer& part) { return ReadsStructs({part.input, part.plan}); };
  const auto& input = *child.input;
  if (input.scan) return HasStructs(input.schema);
  if (input.join) return ReadsStructs(input.join->left) || ReadsStructs(input.join->right);
  if (input.set_op) return ReadsStructs(input.set_op->left) || ReadsStructs(input.set_op->right);
  return input.iterate && (ReadsStructs(input.iterate->seed) || ReadsStructs(input.iterate->round.root) ||
                           std::ranges::any_of(input.iterate->inputs, in) || std::ranges::any_of(input.iterate->round.producers, in));
}

class Rewriter {
 public:
  explicit Rewriter(Needed needed) : needed_(std::move(needed)) {}
  JoinChild Visit(const JoinChild& child) {
    CheckStack();
    // Several branches can read the same part. Each copy of a scan would have the metadata of all files once more.
    auto& known = done_[{child.input.get(), child.plan.get()}];
    if (!known) known = Done{child, Rewrite(child)};
    return known->part;
  }
  void Visit(std::vector<SharedProducer>& producers) {
    for (auto& producer : producers) {
      auto part = Visit({producer.input, producer.plan});
      producer.input = std::move(part.input);
      producer.plan = std::move(part.plan);
    }
  }

 private:
  JoinChild Rewrite(const JoinChild& child) {
    const auto& input = child.input;
    if (input->scan) return ReadAlone(child, needed_);
    if (const auto& join = input->join) {
      auto left = Visit(join->left), right = Visit(join->right);
      if (Same(left, join->left) && Same(right, join->right)) return child;
      auto plan = std::make_shared<JoinPlan>(*join);
      plan->left = std::move(left);
      plan->right = std::move(right);
      return {std::make_shared<Input>(input->schema, std::shared_ptr<const JoinPlan>(std::move(plan))), child.plan};
    }
    if (const auto& both = input->set_op) {
      auto left = Visit(both->left), right = Visit(both->right);
      if (Same(left, both->left) && Same(right, both->right)) return child;
      return {std::make_shared<Input>(input->schema, std::make_shared<const SetPlan>(std::move(left), std::move(right), both->kind)), child.plan};
    }
    if (input->iterate) {
      auto plan = std::make_shared<IteratePlan>(*input->iterate);
      plan->seed = Visit(plan->seed);
      Visit(plan->inputs);
      Visit(plan->round.producers);
      plan->round.root = Visit(plan->round.root);
      return {std::make_shared<Input>(input->schema, std::shared_ptr<const IteratePlan>(std::move(plan))), child.plan};
    }
    return child;
  }
  static bool Same(const JoinChild& a, const JoinChild& b) { return a.input == b.input && a.plan == b.plan; }
  const Needed needed_;
  struct Done { JoinChild old, part; };  // The old one keeps the addresses in use.
  std::map<std::pair<const Input*, const BoundPlan*>, std::optional<Done>> done_;
};
}  // namespace

void ReadFieldsAlone(JoinChild& root, std::vector<SharedProducer>& producers) {
  if (!ReadsStructs(root) && std::ranges::none_of(producers, [](const auto& part) { return ReadsStructs({part.input, part.plan}); })) return;
  Rewriter rewriter(NeededAboveScans(root, producers));
  root = rewriter.Visit(root);
  rewriter.Visit(producers);
}
}  // namespace quixote::detail
