// SPDX-License-Identifier: MIT
#include "struct_fields.h"
#include "column_pruning.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "iterate.h"
#include "list_unnest.h"
#include "stack_guard.h"
#include "window.h"
#include <algorithm>
#include <array>
#include <map>
#include <numeric>
#include <optional>
#include <ranges>
#include <set>
#include <tuple>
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

void AddOnce(std::vector<FieldPath>& fields, const FieldPath& field) {
  if (std::ranges::find(fields, field) == fields.end()) fields.push_back(field);
}

// What a stage reads of the structs below it.
class Reads {
 public:
  // `alone` says that the scan does more with a column of its own than to hand it on.
  void Add(const BoundExpr& expr, bool alone) {
    CheckStack();
    if (!seen_[alone].insert(&expr).second) return;  // Expressions share the parts that they repeat.
    if (auto field = PathOf(expr)) {
      AddOnce(alone && !expr.type.is_nested() ? alone_ : others_, *field);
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
      if (!there) AddOnce(fields, field);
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

// Where the columns of an input are after it got more of them, and where some fields of its structs are, each as a column.
struct Layout {
  std::vector<size_t> columns, fields;
};
std::vector<size_t> Numbers(size_t first, size_t count) {
  std::vector<size_t> numbers(count);
  std::iota(numbers.begin(), numbers.end(), first);
  return numbers;
}

// Expressions over an input with that layout, whose fields are `fields`.
class Replacement {
 public:
  Replacement(const std::vector<FieldPath>& fields, const Schema& schema, const Layout& layout) : fields_(fields), schema_(schema), layout_(layout) {}
  // The expression itself if nothing changes for it.
  ExprPtr In(const ExprPtr& expr) {
    CheckStack();
    if (!expr) return expr;
    if (const auto known = done_.find(expr.get()); known != done_.end()) return known->second;
    auto result = expr;
    const auto path = PathOf(*expr);
    if (const auto at = path ? std::ranges::find(fields_, *path) : fields_.end(); at != fields_.end()) {
      result = Column(expr, layout_.fields[static_cast<size_t>(at - fields_.begin())]);
    } else if (expr->op == Op::Column) {
      if (layout_.columns[expr->column] != expr->column) {
        auto copy = std::make_shared<BoundExpr>(*expr);
        copy->column = layout_.columns[expr->column];
        result = std::move(copy);
      }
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
    // A scan gives a nested field in its struct, which has nothing else in it.
    if (field->type.is_nested() && field->op == Op::StructField && field->type != type) {
      auto copy = std::make_shared<BoundExpr>(*field);
      copy->column = 0;
      copy->left = Column(field->left, column);
      return copy;
    }
    return std::make_shared<BoundExpr>(BoundExpr{Op::Column, type, field->nullable, column});
  }
  const std::vector<FieldPath>& fields_;
  const Schema& schema_;
  const Layout& layout_;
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

// The names of the columns that FieldMover makes begin like this. No user can write such a name.
constexpr std::string_view kAskedFor{"\0field", 6};

// Whether the query wants only the rows with the first values of this column of the first stage.
bool IsKeyOfTopK(const std::vector<const BoundPlan*>& stages, size_t column) {
  return stages.size() > 2 && stages[2]->row_limit && std::ranges::find(stages[1]->order, column, &BoundPlan::OrderKey::column) != stages[1]->order.end();
}

JoinChild ReadAlone(const JoinChild& child, const NeededColumns& needed) {
  const auto& schema = child.input->schema;
  std::vector<const BoundPlan*> stages;
  for (const auto* stage = child.plan.get(); stage; stage = stage->upstream.get()) stages.push_back(stage);
  std::ranges::reverse(stages);
  const auto* stage = stages.front();
  if (!HasStructs(schema) || stage->ExtendsRows() || !stage->order.empty()) return child;
  // Row groups and pages can be left out by the bounds of a condition, or by those of the key of a top-K. A condition can still
  // come here from above a UNION ALL, see FieldMover::AskedBelow, and then it needs a column.
  Reads reads;
  for (const auto& condition : stage->predicates) reads.Add(*condition, true);
  const auto& wanted = needed.at(stage);
  const auto add = [&](const ExprPtr& value, size_t column) {
    if (wanted[column]) reads.Add(*value, IsKeyOfTopK(stages, column) || stage->schema.fields[column].name.starts_with(kAskedFor));
  };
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
  const Layout layout{Numbers(0, width), Numbers(width, fields.size())};
  Replacement replace(fields, input->schema, layout);
  replace.In(first->predicates);
  replace.In(first->keys);
  replace.In(first->values);
  return {std::move(input), WithFirstStage(*child.plan, std::move(first))};
}

// Looks for a part of the plan, and into each part only once, because many branches can share one.
template <class Fits>
class PartSearch {
 public:
  explicit PartSearch(Fits fits) : fits_(std::move(fits)) {}
  bool Finds(const JoinChild& child) {
    CheckStack();
    const auto& input = *child.input;
    if (!seen_.insert(&input).second || input.shared) return false;  // The part that is shared is among the producers.
    if (fits_(input)) return true;
    if (input.join) return Finds(input.join->left) || Finds(input.join->right);
    if (input.set_op) return Finds(input.set_op->left) || Finds(input.set_op->right);
    return input.iterate && (Finds(input.iterate->seed) || Finds(input.iterate->round.root) || Finds(input.iterate->inputs) || Finds(input.iterate->round.producers));
  }
  bool Finds(const std::vector<SharedProducer>& producers) {
    return std::ranges::any_of(producers, [&](const auto& part) { return Finds({part.input, part.plan}); });
  }

 private:
  const Fits fits_;
  std::unordered_set<const Input*> seen_;
};

class Rewriter {
 public:
  explicit Rewriter(NeededColumns needed) : needed_(std::move(needed)) {}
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
  const NeededColumns needed_;
  struct Done { JoinChild old, part; };  // The old one keeps the addresses in use.
  std::map<std::pair<const Input*, const BoundPlan*>, std::optional<Done>> done_;
};

// Takes the fields of structs out as early as possible: below the joins, sorts, limits, windows and UNION ALLs that only hand
// the structs on. The steps above get them as columns of their own. If nobody reads the struct then, PruneColumns drops it.
class FieldMover {
 public:
  FieldMover(const std::vector<SharedProducer>& producers, NeededColumns needed) : needed_(std::move(needed)) {
    for (const auto& part : producers) shared_.emplace(part.result.get(), Shared{{part.input, part.plan}, {}});
  }

  void Run(JoinChild& root, std::vector<SharedProducer>& producers) {
    const JoinChild old_root = root;  // Finished parts are found by the addresses of the old ones.
    Collect(root, {});
    // All readers of a shared part come before it here, so what they ask for is known.
    for (const auto& part : std::views::reverse(producers)) Collect({part.input, part.plan}, shared_.at(part.result.get()).asked);
    if (!found_) return;
    root = InOrder(Rewrite(old_root, {}), old_root);
    for (auto& part : producers) {
      const JoinChild old{part.input, part.plan};
      auto child = InOrder(Rewrite(old, shared_.at(part.result.get()).asked), old);
      part.input = std::move(child.input);
      part.plan = std::move(child.plan);
    }
  }

 private:
  using Fields = std::vector<FieldPath>;
  using Stages = std::vector<const BoundPlan*>;  // The first one reads the input.
  // A part in its new form, where `layout.fields` has the fields that were asked for.
  struct Moved {
    JoinChild child;
    Layout layout;
  };
  struct MovedInput {
    TreePtr<Input> input;
    Layout layout;
  };
  struct Shared {
    JoinChild part;
    Fields asked;
  };
  static constexpr size_t kNull = SIZE_MAX;

  static Stages StagesOf(const BoundPlan& top) {
    Stages stages;
    for (const auto* stage = &top; stage; stage = stage->upstream.get()) stages.push_back(stage);
    std::ranges::reverse(stages);
    return stages;
  }
  static bool IsLeaf(const Input& input) { return !input.join && !input.set_op && !input.shared; }

  // Where a stage has a field of one of its columns from: the same or a longer path into a column of its input, or kNull as the
  // number of the column if the struct is always NULL. Nothing if the stage makes the struct, or has to compare all of it.
  static std::optional<FieldPath> Below(const BoundPlan& stage, const FieldPath& field) {
    const auto column = field.column;
    if (stage.distinct != BoundPlan::Distinct::None) return {};
    switch (Classify(stage)) {
      case StageKind::SingleRow: case StageKind::Sort: case StageKind::Limit: return field;
      case StageKind::Window:
        if (!stage.window->pass_through.empty() || column >= stage.schema.fields.size() - stage.window->functions.size()) return {};
        return field;
      case StageKind::Call:
        if (column >= stage.call->pass_through.size()) return {};
        return FieldPath{stage.call->pass_through[column], field.path};
      case StageKind::Unnest: {
        const auto& outputs = stage.unnest->outputs;
        if (column >= outputs.size() || outputs[column].elements || outputs[column].series) return {};
        return FieldPath{outputs[column].column, field.path};
      }
      case StageKind::Project: {
        const auto& value = *stage.values[column];
        if (value.op == Op::TypedNull) return FieldPath{kNull, {}};
        if (value.op == Op::Column) return FieldPath{value.column, field.path};
        auto path = PathOf(value);
        if (path) path->path.insert(path->path.end(), field.path.begin(), field.path.end());
        return path;
      }
      case StageKind::Aggregate: case StageKind::HostGroups: break;
    }
    return {};
  }

  // Whether a field can be taken out below the first `count` stages, down to a table or a file.
  bool Passes(const Stages& stages, size_t count, const Input& input, FieldPath field) {
    while (count) {
      auto below = Below(*stages[--count], field);
      if (!below) return false;
      if (below->column == kNull) return true;
      field = std::move(*below);
    }
    return Passes(input, field);
  }
  bool Passes(const JoinChild& child, const FieldPath& field) {
    CheckStack();
    const std::tuple key{child.input.get(), child.plan.get(), field.column};
    if (const auto known = passes_.find(key); known != passes_.end()) return known->second;
    const auto stages = StagesOf(*child.plan);
    const bool passes = Passes(stages, stages.size(), *child.input, field);
    passes_.emplace(key, passes);
    return passes;
  }
  bool Passes(const Input& input, const FieldPath& field) {
    if (const auto* join = input.join.get()) {
      if (!CanGrow(*join)) return false;
      const auto [right, inside] = SideOf(*join, field);
      return Passes(right ? join->right : join->left, inside);
    }
    if (const auto* both = input.set_op.get()) return both->kind == SetKind::UnionAll && Passes(both->left, field) && Passes(both->right, field);
    if (!input.shared) return true;
    return Passes(shared_.at(input.shared.get()).part, field);
  }
  static bool CanGrow(const JoinPlan& join) { return join.output_columns.empty() && !(join.asof && join.asof->aggregates); }

  // The side of a join that a field comes from, right or not, and the field there. The first one is for a field of the output,
  // the second one for a field that the condition reads.
  static std::pair<bool, FieldPath> SideOf(const JoinPlan& join, const FieldPath& field) {
    if (join.type == JoinType::RightSemi || join.type == JoinType::RightAnti) return {true, field};
    return SideOfPair(join, field);
  }
  static std::pair<bool, FieldPath> SideOfPair(const JoinPlan& join, const FieldPath& field) {
    const auto left = join.left.plan->schema.fields.size();
    if (field.column < left) return {false, field};
    return {true, {field.column - left, field.path}};
  }

  // The fields that each stage asks of its input, if `asked` is asked of the last stage.
  std::vector<Fields> AskedBelow(const Stages& stages, const Input& input, const Fields& asked) {
    std::vector<Fields> below(stages.size());
    for (size_t i = stages.size(); i-- > 0;) {
      const auto& stage = *stages[i];
      for (const auto& field : i + 1 < stages.size() ? below[i + 1] : asked)
        if (const auto from = Below(stage, field); from->column != kNull) AddOnce(below[i], *from);
      const auto kind = Classify(stage);
      if (!i && IsLeaf(input) && (kind == StageKind::Project || kind == StageKind::Aggregate)) break;  // It takes them out itself.
      Reads reads;
      const auto read = [&](const std::vector<ExprPtr>& list, bool alone = false) { for (const auto& expr : list) reads.Add(*expr, alone); };
      // A condition can move into the branches of a UNION ALL, and then the bounds of files count: see MoveFiltersIntoUnions.
      read(stage.predicates, !i && input.set_op);
      read(stage.keys);
      const auto& wanted = needed_.at(&stage);
      for (size_t v = 0; v < stage.values.size(); ++v)
        if (wanted[stage.keys.size() + v]) reads.Add(*stage.values[v], false);
      if (stage.call) read(stage.call->arguments.values);
      if (stage.host_groups) {
        read(stage.host_groups->groups.keys);
        read(stage.host_groups->groups.values);
        for (const auto& call : stage.host_groups->calls) {
          read(call.arguments.values);
          read(call.arguments.predicates);
        }
      }
      for (const auto& field : reads.Fields())
        if (Passes(stages, i, input, field)) AddOnce(below[i], field);
    }
    return below;
  }
  struct AskedOfSides { Fields left, right, condition; };
  AskedOfSides AskedOf(const JoinPlan& join, const Fields& asked) {
    AskedOfSides out;
    const auto add = [&](const std::pair<bool, FieldPath>& field) { AddOnce(field.first ? out.right : out.left, field.second); };
    for (const auto& field : asked) add(SideOf(join, field));
    if (!join.filter || !CanGrow(join)) return out;
    Reads reads;
    for (const auto& condition : join.filter->predicates) reads.Add(*condition, false);
    for (auto& field : reads.Fields()) {
      const auto side = SideOfPair(join, field);
      if (!Passes(side.first ? join.right : join.left, side.second)) continue;
      add(side);
      out.condition.push_back(std::move(field));
    }
    return out;
  }

  void Collect(const JoinChild& child, const Fields& asked) {
    CheckStack();
    if (!collected_.emplace(child.input.get(), child.plan.get(), asked).second) return;
    const auto below = AskedBelow(StagesOf(*child.plan), *child.input, asked);
    const auto& of_input = below.front();
    found_ = found_ || std::ranges::any_of(below, [](const auto& fields) { return !fields.empty(); });
    if (const auto* join = child.input->join.get()) {
      const auto sides = AskedOf(*join, of_input);
      Collect(join->left, sides.left);
      Collect(join->right, sides.right);
    } else if (const auto* both = child.input->set_op.get()) {
      Collect(both->left, of_input);
      Collect(both->right, of_input);
    } else if (child.input->shared) {
      for (const auto& field : of_input) AddOnce(shared_.at(child.input->shared.get()).asked, field);
    }
  }

  // The place of a field that is among the `asked` ones.
  static size_t PlaceOf(const Fields& asked, const Layout& layout, const FieldPath& field) {
    return layout.fields[static_cast<size_t>(std::ranges::find(asked, field) - asked.begin())];
  }
  static ExprPtr ColumnAt(const Schema& schema, size_t column) {
    return std::make_shared<BoundExpr>(BoundExpr{Op::Column, schema.fields[column].type, schema.fields[column].nullable, column});
  }
  static ExprPtr FieldAt(const Schema& schema, const FieldPath& field) {
    auto expr = ColumnAt(schema, field.column);
    for (const auto child : field.path) {
      const auto& inner = expr->type.fields()[child];
      auto taken = std::make_shared<BoundExpr>(BoundExpr{Op::StructField, inner.type, expr->nullable || inner.nullable, child});
      taken->left = expr;
      expr = std::move(taken);
    }
    return expr;
  }
  std::string NewName() { return std::string(kAskedFor) + std::to_string(names_++); }
  Field NewField(const BoundExpr& value) {
    return {NewName(), value.type, value.nullable, {}};
  }
  void AddValue(BoundPlan& stage, ExprPtr value) {
    stage.schema.fields.push_back(NewField(*value));
    stage.values.push_back(std::move(value));
  }
  // A column that a stage only hands on. It keeps its name, so that a stage without any other work is seen as such. But if the
  // query has the struct under two names, the stage hands on its field twice.
  void AddField(std::vector<Field>& fields, Field field) {
    if (std::ranges::find(fields, field.name, &Field::name) != fields.end()) field.name = NewName();
    fields.push_back(std::move(field));
  }
  void AddColumn(BoundPlan& stage, const Schema& input, size_t column) {
    AddField(stage.schema.fields, input.fields[column]);
    stage.values.push_back(ColumnAt(input, column));
  }

  // The part with the columns of `old` in their places, and behind them those with the fields.
  static JoinChild InOrder(Moved moved, const JoinChild& old) {
    const auto width = old.plan->schema.fields.size();
    const auto& schema = moved.child.plan->schema;
    auto columns = std::move(moved.layout.columns);
    columns.insert(columns.end(), moved.layout.fields.begin(), moved.layout.fields.end());
    if (columns == Numbers(0, schema.fields.size())) return std::move(moved.child);
    auto stage = std::make_shared<BoundPlan>();
    stage->schema.metadata = schema.metadata;
    for (size_t c = 0; c < columns.size(); ++c) {
      stage->schema.fields.push_back(c < width ? old.plan->schema.fields[c] : schema.fields[columns[c]]);
      stage->values.push_back(ColumnAt(schema, columns[c]));
    }
    stage->upstream = std::move(moved.child.plan);
    return {std::move(moved.child.input), std::move(stage)};
  }

  // Several branches can read the same part. If they ask for the same, they go on doing so.
  Moved Rewrite(const JoinChild& child, const Fields& asked) {
    CheckStack();
    auto& known = done_[{child.input.get(), child.plan.get(), asked}];
    if (!known) known = RewritePart(child, asked);
    return *known;
  }

  Moved RewritePart(const JoinChild& child, const Fields& asked) {
    const auto stages = StagesOf(*child.plan);
    const auto below = AskedBelow(stages, *child.input, asked);
    const bool leaf = IsLeaf(*child.input);
    auto [input, layout] = leaf ? MovedInput{child.input, {Numbers(0, child.input->schema.fields.size()), {}}} : RewriteInput(child.input, below.front());
    std::shared_ptr<const BoundPlan> upstream;
    if (leaf && !below.front().empty() && Classify(*stages.front()) != StageKind::Project) {
      // A stage that computes nothing reads the table. So another one takes the fields out before it.
      auto first = std::make_shared<BoundPlan>(BindInput(input->schema));
      layout.fields = Numbers(first->values.size(), below.front().size());
      for (const auto& field : below.front()) AddValue(*first, FieldAt(input->schema, field));
      upstream = std::move(first);
    }
    bool changed = upstream != nullptr;
    for (size_t i = 0; i < stages.size(); ++i) {
      const auto& old_input = i ? stages[i - 1]->schema : child.input->schema;
      const auto& new_input = upstream ? upstream->schema : i ? old_input : input->schema;
      const auto& above = i + 1 < stages.size() ? below[i + 1] : asked;
      changed = changed || !above.empty() || new_input.fields.size() != old_input.fields.size();
      if (!changed) {
        layout = {Numbers(0, stages[i]->schema.fields.size()), {}};
        continue;
      }
      auto stage = std::make_shared<BoundPlan>(*stages[i]);
      if (upstream) stage->upstream = upstream;
      layout = RewriteStage(*stages[i], *stage, new_input, below[i], layout, above);
      upstream = std::move(stage);
    }
    return {{std::move(input), changed ? std::move(upstream) : child.plan}, std::move(layout)};
  }

  // `below` are the fields that the input has as columns now. If `layout` has no place for them, they are still in their structs.
  // `above` are those that the next stage asks for.
  Layout RewriteStage(const BoundPlan& old, BoundPlan& stage, const Schema& input, const Fields& below, const Layout& layout, const Fields& above) {
    const bool taken = layout.fields.size() == below.size();
    const Fields none;
    Replacement replace(taken ? below : none, input, layout);
    const auto from = [&](const FieldPath& field) { return PlaceOf(below, layout, *Below(old, field)); };
    const auto kind = Classify(old);
    const auto& fields = old.schema.fields;
    auto& out = stage.schema.fields;
    Layout result;
    switch (kind) {
      case StageKind::SingleRow: case StageKind::Sort: case StageKind::Limit: case StageKind::Window: {
        // All columns of the input in its order, and behind them those of a window.
        const auto passed = fields.size() - (old.window ? old.window->functions.size() : 0);
        out = input.fields;
        for (size_t c = 0; c < passed; ++c) out[layout.columns[c]] = fields[c];
        if (kind == StageKind::SingleRow) for (auto& field : out) field.nullable = true;
        stage.values.clear();
        for (size_t c = 0; c < out.size(); ++c) stage.values.push_back(ColumnAt(stage.schema, c));
        // A window drops the last columns of its input, which only its functions read. Here they pass, behind the others.
        result.columns.assign(layout.columns.begin(), layout.columns.begin() + static_cast<ptrdiff_t>(passed));
        for (const auto& field : above) result.fields.push_back(from(field));
        for (auto& key : stage.order) key.column = layout.columns[key.column];
        if (!old.window) break;
        auto window = std::make_shared<WindowPlan>(*old.window);
        for (auto& key : window->keys) key.column = layout.columns[key.column];
        for (auto& function : window->functions) {
          // The others name a column that need not be there: the input can have none.
          if (WindowFunctionHasInput(function.op)) function.column = layout.columns[function.column];
          if (HasSecondColumn(function.op)) function.by = layout.columns[function.by];
        }
        stage.window = std::move(window);
        for (auto c = passed; c < fields.size(); ++c) {
          result.columns.push_back(out.size());
          out.push_back(fields[c]);
        }
        break;
      }
      case StageKind::Call: {
        auto call = std::make_shared<CallPlan>(*old.call);
        const auto passed = call->pass_through.size();
        for (auto& column : call->pass_through) column = layout.columns[column];
        replace.In(call->arguments.values);
        out.resize(passed);
        for (const auto& field : above) {
          const auto column = from(field);
          call->pass_through.push_back(column);
          auto value = std::make_shared<BoundExpr>(*ColumnAt(input, column));
          value->column = out.size();
          AddField(out, input.fields[column]);
          stage.values.push_back(std::move(value));
        }
        stage.call = std::move(call);
        result = {Numbers(0, passed), Numbers(passed, above.size())};
        for (auto c = passed; c < fields.size(); ++c) {
          result.columns.push_back(out.size());
          out.push_back(fields[c]);
        }
        break;
      }
      case StageKind::Unnest: {
        auto unnest = std::make_shared<UnnestPlan>(*old.unnest);
        const auto passed = unnest->outputs.size();
        const auto move = [&](size_t& column) { column = layout.columns[column]; };
        for (auto& output : unnest->outputs) move(output.column);
        for (auto& list : unnest->lists) move(list);
        if (auto& gap = unnest->gap) {
          move(gap->time);
          move(gap->next);
          for (auto& column : gap->series) move(column);
        }
        out.resize(passed);
        for (const auto& field : above) {
          unnest->outputs.push_back({from(field), false});
          AddField(out, input.fields[from(field)]);
        }
        stage.unnest = std::move(unnest);
        result = {Numbers(0, passed), Numbers(passed, above.size())};
        for (auto c = passed; c < fields.size(); ++c) {
          result.columns.push_back(out.size());
          out.push_back(fields[c]);
        }
        break;
      }
      case StageKind::HostGroups: {
        auto step = std::make_shared<HostGroupPlan>(*old.host_groups);
        replace.In(step->groups.keys);
        replace.In(step->groups.values);
        for (auto& call : step->calls) {
          replace.In(call.arguments.values);
          replace.In(call.arguments.predicates);
        }
        stage.host_groups = std::move(step);
        result.columns = Numbers(0, fields.size());
        break;
      }
      case StageKind::Aggregate: case StageKind::Project:
        replace.In(stage.predicates);
        replace.In(stage.keys);
        replace.In(stage.values);
        for (const auto& field : above) {
          const auto source = *Below(old, field);
          if (source.column == kNull) {
            const auto type = FieldAt(old.schema, field)->type;
            AddValue(stage, std::make_shared<BoundExpr>(BoundExpr{Op::TypedNull, type, true}));
          } else if (taken) {
            AddColumn(stage, input, PlaceOf(below, layout, source));
          } else {
            AddValue(stage, FieldAt(input, source));
          }
        }
        result = {Numbers(0, fields.size()), Numbers(fields.size(), above.size())};
        break;
    }
    return result;
  }

  MovedInput RewriteInput(const TreePtr<Input>& input, const Fields& asked) {
    if (input->join) return RewriteJoin(input, asked);
    const auto width = input->schema.fields.size();
    const Layout same{Numbers(0, width), {}};
    auto schema = input->schema;
    if (const auto* both = input->set_op.get()) {
      auto left = InOrder(Rewrite(both->left, asked), both->left);
      // Two sides that are one part stay one, so that later steps do not do everything twice.
      auto right = both->left.input == both->right.input && both->left.plan == both->right.plan ? left : InOrder(Rewrite(both->right, asked), both->right);
      if (left.plan == both->left.plan && right.plan == both->right.plan && left.input == both->left.input && right.input == both->right.input)
        return {input, same};
      for (size_t c = width; c < width + asked.size(); ++c) {
        auto& field = schema.fields.emplace_back(left.plan->schema.fields[c]);
        field.nullable = field.nullable || right.plan->schema.fields[c].nullable;
      }
      auto plan = std::make_shared<const SetPlan>(std::move(left), std::move(right), both->kind);
      return {std::make_shared<Input>(std::move(schema), std::move(plan)), {same.columns, Numbers(width, asked.size())}};
    }
    // The part has the fields that any of its readers asks for.
    const auto& all = shared_.at(input->shared.get()).asked;
    if (all.empty()) return {input, same};
    for (const auto& field : all) schema.fields.push_back(NewField(*FieldAt(input->schema, field)));
    const Layout wide{same.columns, Numbers(width, all.size())};
    Layout layout{same.columns, {}};
    for (const auto& field : asked) layout.fields.push_back(PlaceOf(all, wide, field));
    auto copy = std::make_shared<Input>(*input);
    copy->schema = std::move(schema);
    return {std::move(copy), std::move(layout)};
  }

  MovedInput RewriteJoin(const TreePtr<Input>& input, const Fields& asked) {
    const auto& join = *input->join;
    const auto sides = AskedOf(join, asked);
    auto left = Rewrite(join.left, sides.left), right = Rewrite(join.right, sides.right);
    if (!CanGrow(join)) {
      left = {InOrder(std::move(left), join.left), {Numbers(0, join.left.plan->schema.fields.size()), {}}};
      right = {InOrder(std::move(right), join.right), {Numbers(0, join.right.plan->schema.fields.size()), {}}};
    }
    const auto old_left = join.left.plan->schema.fields.size(), new_left = left.child.plan->schema.fields.size();
    const auto new_right = right.child.plan->schema.fields.size();
    auto plan = std::make_shared<JoinPlan>(join);
    for (auto& key : plan->left_keys) key = left.layout.columns[key];
    for (auto& key : plan->right_keys) key = right.layout.columns[key];
    if (plan->asof) {
      plan->asof->left_time = left.layout.columns[join.asof->left_time];
      plan->asof->right_time = right.layout.columns[join.asof->right_time];
    }
    // The columns of both sides, one behind the other, and where the fields of `wanted` are among them.
    const auto both = [&](const Fields& wanted) {
      Layout layout{left.layout.columns, {}};
      for (const auto column : right.layout.columns) layout.columns.push_back(new_left + column);
      for (const auto& field : wanted) {
        const auto [is_right, inside] = SideOfPair(join, field);
        layout.fields.push_back(is_right ? new_left + PlaceOf(sides.right, right.layout, inside) : PlaceOf(sides.left, left.layout, inside));
      }
      return layout;
    };
    // Both sides can be the same part, with the same names.
    std::vector<std::string> right_names;
    for (size_t c = 0; c < new_right; ++c) right_names.push_back(NewName());
    const auto type = join.type;
    const bool only_left = type == JoinType::LeftSemi || type == JoinType::LeftAnti;
    const bool only_right = type == JoinType::RightSemi || type == JoinType::RightAnti;
    const auto grown = [&](const Schema& old, bool with_left, bool with_right, bool outer) {
      Schema schema{{}, old.metadata};
      const auto add = [&](const Moved& side, size_t first, size_t new_first, bool nulls) {
        for (size_t c = 0; c < side.child.plan->schema.fields.size(); ++c) {
          auto field = side.child.plan->schema.fields[c];
          if (&side == &right) field.name = right_names[c];
          field.nullable = field.nullable || (outer && nulls);
          schema.fields.push_back(std::move(field));
        }
        for (size_t c = 0; c < side.layout.columns.size(); ++c) schema.fields[new_first + side.layout.columns[c]] = old.fields[first + c];
      };
      if (with_left) add(left, 0, 0, type == JoinType::Right || type == JoinType::Full);
      if (with_right) add(right, with_left ? old_left : 0, with_left ? new_left : 0, type == JoinType::Left || type == JoinType::Full);
      return schema;
    };
    const bool wider = new_left != old_left || new_right != join.right.plan->schema.fields.size();
    auto schema = input->schema;
    Layout layout{Numbers(0, schema.fields.size()), {}};
    if (wider) {
      if (!join.combined.fields.empty()) plan->combined = grown(join.combined, true, true, false);
      if (join.filter) {
        const auto where = both(sides.condition);
        auto filter = BindInput(plan->combined);
        filter.predicates = join.filter->predicates;
        Replacement(sides.condition, plan->combined, where).In(filter.predicates);
        plan->filter = std::move(filter);
      }
      plan->schema = grown(join.schema, !only_right, !only_left, true);
      schema = grown(input->schema, !only_right, !only_left, true);
      if (only_left || only_right) {
        const auto& side = only_left ? left : right;
        layout = {side.layout.columns, {}};
        for (const auto& field : asked) layout.fields.push_back(PlaceOf(only_left ? sides.left : sides.right, side.layout, field));
      } else {
        layout = both(asked);
      }
    }
    if (!wider && left.child.input == join.left.input && right.child.input == join.right.input && left.child.plan == join.left.plan &&
        right.child.plan == join.right.plan) return {input, std::move(layout)};
    plan->left = std::move(left.child);
    plan->right = std::move(right.child);
    return {std::make_shared<Input>(std::move(schema), std::shared_ptr<const JoinPlan>(std::move(plan))), std::move(layout)};
  }

  const NeededColumns needed_;
  std::unordered_map<const SharedResult*, Shared> shared_;
  std::map<std::tuple<const Input*, const BoundPlan*, size_t>, bool> passes_;
  std::set<std::tuple<const Input*, const BoundPlan*, Fields>> collected_;
  std::map<std::tuple<const Input*, const BoundPlan*, Fields>, std::optional<Moved>> done_;
  bool found_ = false;
  size_t names_ = 0;
};

}  // namespace

void ReadFieldsAlone(JoinChild& root, std::vector<SharedProducer>& producers) {
  // Most queries have no structs, and nothing else is done for these.
  PartSearch structs([](const Input& input) { return !input.join && !input.set_op && !input.iterate && HasStructs(input.schema); });
  if (!structs.Finds(root) && !structs.Finds(producers)) return;
  // The rounds of a recursion can read a shared part as well, and FieldMover does not look into them.
  PartSearch recursions([](const Input& input) { return input.iterate != nullptr; });
  if (!recursions.Finds(root) && !recursions.Finds(producers))
    FieldMover(producers, NeededOf(root, producers)).Run(root, producers);
  Rewriter rewriter(NeededOf(root, producers));
  root = rewriter.Visit(root);
  rewriter.Visit(producers);
}
}  // namespace quixote::detail
