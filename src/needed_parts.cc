// SPDX-License-Identifier: MIT
#include "needed_parts.h"
#include "column_pruning.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "iterate.h"
#include "list_unnest.h"
#include "part_search.h"
#include "stack_guard.h"
#include "window.h"
#include <algorithm>
#include <deque>
#include <map>
#include <optional>
#include <ranges>
#include <tuple>
#include <unordered_map>
#include <unordered_set>

namespace quixote::detail {
Type Narrowed(const Type& type, const Parts& parts) {
  CheckStack();
  if (parts.all) return type;
  std::vector<Field> fields;
  for (size_t i = 0; i < parts.places.size(); ++i) {
    auto& field = fields.emplace_back(type.fields()[parts.places[i]]);
    field.type = Narrowed(field.type, parts.parts[i]);
  }
  if (type.id() == TypeId::kStruct) return Type::Struct(std::move(fields));
  return type.offset_width() == 8 ? Type::LargeList(std::move(fields.front())) : Type::List(std::move(fields.front()));
}

namespace {
using ExprPtr = std::shared_ptr<const BoundExpr>;

// Whether the operation asks a list only how many elements it has, and which of them are NULL.
bool OnlyCounts(const BoundExpr& expr) { return expr.op == Op::ListLength || (expr.op == Op::ListReduce && static_cast<Op>(expr.value) == Op::Count); }

bool HasStruct(const Type& type) {
  CheckStack();
  return type.id() == TypeId::kStruct || (type.is_list() && HasStruct(type.value_field().type));
}

// Whether some values of the type are there, and how many a list has, but nothing else.
Parts Presence() { return {false, {}, {}}; }
Parts OnlyPart(size_t place, Parts parts) { return {false, {place}, {std::move(parts)}}; }

// What is read of the part in this place. Of one that is not among them, only its presence matters.
Parts PartAt(const Parts& parts, size_t place) {
  if (parts.all) return {};
  const auto at = std::ranges::find(parts.places, place);
  return at == parts.places.end() ? Presence() : parts.parts[static_cast<size_t>(at - parts.places.begin())];
}

void AddParts(Parts& to, const Parts& more) {
  CheckStack();
  if (to.all || more.all) return void(to = Parts{});
  for (size_t i = 0; i < more.places.size(); ++i) {
    const auto at = std::ranges::lower_bound(to.places, more.places[i]);
    const auto index = at - to.places.begin();
    if (at != to.places.end() && *at == more.places[i]) {
      AddParts(to.parts[static_cast<size_t>(index)], more.parts[i]);
    } else {
      to.places.insert(at, more.places[i]);
      to.parts.insert(to.parts.begin() + index, more.parts[i]);
    }
  }
}

// The same for a type, as a scan can read it: a struct has one field at least, and everything is `all`.
Parts Settled(const Type& type, const Parts& parts) {
  CheckStack();
  const auto fields = type.fields();
  if (parts.all || !type.is_nested() || type.id() == TypeId::kMap || fields.empty()) return {};
  Parts out = Presence();
  bool all = true;
  const auto add = [&](size_t place, const Parts& inside) {
    out.places.push_back(place);
    out.parts.push_back(Settled(fields[place].type, inside));
    all = all && out.parts.back().all;
  };
  if (type.is_list()) {
    add(0, PartAt(parts, 0));
  } else {
    for (size_t i = 0; i < parts.places.size(); ++i) add(parts.places[i], parts.parts[i]);
    if (out.places.empty()) {
      // Any field says which structs are there. The smallest one is a number.
      const auto cost = [](const Field& field) { return field.type.is_nested() ? 2 : field.type.has_byte_offsets() ? 1 : 0; };
      add(static_cast<size_t>(std::ranges::min_element(fields, {}, cost) - fields.begin()), Presence());
    }
    all = all && out.places.size() == fields.size();
  }
  if (all) return {};
  return out;
}

// For each column. Nothing for a column that nobody reads.
using Needs = std::vector<std::optional<Parts>>;
void AddNeed(std::optional<Parts>& to, const Parts& more) {
  if (to) AddParts(*to, more);
  else to = more;
}
void AddNeeds(Needs& to, const Needs& more) {
  for (size_t c = 0; c < more.size(); ++c) if (more[c]) AddNeed(to[c], *more[c]);
}

// What expressions read of the columns below them, or of the parts that a function over lists hands to its value.
class Reads {
 public:
  explicit Reads(size_t columns) : columns(columns) {}
  void Add(const BoundExpr& expr, const Parts& need = {}) {
    CheckStack();
    // Expressions share the parts that they repeat.
    auto& known = done_[&expr];
    auto more = known.value_or(Presence());
    if (!expr.type.is_nested()) more = Parts{};
    else AddParts(more, need);
    if (known && *known == more) return;
    known = more;
    if (OnlyCounts(expr)) return Add(*expr.left, Presence());
    switch (expr.op) {
      case Op::Column: return AddNeed(columns[expr.column], more);
      case Op::CastPart: return AddNeed(parts[expr.column], more);
      case Op::StructField: return Add(*expr.left, OnlyPart(expr.column, more));
      case Op::ListElement: return Add(*expr.left, OnlyPart(0, more));
      case Op::IsNull: case Op::IsNotNull: return Add(*expr.left, Presence());
      case Op::Slice:
        Add(*expr.left, more);
        Add(*expr.right);
        if (expr.otherwise) Add(*expr.otherwise);
        return;
      case Op::ListApply: {
        Reads inside(0);
        for (const auto& part : expr.part_casts) inside.Add(*part, &part == &expr.part_casts.back() ? PartAt(more, 0) : Parts{});
        Add(*expr.left, OnlyPart(0, inside.parts[0].value_or(Presence())));
        for (size_t i = 0; i < expr.fields.size(); ++i) Add(*expr.fields[i], inside.parts[i + 2].value_or(Presence()));
        return;
      }
      default:
        for (const auto* part : {&expr.left, &expr.right, &expr.otherwise}) if (*part) Add(**part);
        for (const auto& part : expr.fields) Add(*part);
    }
  }
  void Add(const std::vector<ExprPtr>& expressions) { for (const auto& expr : expressions) Add(*expr); }
  Needs columns;
  std::map<size_t, std::optional<Parts>> parts;

 private:
  std::unordered_map<const BoundExpr*, std::optional<Parts>> done_;
};

// Expressions over columns that have only these parts now.
class Retyping {
 public:
  explicit Retyping(std::vector<Parts> columns, std::vector<Parts> parts = {}) : columns_(std::move(columns)), parts_(std::move(parts)) {}
  struct Result {
    ExprPtr expr;
    Parts parts;
  };
  const Result& In(const ExprPtr& expr) {
    CheckStack();
    if (const auto known = done_.find(expr.get()); known != done_.end()) return known->second;
    return done_.emplace(expr.get(), Of(expr)).first->second;
  }
  void In(std::vector<ExprPtr>& expressions) {
    for (auto& expr : expressions) expr = In(expr).expr;
  }

 private:
  Result Of(const ExprPtr& expr) {
    auto copy = std::make_shared<BoundExpr>(*expr);
    Parts parts;
    if (OnlyCounts(*expr) || expr->op == Op::IsNull || expr->op == Op::IsNotNull) {
      copy->left = In(expr->left).expr;
      return {copy->left == expr->left ? expr : ExprPtr(std::move(copy)), {}};
    }
    switch (expr->op) {
      case Op::Column: case Op::CastPart: {
        const auto& known = expr->op == Op::Column ? columns_ : parts_;
        if (expr->op == Op::Column || expr->column < known.size()) parts = known[expr->column];
        copy->type = Narrowed(expr->type, parts);
        break;
      }
      case Op::StructField: case Op::ListElement: case Op::Slice: {
        const auto& left = In(expr->left);
        if (left.parts.all) return Plain(expr);
        copy->left = left.expr;
        if (expr->op == Op::StructField) {
          copy->column = static_cast<size_t>(std::ranges::find(left.parts.places, expr->column) - left.parts.places.begin());
          parts = left.parts.parts.at(copy->column);
          copy->type = left.expr->type.fields()[copy->column].type;
        } else if (expr->op == Op::ListElement) {
          parts = left.parts.parts.at(0);
          copy->type = left.expr->type.value_field().type;
        } else {
          parts = left.parts;
          copy->type = left.expr->type;
          copy->right = Whole(expr->right);
          copy->otherwise = Whole(expr->otherwise);
        }
        break;
      }
      case Op::ListApply: {
        const auto& left = In(expr->left);
        copy->left = left.expr;
        std::vector<Parts> inside{PartAt(left.parts, 0), {}};
        for (auto& field : copy->fields) {
          const auto& result = In(field);
          inside.push_back(result.parts);
          field = result.expr;
        }
        Retyping body({}, std::move(inside));
        for (auto& part : copy->part_casts) {
          const auto& result = body.In(part);
          part = result.expr;
          parts = result.parts;
        }
        if (!parts.all) parts = OnlyPart(0, std::move(parts));
        copy->type = Narrowed(expr->type, parts);
        break;
      }
      default: return Plain(expr);
    }
    if (parts.all && copy->left == expr->left && copy->fields == expr->fields && copy->part_casts == expr->part_casts) return {expr, {}};
    return {std::move(copy), std::move(parts)};
  }
  // An operation that reads all of its operands.
  Result Plain(const ExprPtr& expr) {
    const ExprPtr left = Whole(expr->left), right = Whole(expr->right), otherwise = Whole(expr->otherwise);
    std::vector<TreePtr<const BoundExpr>> fields;
    for (const auto& field : expr->fields) fields.emplace_back(Whole(field));
    if (left == expr->left && right == expr->right && otherwise == expr->otherwise && fields == expr->fields) return {expr, {}};
    auto copy = std::make_shared<BoundExpr>(*expr);
    copy->left = left;
    copy->right = right;
    copy->otherwise = otherwise;
    copy->fields = std::move(fields);
    return {std::move(copy), {}};
  }
  ExprPtr Whole(const ExprPtr& expr) {
    if (!expr) return expr;
    const auto& result = In(expr);
    if (!result.parts.all) throw EngineError(ErrorCode::Internal, "a step reads a part of a column that the scan has left out");
    return result.expr;
  }
  const std::vector<Parts> columns_, parts_;
  std::unordered_map<const BoundExpr*, Result> done_;
};

void Retype(Schema& schema, std::span<const Parts> parts) {
  for (size_t c = 0; c < parts.size(); ++c) schema.fields[c].type = Narrowed(schema.fields[c].type, parts[c]);
}

class PartsReader {
 public:
  explicit PartsReader(const std::vector<SharedProducer>& producers) {
    for (const auto& part : producers) shared_.emplace(part.result.get(), Shared{Needs(part.plan->schema.fields.size()), {}});
  }

  void Run(JoinChild& root, std::vector<SharedProducer>& producers) {
    const JoinChild old_root = root;  // Finished parts are found by the addresses of the old ones.
    const std::vector<SharedProducer> old = producers;
    const Needs whole(root.plan->schema.fields.size(), Parts{});
    Collect(root, whole);
    // All readers of a shared part come before it here, so what they read is known. And it comes before them below.
    for (const auto& part : std::views::reverse(old)) Collect({part.input, part.plan}, shared_.at(part.result.get()).needs);
    for (size_t i = 0; i < old.size(); ++i) {
      auto& shared = shared_.at(old[i].result.get());
      const auto& done = Rewrite({old[i].input, old[i].plan}, shared.needs);
      producers[i].input = done.child.input;
      producers[i].plan = done.child.plan;
      shared.parts = done.parts;
    }
    root = Rewrite(old_root, whole).child;
  }

 private:
  using Stages = std::vector<const BoundPlan*>;  // The first one reads the input.
  struct Done {
    JoinChild child;
    std::vector<Parts> parts;  // that its columns have now
  };
  struct DoneInput {
    TreePtr<Input> input;
    std::vector<Parts> parts;
  };
  struct Shared {
    Needs needs;
    std::vector<Parts> parts;
  };

  static Stages StagesOf(const BoundPlan& top) {
    Stages stages;
    for (const auto* stage = &top; stage; stage = stage->upstream.get()) stages.push_back(stage);
    std::ranges::reverse(stages);
    return stages;
  }

  // The column of the input that a stage hands on as this one of its own, if it does nothing else.
  static std::optional<size_t> Source(const BoundPlan& stage, size_t column) {
    if (stage.distinct != BoundPlan::Distinct::None) return {};
    switch (Classify(stage)) {
      case StageKind::SingleRow: case StageKind::Sort: case StageKind::Limit: return column;
      case StageKind::Window: {
        const auto passed = stage.schema.fields.size() - stage.window->functions.size();
        if (column >= passed) return {};
        return stage.window->pass_through.empty() ? column : stage.window->pass_through[column];
      }
      case StageKind::Call:
        if (column < stage.call->pass_through.size()) return stage.call->pass_through[column];
        return {};
      case StageKind::Unnest:
        if (column < stage.unnest->outputs.size() && !stage.unnest->outputs[column].elements) return stage.unnest->outputs[column].column;
        return {};
      case StageKind::Project:
        if (column < stage.values.size() && stage.values[column]->op == Op::Column) return stage.values[column]->column;
        return {};
      case StageKind::Aggregate: case StageKind::HostGroups: break;
    }
    return {};
  }

  // What a stage reads of the columns of its input, if this is read of its own.
  static Needs Below(const BoundPlan& stage, size_t width, const Needs& above) {
    Reads reads(width);
    auto& needs = reads.columns;
    const auto whole = [&](size_t column) { AddNeed(needs[column], {}); };
    const auto kind = Classify(stage);
    reads.Add(stage.predicates);
    reads.Add(stage.keys);
    if (kind == StageKind::Aggregate || (kind == StageKind::Project && stage.distinct != BoundPlan::Distinct::None)) {
      reads.Add(stage.values);
      return needs;
    }
    if (kind == StageKind::Project) {
      for (size_t v = 0; v < stage.values.size(); ++v) if (above[v]) reads.Add(*stage.values[v], *above[v]);
      return needs;
    }
    if (kind == StageKind::HostGroups) {
      reads.Add(stage.host_groups->groups.predicates);
      reads.Add(stage.host_groups->groups.keys);
      reads.Add(stage.host_groups->groups.values);
      for (const auto& call : stage.host_groups->calls) {
        reads.Add(call.arguments.values);
        reads.Add(call.arguments.predicates);
      }
      return needs;
    }
    for (size_t c = 0; c < above.size(); ++c)
      if (const auto from = Source(stage, c); from && above[c]) AddNeed(needs[*from], *above[c]);
    for (const auto& key : stage.order) whole(key.column);
    if (stage.window) {
      for (const auto& key : stage.window->keys) whole(key.column);
      for (const auto& function : stage.window->functions) {
        if (WindowFunctionHasInput(function.op)) whole(function.column);
        if (HasSecondColumn(function.op)) whole(function.by);
      }
    }
    if (stage.call) reads.Add(stage.call->arguments.values);
    if (stage.unnest) {
      for (const auto list : stage.unnest->lists) AddNeed(needs[list], OnlyPart(0, Presence()));
      for (size_t c = 0; c < stage.unnest->outputs.size(); ++c)
        if (const auto& output = stage.unnest->outputs[c]; output.elements) {
          if (output.series) whole(output.column);
          else AddNeed(needs[output.column], OnlyPart(0, above[c].value_or(Presence())));
        }
      if (const auto& gap = stage.unnest->gap) {
        whole(gap->time);
        whole(gap->next);
        for (const auto column : gap->series) whole(column);
      }
    }
    return needs;
  }
  std::vector<Needs> NeedsBelow(const Stages& stages, const Input& input, const Needs& above) const {
    std::vector<Needs> below(stages.size());
    for (size_t i = stages.size(); i-- > 0;)
      below[i] = Below(*stages[i], (i ? stages[i - 1]->schema : input.schema).fields.size(), i + 1 < stages.size() ? below[i + 1] : above);
    return below;
  }

  // The column of the two sides of a join, one behind the other, that is this one of its output.
  static size_t InPair(const JoinPlan& join, size_t column) {
    if (!join.output_columns.empty()) column = join.output_columns[column];
    // A join that only gives right rows counts the columns of that side.
    const bool only_right = join.type == JoinType::RightSemi || join.type == JoinType::RightAnti;
    return column + (only_right ? join.left.plan->schema.fields.size() : 0);
  }
  static bool Combines(const JoinPlan& join) { return join.asof && join.asof->aggregates; }
  static std::pair<Needs, Needs> OfSides(const JoinPlan& join, const Needs& above) {
    const auto left = join.left.plan->schema.fields.size(), right = join.right.plan->schema.fields.size();
    if (Combines(join)) return {Needs(left, Parts{}), Needs(right, Parts{})};
    Reads reads(left + right);
    for (size_t c = 0; c < above.size(); ++c) if (above[c]) AddNeed(reads.columns[InPair(join, c)], *above[c]);
    for (const auto key : join.left_keys) AddNeed(reads.columns[key], {});
    for (const auto key : join.right_keys) AddNeed(reads.columns[left + key], {});
    if (join.asof) {
      AddNeed(reads.columns[join.asof->left_time], {});
      AddNeed(reads.columns[left + join.asof->right_time], {});
    }
    if (join.filter) reads.Add(join.filter->predicates);
    const auto middle = reads.columns.begin() + static_cast<ptrdiff_t>(left);
    return {Needs(reads.columns.begin(), middle), Needs(middle, reads.columns.end())};
  }

  // Whether a column comes from a scan, and from nowhere else.
  bool IsScanned(const JoinChild& child, size_t column) {
    CheckStack();
    const std::tuple key{child.input.get(), child.plan.get(), column};
    if (const auto known = scanned_.find(key); known != scanned_.end()) return known->second;
    const bool is = [&] {
      std::optional<size_t> at = column;
      for (const auto* stage = child.plan.get(); stage && at; stage = stage->upstream.get()) at = Source(*stage, *at);
      if (!at) return false;
      const auto& input = *child.input;
      if (const auto* join = input.join.get()) {
        if (Combines(*join)) return false;
        const auto pair = InPair(*join, *at), left = join->left.plan->schema.fields.size();
        return pair < left ? IsScanned(join->left, pair) : IsScanned(join->right, pair - left);
      }
      if (const auto* both = input.set_op.get()) return both->kind == SetKind::UnionAll && IsScanned(both->left, *at) && IsScanned(both->right, *at);
      return input.scan != nullptr;
    }();
    return scanned_[key] = is;
  }
  // Both sides of a UNION ALL need the same types. A table and a part that others read too may have more than is read here.
  Needs OfBoth(const SetPlan& both, Needs above) {
    if (both.kind != SetKind::UnionAll) return Needs(above.size(), Parts{});
    for (size_t c = 0; c < above.size(); ++c)
      if (above[c] && !above[c]->all && !(IsScanned(both.left, c) && IsScanned(both.right, c))) above[c] = Parts{};
    return above;
  }

  void Collect(const JoinChild& child, const Needs& above) {
    CheckStack();
    auto& known = collected_[{child.input.get(), child.plan.get()}];
    if (std::ranges::find(known, above) != known.end()) return;
    known.push_back(above);
    const auto needs = NeedsBelow(StagesOf(*child.plan), *child.input, above).front();
    if (const auto* join = child.input->join.get()) {
      const auto [left, right] = OfSides(*join, needs);
      Collect(join->left, left);
      Collect(join->right, right);
    } else if (const auto* both = child.input->set_op.get()) {
      const auto same = OfBoth(*both, needs);
      Collect(both->left, same);
      Collect(both->right, same);
    } else if (child.input->iterate) {
      KeepWhole(child);
    } else if (child.input->shared) {
      AddNeeds(shared_.at(child.input->shared.get()).needs, needs);
    }
  }
  // Nothing inside of a recursion changes here. So what it reads of a part that others read too stays as it is.
  void KeepWhole(const JoinChild& child) {
    CheckStack();
    const auto& input = *child.input;
    if (!kept_.insert(&input).second) return;
    // It has shared parts of its own besides these.
    if (const auto found = shared_.find(input.shared.get()); found != shared_.end()) found->second.needs.assign(child.input->schema.fields.size(), Parts{});
    if (input.join) KeepWhole(input.join->left), KeepWhole(input.join->right);
    if (input.set_op) KeepWhole(input.set_op->left), KeepWhole(input.set_op->right);
    if (const auto* recursion = input.iterate.get()) {
      KeepWhole(recursion->seed);
      KeepWhole(recursion->round.root);
      for (const auto* parts : {&recursion->inputs, &recursion->round.producers})
        for (const auto& part : *parts) KeepWhole({part.input, part.plan});
    }
  }

  const Done& Rewrite(const JoinChild& child, const Needs& above) {
    CheckStack();
    auto& known = done_[{child.input.get(), child.plan.get()}];
    for (const auto& [needs, done] : known) if (needs == above) return done;
    auto done = RewritePart(child, above);
    return known.emplace_back(above, std::move(done)).second;
  }

  Done RewritePart(const JoinChild& child, const Needs& above) {
    const auto stages = StagesOf(*child.plan);
    auto [input, parts] = RewriteInput(child.input, NeedsBelow(stages, *child.input, above).front());
    std::shared_ptr<const BoundPlan> upstream;
    for (const auto* old : stages) {
      if (!upstream && std::ranges::all_of(parts, &Parts::all)) {
        // Nothing changes for this stage.
        parts.assign(old->schema.fields.size(), {});
        if (old != stages.back()) continue;
        return {{std::move(input), child.plan}, std::move(parts)};
      }
      auto stage = std::make_shared<BoundPlan>(*old);
      if (upstream) stage->upstream = upstream;
      parts = RetypeStage(*old, *stage, parts);
      upstream = std::move(stage);
    }
    return {{std::move(input), std::move(upstream)}, std::move(parts)};
  }

  static std::vector<Parts> RetypeStage(const BoundPlan& old, BoundPlan& stage, const std::vector<Parts>& input) {
    Retyping retyping(input);
    std::vector<Parts> out(old.schema.fields.size());
    const auto kind = Classify(old);
    retyping.In(stage.predicates);
    retyping.In(stage.keys);
    if (kind == StageKind::Aggregate || kind == StageKind::Project) {
      for (size_t v = 0; v < stage.values.size(); ++v) {
        const auto& result = retyping.In(old.values[v]);
        stage.values[v] = result.expr;
        out[stage.keys.size() + v] = result.parts;
      }
      Retype(stage.schema, out);
      return out;
    }
    if (kind == StageKind::HostGroups) {
      auto groups = std::make_shared<HostGroupPlan>(*old.host_groups);
      retyping.In(groups->groups.predicates);
      retyping.In(groups->groups.keys);
      retyping.In(groups->groups.values);
      for (auto& call : groups->calls) {
        retyping.In(call.arguments.values);
        retyping.In(call.arguments.predicates);
      }
      stage.host_groups = std::move(groups);
      return out;
    }
    if (old.call) {
      auto call = std::make_shared<CallPlan>(*old.call);
      retyping.In(call->arguments.values);
      stage.call = std::move(call);
    }
    for (size_t c = 0; c < out.size(); ++c) {
      if (const auto from = Source(old, c)) out[c] = input[*from];
      else if (old.unnest && c < old.unnest->outputs.size()) out[c] = PartAt(input[old.unnest->outputs[c].column], 0);
    }
    Retype(stage.schema, out);
    // These stages name their own columns as the values.
    for (auto& value : stage.values)
      if (value->op == Op::Column && value->column < out.size() && !out[value->column].all) {
        auto copy = std::make_shared<BoundExpr>(*value);
        copy->type = stage.schema.fields[value->column].type;
        value = std::move(copy);
      }
    return out;
  }

  DoneInput RewriteInput(const TreePtr<Input>& input, const Needs& needs) {
    if (input->join) return RewriteJoin(input, needs);
    if (input->set_op) return RewriteUnion(input, needs);
    std::vector<Parts> parts(needs.size());
    auto copy = std::make_shared<Input>(*input);
    if (input->shared) {
      parts = shared_.at(input->shared.get()).parts;
    } else if (input->scan) {
      for (size_t c = 0; c < needs.size(); ++c) if (needs[c]) parts[c] = Settled(input->schema.fields[c].type, *needs[c]);
      if (std::ranges::all_of(parts, &Parts::all)) return {input, std::move(parts)};
      copy->scan = input->scan->WithParts(parts);
      if (!copy->scan) return {input, std::vector<Parts>(needs.size())};
    }
    if (std::ranges::all_of(parts, &Parts::all)) return {input, std::move(parts)};
    Retype(copy->schema, parts);
    return {std::move(copy), std::move(parts)};
  }

  DoneInput RewriteUnion(const TreePtr<Input>& input, const Needs& needs) {
    const auto& both = *input->set_op;
    auto wanted = OfBoth(both, needs);
    for (;;) {
      const auto left = Rewrite(both.left, wanted), right = Rewrite(both.right, wanted);
      if (left.parts != right.parts) {
        // One side reads more for a condition of its own. Then the other one reads that too, for the types have to be the same.
        for (size_t c = 0; c < wanted.size(); ++c)
          for (const auto* side : {&left, &right}) if (wanted[c]) AddNeed(wanted[c], side->parts[c]);
        continue;
      }
      if (left.child.input == both.left.input && left.child.plan == both.left.plan && right.child.input == both.right.input && right.child.plan == both.right.plan)
        return {input, left.parts};
      auto schema = input->schema;
      Retype(schema, left.parts);
      return {std::make_shared<Input>(std::move(schema), std::make_shared<const SetPlan>(left.child, right.child, both.kind)), left.parts};
    }
  }

  DoneInput RewriteJoin(const TreePtr<Input>& input, const Needs& needs) {
    const auto& join = *input->join;
    const auto [of_left, of_right] = OfSides(join, needs);
    const auto left = Rewrite(join.left, of_left), right = Rewrite(join.right, of_right);
    std::vector<Parts> parts(input->schema.fields.size());
    if (left.child.input == join.left.input && left.child.plan == join.left.plan && right.child.input == join.right.input && right.child.plan == join.right.plan)
      return {input, std::move(parts)};
    auto pair = left.parts;
    pair.insert(pair.end(), right.parts.begin(), right.parts.end());
    auto plan = std::make_shared<JoinPlan>(join);
    plan->left = left.child;
    plan->right = right.child;
    if (!Combines(join)) for (size_t c = 0; c < parts.size(); ++c) parts[c] = pair[InPair(join, c)];
    if (!plan->combined.fields.empty()) Retype(plan->combined, pair);
    if (plan->filter) {
      Retype(plan->filter->schema, pair);
      Retyping retyping(pair);
      retyping.In(plan->filter->predicates);
      retyping.In(plan->filter->values);
    }
    Retype(plan->schema, parts);
    auto schema = input->schema;
    Retype(schema, parts);
    return {std::make_shared<Input>(std::move(schema), std::shared_ptr<const JoinPlan>(std::move(plan))), std::move(parts)};
  }

  std::unordered_map<const SharedResult*, Shared> shared_;
  std::unordered_set<const Input*> kept_;
  using Key = std::pair<const Input*, const BoundPlan*>;
  std::map<std::tuple<const Input*, const BoundPlan*, size_t>, bool> scanned_;
  std::map<Key, std::vector<Needs>> collected_;
  std::map<Key, std::deque<std::pair<Needs, Done>>> done_;
};
}  // namespace

void ReadNeededParts(JoinChild& root, std::vector<SharedProducer>& producers) {
  // Most queries read no file with structs, and nothing else is done for these.
  PartSearch scans([](const Input& input) { return input.scan && std::ranges::any_of(input.schema.fields, [](const Field& field) { return HasStruct(field.type); }); });
  if (scans.Finds(root) || scans.Finds(producers)) PartsReader(producers).Run(root, producers);
}
}  // namespace quixote::detail
