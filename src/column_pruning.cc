// SPDX-License-Identifier: MIT
#include "column_pruning.h"
#include "collected.h"
#include "scan_predicate.h"
#include "window.h"
#include "iterate.h"
#include "host_function.h"
#include <algorithm>
#include <cstdint>
#include <set>
#include <unordered_map>

namespace quixote::detail {
namespace {
using ColMask = std::vector<uint8_t>;

bool LeftOnly(JoinType type) {
  return type == JoinType::LeftSemi || type == JoinType::LeftAnti;
}
bool RightOnly(JoinType type) {
  return type == JoinType::RightSemi || type == JoinType::RightAnti;
}

bool IsNonThrowingAggregate(const BoundExpr& expr) {
  if (expr.op == Op::CountRows) return true;
  if (expr.op == Op::Count || expr.op == Op::CountDistinct || expr.op == Op::Min || expr.op == Op::Max || expr.op == Op::AnyValue ||
      StoresBytes(expr.op) || expr.op == Op::KeepNumber || IsBitwiseAggregate(expr.op))
    return expr.left && IsNonThrowingScanExpr(*expr.left);
  return false;
}

bool WindowFunctionHasInput(Op op) {
  return op != Op::RowNumber && op != Op::Rank && op != Op::DenseRank && op != Op::CountRows;
}

enum class StageKind { SingleRow, Window, Call, Sort, Limit, Aggregate, Project };

StageKind Classify(const BoundPlan& stage) {
  if (stage.single_row) return StageKind::SingleRow;
  if (stage.window) return StageKind::Window;
  if (stage.call) return StageKind::Call;
  if (!stage.order.empty()) return StageKind::Sort;
  if (stage.row_limit) return StageKind::Limit;
  if (stage.aggregate) return StageKind::Aggregate;
  return StageKind::Project;
}

bool IsPositionalPassThrough(StageKind kind) {
  return kind == StageKind::SingleRow ||
         kind == StageKind::Sort || kind == StageKind::Limit;
}

void UnionMask(ColMask& dst, const ColMask& src) {
  if (dst.empty()) dst.assign(src.size(), 0);
  for (size_t i = 0; i < src.size(); ++i) dst[i] |= src[i];
}

bool AllSet(const ColMask& mask) {
  return std::ranges::all_of(mask, [](uint8_t v) { return v != 0; });
}

struct SlotMap {
  std::vector<size_t> cols;
  std::vector<size_t> slots;
};

SlotMap BuildSlots(const ColMask& mask) {
  SlotMap map;
  map.slots.assign(mask.size(), SIZE_MAX);
  for (size_t i = 0; i < mask.size(); ++i) {
    if (!mask[i]) continue;
    map.slots[i] = map.cols.size();
    map.cols.push_back(i);
  }
  return map;
}

Schema SelectSchema(const Schema& schema, const std::vector<size_t>& cols) {
  Schema out{{}, schema.metadata};
  out.fields.reserve(cols.size());
  for (auto c : cols) out.fields.push_back(schema.fields[c]);
  return out;
}

void CollectRefs(const std::vector<std::shared_ptr<const BoundExpr>>& exprs, ColMask& need) {
  for (const auto& e : exprs) VisitColumnRefs(*e, [&](size_t c) { need[c] = 1; });
}

struct StageRequirement {
  ColMask kept_out;
  ColMask in_needed;
};

StageRequirement RequireForStage(const BoundPlan& stage, size_t in_width, const ColMask& out_needed) {
  const auto kind = Classify(stage);
  ColMask kept = out_needed;
  ColMask in(in_width, 0);
  switch (kind) {
    case StageKind::Sort:
      for (const auto& k : stage.order) kept[k.column] = 1;
      in = kept;
      break;
    case StageKind::SingleRow:
    case StageKind::Limit:
      in = kept;
      break;
    case StageKind::Window: {
      const auto& spec = *stage.window;
      const size_t nfns = spec.functions.size();
      const size_t orig = stage.schema.fields.size() - nfns;
      bool any_fn = false;
      for (size_t f = 0; f < nfns; ++f) {
        const auto base = BaseAggregateOp(spec.functions[f].op);
        if (base == Op::Sum || base == Op::Avg) kept[orig + f] = 1;
        any_fn |= kept[orig + f] != 0;
      }
      if (!any_fn && nfns) kept[orig] = 1;
      for (size_t c = 0; c < orig; ++c)
        if (kept[c]) in[c] = 1;
      for (const auto& k : spec.keys) in[k.column] = 1;
      for (size_t f = 0; f < nfns; ++f)
        if (kept[orig + f] && WindowFunctionHasInput(spec.functions[f].op))
          in[spec.functions[f].column] = 1;
      break;
    }
    case StageKind::Call: {
      // A result that nobody reads is not worth a call, even if the call could fail.
      const auto& call = *stage.call;
      for (size_t i = 0; i < call.pass_through.size(); ++i)
        if (kept[i]) in[call.pass_through[i]] = 1;
      if (kept.back()) CollectRefs(call.arguments.values, in);
      break;
    }
    case StageKind::Aggregate: {
      const size_t nkeys = stage.keys.size();
      for (size_t k = 0; k < nkeys; ++k) kept[k] = 1;
      CollectRefs(stage.predicates, in);
      CollectRefs(stage.keys, in);
      for (size_t j = 0; j < stage.values.size(); ++j) {
        if (!kept[nkeys + j] && !IsNonThrowingAggregate(*stage.values[j])) kept[nkeys + j] = 1;
        if (kept[nkeys + j]) VisitColumnRefs(*stage.values[j], [&](size_t c) { in[c] = 1; });
      }
      break;
    }
    case StageKind::Project: {
      CollectRefs(stage.predicates, in);
      for (size_t i = 0; i < stage.values.size(); ++i) {
        // Reading keys fails only if the values are too many for one batch, which matters only if they are read.
        if (!kept[i] && stage.values[i]->op != Op::DecodeKey && !IsNonThrowingScanExpr(*stage.values[i])) kept[i] = 1;
        if (kept[i]) VisitColumnRefs(*stage.values[i], [&](size_t c) { in[c] = 1; });
      }
      break;
    }
  }
  return {std::move(kept), std::move(in)};
}

std::vector<const BoundPlan*> FlattenStages(const BoundPlan& top) {
  std::vector<const BoundPlan*> stages;
  for (const BoundPlan* s = &top; s; s = s->upstream.get()) stages.push_back(s);
  std::reverse(stages.begin(), stages.end());
  return stages;
}

// SQL projects a temporary join key beside the original column. Both names
// refer to the same input slot, even when only the original is selected.
bool IsKeyAlias(const BoundPlan& plan, size_t column, size_t key) {
  if (column == key) return true;
  if (Classify(plan) != StageKind::Project) return false;
  const auto& value = *plan.values[column];
  const auto& match = *plan.values[key];
  return value.op == Op::Column && match.op == Op::Column && value.column == match.column;
}

// An inner join emits only matched pairs. Gather a key once from the probe
// and let the next stage read that slot under either name. This also lets a
// later join's runtime filter reach the probe scan through a build key.
// Floating-point equality does not imply identical bits (e.g. signed zero).
std::vector<std::pair<size_t, size_t>> FoldJoinKeys(const JoinPlan& join, const BoundPlan& consumer,
                                                   ColMask& needed) {
  std::vector<std::pair<size_t, size_t>> aliases;
  const auto kind = Classify(consumer);
  if (join.type != JoinType::Inner || (kind != StageKind::Project && kind != StageKind::Aggregate))
    return aliases;
  const auto nleft = join.left.plan->schema.fields.size();
  for (size_t k = 0; k < join.left_keys.size(); ++k) {
    const auto key = join.left_keys[k];
    if (join.schema.fields[key].type.is_floating()) continue;
    // Prefer a probe alias already in the output over a temporary key.
    size_t probe = key;
    for (size_t i = 0; i < nleft && !needed[probe]; ++i) {
      if (needed[i] && IsKeyAlias(*join.left.plan, i, key)) probe = i;
    }
    for (size_t c = nleft; c < needed.size(); ++c) {
      if (!needed[c] || !IsKeyAlias(*join.right.plan, c - nleft, join.right_keys[k])) continue;
      needed[probe] = 1;
      needed[c] = 0;
      aliases.emplace_back(c, probe);
    }
  }
  return aliases;
}

void JoinInputNeeds(const JoinPlan& join, const ColMask& out_needed, ColMask& need_left, ColMask& need_right) {
  const size_t nleft = join.left.plan->schema.fields.size();
  const size_t nright = join.right.plan->schema.fields.size();
  need_left.assign(nleft, 0);
  need_right.assign(nright, 0);
  for (auto k : join.left_keys) need_left[k] = 1;
  for (auto k : join.right_keys) need_right[k] = 1;
  if (join.asof) need_left[join.asof->left_time] = need_right[join.asof->right_time] = 1;
  if (join.filter) {
    for (const auto& pred : join.filter->predicates) {
      VisitColumnRefs(*pred, [&](size_t c) {
        if (c < nleft) need_left[c] = 1;
        else need_right[c - nleft] = 1;
      });
    }
  }
  if (LeftOnly(join.type)) {
    for (size_t i = 0; i < out_needed.size(); ++i)
      if (out_needed[i]) need_left[i] = 1;
  } else if (RightOnly(join.type)) {
    for (size_t i = 0; i < out_needed.size(); ++i)
      if (out_needed[i]) need_right[i] = 1;
  } else {
    for (size_t i = 0; i < out_needed.size(); ++i) {
      if (!out_needed[i]) continue;
      if (i < nleft) need_left[i] = 1;
      else need_right[i - nleft] = 1;
    }
  }
}

struct SharedRemap {
  Schema schema;
  SlotMap map;
};

// What the readers of a host's table need from the one source they share.
struct TableDemand {
  ColMask columns;
  size_t readers = 0;  // At least as many as there are. Below a UNION ALL, one can count twice.
  // The stage of each reader that filters the table's rows, once each. Readers can share one.
  std::set<const BoundPlan*> filters;
};
// Columns that all readers of a shared result, or of a host's table, need together.
struct Demand {
  std::unordered_map<const SharedResult*, ColMask> shared;
  std::unordered_map<const Input*, TableDemand> tables;
};

// The one source that every reader of a host's table uses in this execution.
struct OpenedTable {
  std::shared_ptr<Input> input;
  SlotMap map;
};
struct Remaps {
  std::unordered_map<const SharedResult*, SharedRemap> shared;
  std::unordered_map<const Input*, OpenedTable> tables;
};

bool ReadsHostTable(const Input& input) {
  CheckStack();
  if (input.join) return ReadsHostTable(*input.join->left.input) || ReadsHostTable(*input.join->right.input);
  if (input.set_op) return ReadsHostTable(*input.set_op->left.input) || ReadsHostTable(*input.set_op->right.input);
  if (input.iterate)
    return ReadsHostTable(*input.iterate->seed.input) ||
           std::ranges::any_of(input.iterate->inputs, [](const auto& p) { return ReadsHostTable(*p.input); });
  return input.open != nullptr;
}

void AnalyzeRound(const IteratePlan& plan, Demand& demand);

// Pass 1: propagate column demands top-down, accumulating the union of needed
// columns for every SharedResult and host table, and returning the actual output
// mask a child must keep (including any forced sort/group/throwing columns).
ColMask AnalyzeChild(const JoinChild& child, const ColMask& out_needed, Demand& demand) {
  CheckStack();
  const auto stages = FlattenStages(*child.plan);
  std::vector<ColMask> stage_kept(stages.size());
  ColMask cur = out_needed;
  for (size_t i = stages.size(); i-- > 0;) {
    const size_t in_w = i ? stages[i - 1]->schema.fields.size() : child.input->schema.fields.size();
    auto req = RequireForStage(*stages[i], in_w, cur);
    stage_kept[i] = std::move(req.kept_out);
    cur = std::move(req.in_needed);
  }

  ColMask input_kept;
  if (child.input->shared) {
    UnionMask(demand.shared[child.input->shared.get()], cur);
    input_kept = cur;
  } else if (child.input->join) {
    ColMask need_left, need_right;
    FoldJoinKeys(*child.input->join, *stages.front(), cur);
    JoinInputNeeds(*child.input->join, cur, need_left, need_right);
    (void)AnalyzeChild(child.input->join->left, need_left, demand);
    (void)AnalyzeChild(child.input->join->right, need_right, demand);
    input_kept = cur;
  } else if (child.input->set_op) {
    const auto& set_op = *child.input->set_op;
    if (set_op.kind == SetKind::UnionAll) {
      ColMask u = cur;
      for (;;) {
        auto kl = AnalyzeChild(set_op.left, u, demand);
        auto kr = AnalyzeChild(set_op.right, u, demand);
        ColMask next = u;
        UnionMask(next, kl);
        UnionMask(next, kr);
        if (next == u) break;
        u = std::move(next);
      }
      input_kept = std::move(u);
    } else {
      ColMask all(child.input->schema.fields.size(), 1);
      (void)AnalyzeChild(set_op.left, all, demand);
      (void)AnalyzeChild(set_op.right, all, demand);
      input_kept = std::move(all);
    }
  } else if (child.input->iterate) {
    // The step can read any column of the rows before it.
    ColMask all(child.input->schema.fields.size(), 1);
    (void)AnalyzeChild(child.input->iterate->seed, all, demand);
    AnalyzeRound(*child.input->iterate, demand);
    input_kept = std::move(all);
  } else {
    if (child.input->open) {
      auto& table = demand.tables[child.input.get()];
      UnionMask(table.columns, cur);
      ++table.readers;
      table.filters.insert(stages.front());
    }
    input_kept = ColMask(child.input->schema.fields.size(), 1);
  }

  // Bottom-up reconciliation for positional pass-through stages (Sort/Limit/SingleRow/Mark):
  // their output columns must match their upstream stage's actual kept columns.
  ColMask actual = input_kept;
  for (size_t i = 0; i < stages.size(); ++i) {
    if (IsPositionalPassThrough(Classify(*stages[i]))) {
      UnionMask(actual, stage_kept[i]);
    } else {
      actual = stage_kept[i];
    }
  }
  return actual;
}

// Adds the columns that shared parts need to those that their readers need of them. The readers of each
// one are analyzed already, or come after it in `producers`.
void AnalyzeProducers(std::span<const SharedProducer> producers, Demand& demand) {
  for (size_t i = producers.size(); i-- > 0;) {
    auto& needed = demand.shared[producers[i].result.get()];
    if (needed.empty()) needed.assign(producers[i].plan->schema.fields.size(), 0);
    (void)AnalyzeChild({producers[i].input, producers[i].plan}, needed, demand);
  }
}

void AnalyzeRound(const IteratePlan& plan, Demand& demand) {
  (void)AnalyzeChild(plan.round.root, ColMask(plan.round.root.plan->schema.fields.size(), 1), demand);
  AnalyzeProducers(plan.round.producers, demand);
  AnalyzeProducers(plan.inputs, demand);
}

struct PrunedChild {
  JoinChild child;
  ColMask kept;
};

std::shared_ptr<const BoundPlan> RewriteStage(const BoundPlan& stage,
                                              std::shared_ptr<const BoundPlan> pruned_upstream,
                                              const ColMask& up_kept, const SlotMap& up_map,
                                              const ColMask& wanted_out, ColMask& actual_out) {
  const auto kind = Classify(stage);
  auto remap = [&](const std::shared_ptr<const BoundExpr>& expr) {
    return RemapColumns(expr, [&](size_t c) { return up_map.slots[c]; });
  };

  if (IsPositionalPassThrough(kind)) {
    actual_out = up_kept;
    const auto& cols = up_map.cols;
    auto out = std::make_shared<BoundPlan>();
    out->schema = SelectSchema(stage.schema, cols);
    out->upstream = std::move(pruned_upstream);
    out->distinct = stage.distinct;
    out->row_limit = stage.row_limit;
    out->row_offset = stage.row_offset;
    out->single_row = stage.single_row;
    out->values.reserve(cols.size());
    for (size_t new_i = 0; new_i < cols.size(); ++new_i) {
      auto copy = std::make_shared<BoundExpr>(*stage.values[cols[new_i]]);
      copy->column = new_i;
      out->values.push_back(std::move(copy));
    }
    out->order.reserve(stage.order.size());
    for (const auto& k : stage.order)
      out->order.push_back({up_map.slots[k.column], k.descending, k.nulls_first});
    return out;
  }

  if (kind == StageKind::Window) {
    actual_out = wanted_out;
    const auto& spec = *stage.window;
    const size_t nfns = spec.functions.size();
    const size_t orig = stage.schema.fields.size() - nfns;
    auto out = std::make_shared<BoundPlan>();
    out->schema.metadata = stage.schema.metadata;
    out->upstream = std::move(pruned_upstream);
    auto win = std::make_shared<WindowPlan>();
    win->partition_keys = spec.partition_keys;
    win->keys.reserve(spec.keys.size());
    for (const auto& k : spec.keys)
      win->keys.push_back({up_map.slots[k.column], k.descending, k.nulls_first});

    std::vector<size_t> pass_slots;
    bool prefix_identity = true;
    for (size_t c = 0; c < orig; ++c) {
      if (!actual_out[c]) continue;
      const size_t slot = up_map.slots[c];
      if (slot != pass_slots.size()) prefix_identity = false;
      pass_slots.push_back(slot);
      const auto& field = stage.schema.fields[c];
      out->schema.fields.push_back(field);
      out->values.push_back(std::make_shared<BoundExpr>(
          BoundExpr{Op::Column, field.type, field.nullable, out->values.size()}));
    }
    if (!prefix_identity) win->pass_through = std::move(pass_slots);

    for (size_t f = 0; f < nfns; ++f) {
      if (!actual_out[orig + f]) continue;
      auto fn = spec.functions[f];
      if (WindowFunctionHasInput(fn.op)) fn.column = up_map.slots[fn.column];
      win->functions.push_back(std::move(fn));
      out->schema.fields.push_back(stage.schema.fields[orig + f]);
    }
    out->window = std::move(win);
    return out;
  }

  if (kind == StageKind::Call) {
    actual_out = wanted_out;
    auto out = std::make_shared<BoundPlan>();
    out->schema = SelectSchema(stage.schema, BuildSlots(actual_out).cols);
    out->upstream = std::move(pruned_upstream);
    const bool called = actual_out.back();
    auto call = std::make_shared<CallPlan>();
    for (size_t i = 0; i < stage.call->pass_through.size(); ++i) {
      if (!actual_out[i]) continue;
      const auto& field = stage.schema.fields[i];
      const auto slot = up_map.slots[stage.call->pass_through[i]];
      out->values.push_back(std::make_shared<BoundExpr>(
          BoundExpr{Op::Column, field.type, field.nullable, called ? call->pass_through.size() : slot}));
      call->pass_through.push_back(slot);
    }
    if (!called) return out;  // A plain projection of the other columns.
    call->function = stage.call->function;
    call->arguments.schema = stage.call->arguments.schema;
    for (const auto& value : stage.call->arguments.values) call->arguments.values.push_back(remap(value));
    out->call = std::move(call);
    return out;
  }

  if (kind == StageKind::Aggregate) {
    actual_out = wanted_out;
    auto out = std::make_shared<BoundPlan>();
    out->schema.metadata = stage.schema.metadata;
    out->upstream = std::move(pruned_upstream);
    out->aggregate = true;
    out->distinct = stage.distinct;
    out->predicates.reserve(stage.predicates.size());
    for (const auto& p : stage.predicates) out->predicates.push_back(remap(p));
    const size_t nkeys = stage.keys.size();
    out->keys.reserve(nkeys);
    for (size_t k = 0; k < nkeys; ++k) {
      out->keys.push_back(remap(stage.keys[k]));
      out->schema.fields.push_back(stage.schema.fields[k]);
    }
    for (size_t j = 0; j < stage.values.size(); ++j) {
      if (!actual_out[nkeys + j]) continue;
      out->values.push_back(remap(stage.values[j]));
      out->schema.fields.push_back(stage.schema.fields[nkeys + j]);
    }
    return out;
  }

  // StageKind::Project
  actual_out = wanted_out;
  auto out = std::make_shared<BoundPlan>();
  out->schema.metadata = stage.schema.metadata;
  out->upstream = std::move(pruned_upstream);
  out->predicates.reserve(stage.predicates.size());
  for (const auto& p : stage.predicates) out->predicates.push_back(remap(p));
  for (size_t i = 0; i < stage.values.size(); ++i) {
    if (!actual_out[i]) continue;
    out->values.push_back(remap(stage.values[i]));
    out->schema.fields.push_back(stage.schema.fields[i]);
  }
  return out;
}

PrunedChild PruneChild(const JoinChild& child, const ColMask& out_needed, const Remaps& remaps);

void PruneProducers(std::span<SharedProducer> producers, const Demand& demand, Remaps& remaps) {
  for (auto& p : producers) {
    auto pruned = PruneChild({p.input, p.plan}, demand.shared.at(p.result.get()), remaps);
    p.input = std::move(pruned.child.input);
    p.plan = std::move(pruned.child.plan);
    remaps.shared[p.result.get()] = {p.plan->schema, BuildSlots(pruned.kept)};
  }
}

PrunedChild PruneChild(const JoinChild& child, const ColMask& out_needed, const Remaps& remaps) {
  CheckStack();
  const auto stages = FlattenStages(*child.plan);
  std::vector<ColMask> stage_kept(stages.size());
  ColMask cur = out_needed;
  for (size_t i = stages.size(); i-- > 0;) {
    const size_t in_w = i ? stages[i - 1]->schema.fields.size() : child.input->schema.fields.size();
    auto req = RequireForStage(*stages[i], in_w, cur);
    stage_kept[i] = std::move(req.kept_out);
    cur = std::move(req.in_needed);
  }

  std::shared_ptr<Input> pruned_input = child.input;
  ColMask input_kept;
  SlotMap input_map;
  bool input_changed = false;

  if (child.input->shared) {
    const auto& remapped = remaps.shared.at(child.input->shared.get());
    pruned_input = std::make_shared<Input>(remapped.schema, child.input->shared);
    input_map = remapped.map;
    input_kept.assign(child.input->schema.fields.size(), 0);
    for (auto c : input_map.cols) input_kept[c] = 1;
    input_changed = input_map.cols.size() != child.input->schema.fields.size();
  } else if (child.input->open) {
    const auto& opened = remaps.tables.at(child.input.get());
    pruned_input = opened.input;
    input_map = opened.map;
    input_kept.assign(child.input->schema.fields.size(), 0);
    for (auto c : input_map.cols) input_kept[c] = 1;
    input_changed = true;
  } else if (child.input->join) {
    const auto& join = *child.input->join;
    const size_t old_nleft = join.left.plan->schema.fields.size();
    const auto aliases = FoldJoinKeys(join, *stages.front(), cur);
    ColMask need_left, need_right;
    JoinInputNeeds(join, cur, need_left, need_right);
    auto pl = PruneChild(join.left, need_left, remaps);
    auto pr = PruneChild(join.right, need_right, remaps);
    const auto lmap = BuildSlots(pl.kept);
    const auto rmap = BuildSlots(pr.kept);
    const size_t new_nleft = lmap.cols.size();
    const size_t new_nright = rmap.cols.size();

    auto new_join = std::make_shared<JoinPlan>(std::move(pl.child), std::move(pr.child), join.type);
    new_join->left_keys.reserve(join.left_keys.size());
    for (auto k : join.left_keys) new_join->left_keys.push_back(lmap.slots[k]);
    new_join->right_keys.reserve(join.right_keys.size());
    for (auto k : join.right_keys) new_join->right_keys.push_back(rmap.slots[k]);
    if (join.asof) {
      new_join->asof = join.asof;
      new_join->asof->left_time = lmap.slots[join.asof->left_time];
      new_join->asof->right_time = rmap.slots[join.asof->right_time];
    }

    if (!join.combined.fields.empty()) {
      new_join->combined.metadata = join.combined.metadata;
      new_join->combined.fields.reserve(new_nleft + new_nright);
      for (auto l : lmap.cols) new_join->combined.fields.push_back(join.combined.fields[l]);
      for (auto r : rmap.cols) new_join->combined.fields.push_back(join.combined.fields[old_nleft + r]);
    }
    if (join.filter) {
      BoundPlan filter = BindInput(new_join->combined);
      filter.predicates.reserve(join.filter->predicates.size());
      for (const auto& pred : join.filter->predicates) {
        filter.predicates.push_back(RemapColumns(pred, [&](size_t c) {
          return c < old_nleft ? lmap.slots[c] : new_nleft + rmap.slots[c - old_nleft];
        }));
      }
      new_join->filter = std::move(filter);
    }

    input_kept = cur;
    input_map = BuildSlots(input_kept);
    for (auto [column, probe] : aliases) input_map.slots[column] = input_map.slots[probe];
    new_join->schema = SelectSchema(join.schema, input_map.cols);
    const size_t unproj = LeftOnly(join.type) ? new_nleft
                        : RightOnly(join.type) ? new_nright
                                               : new_nleft + new_nright;
    if (!input_map.cols.empty() && input_map.cols.size() < unproj) {
      new_join->output_columns.reserve(input_map.cols.size());
      for (auto c : input_map.cols) {
        if (LeftOnly(join.type)) new_join->output_columns.push_back(lmap.slots[c]);
        else if (RightOnly(join.type)) new_join->output_columns.push_back(rmap.slots[c]);
        else new_join->output_columns.push_back(c < old_nleft ? lmap.slots[c] : new_nleft + rmap.slots[c - old_nleft]);
      }
    }
    pruned_input = std::make_shared<Input>(new_join->schema, std::move(new_join));
    input_changed = true;
  } else if (child.input->set_op) {
    const auto& set_op = *child.input->set_op;
    if (set_op.kind == SetKind::UnionAll) {
      // Find the common kept column mask required by both branches so positional schemas align.
      Demand scratch;
      ColMask u = cur;
      for (;;) {
        auto kl = AnalyzeChild(set_op.left, u, scratch);
        auto kr = AnalyzeChild(set_op.right, u, scratch);
        ColMask next = u;
        UnionMask(next, kl);
        UnionMask(next, kr);
        if (next == u) break;
        u = std::move(next);
      }
      auto pl = PruneChild(set_op.left, u, remaps);
      auto pr = PruneChild(set_op.right, u, remaps);
      input_kept = std::move(u);
      input_map = BuildSlots(input_kept);
      auto new_schema = SelectSchema(child.input->schema, input_map.cols);
      auto new_set = std::make_shared<SetPlan>(std::move(pl.child), std::move(pr.child), set_op.kind);
      pruned_input = std::make_shared<Input>(std::move(new_schema), std::move(new_set));
      input_changed = true;
    } else {
      ColMask all(child.input->schema.fields.size(), 1);
      auto pl = PruneChild(set_op.left, all, remaps);
      auto pr = PruneChild(set_op.right, all, remaps);
      auto new_set = std::make_shared<SetPlan>(std::move(pl.child), std::move(pr.child), set_op.kind);
      pruned_input = std::make_shared<Input>(child.input->schema, std::move(new_set));
      input_kept = std::move(all);
      input_map = BuildSlots(input_kept);
      input_changed = true;
    }
  } else if (child.input->iterate) {
    input_kept.assign(child.input->schema.fields.size(), 1);
    input_map = BuildSlots(input_kept);
    auto recursion = std::make_shared<IteratePlan>(*child.input->iterate);
    recursion->seed = PruneChild(recursion->seed, input_kept, remaps).child;
    Demand demand;
    AnalyzeRound(*recursion, demand);
    auto inside = remaps;
    PruneProducers(recursion->inputs, demand, inside);
    PruneProducers(recursion->round.producers, demand, inside);
    const auto& root = recursion->round.root;
    recursion->round.root = PruneChild(root, ColMask(root.plan->schema.fields.size(), 1), inside).child;
    pruned_input = std::make_shared<Input>(child.input->schema, std::move(recursion));
    input_changed = true;
  } else {
    input_kept.assign(child.input->schema.fields.size(), 1);
    input_map = BuildSlots(input_kept);
  }

  std::shared_ptr<const BoundPlan> prev_plan;
  ColMask prev_kept = input_kept;
  SlotMap prev_map = input_map;
  bool changed = input_changed;
  for (size_t i = 0; i < stages.size(); ++i) {
    const bool stage_prunes = !AllSet(stage_kept[i]);
    if (!changed && !stage_prunes) {
      prev_plan = nullptr;  // Re-anchor below only if a later stage changes.
      prev_kept.assign(stages[i]->schema.fields.size(), 1);
      prev_map = BuildSlots(prev_kept);
      continue;
    }
    // Materialize original upstream pointer when transitioning from unchanged to changed.
    if (!changed && i > 0) prev_plan = stages[i]->upstream;
    ColMask actual_out;
    prev_plan = RewriteStage(*stages[i], std::move(prev_plan), prev_kept, prev_map, stage_kept[i], actual_out);
    prev_kept = std::move(actual_out);
    prev_map = BuildSlots(prev_kept);
    changed = true;
  }

  if (!changed) return {child, std::move(prev_kept)};
  return {{std::move(pruned_input), std::move(prev_plan)}, std::move(prev_kept)};
}
}  // namespace

void PruneColumns(JoinChild& root, std::vector<SharedProducer>& producers) {
  const bool host_tables = ReadsHostTable(*root.input) ||
      std::ranges::any_of(producers, [](const auto& p) { return ReadsHostTable(*p.input); });
  if (!host_tables && producers.empty() && !root.plan->upstream && !root.input->join && !root.input->set_op &&
      !root.input->iterate) return;

  const ColMask root_need(root.plan->schema.fields.size(), 1);
  Demand demand;
  if (!producers.empty() || host_tables) {
    (void)AnalyzeChild(root, root_need, demand);
    AnalyzeProducers(producers, demand);
  }

  Remaps remaps;
  for (const auto& [input, table] : demand.tables) {
    auto map = BuildSlots(table.columns);
    ScanRequest request{map.cols, {}};
    // A row that one reader drops may be one that another needs.
    if (table.filters.size() == 1) request.filters = FilterHints(input->schema, **table.filters.begin());
    // The same holds for the keys of a join. It knows nothing about other readers.
    auto bounds = input->allow_join_bounds && table.readers == 1 ? std::make_shared<SourceBounds>() : nullptr;
    auto opened = std::make_shared<Input>(OpenOnFirstRead(input->schema, std::move(request), input->open, bounds));
    opened->bounds = std::move(bounds);
    remaps.tables.emplace(input, OpenedTable{std::move(opened), std::move(map)});
  }
  PruneProducers(producers, demand, remaps);
  auto pruned_root = PruneChild(root, root_need, remaps);
  root = std::move(pruned_root.child);
}
}  // namespace quixote::detail
