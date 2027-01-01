// SPDX-License-Identifier: MIT
#include "column_pruning.h"
#include "collected.h"
#include "window.h"
#include "iterate.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "list_unnest.h"
#include "timeseries/window_join.h"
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

// Whether a scalar subquery is checked for a second row. That is an error even if nobody reads the value, as in DuckDB.
bool HasAssert(const BoundExpr& e) {
  CheckStack();
  const auto has = [](const auto& part) { return part && HasAssert(*part); };
  return e.op == Op::Assert || has(e.left) || has(e.right) || has(e.otherwise) || std::ranges::any_of(e.fields, has);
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

// Whether anybody reads a function of the window. Without that it only hands on its input.
bool ReadsWindow(const BoundPlan& stage, const ColMask& out) {
  return std::any_of(out.end() - static_cast<ptrdiff_t>(stage.window->functions.size()), out.end(), [](uint8_t v) { return v != 0; });
}

struct StageRequirement {
  ColMask kept_out;
  ColMask in_needed;
};

// `idle_sort`: the stage is a sort whose order nobody needs.
StageRequirement RequireForStage(const BoundPlan& stage, size_t in_width, const ColMask& out_needed, bool idle_sort) {
  const auto kind = Classify(stage);
  ColMask kept = out_needed;
  ColMask in(in_width, 0);
  switch (kind) {
    case StageKind::Sort:
      if (!idle_sort) for (const auto& k : stage.order) kept[k.column] = 1;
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
      for (size_t c = 0; c < orig; ++c)
        if (kept[c]) in[c] = 1;
      if (!ReadsWindow(stage, kept)) break;
      for (const auto& k : spec.keys) in[k.column] = 1;
      for (size_t f = 0; f < nfns; ++f)
        if (kept[orig + f] && WindowFunctionHasInput(spec.functions[f].op)) {
          in[spec.functions[f].column] = 1;
          if (HasSecondColumn(spec.functions[f].op)) in[spec.functions[f].by] = 1;
        }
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
    case StageKind::Unnest: {
      // The length of every list counts, even if nobody reads its elements.
      const auto& unnest = *stage.unnest;
      for (const auto list : unnest.lists) in[list] = 1;
      if (unnest.gap) {
        in[unnest.gap->time] = in[unnest.gap->next] = 1;
        for (const auto column : unnest.gap->series) in[column] = 1;  // An error names them.
      }
      for (size_t i = 0; i < unnest.outputs.size(); ++i)
        if (kept[i]) in[unnest.outputs[i].column] = 1;
      break;
    }
    case StageKind::HostGroups: {
      // The planner asks for no aggregate that nobody reads.
      kept.assign(kept.size(), 1);
      const auto& step = *stage.host_groups;
      CollectRefs(step.groups.keys, in);
      CollectRefs(step.groups.values, in);
      for (const auto& call : step.calls) {
        CollectRefs(call.arguments.values, in);
        CollectRefs(call.arguments.predicates, in);
      }
      break;
    }
    case StageKind::Aggregate: {
      const size_t nkeys = stage.keys.size();
      for (size_t k = 0; k < nkeys; ++k) kept[k] = 1;
      CollectRefs(stage.predicates, in);
      CollectRefs(stage.keys, in);
      for (size_t j = 0; j < stage.values.size(); ++j)
        if (kept[nkeys + j]) VisitColumnRefs(*stage.values[j], [&](size_t c) { in[c] = 1; });
      break;
    }
    case StageKind::Project: {
      CollectRefs(stage.predicates, in);
      for (size_t i = 0; i < stage.values.size(); ++i) {
        if (!kept[i]) kept[i] = HasAssert(*stage.values[i]);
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

struct StageRequirements {
  std::vector<ColMask> kept_out;
  ColMask in_needed;             // of the first stage
  std::vector<bool> idle_sorts;  // the sorts below a window that nobody reads. BindWindow has put them there for it
};
StageRequirements RequireForStages(const std::vector<const BoundPlan*>& stages, size_t in_width, const ColMask& out_needed) {
  StageRequirements out{std::vector<ColMask>(stages.size()), out_needed, std::vector<bool>(stages.size())};
  for (size_t i = stages.size(); i-- > 0;) {
    auto stage = RequireForStage(*stages[i], i ? stages[i - 1]->schema.fields.size() : in_width, out.in_needed, out.idle_sorts[i]);
    if (i && Classify(*stages[i]) == StageKind::Window && !stages[i]->window->keys.empty() && !ReadsWindow(*stages[i], stage.kept_out))
      out.idle_sorts[i - 1] = Classify(*stages[i - 1]) == StageKind::Sort && !stages[i - 1]->row_limit;
    out.kept_out[i] = std::move(stage.kept_out);
    out.in_needed = std::move(stage.in_needed);
  }
  return out;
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

// Which column of both sides comes out of a join as this one. They are the same unless a side has a column that only the join reads.
size_t OfBothSides(const JoinPlan& join, size_t c) { return join.output_columns.empty() ? c : join.output_columns[c]; }

void JoinInputNeeds(const JoinPlan& join, const ColMask& out_needed, ColMask& need_left, ColMask& need_right) {
  const size_t nleft = join.left.plan->schema.fields.size();
  const size_t nright = join.right.plan->schema.fields.size();
  need_left.assign(nleft, 0);
  need_right.assign(nright, 0);
  for (auto k : join.left_keys) need_left[k] = 1;
  for (auto k : join.right_keys) need_right[k] = 1;
  if (join.asof) {
    need_left[join.asof->left_time] = need_right[join.asof->right_time] = 1;
    for (const auto& end : {join.asof->left_start, join.asof->left_end})
      if (end) need_left[*end] = 1;
  }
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
      const auto c = OfBothSides(join, i);
      if (c < nleft) need_left[c] = 1;
      else need_right[c - nleft] = 1;
    }
  }
  if (join.asof && join.asof->aggregates) NeedSecondColumns(*join.asof->aggregates, need_right);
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

// A part of a plan and the columns that are needed of it.
struct Needed {
  const BoundPlan* plan;
  const Input* input;
  ColMask columns;
  bool operator==(const Needed&) const = default;
};
struct NeededHash {
  size_t operator()(const Needed& n) const noexcept {
    size_t hash = std::hash<const void*>{}(n.plan) * 31 + std::hash<const void*>{}(n.input);
    for (const auto c : n.columns) hash = hash * 31 + c;
    return hash;
  }
};
// Pass 1 and what it has found so far. A UNION ALL asks both of its sides again until no more columns are needed.
// If each of them went through all the parts below again, the work would double with every UNION ALL in a chain.
struct Analysis {
  struct Found {
    JoinChild part;  // keeps the addresses in the key from being used again
    ColMask kept;
    std::vector<const Input*> tables;  // of the host that it reads, once each
  };
  Demand demand;
  std::unordered_map<Needed, Found, NeededHash> found;
  std::vector<const Input*> tables;  // read by the parts that are being analyzed
  NeededColumns* needed = nullptr;  // See NeededOf.
  size_t unions = 0;  // Below none, nothing is asked again, and nothing is kept.
};

void AnalyzeRound(const IteratePlan& plan, Analysis& analysis);
ColMask AnalyzeNewChild(const JoinChild& child, const ColMask& out_needed, Analysis& analysis);

// Pass 1: propagate column demands top-down, accumulating the union of needed
// columns for every SharedResult and host table, and returning the actual output
// mask a child must keep (including any forced sort/group/throwing columns).
ColMask AnalyzeChild(const JoinChild& child, const ColMask& out_needed, Analysis& analysis) {
  CheckStack();
  if (!analysis.unions) return AnalyzeNewChild(child, out_needed, analysis);
  Needed key{child.plan.get(), child.input.get(), out_needed};
  if (const auto known = analysis.found.find(key); known != analysis.found.end()) {
    // All that it adds to the demand is there, but this can be another reader of the same tables.
    for (const auto* table : known->second.tables) {
      ++analysis.demand.tables[table].readers;
      analysis.tables.push_back(table);
    }
    return known->second.kept;
  }
  const auto before = analysis.tables.size();
  auto kept = AnalyzeNewChild(child, out_needed, analysis);
  const auto mine = analysis.tables.begin() + static_cast<std::ptrdiff_t>(before);
  std::sort(mine, analysis.tables.end(), std::less<>{});
  analysis.tables.erase(std::unique(mine, analysis.tables.end()), analysis.tables.end());
  analysis.found.emplace(std::move(key), Analysis::Found{child, kept, {analysis.tables.begin() + static_cast<std::ptrdiff_t>(before), analysis.tables.end()}});
  return kept;
}

// The columns that both sides of a UNION ALL have to keep if `needed` are read, so that they still match.
ColMask CommonColumns(const SetPlan& set_op, ColMask needed, Analysis& analysis) {
  ++analysis.unions;
  for (;;) {
    ColMask next = needed;
    UnionMask(next, AnalyzeChild(set_op.left, needed, analysis));
    UnionMask(next, AnalyzeChild(set_op.right, needed, analysis));
    if (next == needed) break;
    needed = std::move(next);
  }
  --analysis.unions;
  return needed;
}

ColMask AnalyzeNewChild(const JoinChild& child, const ColMask& out_needed, Analysis& analysis) {
  auto& demand = analysis.demand;
  const auto stages = FlattenStages(*child.plan);
  auto [stage_kept, cur, idle_sorts] = RequireForStages(stages, child.input->schema.fields.size(), out_needed);

  if (analysis.needed)
    for (size_t i = 0; i < stages.size(); ++i) UnionMask((*analysis.needed)[stages[i]], stage_kept[i]);

  ColMask input_kept;
  if (child.input->shared) {
    UnionMask(demand.shared[child.input->shared.get()], cur);
    input_kept = cur;
  } else if (child.input->join) {
    ColMask need_left, need_right;
    FoldJoinKeys(*child.input->join, *stages.front(), cur);
    JoinInputNeeds(*child.input->join, cur, need_left, need_right);
    (void)AnalyzeChild(child.input->join->left, need_left, analysis);
    (void)AnalyzeChild(child.input->join->right, need_right, analysis);
    input_kept = cur;
  } else if (child.input->set_op) {
    const auto& set_op = *child.input->set_op;
    if (set_op.kind == SetKind::UnionAll) {
      input_kept = CommonColumns(set_op, std::move(cur), analysis);
    } else {
      ColMask all(child.input->schema.fields.size(), 1);
      (void)AnalyzeChild(set_op.left, all, analysis);
      (void)AnalyzeChild(set_op.right, all, analysis);
      input_kept = std::move(all);
    }
  } else if (child.input->iterate) {
    // The step can read any column of the rows before it.
    ColMask all(child.input->schema.fields.size(), 1);
    (void)AnalyzeChild(child.input->iterate->seed, all, analysis);
    AnalyzeRound(*child.input->iterate, analysis);
    input_kept = std::move(all);
  } else {
    if (child.input->open) {
      auto& table = demand.tables[child.input.get()];
      UnionMask(table.columns, cur);
      ++table.readers;
      table.filters.insert(stages.front());
      analysis.tables.push_back(child.input.get());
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
void AnalyzeProducers(std::span<const SharedProducer> producers, Analysis& analysis) {
  for (size_t i = producers.size(); i-- > 0;) {
    auto& needed = analysis.demand.shared[producers[i].result.get()];
    if (needed.empty()) needed.assign(producers[i].plan->schema.fields.size(), 0);
    (void)AnalyzeChild({producers[i].input, producers[i].plan}, needed, analysis);
  }
}

void AnalyzeRound(const IteratePlan& plan, Analysis& analysis) {
  if (!plan.round.root.plan) return;  // Not planned yet, see NeededOf.
  (void)AnalyzeChild(plan.round.root, ColMask(plan.round.root.plan->schema.fields.size(), 1), analysis);
  AnalyzeProducers(plan.round.producers, analysis);
  AnalyzeProducers(plan.inputs, analysis);
}

struct PrunedChild {
  JoinChild child;
  ColMask kept;
};

std::shared_ptr<const BoundPlan> RewriteStage(const BoundPlan& stage,
                                              std::shared_ptr<const BoundPlan> pruned_upstream,
                                              const ColMask& up_kept, const SlotMap& up_map,
                                              const ColMask& wanted_out, ColMask& actual_out, bool idle_sort) {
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
    out->single_row_place = stage.single_row_place;
    out->values.reserve(cols.size());
    for (size_t new_i = 0; new_i < cols.size(); ++new_i) {
      auto copy = std::make_shared<BoundExpr>(*stage.values[cols[new_i]]);
      copy->column = new_i;
      out->values.push_back(std::move(copy));
    }
    out->order.reserve(stage.order.size());
    if (!idle_sort) for (const auto& k : stage.order)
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
    if (!ReadsWindow(stage, actual_out)) {
      for (size_t c = 0; c < orig; ++c) {
        if (!actual_out[c]) continue;
        const auto& field = stage.schema.fields[c];
        out->schema.fields.push_back(field);
        out->values.push_back(std::make_shared<BoundExpr>(BoundExpr{Op::Column, field.type, field.nullable, up_map.slots[c]}));
      }
      return out;
    }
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
      if (HasSecondColumn(fn.op)) fn.by = up_map.slots[fn.by];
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

  if (kind == StageKind::Unnest) {
    actual_out = wanted_out;
    auto out = std::make_shared<BoundPlan>();
    out->schema = SelectSchema(stage.schema, BuildSlots(actual_out).cols);
    out->upstream = std::move(pruned_upstream);
    auto unnest = std::make_shared<UnnestPlan>(*stage.unnest);
    unnest->outputs.clear();
    for (size_t i = 0; i < stage.unnest->outputs.size(); ++i)
      if (const auto& o = stage.unnest->outputs[i]; actual_out[i]) unnest->outputs.push_back({up_map.slots[o.column], o.elements, o.series});
    for (auto& list : unnest->lists) list = up_map.slots[list];
    if (auto& gap = unnest->gap) {
      gap->time = up_map.slots[gap->time];
      gap->next = up_map.slots[gap->next];
      for (auto& column : gap->series) column = up_map.slots[column];
    }
    unnest->position = unnest->position && actual_out.back();
    out->unnest = std::move(unnest);
    return out;
  }

  if (kind == StageKind::HostGroups) {
    actual_out = wanted_out;
    auto out = std::make_shared<BoundPlan>(stage);
    out->upstream = std::move(pruned_upstream);
    auto step = std::make_shared<HostGroupPlan>(*stage.host_groups);
    const auto remap_all = [&](auto& exprs) { for (auto& expr : exprs) expr = remap(expr); };
    remap_all(step->groups.keys);
    remap_all(step->groups.values);
    for (auto& call : step->calls) {
      remap_all(call.arguments.values);
      remap_all(call.arguments.predicates);
    }
    out->host_groups = std::move(step);
    return out;
  }

  if (kind == StageKind::Aggregate) {
    actual_out = wanted_out;
    auto out = std::make_shared<BoundPlan>();
    out->schema.metadata = stage.schema.metadata;
    out->upstream = std::move(pruned_upstream);
    out->aggregate = true;
    out->many_groups = stage.many_groups;
    out->look = stage.look;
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

// `analysis` is for the columns that the sides of a UNION ALL have to keep. Its demand does not matter here.
PrunedChild PruneChild(const JoinChild& child, const ColMask& out_needed, const Remaps& remaps, Analysis& analysis);

void PruneProducers(std::span<SharedProducer> producers, const Demand& demand, Remaps& remaps, Analysis& analysis) {
  for (auto& p : producers) {
    auto pruned = PruneChild({p.input, p.plan}, demand.shared.at(p.result.get()), remaps, analysis);
    p.input = std::move(pruned.child.input);
    p.plan = std::move(pruned.child.plan);
    remaps.shared[p.result.get()] = {p.plan->schema, BuildSlots(pruned.kept)};
  }
}

PrunedChild PruneChild(const JoinChild& child, const ColMask& out_needed, const Remaps& remaps, Analysis& analysis) {
  CheckStack();
  const auto stages = FlattenStages(*child.plan);
  auto [stage_kept, cur, idle_sorts] = RequireForStages(stages, child.input->schema.fields.size(), out_needed);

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
    auto pl = PruneChild(join.left, need_left, remaps, analysis);
    auto pr = PruneChild(join.right, need_right, remaps, analysis);
    const auto lmap = BuildSlots(pl.kept);
    const auto rmap = BuildSlots(pr.kept);
    const size_t new_nleft = lmap.cols.size();
    const size_t new_nright = rmap.cols.size();

    auto new_join = std::make_shared<JoinPlan>(std::move(pl.child), std::move(pr.child), join.type);
    new_join->keeps_order = join.keeps_order;
    new_join->one_partner = join.one_partner;
    new_join->left_keys.reserve(join.left_keys.size());
    for (auto k : join.left_keys) new_join->left_keys.push_back(lmap.slots[k]);
    new_join->right_keys.reserve(join.right_keys.size());
    for (auto k : join.right_keys) new_join->right_keys.push_back(rmap.slots[k]);
    if (join.asof) {
      new_join->asof = join.asof;
      new_join->asof->left_time = lmap.slots[join.asof->left_time];
      new_join->asof->right_time = rmap.slots[join.asof->right_time];
      for (auto* end : {&new_join->asof->left_start, &new_join->asof->left_end})
        if (*end) *end = lmap.slots[**end];
      if (join.asof->aggregates) new_join->asof->aggregates = KeepAggregates(*join.asof->aggregates, rmap.cols);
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
        else if (const auto of = OfBothSides(join, c); of < old_nleft) new_join->output_columns.push_back(lmap.slots[of]);
        else new_join->output_columns.push_back(new_nleft + rmap.slots[of - old_nleft]);
      }
    }
    pruned_input = std::make_shared<Input>(new_join->schema, std::move(new_join));
    input_changed = true;
  } else if (child.input->set_op) {
    const auto& set_op = *child.input->set_op;
    if (set_op.kind == SetKind::UnionAll) {
      // Find the common kept column mask required by both branches so positional schemas align.
      ColMask u = CommonColumns(set_op, std::move(cur), analysis);
      auto pl = PruneChild(set_op.left, u, remaps, analysis);
      auto pr = PruneChild(set_op.right, u, remaps, analysis);
      input_kept = std::move(u);
      input_map = BuildSlots(input_kept);
      auto new_schema = SelectSchema(child.input->schema, input_map.cols);
      auto new_set = std::make_shared<SetPlan>(std::move(pl.child), std::move(pr.child), set_op.kind);
      pruned_input = std::make_shared<Input>(std::move(new_schema), std::move(new_set));
      input_changed = true;
    } else {
      ColMask all(child.input->schema.fields.size(), 1);
      auto pl = PruneChild(set_op.left, all, remaps, analysis);
      auto pr = PruneChild(set_op.right, all, remaps, analysis);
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
    recursion->seed = PruneChild(recursion->seed, input_kept, remaps, analysis).child;
    Analysis round;
    AnalyzeRound(*recursion, round);
    auto inside = remaps;
    PruneProducers(recursion->inputs, round.demand, inside, analysis);
    PruneProducers(recursion->round.producers, round.demand, inside, analysis);
    const auto& root = recursion->round.root;
    recursion->round.root = PruneChild(root, ColMask(root.plan->schema.fields.size(), 1), inside, analysis).child;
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
    const bool stage_prunes = !AllSet(stage_kept[i]) || idle_sorts[i];
    if (!changed && !stage_prunes) {
      prev_plan = nullptr;  // Re-anchor below only if a later stage changes.
      prev_kept.assign(stages[i]->schema.fields.size(), 1);
      prev_map = BuildSlots(prev_kept);
      continue;
    }
    // Materialize original upstream pointer when transitioning from unchanged to changed.
    if (!changed && i > 0) prev_plan = stages[i]->upstream;
    ColMask actual_out;
    prev_plan = RewriteStage(*stages[i], std::move(prev_plan), prev_kept, prev_map, stage_kept[i], actual_out, idle_sorts[i]);
    prev_kept = std::move(actual_out);
    prev_map = BuildSlots(prev_kept);
    changed = true;
  }

  if (!changed) return {child, std::move(prev_kept)};
  return {{std::move(pruned_input), std::move(prev_plan)}, std::move(prev_kept)};
}
}  // namespace

bool WindowFunctionHasInput(Op op) {
  return op != Op::RowNumber && op != Op::Rank && op != Op::DenseRank && op != Op::CountRows;
}

StageKind Classify(const BoundPlan& stage) {
  if (stage.single_row) return StageKind::SingleRow;
  if (stage.window) return StageKind::Window;
  if (stage.call) return StageKind::Call;
  if (stage.unnest) return StageKind::Unnest;
  if (stage.host_groups) return StageKind::HostGroups;
  if (!stage.order.empty()) return StageKind::Sort;
  if (stage.row_limit) return StageKind::Limit;
  if (stage.aggregate) return StageKind::Aggregate;
  return StageKind::Project;
}

bool IsKeyAlias(const BoundPlan& plan, size_t column, size_t key) {
  if (column == key) return true;
  if (Classify(plan) != StageKind::Project) return false;
  const auto& value = *plan.values[column];
  const auto& match = *plan.values[key];
  return value.op == Op::Column && match.op == Op::Column && value.column == match.column;
}

NeededColumns NeededOf(const JoinChild& root, const std::vector<SharedProducer>& producers) {
  NeededColumns needed;
  Analysis analysis;
  analysis.unions = 1;  // Before its shared parts are found, a plan can read one part very often.
  analysis.needed = &needed;
  (void)AnalyzeChild(root, ColMask(root.plan->schema.fields.size(), 1), analysis);
  AnalyzeProducers(producers, analysis);
  return needed;
}

NarrowedStage Narrow(const BoundPlan& stage, size_t input_columns) {
  const ColMask all(stage.schema.fields.size(), 1);
  const auto needed = RequireForStage(stage, input_columns, all, false);
  auto map = BuildSlots(needed.in_needed);
  ColMask kept;
  auto narrowed = RewriteStage(stage, nullptr, needed.in_needed, map, all, kept, false);
  return {std::move(map.cols), std::move(narrowed)};
}

void PruneColumns(JoinChild& root, std::vector<SharedProducer>& producers) {
  const bool host_tables = ReadsHostTable(*root.input) ||
      std::ranges::any_of(producers, [](const auto& p) { return ReadsHostTable(*p.input); });
  if (!host_tables && producers.empty() && !root.plan->upstream && !root.input->join && !root.input->set_op &&
      !root.input->iterate) return;

  const ColMask root_need(root.plan->schema.fields.size(), 1);
  Analysis analysis;
  if (!producers.empty() || host_tables) {
    (void)AnalyzeChild(root, root_need, analysis);
    AnalyzeProducers(producers, analysis);
  }
  const Demand demand = std::move(analysis.demand);
  analysis.demand = {};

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
    opened->estimated_rows = input->estimated_rows;
    remaps.tables.emplace(input, OpenedTable{std::move(opened), std::move(map)});
  }
  PruneProducers(producers, demand, remaps, analysis);
  auto pruned_root = PruneChild(root, root_need, remaps, analysis);
  root = std::move(pruned_root.child);
}
}  // namespace quixote::detail
