// SPDX-License-Identifier: MIT
#include "shared_subplan.h"
#include "column_pruning.h"
#include "iterate.h"
#include "scan_predicate.h"
#include "sort.h"
#include <algorithm>
#include <numeric>
#include <unordered_map>

namespace quixote::detail {
std::shared_ptr<QueryData> QueryData::Derive(std::shared_ptr<const QueryData> parent, BindUnary bind) {
  auto plan = std::make_shared<BoundPlan>(bind(*parent->plan));
  return std::make_shared<QueryData>(parent->binding, parent->input, std::move(plan),
                                     parent, nullptr, std::move(bind));
}

Batch OwnSharedBuffers(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource, Batch batch,
                       bool copy_all) {
  // A projected column can still borrow an arbitrarily large caller buffer.
  // Retain only the visible rows and charge those bytes to this query.
  const auto columns = Columns(batch);
  std::pmr::vector<Column> owned(resource);
  std::pmr::vector<uint32_t> rows(resource);
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& c = columns[i];
    if (!copy_all && c.ChargedTo(*budget)) continue;
    if (owned.empty()) {
      owned.assign(columns.begin(), columns.end());
      rows.resize(batch.num_rows());
      std::iota(rows.begin(), rows.end(), 0U);
    }
    owned[i] = GatherColumn(budget, batch.schema().fields[i], c, rows, true);
  }
  if (owned.empty()) return batch;
  return MakeSinkBatch(budget, batch.schema(), batch.num_rows(), owned);
}

namespace {
bool CanPackReplay(const Table& table, uint64_t available) {
  // The join probes up to 4096 rows at a time. Avoid copying full batches
  // or variable-width rows whose payloads have no fixed bound.
  const auto batches = table.batches().size();
  if (batches < 2 || !table.num_rows() || table.num_rows() / batches >= 4096) return false;
  // The sealed input stays alive until every copy finishes. Allow for the
  // new table and gather indices even if all ranges run concurrently.
  const auto allowance = available / 4;
  WorkingBound bytes(allowance);
  bytes.Add(batches, sizeof(Batch));
  bytes.Add(table.num_rows(), sizeof(SortRow));
  for (const auto& field : table.schema().fields) {
    if (field.type.has_byte_offsets() || field.type.is_nested()) return false;
    bytes.Add(batches, sizeof(Column));
    bytes.Add(table.num_rows(), (ValueBitWidth(field.type) + 7) / 8 + field.nullable);
  }
  return bytes.bytes() < allowance;
}

Batch PackReplay(const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource,
                 std::span<const Batch> run, uint64_t count) {
  std::pmr::vector<SortRow> rows(resource);
  rows.reserve(count);
  for (size_t b = 0; b < run.size(); ++b)
    for (size_t row = 0; row < run[b].num_rows(); ++row) rows.push_back({b, row});
  return MaterializeRows(budget, resource, run.front().schema(), run, rows, true);
}
}  // namespace

InvokeResult SharedResult::Publish(QueryState& query, InvokeResult result) {
  std::optional<Table> retired;
  std::unique_lock lock(output->mutex);
  if (!output->table || output->finished || query.IsTerminal()) return result;
  const auto& table = *output->table;
  const auto batches = table.batches();
  if (coalesce && !packed) {
    auto budget = query.budget();
    coalesce = CanPackReplay(table, budget->state()->Available());
    if (coalesce) {
      resource = std::make_shared<BudgetResource>(budget);
      packed.emplace(resource.get());
      try {
        packed->reserve(batches.size());
      } catch (const EngineError& e) {
        if (e.code() != ErrorCode::ResourceLimit) throw;
        coalesce = false;
      }
    }
  }
  if (coalesce) {
    if (next == batches.size()) return InvokeResult::Waiting;
    // Reserve a slot in source order before dropping the lock. Workers copy
    // disjoint runs once, regardless of how many readers replay the table.
    const auto slot = packed->size();
    const auto begin = next;
    packed->push_back(batches[next]);
    uint64_t count = batches[next++].num_rows();
    while (next < batches.size() && next - begin < 32 && count < kReplayRows &&
           batches[next].num_rows() <= kReplayRows - count)
      count += batches[next++].num_rows();
    const auto run = batches.subspan(begin, next - begin);
    if (run.size() > 1 && count) {
      ++active;
      lock.unlock();
      std::optional<Batch> batch;
      try {
        ProfileScope phase(output->op);
        batch = PackReplay(query.budget(), resource.get(), run, count);
      } catch (const EngineError& e) {
        // Another pipeline may have used the spare budget. The original
        // table remains intact until every copy succeeds.
        if (e.code() != ErrorCode::ResourceLimit) throw;
      }
      lock.lock();
      --active;
      if (batch) (*packed)[slot] = std::move(*batch);
      else coalesce = false;
    }
    if (coalesce && next < batches.size()) return InvokeResult::Ready;
  }
  if (active) return InvokeResult::Waiting;
  if (coalesce) {
    auto combined = MakeTable(table.schema(), resource, std::move(*packed));
    retired.swap(output->table);
    output->table.emplace(std::move(combined));
  }
  packed.reset();
  output->finished = true;
  output->Notify();
  return result;
}

size_t SourceReplay::AddReader(std::shared_ptr<OutputState> output) {
  readers_.push_back({std::move(output)});
  return readers_.size() - 1;
}

void SourceReplay::Claim(Input& input, const std::shared_ptr<QueryBudget>& budget) {
  std::lock_guard lock(mutex_);
  if (claimed_) return;
  // A failed source claim can be retried by another execution context.
  // Keep the allocator alive for the deque across those attempts.
  if (!batches_) {
    resource_ = std::make_shared<BudgetResource>(budget);
    batches_.emplace(resource_.get());
  }
  if (!input.ClaimSource()) throw EngineError(ErrorCode::Invalid, "stream input has already been executed");
  claimed_ = true;
}

bool SourceReplay::Stopped() const {
  return std::ranges::all_of(readers_, [](const Reader& r) { return r.output->stopped.load(); });
}

void SourceReplay::Cancel(BatchSource& source) {
  if (claimed_ && !cancelled_.exchange(true)) source.RequestCancel();
}

void SourceReplay::StopReader(BatchSource& source) {
  if (Stopped()) Cancel(source);
  std::lock_guard lock(mutex_);
  if (batches_) DropConsumed();
  if (Stopped()) pending_.reset();
}

bool SourceReplay::Consumed(size_t ordinal) const {
  return std::ranges::all_of(readers_, [ordinal](const Reader& r) {
    return r.output->stopped || r.position > ordinal;
  });
}

void SourceReplay::DropConsumed() {
  while (!batches_->empty() && Consumed(begin_)) {
    batches_->pop_front();
    ++begin_;
  }
}

bool SourceReplay::ReadingOn(size_t context) {
  std::lock_guard lock(mutex_);
  return reading_context_ == context;
}

bool SourceReplay::Pull(QueryState& query, size_t context, const std::shared_ptr<Input>& input,
                        std::optional<Batch>& batch) {
  std::unique_lock lock(mutex_);
  auto& reader = readers_[input->replay_reader];
  if (reader.output->stopped) return false;
  const auto ordinal = reader.position;
  if (ordinal - begin_ < batches_->size()) {
    batch = (*batches_)[ordinal - begin_];
    ++reader.position;
    // A public handoff can transfer every referenced buffer to held bytes.
    // Keep a separately charged copy until the last reader takes this slice.
    if (!Consumed(ordinal))
      batch = OwnSharedBuffers(query.budget(), resource_.get(), *batch, true);
    DropConsumed();
    return true;
  }
  if (pending_) {
    // A source can hand over an arbitrarily large foreign array. Copy only
    // one execution batch into the replay cache when a reader asks for it.
    const auto budget = query.budget();
    const auto count = std::min<uint64_t>(32768, pending_->num_rows() - offset_);
    const auto source = Columns(*pending_);
    std::pmr::vector<Column> columns(source.begin(), source.end(), resource_.get());
    for (auto& column : columns) column.offset += offset_;
    batch = MakeBatch(budget, pending_->schema(), count, columns);
    offset_ += count;
    if (offset_ == pending_->num_rows()) {
      pending_.reset();
      offset_ = 0;
    }
    ++reader.position;
    if (Consumed(ordinal)) {
      batches_->clear();
      begin_ = reader.position;
    } else {
      batches_->push_back(OwnSharedBuffers(budget, resource_.get(), *batch, true));
    }
    lock.unlock();
    query.Wake();
    return true;
  }
  if (eof_) return true;
  if (reading_context_) return false;
  reading_context_ = context;
  lock.unlock();
  query.StartIO(context, [this, input, &query] {
    std::optional<Batch> next;
    try { next = input->source->Next(); }
    catch (const EngineError& error) {
      if (error.code() != ErrorCode::Cancelled || !Stopped()) throw;
    }
    if (next) {
      if (next->schema() != input->schema)
        throw EngineError(ErrorCode::Type, "source batch schema changed");
      next = ImportBatch(query.budget(), resource_.get(), *next);
    }
    {
      std::lock_guard guard(mutex_);
      if (!Stopped()) pending_ = std::move(next);
      eof_ = !pending_;
      reading_context_.reset();
    }
    query.Wake();
  });
  return false;
}

namespace {
// A grouped build has finished its probe scan before the outer join opens
// its own probe. Keep both filters and projections intact: a payload needed
// only after grouping may contain a bad page the outer scan would skip.
std::shared_ptr<Input> ReuseGroupedProbePages(const std::shared_ptr<Input>& input) {
  const auto& outer = input->join;
  if (!outer || !outer->left.input->scan || outer->left.plan->upstream ||
      !outer->right.plan->aggregate || outer->right.plan->keys.empty()) return input;
  const auto& inner = outer->right.input->join;
  if (!inner || !inner->left.input->scan) return input;
  const auto& aggregate = *outer->right.plan;
  const bool complete_semi_probe = outer->type == JoinType::Inner && inner->type == JoinType::LeftSemi &&
      !aggregate.upstream && !inner->filter && !inner->left.plan->upstream &&
      !inner->left.plan->aggregate && !inner->left.plan->row_limit &&
      inner->left.plan->order.empty() && !outer->left.plan->aggregate &&
      !outer->left.plan->row_limit && outer->left.plan->order.empty();
  auto [writer, reader] = inner->left.input->scan->ReusePagesWith(*outer->left.input->scan,
                                                                 complete_semi_probe);
  if (!writer) return input;
  auto build = std::make_shared<JoinPlan>(*inner);
  build->left.input = std::make_shared<Input>(std::move(writer));
  auto join = std::make_shared<JoinPlan>(*outer);
  join->right.input = std::make_shared<Input>(build->schema, build);
  join->left.input = std::make_shared<Input>(std::move(reader));
  return std::make_shared<Input>(join->schema, join);
}

bool HasSharedWork(const QueryData& node) {
  if (node.input->join || node.input->set_op || node.input->iterate) return true;
  for (auto stage = node.plan.get(); stage; stage = stage->upstream.get()) {
    if (stage->ExtendsRows() || stage->single_row || stage->aggregate || !stage->predicates.empty() || !stage->order.empty() ||
        std::ranges::any_of(stage->values, [](const auto& e) { return e->op != Op::Column; }))
      return true;
  }
  return false;
}

// An unfused consumer needs every value. A fused aggregate may require
// computed values too, e.g. SUM(price * quantity). Do not evaluate a
// throwing expression that both branches pruned or guarded by a filter.
bool NeedsValues(const QueryData& parent, const QueryData& child) {
  if (parent.right || parent.IsRecursion() || child.plan->aggregate || child.plan->single_row || !child.plan->order.empty()) return true;
  const auto& next = *parent.plan;
  const bool reduces_rows = next.aggregate && next.predicates == child.plan->predicates;
  if (!reduces_rows && !std::ranges::all_of(child.plan->predicates,
      [](const auto& e) { return IsNonThrowingScanExpr(*e); })) return false;
  // Materializing a fused file scan can decode columns its consumers prune.
  // Even a plain column reference can fail when its Parquet page is corrupt.
  const bool reads_file = child.input->scan && !child.plan->upstream;
  return std::ranges::all_of(child.plan->values, [&](const auto& expr) {
    if (!reads_file && IsNonThrowingScanExpr(*expr)) return true;
    if (!reduces_rows) return false;
    if (std::ranges::find(next.keys, expr) != next.keys.end()) return true;
    // A fused Count can read validity without evaluating the arithmetic.
    return std::ranges::any_of(next.values, [&](const auto& value) {
      return value->left == expr && ((value->op != Op::Count && value->op != Op::CountDistinct) || IsNonThrowingScanExpr(*expr));
    });
  });
}

// How many of these stages could give different rows when run a second time. A LIMIT
// keeps whichever rows arrive first, also among rows tied under its ORDER BY. A window
// function numbers tied rows in arrival order. A host function is called again, which can
// be a remote request, and need not give the same answers. ANY_VALUE keeps an arbitrary row, and a
// floating-point reduction depends on the order of its inputs. Unknown reductions count.
size_t OrderDependentStages(const BoundPlan& plan) {
  const auto order_free = [](const auto& value) {
    switch (value->op) {
      case Op::Count: case Op::CountRows: case Op::CountDistinct: return true;
      case Op::Sum: case Op::Avg: case Op::Min: case Op::Max:
      case Op::BitAnd: case Op::BitOr: case Op::BitXor: case Op::SumDistinct: case Op::AvgDistinct:
        return !value->left->type.is_floating();
      default: return false;
    }
  };
  size_t count = 0;
  for (auto stage = &plan; stage; stage = stage->upstream.get()) {
    count += stage->row_limit.has_value() + stage->ExtendsRows() +
             (stage->aggregate && !std::ranges::all_of(stage->values, order_free));
  }
  return count;
}

// Whether the node itself is where a second evaluation could differ: it reads a stream
// source, which can be read once, or a host's table, whose rows may differ when it is
// opened again, or it adds an order-dependent stage to its input, or the step of a recursion
// does one of these. Every other node repeats its rows when its inputs do.
bool EvaluatesOnce(const QueryData& node) {
  if (node.IsRecursion()) return AnyPart(*node.input->iterate->step, EvaluatesOnce);
  if (!node.left) return node.input->source || node.input->open;
  return !node.right && OrderDependentStages(*node.plan) > OrderDependentStages(*node.left->plan);
}

class SharedPlanner {
 public:
  void Visit(const QueryData& node) {
    CheckStack();
    if (!uses_.try_emplace(&node).second) {
      has_repeated_node = true;
      return;
    }
    uses_.at(&node).once = EvaluatesOnce(node);
    // A streaming limit may stop its inputs before their first read, or
    // after a prefix of an unbounded stream. Keep those pipelines pull-based.
    if (node.plan->row_limit &&
        (!*node.plan->row_limit || !node.left || node.left->plan->order.empty()))
      streaming_limit = true;
    if (node.left) Visit(*node.left);
    if (node.right) Visit(*node.right);
    if (node.input->join && node.right && node.left->input->scan && !node.left->plan->upstream &&
        !node.left->plan->aggregate && (node.input->join->type == JoinType::Inner ||
        node.input->join->type == JoinType::LeftSemi || node.input->join->type == JoinType::RightSemi ||
        node.input->join->type == JoinType::RightAnti)) {
      // A keyed probe may use a different filter in each branch. Preserve
      // access to Parquet even if the common prefix contains a projection.
      for (auto probe = node.left.get(); probe; probe = probe->left.get())
        uses_.at(probe).probe = true;
    }
    order_.push_back(&node);
  }

  // Sharing a repeated node saves work, where `optional` allows it. A node whose second
  // evaluation could differ must be shared: its readers then see the same rows, and so
  // does every unshared node above it. A stream that feeds a union is the exception. Its
  // readers replay it batch by batch, which also serves an unbounded stream under a LIMIT.
  JoinChild Build(bool optional, size_t contexts) {
    // Visit consumers first. A materialized producer reads each input once,
    // while a fused node passes all of its readers through to its inputs.
    uses_.at(order_.back()).readers = 1;
    for (auto it = order_.rbegin(); it != order_.rend(); ++it) {
      const auto& node = **it;
      auto& use = uses_.at(&node);
      const bool required = use.once && !(!node.left && use.streams_to_union);
      use.share = use.readers > 1 &&
          (required || (!use.probe && HasSharedWork(node) &&
                        (node.read_whole || (optional && !use.streams_to_union && use.needs_values))));
      for (const auto* input : {node.left.get(), node.right.get()}) {
        if (!input) continue;
        auto& upstream = uses_.at(input);
        upstream.readers = std::min(2, upstream.readers + (use.share ? 1 : use.readers));
        upstream.needs_values = upstream.needs_values || NeedsValues(node, *input);
        // A union can emit a prefix before either branch finishes. Keep its
        // inputs pull-based through unary stages and the probe side of joins.
        // A join build still consumes its full input and can reuse a producer.
        const bool union_branch = node.right && node.input->set_op && node.input->set_op->kind == SetKind::UnionAll;
        if (union_branch || (use.streams_to_union && !use.share && input == node.left.get()))
          upstream.streams_to_union = true;
      }
    }
    for (const auto* node : order_) {
      auto& use = uses_.at(node);
      JoinChild result{node->input, node->plan};
      if (node->right) {
        auto left = uses_.at(node->left.get()).result;
        auto right = uses_.at(node->right.get()).result;
        if (left.input != node->left->input || right.input != node->right->input) {
          if (node->input->set_op) {
            auto branches = std::make_shared<SetPlan>(std::move(left), std::move(right), node->input->set_op->kind);
            result.input = std::make_shared<Input>(node->input->schema, std::move(branches));
          } else {
            auto join = std::make_shared<JoinPlan>(*node->input->join);
            join->left = std::move(left);
            join->right = std::move(right);
            result.input = std::make_shared<Input>(join->schema, std::move(join));
          }
        }
      } else if (node->IsRecursion()) {
        auto seed = uses_.at(node->left.get()).result;
        if (seed.input != node->left->input) {
          auto recursion = std::make_shared<IteratePlan>(*node->input->iterate);
          recursion->seed = std::move(seed);
          result.input = std::make_shared<Input>(node->input->schema, std::move(recursion));
        }
      } else if (node->left) {
        const auto& parent = uses_.at(node->left.get()).result;
        result.input = parent.input;
        if (parent.plan != node->left->plan)
          result.plan = std::make_shared<BoundPlan>(node->bind(*parent.plan));
      }
      const auto& plan = *node->plan;
      if (use.share) {
        auto shared = std::make_shared<SharedResult>();
        shared->output->internal_sink = true;
        // At low concurrency the copy costs as much as the channel traffic
        // it saves. Keep streaming limits on their original batch boundaries.
        shared->coalesce = optional && contexts > 8;
        producers.push_back({result.input, result.plan, shared});
        result = {std::make_shared<Input>(plan.schema, shared),
                  std::make_shared<BoundPlan>(BindInput(plan.schema))};
      }
      use.result = std::move(result);
    }
    return uses_.at(order_.back()).result;
  }
  bool streaming_limit = false, has_repeated_node = false;
  std::vector<SharedProducer> producers;
 private:
  struct Use {
    int readers = 0;
    bool needs_values = false, share = false, probe = false, streams_to_union = false;
    bool once = false;
    JoinChild result;
  };
  std::unordered_map<const QueryData*, Use> uses_;
  std::vector<const QueryData*> order_;
};

// Copies the plan of a round where it leads to rows or to running state of that round.
class RoundPlan {
 public:
  explicit RoundPlan(std::span<const WorkingTable> working) : working_(working) {
    for (const auto& [placeholder, rows] : working) {
      // The query's own rows can have storage that a table from outside must not have, such as narrow
      // decimals. They are read like any other part of a query that has finished.
      auto result = std::make_shared<SharedResult>();
      result->output->internal_sink = true;
      result->output->table = rows;
      result->output->finished = true;
      inputs_.emplace(placeholder.get(), std::make_shared<Input>(placeholder->schema, std::move(result)));
    }
  }
  std::vector<SharedProducer> Copy(std::span<const SharedProducer> producers) {
    std::vector<SharedProducer> copies;
    for (const auto& producer : producers) {
      auto input = Copy(producer.input);  // before its own result: it reads only earlier ones
      auto result = std::make_shared<SharedResult>();
      result->output->internal_sink = true;
      result->coalesce = producer.result->coalesce;
      results_.emplace(producer.result.get(), result);
      copies.push_back({std::move(input), producer.plan, std::move(result)});
    }
    return copies;
  }
  std::shared_ptr<Input> Copy(const std::shared_ptr<Input>& input) {
    if (const auto it = inputs_.find(input.get()); it != inputs_.end()) return it->second;
    auto copy = input;
    if (input->shared) {
      copy = std::make_shared<Input>(input->schema, results_.at(input->shared.get()));
    } else if (const auto& join = input->join) {
      auto left = Copy(join->left.input), right = Copy(join->right.input);
      if (left != join->left.input || right != join->right.input) {
        auto plan = std::make_shared<JoinPlan>(*join);
        plan->left.input = std::move(left);
        plan->right.input = std::move(right);
        copy = std::make_shared<Input>(input->schema, std::move(plan));
      }
    } else if (const auto& set = input->set_op) {
      auto left = Copy(set->left.input), right = Copy(set->right.input);
      if (left != set->left.input || right != set->right.input)
        copy = std::make_shared<Input>(input->schema, std::make_shared<SetPlan>(
            JoinChild{std::move(left), set->left.plan}, JoinChild{std::move(right), set->right.plan}, set->kind));
    } else if (input->iterate) {
      auto plan = std::make_shared<IteratePlan>(*input->iterate);
      plan->seed.input = Copy(plan->seed.input);
      plan->outer.assign(working_.begin(), working_.end());
      copy = std::make_shared<Input>(input->schema, std::move(plan));
    }
    inputs_.emplace(input.get(), copy);
    return copy;
  }

 private:
  std::span<const WorkingTable> working_;
  std::unordered_map<const Input*, std::shared_ptr<Input>> inputs_;
  std::unordered_map<const SharedResult*, std::shared_ptr<SharedResult>> results_;
};
}  // namespace

QueryPlan PlanQuery(const QueryData& data, size_t contexts) {
  // A union drives one branch at a time. Its repeated one-shot inputs replay
  // on demand, including when the first branch is an unbounded stream.
  QueryPlan plan{{data.input, data.plan}, {}, RuntimeAccess::Ledger(data.binding)->spill != nullptr};
  if (data.input->join || data.input->set_op || data.input->iterate) {
    SharedPlanner planner;
    planner.Visit(data);
    if (planner.has_repeated_node) {
      auto built = planner.Build(data.input->join && !planner.streaming_limit, contexts);
      if (!planner.producers.empty()) {
        plan.root = std::move(built);
        plan.producers = std::move(planner.producers);
      }
    }
  }
  PruneColumns(plan.root, plan.producers);
  return plan;
}

PreparedPipeline PrepareQuery(const QueryData& data, std::shared_ptr<OutputState> output,
                              bool collect, size_t contexts, uint64_t limit) {
  const auto plan = PlanQuery(data, contexts);
  return MakePipeline(ReuseGroupedProbePages(plan.root.input), plan.root.plan, std::move(output), collect, contexts,
                      limit, plan.producers, plan.spill_enabled);
}

PreparedPipeline PrepareRound(const QueryPlan& plan, std::span<const WorkingTable> working,
                              std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit) {
  RoundPlan round(working);
  const auto producers = round.Copy(plan.producers);
  return MakePipeline(ReuseGroupedProbePages(round.Copy(plan.root.input)), plan.root.plan, std::move(output), true,
                      contexts, limit, producers, plan.spill_enabled, true);
}
}  // namespace quixote::detail
