// SPDX-License-Identifier: MIT
#include "shared_subplan.h"
#include "column_pruning.h"
#include "scan_predicate.h"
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
  if (node.input->join || node.input->set_op) return true;
  for (auto stage = node.plan.get(); stage; stage = stage->upstream.get()) {
    if (stage->window || stage->single_row || stage->aggregate || !stage->predicates.empty() || !stage->order.empty() ||
        std::ranges::any_of(stage->values, [](const auto& e) { return e->op != Op::Column; }))
      return true;
  }
  return false;
}

// An unfused consumer needs every value. A fused aggregate may require
// computed values too, e.g. SUM(price * quantity). Do not evaluate a
// throwing expression that both branches pruned or guarded by a filter.
bool NeedsValues(const QueryData& parent, const QueryData& child) {
  if (parent.right || child.plan->aggregate || child.plan->single_row || !child.plan->order.empty()) return true;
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
      return value->left == expr && (value->op != Op::Count || IsNonThrowingScanExpr(*expr));
    });
  });
}

// How many of these stages could give different rows when run a second time. A LIMIT
// keeps whichever rows arrive first, also among rows tied under its ORDER BY. A window
// function numbers tied rows in arrival order. ANY_VALUE keeps an arbitrary row, and a
// floating-point reduction depends on the order of its inputs. Unknown reductions count.
size_t OrderDependentStages(const BoundPlan& plan) {
  const auto order_free = [](const auto& value) {
    switch (value->op) {
      case Op::Count: case Op::CountRows: case Op::CountDistinct: return true;
      case Op::Sum: case Op::Avg: case Op::SumDistinct: case Op::AvgDistinct:
      case Op::Min: case Op::Max: return !value->left->type.is_floating();
      default: return false;
    }
  };
  size_t count = 0;
  for (auto stage = &plan; stage; stage = stage->upstream.get()) {
    count += stage->row_limit.has_value() + (stage->window != nullptr) +
             (stage->aggregate && !std::ranges::all_of(stage->values, order_free));
  }
  return count;
}

// Whether the node itself is where a second evaluation could differ: it reads a stream
// source, which can be read once, or it adds an order-dependent stage to its input.
// Every other node repeats its rows when its inputs do.
bool EvaluatesOnce(const QueryData& node) {
  if (!node.left) return node.input->source != nullptr;
  return !node.right && OrderDependentStages(*node.plan) > OrderDependentStages(*node.left->plan);
}

class SharedPlanner {
 public:
  void Visit(const QueryData& node) {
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
  JoinChild Build(bool optional) {
    // Visit consumers first. A materialized producer reads each input once,
    // while a fused node passes all of its readers through to its inputs.
    uses_.at(order_.back()).readers = 1;
    for (auto it = order_.rbegin(); it != order_.rend(); ++it) {
      const auto& node = **it;
      auto& use = uses_.at(&node);
      const bool required = use.once && !(!node.left && use.streams_to_union);
      use.share = use.readers > 1 &&
          (required || (optional && !use.probe && !use.streams_to_union && use.needs_values && HasSharedWork(node)));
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
}  // namespace

// Whether a second execution can read everything `input` delivers: tables and scans, and joins and
// set operations of them. A stream is spent by its first reader.
bool ReadsAgain(const Input& input) {
  if (input.join) return ReadsAgain(*input.join->left.input) && ReadsAgain(*input.join->right.input);
  if (input.set_op) return ReadsAgain(*input.set_op->left.input) && ReadsAgain(*input.set_op->right.input);
  return input.table.has_value() || input.scan != nullptr;
}

PreparedPipeline PrepareQuery(const QueryData& data, std::shared_ptr<OutputState> output,
                              bool collect, size_t contexts, uint64_t limit, bool least_memory) {
  const bool spill_enabled = RuntimeAccess::Ledger(data.binding)->spill != nullptr;
  // A union drives one branch at a time. Its repeated one-shot inputs replay
  // on demand, including when the first branch is an unbounded stream.
  const auto sorted = TakeSortedPlans(data.plan);
  const bool can_use_less_memory = !least_memory && sorted != data.plan && ReadsAgain(*data.input);
  JoinChild root{data.input, data.plan};
  std::vector<SharedProducer> producers;
  if (data.input->join || data.input->set_op) {
    SharedPlanner planner;
    planner.Visit(data);
    if (planner.has_repeated_node) {
      auto built = planner.Build(data.input->join && !planner.streaming_limit);
      if (!planner.producers.empty()) {
        root = std::move(built);
        producers = std::move(planner.producers);
      }
    }
  }
  if (least_memory) root.plan = TakeSortedPlans(root.plan);
  PruneColumns(root, producers);
  auto pipeline = MakePipeline(ReuseGroupedProbePages(root.input), root.plan, std::move(output), collect, contexts,
                               limit, producers, spill_enabled);
  pipeline.can_use_less_memory = can_use_less_memory;
  return pipeline;
}
}  // namespace quixote::detail
