// SPDX-License-Identifier: MIT
#include "shared_subplan.h"
#include "column_pruning.h"
#include "distinct_join.h"
#include "entry_values.h"
#include "filter_pushdown.h"
#include "known_totals.h"
#include "late_overflow.h"
#include "host_function.h"
#include "iterate.h"
#include "join_conditions.h"
#include "scan_predicate.h"
#include "semi_joins.h"
#include "needed_parts.h"
#include "sql/cardinality.h"
#include "struct_fields.h"
#include "some_rows.h"
#include "sort.h"
#include <algorithm>
#include <numeric>
#include <unordered_map>
#include <unordered_set>

namespace quixote::detail {
const std::shared_ptr<const BoundPlan>& QueryData::Plan() const {
  if (!filter) return plan;
  std::call_once(filter->once, [&] {
    std::vector<const DeferredFilter*> chain;
    size_t added = 0;
    for (const QueryData* cur = this; cur && cur->filter && cur->filter->base == filter->base; cur = cur->left.get()) {
      chain.push_back(cur->filter.get());
      added += cur->filter->bound.size();
    }
    auto out = std::make_shared<BoundPlan>(*filter->base);
    out->seen = {};
    out->predicates.reserve(out->predicates.size() + added);
    for (auto it = chain.rbegin(); it != chain.rend(); ++it)
      for (const auto& pred : (*it)->bound) out->predicates.push_back(pred);
    filter->materialized = std::move(out);
  });
  return filter->materialized;
}

std::shared_ptr<QueryData> QueryData::Derive(std::shared_ptr<const QueryData> parent, BindUnary bind) {
  auto plan = std::make_shared<BoundPlan>(bind(*parent->Plan()));
  return std::make_shared<QueryData>(parent->binding, parent->input, std::move(plan),
                                     parent, nullptr, std::move(bind));
}

std::shared_ptr<QueryData> QueryData::DeriveFilter(std::shared_ptr<const QueryData> parent,
                                                   std::vector<Expr> predicates) {
  const auto& base_in = parent->filter ? parent->filter->base : parent->plan;
  auto step = PrepareFilterStep(base_in, predicates);
  bool non_throwing = parent->filter
      ? parent->filter->non_throwing
      : std::ranges::all_of(step.base->predicates, [](const auto& e) { return IsNonThrowingScanExpr(*e); });
  for (const auto& pred : step.bound) non_throwing = non_throwing && IsNonThrowingScanExpr(*pred);
  const bool has_predicates = (parent->filter && parent->filter->has_predicates) || !step.bound.empty();
  auto deferred = std::make_shared<DeferredFilter>();
  deferred->base = std::move(step.base);
  deferred->exprs = std::move(predicates);
  deferred->bound = std::move(step.bound);
  deferred->non_throwing = non_throwing;
  deferred->has_predicates = has_predicates;
  auto out = std::make_shared<QueryData>(parent->binding, parent->input, std::shared_ptr<const BoundPlan>{},
                                         std::move(parent));
  out->filter = std::move(deferred);
  return out;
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

SharedReader::SharedReader(std::shared_ptr<SharedResult> part, std::shared_ptr<OutputState> output)
    : part_(std::move(part)), output_(std::move(output)) {
  std::lock_guard lock(part_->output->mutex);
  part_->readers.push_back(output_);
}

void SharedReader::Release() noexcept {
  const auto part = std::exchange(part_, nullptr);
  if (!part) return;
  std::optional<Table> last;  // freed after the lock
  std::shared_ptr<const StoredRows> last_stored;
  std::lock_guard lock(part->output->mutex);
  part->readers.erase(std::ranges::find(part->readers, output_));
  if (!part->readers.empty()) return;
  last.swap(part->output->table);
  last_stored.swap(part->stored);
}

InvokeResult SharedResult::Publish(QueryState& query, InvokeResult result) {
  // Freed after the lock. `rows` keeps what this call reads: the last reader can take the
  // table away while the rows are copied without the lock.
  std::optional<Table> rows, unread;
  std::shared_ptr<const StoredRows> unread_stored;
  std::unique_lock lock(output->mutex);
  if (output->finished || query.IsTerminal()) return result;
  if (stored) {
    if (readers.empty()) unread_stored.swap(stored);
    output->finished = true;
    output->Notify();
    return result;
  }
  if (!output->table) return result;
  rows = output->table;
  const auto& table = *rows;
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
  if (coalesce) output->table = MakeTable(table.schema(), resource, std::move(*packed));
  packed.reset();
  if (readers.empty()) unread.swap(output->table);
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
  return std::ranges::all_of(readers_, [](const Reader& r) {
    return r.output->stopped.load(std::memory_order_acquire) ||
           r.output->input_stopped.load(std::memory_order_acquire);
  });
}

void SourceReplay::Cancel(Input& input) {
  if (input.poll_source) {
    std::shared_ptr<PollLease> lease;
    {
      std::lock_guard lock(mutex_);
      lease = poll_lease_;  // It stays there, see Pipeline::CancelPoll().
    }
    RetirePollLease(lease);
  }
  if (claimed_ && !cancelled_.exchange(true)) input.CancelSource();
}

void SourceReplay::StopReader(Input& input) {
  const bool stopped = Stopped();
  if (stopped) Cancel(input);
  std::optional<Batch> pending;  // Freed after the lock, because that can run host code.
  std::lock_guard lock(mutex_);
  if (batches_) DropConsumed();
  if (Stopped()) pending.swap(pending_);
}

bool SourceReplay::Consumed(size_t ordinal) const {
  return std::ranges::all_of(readers_, [ordinal](const Reader& r) {
    return r.output->stopped || r.output->input_stopped || r.position > ordinal;
  });
}

void SourceReplay::DropConsumed() {
  while (!batches_->empty() && Consumed(begin_)) {
    batches_->pop_front();
    ++begin_;
  }
}

bool SourceReplay::Pull(QueryState& query, const std::shared_ptr<Input>& input, std::optional<Batch>& batch,
                        bool& run_poll) {
  std::unique_lock lock(mutex_);
  auto& reader = readers_[input->replay_reader];
  if (reader.output->stopped || reader.output->input_stopped) return false;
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
  if (input->poll_source) {
    if (poll_failed_ || reading_) return false;
    if (poll_lease_ && poll_lease_->state.load(std::memory_order_acquire) != PollLease::kWoken) return false;
    reading_ = true;
    poll_lease_ = std::make_shared<PollLease>(query.WeakSelf());
    run_poll = true;
    return false;
  }
  if (std::exchange(reading_, true)) return false;
  lock.unlock();
  query.StartHostCall([this, input, &query] {
    std::optional<Batch> next;
    try { next = ReadSource(*input->source, query); }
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
      if (!Stopped()) {
        pending_ = std::move(next);
        next.reset();  // Moving copies the reference. The last one must not go on this thread, as in a stage.
      }
      eof_ = !pending_;
      reading_ = false;
    }
    query.Wake();
  });
  return false;
}

InvokeResult SourceReplay::RunPoll(QueryState& query, const std::shared_ptr<Input>& input) {
  std::shared_ptr<PollLease> lease;
  {
    std::lock_guard guard(mutex_);
    lease = poll_lease_;
  }
  if (!lease || lease->IsDone()) return InvokeResult::Ready;  // Nobody needs more rows.
  BatchPoll polled = BatchEnd{};
  try {
    polled = input->poll_source->PollNext(PollLease::MakeWake(lease));
  } catch (const EngineError& error) {
    lease->state.store(PollLease::kDone, std::memory_order_release);
    const bool stopped = Stopped();
    const bool cancelled_stop = error.code() == ErrorCode::Cancelled && stopped;
    {
      std::lock_guard guard(mutex_);
      poll_lease_.reset();
      reading_ = false;
      if (cancelled_stop) eof_ = true;
      else poll_failed_ = true;
    }
    if (cancelled_stop) {
      query.Wake();
      return InvokeResult::Ready;
    }
    throw;
  } catch (...) {
    lease->state.store(PollLease::kDone, std::memory_order_release);
    std::lock_guard guard(mutex_);
    poll_lease_.reset();
    reading_ = false;
    poll_failed_ = true;
    throw;
  }

  if (auto* batch = std::get_if<Batch>(&polled)) {
    lease->state.store(PollLease::kDone, std::memory_order_release);
    if (batch->schema() != input->schema) {
      {
        std::lock_guard guard(mutex_);
        poll_lease_.reset();
        reading_ = false;
        poll_failed_ = true;
      }
      throw EngineError(ErrorCode::Type, "source batch schema changed");
    }
    std::optional<Batch> next;
    try {
      if (batch->num_rows() > 0) next = ImportBatch(query.budget(), resource_.get(), *batch);
    } catch (...) {
      std::lock_guard guard(mutex_);
      poll_lease_.reset();
      reading_ = false;
      poll_failed_ = true;
      throw;
    }
    {
      std::lock_guard guard(mutex_);
      if (!Stopped() && next) {
        pending_ = std::move(next);
        next.reset();
      }
      poll_lease_.reset();
      reading_ = false;
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  if (std::holds_alternative<BatchEnd>(polled)) {
    lease->state.store(PollLease::kDone, std::memory_order_release);
    {
      std::lock_guard guard(mutex_);
      eof_ = true;
      poll_lease_.reset();
      reading_ = false;
    }
    query.Wake();
    return InvokeResult::Ready;
  }

  // BatchPending{}.
  if (!query.BeginExternalWait()) {
    lease->state.store(PollLease::kDone, std::memory_order_release);
    std::lock_guard guard(mutex_);
    poll_lease_.reset();
    reading_ = false;
    return InvokeResult::Waiting;
  }
  uint8_t expected = PollLease::kInPoll;
  if (lease->state.compare_exchange_strong(expected, PollLease::kWaiting, std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
    bool retire = false;
    {
      std::lock_guard guard(mutex_);
      reading_ = false;
      retire = Stopped();
    }
    if (retire) RetirePollLease(lease);
    return InvokeResult::Waiting;
  }
  query.EndExternalWait();
  if (expected == PollLease::kWokenEarly) {
    lease->state.store(PollLease::kDone, std::memory_order_release);
    {
      std::lock_guard guard(mutex_);
      poll_lease_.reset();
      reading_ = false;
    }
    query.Wake();
    return InvokeResult::Ready;
  }
  lease->state.store(PollLease::kDone, std::memory_order_release);
  {
    std::lock_guard guard(mutex_);
    poll_lease_.reset();
    reading_ = false;
    if (expected == PollLease::kAbandonedEarly) poll_failed_ = true;
  }
  if (expected == PollLease::kAbandonedEarly) {
    throw EngineError(ErrorCode::Invalid, "poll source returned pending without keeping or waking SourceWake");
  }
  return InvokeResult::Waiting;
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
  if (node.filter && node.filter->has_predicates) return true;
  for (auto stage = &node.StageShape(); stage; stage = stage->upstream.get()) {
    if (stage->ExtendsRows() || stage->single_row || stage->aggregate || !stage->predicates.empty() || !stage->order.empty() ||
        std::ranges::any_of(stage->values, [](const auto& e) { return e->op != Op::Column; }))
      return true;
  }
  return false;
}

// The columns of its input that a node needs for these ones of its own, if it gives all rows and does no more than choose columns.
std::optional<std::vector<size_t>> ChosenColumns(const QueryData& node, std::vector<size_t> columns) {
  if (!node.left || node.right || node.IsRecursion()) return {};
  if (node.filter) return node.filter->bound.empty() ? std::optional(std::move(columns)) : std::nullopt;
  const auto own = node.bind(BindInput(node.left->StageShape().schema));
  for (auto stage = &own; stage; stage = stage->upstream.get()) {
    if (stage->ExtendsRows() || stage->aggregate || stage->distinct != BoundPlan::Distinct::None || stage->row_limit || stage->single_row ||
        !stage->predicates.empty() || !stage->order.empty()) return {};
    for (auto& column : columns) {
      if (stage->values[column]->op != Op::Column) return {};
      column = stage->values[column]->column;
    }
  }
  std::ranges::sort(columns);
  columns.erase(std::ranges::unique(columns).begin(), columns.end());
  return columns;
}

// An unfused consumer needs every value. A fused aggregate may require
// computed values too, e.g. SUM(price * quantity). Do not evaluate a
// throwing expression that both branches pruned or guarded by a filter.
bool NeedsValues(const QueryData& parent, const QueryData& child) {
  const auto& child_stage = child.StageShape();
  if (parent.right || parent.IsRecursion() || child_stage.aggregate || child_stage.single_row || !child_stage.order.empty()) return true;
  const auto& next = parent.StageShape();
  const bool reduces_rows = !parent.filter && next.aggregate && next.predicates == child.Plan()->predicates;
  if (!reduces_rows) {
    if (child.filter) {
      if (!child.filter->non_throwing) return false;
    } else if (!std::ranges::all_of(child_stage.predicates, [](const auto& e) { return IsNonThrowingScanExpr(*e); })) {
      return false;
    }
  }
  // Materializing a fused file scan can decode columns its consumers prune.
  // Even a plain column reference can fail when its Parquet page is corrupt.
  const bool reads_file = child.input->scan && !child_stage.upstream;
  return std::ranges::all_of(child_stage.values, [&](const auto& expr) {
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
    count += stage->row_limit.has_value() + stage->CanAnswerDifferently() +
             (stage->aggregate && !std::ranges::all_of(stage->values, order_free));
  }
  return count;
}

using KeptNodes = std::vector<std::shared_ptr<const QueryData>>;

template <class F>
void ForEachInput(const QueryData& node, F visit) {
  if (node.left) visit(*node.left);
  if (node.right) visit(*node.right);
  if (node.IsRecursion())
    for (const auto& kept : node.input->iterate->kept) visit(*kept);
}

// Whether `match` accepts a part of a recursion's step that runs in each round, also in the steps of the
// recursions inside it.
bool AnyChangingPart(const QueryData& step, const KeptNodes& kept, const std::function<bool(const QueryData&)>& match) {
  std::unordered_set<const QueryData*> seen;  // a plan can use one part many times
  for (const auto& node : kept) seen.insert(node.get());
  std::vector<const QueryData*> stack{&step};
  while (!stack.empty()) {
    const auto* node = stack.back();
    stack.pop_back();
    if (!seen.insert(node).second) continue;
    if (match(*node)) return true;
    ForEachInput(*node, [&](const QueryData& input) { stack.push_back(&input); });
  }
  return false;
}

// A streaming limit may stop its inputs before their first read, or
// after a prefix of an unbounded stream. Keep those pipelines pull-based.
bool StopsItsInput(const QueryData& node) {
  if (node.filter) return false;
  return node.plan->row_limit && (!*node.plan->row_limit || !node.left || node.left->StageShape().order.empty());
}

// Whether the node itself is where a second evaluation could differ: it reads a stream
// source, which can be read once, or a host's table, whose rows may differ when it is
// opened again, or it adds an order-dependent stage to its input, or the step of a recursion
// does. Every other node repeats its rows when its inputs do.
bool EvaluatesOnce(const QueryData& node) {
  if (node.filter) return false;
  if (node.IsRecursion()) {
    const auto& plan = *node.input->iterate;
    return AnyChangingPart(*plan.step, plan.kept, EvaluatesOnce);
  }
  if (!node.left) return node.input->HasSource() || node.input->open;
  return !node.right && OrderDependentStages(*node.plan) > OrderDependentStages(node.left->StageShape());
}

QueryPlan BuildPlan(const QueryData&, bool whole, size_t contexts, std::optional<uint64_t> room,
                    const std::unordered_map<const QueryData*, std::shared_ptr<SharedResult>>& kept = {},
                    std::vector<PartNotHeld>* not_held = nullptr);

class SharedPlanner {
 public:
  // `kept` has the parts that a recursion keeps from round to round, for the plan of its step.
  using Kept = std::unordered_map<const QueryData*, std::shared_ptr<SharedResult>>;
  // The nodes that are `apart` are evaluated for each reader, even if to share them would save time. See HoldWhatFits.
  using Apart = std::unordered_map<const QueryData*, PartNotHeld>;
  SharedPlanner(const Kept& kept, const Apart& apart) : kept_(kept), apart_(apart) {}

  void Visit(const QueryData& root) {
    struct Frame {
      const QueryData* node;
      bool expanded;
    };
    std::vector<Frame> stack{{&root, false}};
    while (!stack.empty()) {
      const auto [node, expanded] = stack.back();
      stack.pop_back();
      if (!expanded) {
        if (!uses_.try_emplace(node).second) {
          has_repeated_node = true;
          continue;
        }
        if (kept_.contains(node)) {
          order_.push_back(node);
          continue;
        }
        uses_.at(node).once = EvaluatesOnce(*node);
        has_recursion = has_recursion || node->IsRecursion();
        streaming_limit = streaming_limit || StopsItsInput(*node);
        stack.push_back({node, true});
        std::vector<const QueryData*> children;
        ForEachInput(*node, [&](const QueryData& input) { children.push_back(&input); });
        for (auto it = children.rbegin(); it != children.rend(); ++it) stack.push_back({*it, false});
      } else {
        if (node->input->join && node->right && node->left->input->scan && !node->left->StageShape().upstream &&
            !node->left->StageShape().aggregate && (node->input->join->type == JoinType::Inner ||
            node->input->join->type == JoinType::LeftSemi || node->input->join->type == JoinType::RightSemi ||
            node->input->join->type == JoinType::RightAnti)) {
          // A keyed probe may use a different filter in each branch. Preserve
          // access to Parquet even if the common prefix contains a projection.
          for (auto probe = node->left.get(); probe; probe = kept_.contains(probe) ? nullptr : probe->left.get())
            uses_.at(probe).probe = true;
        }
        order_.push_back(node);
      }
    }
  }

  // Sharing a repeated node saves work, where `optional` allows it. A node whose second
  // evaluation could differ must be shared: its readers then see the same rows, and so
  // does every unshared node above it. A stream that feeds a union is the exception. Its
  // readers replay it batch by batch, which also serves an unbounded stream under a LIMIT.
  // Where sharing is not `optional`, a query can stop early without it, or give its first rows
  // sooner, or hold fewer of them. So each reader evaluates a node again there. But if every
  // level of a query reads the one below twice, the work doubles with each of them. That ends
  // at a node that is `kRepeated` in a row with several readers, one node inside the other, if
  // one of them is sure to read it in full. Whatever comes of that, such as an error in its last row,
  // then comes without sharing too. A total, which is one row, is shared if every reader is sure to read it, as in the
  // arms of a UNION ALL without a LIMIT. It comes only after all rows below it, so nobody waits longer for it. That is
  // not so simple for groups: there can be many to hold, and a reader with a filter on the keys may do without some
  // that are large, or fail. A recursion holds all rows of the parts of its step that it keeps. If all readers are such
  // parts and need the same columns, sharing holds these once and not for each reader. Any other reader may hold only a few
  // rows, or need a value that fails and never run, and a query must not end in an error because it saves time. So if there
  // are others too, such as the first part of the recursion, the kept parts share it among themselves alone.
  // `whole` is whether the caller takes all rows of the query.
  JoinChild Build(bool optional, bool whole, size_t contexts) {
    // Visit consumers first. A materialized producer reads each input once,
    // while a fused node passes all of its readers through to its inputs.
    uses_.at(order_.back()).readers = 1;
    uses_.at(order_.back()).times = 1;
    Read(uses_.at(order_.back()), 0, whole ? Sure::Values : Sure::Nothing);
    uses_.at(order_.back()).leaves_rows = !whole;
    for (auto it = order_.rbegin(); it != order_.rend(); ++it) {
      const auto& node = **it;
      auto& use = uses_.at(&node);
      if (kept_.contains(&node)) continue;
      if (use.reads > 1) ++use.repeated;
      const bool required = use.once && !(!node.left && use.streams_to_union);
      const bool work = use.readers > 1 && !use.probe && HasSharedWork(node);
      const bool must = use.readers > 1 && (required || (work && (node.read_whole || (use.kept && !use.others) ||
                                                                  (use.repeated >= kRepeated && use.sure == Sure::Values) ||
                                                                  (!use.leaves_rows && !use.leaves_values && IsTotal(node)))));
      const bool saves_time = !must && work && optional && !use.streams_to_union && use.needs_values;
      use.apart = saves_time && use.times <= kMostTimes && apart_.contains(&node);
      use.share = must || (saves_time && !use.apart);
      if (use.apart && !use.inside_apart) (not_held.emplace_back(apart_.at(&node))).times = use.times;
      use.share_kept = !use.share && use.kept && use.others && use.kept_readers > 1 && !use.probe && HasSharedWork(node);
      const bool in_full = use.share || use.sure != Sure::Nothing;
      const size_t scope = use.runs ? use.scope : NewScope(use.scope);
      size_t place = 0;  // of an input: left, right, or what a recursion keeps
      const auto needed = node.IsRecursion() ? NeededOf({node.input->iterate->step->input, node.input->iterate->step->Plan()}, {}) : NeededColumns{};
      ForEachInput(node, [&](const QueryData& input) {
        auto& upstream = uses_.at(&input);
        upstream.readers = std::min(2, upstream.readers + (use.share ? 1 : use.readers));
        upstream.times += use.share ? 1 : use.times;
        upstream.inside_apart |= !use.share && (use.apart || use.inside_apart);
        upstream.stays |= KeepsRows(node, place) || (use.stays && !node.StageShape().aggregate);
        // A union can emit a prefix before either branch finishes. Keep its
        // inputs pull-based through unary stages and the probe side of joins.
        // A join build still consumes its full input and can reuse a producer.
        const bool union_branch = node.right && node.input->set_op && node.input->set_op->kind == SetKind::UnionAll;
        if (union_branch || (use.streams_to_union && !use.share && (&input == node.left.get() || node.IsRecursion())))
          upstream.streams_to_union = true;
        upstream.repeated = std::max(upstream.repeated, use.share ? size_t{0} : use.repeated);
        ++upstream.reads;
        // More than one row for `single_row` is an error, which ends the query.
        const bool stops = StopsItsInput(node) || node.StageShape().single_row, needs_values = NeedsValues(node, input);
        const bool all = !stops && (in_full || ReadsAll(node, place));
        Read(upstream, MayNotRun(node, place, in_full) ? NewScope(scope) : scope,
             !all ? Sure::Nothing : needs_values ? Sure::Values : Sure::Rows);
        upstream.needs_values = upstream.needs_values || needs_values;
        // The same for all readers. Of a node that is not shared, each evaluation is a reader.
        const bool leaves_rows = !use.share && use.leaves_rows;
        const bool may_not_run = (!use.share && use.may_not_run) || MayNotRun(node, place, !leaves_rows);
        upstream.may_not_run |= may_not_run;
        upstream.leaves_values |= !needs_values;
        std::optional<std::vector<size_t>> kept;
        if (place > 0) {
          if (const auto part = needed.find(input.Plan().get()); part != needed.end()) {
            kept.emplace();
            for (size_t c = 0; c < part->second.size(); ++c)
              if (part->second[c]) kept->push_back(c);
          }
        } else if (use.kept && !use.others) {
          kept = ChosenColumns(node, *use.kept);
          use.only_keeps = kept.has_value();
        }
        if (!kept) upstream.others = true;
        else if (!upstream.kept_readers++) upstream.kept = std::move(kept);
        else if (upstream.kept != kept) upstream.kept.reset();
        upstream.leaves_rows |= may_not_run || stops || (leaves_rows && !ReadsAll(node, place));
        ++place;
      });
    }
    const auto resolve = [&](const QueryData* target) -> const JoinChild& {
      auto& target_use = uses_.at(target);
      if (!target_use.pending_base_node) return target_use.result;
      if (!target_use.pending_rebased) {
        target_use.result = {target->input, target->Plan()};
      } else {
        std::vector<const DeferredFilter*> chain;
        size_t count = 0;
        for (const QueryData* cur = target; cur && cur != target_use.pending_base_node; cur = cur->left.get()) {
          chain.push_back(cur->filter.get());
          count += cur->filter->exprs.size();
        }
        std::vector<Expr> exprs;
        exprs.reserve(count);
        for (auto it = chain.rbegin(); it != chain.rend(); ++it)
          for (const auto& expr : (*it)->exprs) exprs.push_back(expr);
        target_use.result = {target_use.pending_base.input,
                             std::make_shared<BoundPlan>(BindFilter(*target_use.pending_base.plan, exprs))};
      }
      target_use.pending_base_node = nullptr;
      target_use.pending_base = {};
      return target_use.result;
    };
    for (const auto* node : order_) {
      auto& use = uses_.at(node);
      if (const auto kept = kept_.find(node); kept != kept_.end()) {
        const auto& schema = node->StageShape().schema;
        use.result = {std::make_shared<Input>(schema, kept->second), std::make_shared<BoundPlan>(BindInput(schema))};
        continue;
      }
      if (node->filter) {
        const auto& from = uses_.at(node->left.get());
        if (from.pending_base_node) {
          use.pending_base_node = from.pending_base_node;
          use.pending_base = from.pending_base;
          use.pending_rebased = from.pending_rebased;
        } else {
          const auto& parent = use.only_keeps && from.share_kept ? from.kept_result : from.result;
          use.pending_base_node = node->left.get();
          use.pending_base = parent;
          const auto& left_plan = node->left->filter ? node->left->filter->materialized : node->left->plan;
          use.pending_rebased = parent.input != node->left->input || parent.plan != left_plan;
        }
        if (!use.share && !use.share_kept && node != order_.back()) continue;
        auto result = resolve(node);
        const auto& schema = node->StageShape().schema;
        if (use.share || use.share_kept) {
          auto shared = std::make_shared<SharedResult>();
          shared->output->internal_sink = true;
          shared->coalesce = optional && contexts > 8;
          if (use.share && !use.stays && !apart_.contains(node)) to_save_time.push_back({node, producers.size(), use.times});
          producers.push_back({result.input, result.plan, shared});
          (use.share ? result : use.kept_result) = JoinChild{std::make_shared<Input>(schema, shared),
                                                             std::make_shared<BoundPlan>(BindInput(schema))};
        }
        use.result = std::move(result);
        continue;
      }
      JoinChild result{node->input, node->plan};
      if (node->right) {
        auto left = resolve(node->left.get());
        auto right = resolve(node->right.get());
        if (left.input != node->left->input || right.input != node->right->input ||
            (node->left->filter && left.plan != node->left->Plan()) ||
            (node->right->filter && right.plan != node->right->Plan())) {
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
        auto recursion = std::make_shared<IteratePlan>(*node->input->iterate);
        recursion->seed = resolve(node->left.get());
        Kept kept;
        for (const auto& part : recursion->kept) {
          const auto& part_use = uses_.at(part.get());
          const auto& input = part_use.share_kept ? part_use.kept_result : resolve(part.get());
          std::shared_ptr<SharedResult> rows;
          if (part_use.share || part_use.share_kept || kept_.contains(part.get())) {
            // Another part of the query, or the recursion around this one, has these rows already.
            rows = input.input->shared;
            rows->in_memory = true;
            recursion->borrowed.push_back(rows);
          } else {
            rows = std::make_shared<SharedResult>();
            rows->output->internal_sink = true;
            recursion->inputs.push_back({input.input, input.plan, rows});
          }
          kept.emplace(part.get(), std::move(rows));
        }
        recursion->round = BuildPlan(*recursion->step, false, contexts, {}, kept);
        result.input = std::make_shared<Input>(node->input->schema, std::move(recursion));
      } else if (node->left) {
        const auto& from = uses_.at(node->left.get());
        const auto& parent = use.only_keeps && from.share_kept ? from.kept_result : resolve(node->left.get());
        result.input = parent.input;
        if (parent.plan != node->left->Plan())
          result.plan = std::make_shared<BoundPlan>(node->bind(*parent.plan));
      }
      const auto& plan = *node->plan;
      if (use.share || use.share_kept) {
        auto shared = std::make_shared<SharedResult>();
        shared->output->internal_sink = true;
        // At low concurrency the copy costs as much as the channel traffic
        // it saves. Keep streaming limits on their original batch boundaries.
        shared->coalesce = optional && contexts > 8;
        if (use.share && !use.stays && !apart_.contains(node)) to_save_time.push_back({node, producers.size(), use.times});
        producers.push_back({result.input, result.plan, shared});
        (use.share ? result : use.kept_result) = JoinChild{std::make_shared<Input>(plan.schema, shared),
                                                           std::make_shared<BoundPlan>(BindInput(plan.schema))};
      }
      use.result = std::move(result);
    }
    return resolve(order_.back());
  }
  bool streaming_limit = false, has_repeated_node = false, has_recursion = false;
  std::vector<SharedProducer> producers;
  std::vector<PartNotHeld> not_held;
  // The nodes that could be apart.
  struct ToSaveTime { const QueryData* node; size_t producer, times; };
  std::vector<ToSaveTime> to_save_time;

 private:
  // Do not lower this to share more. Several readers side by side cost a fixed number of evaluations,
  // and only nodes inside each other make it grow with each level. A shared node has to hold its rows,
  // which need a spill directory to go to disk, while evaluating it again may need next to no memory. With 8 in a row the
  // query would evaluate the node 256 times, so it only holds many rows where it would take long
  // without that. With 4, a query of 2 s failed with ten times the memory that it needs.
  static constexpr size_t kRepeated = 8;
  static constexpr size_t kMostTimes = 4;
  // All rows of a node, or also the values that it computes for them.
  enum class Sure { Nothing, Rows, Values };
  struct Use {
    int readers = 0;
    bool needs_values = false, share = false, probe = false, streams_to_union = false;
    bool once = false;
    // How many nodes read it, and how many nodes with several readers there are in a row, one
    // inside the other, from the last shared one down to this one.
    size_t reads = 0, repeated = 0;
    // How often the query evaluates it if it is not shared, whether it is apart, and whether it is inside such a one.
    size_t times = 0;
    bool apart = false, inside_apart = false;
    // Whether some reader keeps its rows anyway, such as a sort or the build side of a join. Then it costs little to hold them.
    bool stays = false;
    // All readers are in `scope`. Whether one of them is sure to run when that does, and what one of
    // those is sure to take in full.
    size_t scope = SIZE_MAX;
    bool runs = false;
    Sure sure = Sure::Nothing;
    // Whether some reader may not run, may leave rows, or may leave values.
    bool may_not_run = false, leaves_rows = false, leaves_values = false;
    // How many readers are parts of a step whose rows a recursion keeps as they are here, the columns that they need if these
    // are the same, and whether there are other readers.
    size_t kept_readers = 0;
    std::optional<std::vector<size_t>> kept;
    bool others = false;
    // Whether the node itself is such a reader, and does no more than choose columns of its input.
    bool only_keeps = false;
    // Whether only those readers share it. The others then take `result`, and compute it for themselves.
    bool share_kept = false;
    const QueryData* pending_base_node = nullptr;
    JoinChild pending_base{};
    bool pending_rebased = false;
    JoinChild result, kept_result;
  };
  // Whether a node keeps the rows of the input at this place, and not only groups of them.
  static bool KeepsRows(const QueryData& node, size_t place) {
    if (node.IsRecursion()) return true;
    if (node.input->join && node.right && place == 1) return true;
    if (node.input->set_op && node.right && node.input->set_op->kind != SetKind::UnionAll) return true;
    const auto& stage = node.StageShape();
    if (stage.aggregate) return false;
    return !stage.order.empty() || stage.ExtendsRows() || stage.distinct != BoundPlan::Distinct::None;
  }
  // Whether a node that runs may end without a row of the input at this place. The left side of a join
  // starts after the right one, and not at all if that is empty.
  static bool MayNotRun(const QueryData& node, size_t place, bool in_full) {
    if (node.IsRecursion()) return place > 0;
    if (!node.right) return !node.filter && node.plan->row_limit && !*node.plan->row_limit;
    if (node.input->join) return place == 0;
    return node.input->set_op->kind == SetKind::UnionAll && place == 1 && !in_full;
  }
  // Whether a node gives the one row of a grouping without keys. A list in it can become many.
  static bool IsTotal(const QueryData& node) {
    auto stage = &node.StageShape();
    while (stage && !stage->aggregate && !stage->unnest) stage = stage->upstream.get();
    return stage && stage->aggregate && stage->keys.empty();
  }
  // Whether a node takes all rows of the input at this place before it gives one.
  static bool ReadsAll(const QueryData& node, size_t place) {
    if (node.IsRecursion()) return place > 0;
    if (node.right) return node.input->join ? place == 1 : node.input->set_op->kind != SetKind::UnionAll;
    if (node.filter) return false;
    // With keys, a LIMIT above can stop a grouping as soon as it has enough groups.
    const auto collects = [](const BoundPlan& plan) { return (plan.aggregate && plan.keys.empty()) || !plan.order.empty(); };
    return collects(*node.plan) && !collects(node.left->StageShape());
  }
  // A scope is a part of the query that may not run, inside another. The query itself has number 0.
  size_t NewScope(size_t outer) {
    outer_scopes_.push_back(outer);
    return outer_scopes_.size() - 1;
  }
  // Notes a reader in `scope`. Only what the readers in the scope around all of them do is sure.
  void Read(Use& use, size_t scope, Sure sure) const {
    auto common = scope;
    for (auto other = use.scope == SIZE_MAX ? scope : use.scope; common != other;)
      (common > other ? common : other) = outer_scopes_[std::max(common, other)];
    if (common != std::exchange(use.scope, common)) {
      use.runs = false;
      use.sure = Sure::Nothing;
    }
    if (scope != common) return;
    use.runs = true;
    use.sure = std::max(use.sure, sure);
  }
  std::vector<size_t> outer_scopes_{0};
  const Kept& kept_;
  const Apart& apart_;
  std::unordered_map<const QueryData*, Use> uses_;
  std::vector<const QueryData*> order_;
};

// Copies a plan where it leads to running state, so that each run of it has its own. A plan is a template:
// a query can run a recursion in several places, and a recursion runs its step in each round.
class PlanCopy {
 public:
  void Replace(const Input& input, std::shared_ptr<Input> by) { inputs_.emplace(&input, std::move(by)); }
  // New results for `producers`, which read only those before them.
  std::vector<SharedProducer> Copy(std::span<const SharedProducer> producers) {
    std::vector<SharedProducer> copies;
    for (const auto& producer : producers) {
      auto input = Copy(producer.input);
      auto result = std::make_shared<SharedResult>();
      result->output->internal_sink = true;
      result->coalesce = producer.result->coalesce;
      result->in_memory = producer.result->in_memory;
      results_.emplace(producer.result.get(), result);
      copies.push_back({std::move(input), producer.plan, std::move(result)});
    }
    return copies;
  }
  std::shared_ptr<SharedResult> Copy(const std::shared_ptr<SharedResult>& result) const {
    const auto it = results_.find(result.get());
    return it == results_.end() ? result : it->second;
  }
  std::shared_ptr<Input> Copy(const std::shared_ptr<Input>& input) {
    CheckStack();
    if (const auto it = inputs_.find(input.get()); it != inputs_.end()) return it->second;
    auto copy = input;
    if (input->shared) {
      if (auto result = Copy(input->shared); result != input->shared)
        copy = std::make_shared<Input>(input->schema, std::move(result));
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
      has_recursion = true;
      // Still a template. Only what it reads from outside is replaced.
      auto plan = std::make_shared<IteratePlan>(*input->iterate);
      plan->seed.input = Copy(plan->seed.input);
      for (auto& result : plan->borrowed) result = Copy(result);
      for (auto& producer : plan->inputs) producer.input = Copy(producer.input);
      for (auto& producer : plan->round.producers) producer.input = Copy(producer.input);
      plan->round.root.input = Copy(plan->round.root.input);
      copy = std::make_shared<Input>(input->schema, std::move(plan));
    }
    inputs_.emplace(input.get(), copy);
    return copy;
  }
  bool has_recursion = false;

 private:
  std::unordered_map<const Input*, std::shared_ptr<Input>> inputs_;
  std::unordered_map<const SharedResult*, std::shared_ptr<SharedResult>> results_;
};

// How much memory the parts of a query take, by the planner's estimate.
class PartSizes {
 public:
  double Rows(const Input& input, const BoundPlan& plan) { return estimates_.RowsOf(input, plan); }
  // The bytes of those columns that somebody needs.
  static double Width(const BoundPlan& plan, const NeededColumns& needed) {
    const auto columns = needed.find(&plan);
    double width = 0;
    for (size_t c = 0; c < plan.schema.fields.size(); ++c) {
      if (columns != needed.end() && c < columns->second.size() && !columns->second[c]) continue;
      const auto& type = plan.schema.fields[c].type;
      width += type.is_nested() ? 64 : type.has_byte_offsets() ? 32 : std::max(1.0, ValueBitWidth(type) / 8.0);
    }
    return width;
  }

 private:
  sql::PartEstimates estimates_;
};

// What each evaluation of a part holds by itself: the build sides of all its joins, with an index as large as the rows. Nothing if it
// does not hand its rows on otherwise, or reads anything but tables and files whose number of rows is known. A source of the host is
// opened only once, so all its rows would have to be held. What must not be evaluated twice does not get here, see EvaluatesOnce.
// The parts can be nested, each reading the one before it twice, so this looks only once at each.
class EvaluationSizes {
 public:
  EvaluationSizes(PartSizes& sizes, const NeededColumns& needed) : sizes_(sizes), needed_(needed) {}
  std::optional<double> Of(const Input& input, const BoundPlan& plan) {
    CheckStack();
    for (const auto* stage = &plan; stage; stage = stage->upstream.get())
      if (stage->aggregate || stage->ExtendsRows() || stage->single_row || stage->row_limit || !stage->order.empty() ||
          stage->distinct != BoundPlan::Distinct::None) return {};
    const auto known = known_.find(&input);
    return known != known_.end() ? known->second : known_.emplace(&input, Of(input)).first->second;
  }

 private:
  std::optional<double> Of(const Input& input) {
    if (!input.join && !input.set_op) return IsInMemory(input) || (input.scan && input.scan->EstimatedRows()) ? std::optional(0.0) : std::nullopt;
    if (input.set_op && input.set_op->kind != SetKind::UnionAll) return {};
    const auto& left = input.join ? input.join->left : input.set_op->left;
    const auto& right = input.join ? input.join->right : input.set_op->right;
    const auto first = Of(*left.input, *left.plan), second = Of(*right.input, *right.plan);
    if (!first || !second) return {};
    return *first + *second + (input.join ? 2 * sizes_.Rows(*right.input, *right.plan) * PartSizes::Width(*right.plan, needed_) : 0);
  }
  PartSizes& sizes_;
  const NeededColumns& needed_;
  std::unordered_map<const Input*, std::optional<double>> known_;
};

// Without a spill directory, the rows of a shared node have to stay in memory. So the nodes that are shared only to save time get
// `room` bytes together, the smallest ones first. Those that do not fit go to `apart`. Returns whether there is any.
//
// That must save memory. A node that groups or sorts holds rows itself, and twice as many if there are two. Each evaluation has its own
// build sides, all at the same time, and needs some memory to work with. And if a reader keeps the rows anyway, there is little to save.
bool HoldWhatFits(const SharedPlanner& planner, const JoinChild& root, uint64_t room, PartSizes& sizes, SharedPlanner::Apart& apart) {
  if (planner.to_save_time.empty()) return false;
  constexpr double kToWorkWith = 1 << 20;
  const auto needed = NeededOf(root, planner.producers);
  EvaluationSizes evaluations(sizes, needed);
  std::vector<std::pair<const QueryData*, PartNotHeld>> parts;
  for (const auto& [node, producer, times] : planner.to_save_time) {
    const auto& plan = *node->Plan();
    const auto evaluation = evaluations.Of(*node->input, plan);
    if (!evaluation) continue;
    const auto rows = sizes.Rows(*node->input, plan), bytes = rows * PartSizes::Width(*planner.producers[producer].plan, needed);
    if (static_cast<double>(times) * (kToWorkWith + *evaluation) < bytes) parts.push_back({node, {rows, bytes, 0}});
  }
  std::ranges::sort(parts, {}, [](const auto& part) { return part.second.bytes; });
  double held = 0;
  bool any = false;
  for (const auto& [node, part] : parts) {
    held += part.bytes;
    if (held > static_cast<double>(room)) any |= apart.emplace(node, part).second;
  }
  return any;
}

QueryPlan BuildPlan(const QueryData& data, bool whole, size_t contexts, std::optional<uint64_t> room, const SharedPlanner::Kept& kept,
                    std::vector<PartNotHeld>* not_held) {
  // A union drives one branch at a time. Its repeated one-shot inputs replay
  // on demand, including when the first branch is an unbounded stream.
  if (!data.input->join && !data.input->set_op && !data.input->iterate && kept.empty()) return {{data.input, data.Plan()}, {}};
  constexpr size_t kMostRounds = 8;  // What still does not fit after so many is held.
  PartSizes sizes;
  SharedPlanner::Apart apart;
  for (size_t round = 1;; ++round) {
    SharedPlanner planner(kept, apart);
    planner.Visit(data);
    if (!planner.has_repeated_node && !planner.has_recursion && kept.empty()) return {{data.input, data.Plan()}, {}};
    auto built = planner.Build(data.input->join && !planner.streaming_limit, whole, contexts);
    if (room && round < kMostRounds && HoldWhatFits(planner, built, *room, sizes, apart)) continue;
    if (not_held) *not_held = std::move(planner.not_held);
    if (planner.producers.empty() && !planner.has_recursion && kept.empty()) return {{data.input, data.Plan()}, {}};
    return {std::move(built), std::move(planner.producers)};
  }
}
}  // namespace

const HostFunction* HostFunctionIn(const QueryData& step) {
  const HostFunction* found = nullptr;
  (void)AnyChangingPart(step, {}, [&](const QueryData& node) {
    for (auto stage = &node.StageShape(); stage && !found; stage = stage->upstream.get())
      if (stage->call) found = stage->call->function.get();
    return found != nullptr;
  });
  return found;
}

namespace {
// The groupings of a query whose number of steps depends on a look at some rows. Those in the step of a recursion have few rows.
class LookFinder {
 public:
  explicit LookFinder(uint64_t limit) : limit_(limit) {}
  void Visit(const Input& input, const BoundPlan& plan) {
    CheckStack();
    bool limited = false;  // Whether a LIMIT above ends the grouping as soon as it has a few groups.
    for (const auto* stage = &plan; stage; stage = stage->upstream.get()) {
      if (stage->row_limit == 0) return;  // Programs ask in this way which columns a query has. That should take no time.
      if (stage->row_limit) limited = true;
      if (stage->look && !limited && !AlwaysInTwoSteps(*stage) && HasMemoryFor(*stage->look, limit_)) {
        if (!DistinctInTwoSteps(*stage, input).empty()) Add(*stage, input);
        else for (const auto& grouping : GroupingsByArgument(*stage, input)) Add(grouping, input);
      }
      limited &= !stage->aggregate && !stage->ExtendsRows() && !stage->single_row && stage->order.empty() && !stage->host_groups && stage->distinct == BoundPlan::Distinct::None;
    }
    if (!seen_.insert(&input).second) return;
    if (const auto& join = input.join) {
      Visit(*join->left.input, *join->left.plan);
      Visit(*join->right.input, *join->right.plan);
    } else if (const auto& set = input.set_op) {
      Visit(*set->left.input, *set->left.plan);
      Visit(*set->right.input, *set->right.plan);
    }
  }
  std::vector<LookAt> looks;

 private:
  void Add(const BoundPlan& stage, const Input& input) {
    const auto costs = CostsOfTwoSteps(stage);
    const auto texts = TextsBesideKeys(stage, input);
    const auto known = std::ranges::find(looks, stage.look, &LookAt::look);
    if (known == looks.end()) {
      looks.push_back({stage.look, costs, texts, stage.many_groups});
      return;
    }
    ++known->uses;
    if (known->costs.row_bytes && costs.row_bytes) *known->costs.row_bytes += *costs.row_bytes;
    else known->costs.row_bytes.reset();
    if (known->texts && texts) *known->texts += *texts;
    else known->texts.reset();
    known->costs.least_groups = std::max(known->costs.least_groups, costs.least_groups);
  }
  const uint64_t limit_;
  std::unordered_set<const void*> seen_;
};

std::vector<LookAt> LooksOf(const JoinChild& root, std::span<const SharedProducer> producers, uint64_t limit) {
  LookFinder finder(limit);
  for (const auto& producer : producers) finder.Visit(*producer.input, *producer.plan);
  finder.Visit(*root.input, *root.plan);
  return std::move(finder.looks);
}
}  // namespace

std::vector<PartNotHeld> PartsNotHeld(const QueryData& query, uint64_t limit) {
  std::vector<PartNotHeld> parts;
  if (!RuntimeAccess::Ledger(query.binding)->spill) (void)BuildPlan(query, true, 1, RoomForParts(limit), {}, &parts);
  return parts;
}

PreparedPipeline PrepareQuery(const QueryData& data, std::shared_ptr<OutputState> output,
                              bool collect, size_t contexts, uint64_t limit) {
  const bool spill_enabled = RuntimeAccess::Ledger(data.binding)->spill != nullptr;
  output->texts = data.texts;
  auto [root, producers] = BuildPlan(data, collect, contexts, spill_enabled ? std::nullopt : std::optional(RoomForParts(limit)));
  ReadFieldsAlone(root, producers);
  ComputeOverflowsAboveJoins(root, producers);
  FilterBelowJoins(root, producers);
  PushFiltersBelowGroupings(root, producers);
  LeaveKeysOut(root, producers, contexts, limit);
  PruneColumns(root, producers);
  ReadNeededParts(root, producers);
  MoveFiltersIntoUnions(root, producers);
  TakeKnownTotals(root, producers);
  UseSemiJoins(root, producers);
  ReadEntryValues(root, producers);
  auto looks = LooksOf(root, producers, limit);
  auto prepare = [=, root = std::move(root), producers = std::move(producers)](const StageChoices& choices) mutable {
    JoinDistinctCounts(root, producers, choices);
    return MakePipeline(ReuseGroupedProbePages(root.input), root.plan, output, collect, contexts, limit, producers, choices);
  };
  if (looks.empty()) return prepare({spill_enabled});
  return LookFirst(std::move(looks), output, contexts, limit, spill_enabled, std::move(prepare));
}

std::shared_ptr<const IteratePlan> StartRecursion(const IteratePlan& plan) {
  PlanCopy copy;
  auto run = std::make_shared<IteratePlan>(plan);
  run->inputs = copy.Copy(plan.inputs);
  for (auto& producer : run->round.producers) producer.input = copy.Copy(producer.input);
  run->round.root.input = copy.Copy(run->round.root.input);
  return run;
}

PreparedPipeline PrepareRound(const QueryPlan& plan, const WorkingTable& working, std::shared_ptr<OutputState> output,
                              size_t contexts, uint64_t limit, bool spill_enabled) {
  // The query's own rows can have storage that a table from outside must not have, such as narrow
  // decimals. They are read like any other part of a query that has finished.
  auto rows = std::make_shared<SharedResult>();
  rows->output->internal_sink = true;
  rows->output->table = working.rows;
  rows->output->finished = true;
  PlanCopy copy;
  copy.Replace(*working.placeholder, std::make_shared<Input>(working.placeholder->schema, rows));
  const auto producers = copy.Copy(plan.producers);
  auto root = copy.Copy(plan.root.input);
  // A recursion inside the step can read them in each of its own rounds, so none of those is the last reader.
  if (copy.has_recursion) rows->readers.push_back(nullptr);
  return MakePipeline(ReuseGroupedProbePages(root), plan.root.plan, std::move(output), true, contexts, limit, producers,
                      {spill_enabled}, true);
}

namespace {
// Finds the parts of a plan that read an input.
class Readers {
 public:
  explicit Readers(const Input& input) : input_(input) {}
  bool Contain(const QueryData& root) {
    if (const auto it = found_.find(&root); it != found_.end()) return it->second;
    struct Frame {
      const QueryData* node;
      bool expanded;
    };
    std::vector<Frame> stack{{&root, false}};
    while (!stack.empty()) {
      const auto [node, expanded] = stack.back();
      stack.pop_back();
      if (found_.contains(node)) continue;
      if (!expanded) {
        stack.push_back({node, true});
        ForEachInput(*node, [&](const QueryData& input) {
          if (!found_.contains(&input)) stack.push_back({&input, false});
        });
        if (node->IsRecursion() && !found_.contains(node->input->iterate->step.get()))
          stack.push_back({node->input->iterate->step.get(), false});
      } else {
        bool result = node->input.get() == &input_;
        ForEachInput(*node, [&](const QueryData& input) { result = found_.at(&input) || result; });
        if (node->IsRecursion()) result = found_.at(node->input->iterate->step.get()) || result;
        found_.emplace(node, result);
      }
    }
    return found_.at(&root);
  }

 private:
  const Input& input_;
  std::unordered_map<const QueryData*, bool> found_;
};
}  // namespace

bool ReadsInput(const QueryData& query, const Input& input) { return Readers(input).Contain(query); }

size_t HostReads(const QueryData& query, size_t most) {
  size_t reads = 0;
  std::unordered_set<const QueryData*> seen, counted;
  // Each with the input of the node above it. Not a recursion: this also runs for plans of any depth without such files.
  std::vector<std::pair<const QueryData*, const Input*>> left{{&query, nullptr}};
  while (!left.empty()) {
    const auto [node, above] = left.back();
    left.pop_back();
    // Several nodes can stand for the steps of one scan. The last of them has all conditions on it.
    if (node->input->scan && node->input.get() != above && reads < most && counted.insert(node).second) {
      const auto* bottom = node->Plan().get();
      while (bottom->upstream) bottom = bottom->upstream.get();
      reads += node->input->scan->HostGroups(bottom->predicates, most - reads);
    }
    if (!seen.insert(node).second) continue;
    if (StopsItsInput(*node)) return 0;
    // LIMIT 0 can also be on a step below the last one, and then nothing below it runs.
    for (const auto* step = &node->StageShape(); step; step = step->upstream.get())
      if (step->row_limit && !*step->row_limit) return 0;
    ForEachInput(*node, [&](const QueryData& input) { left.emplace_back(&input, node->input.get()); });
    if (node->IsRecursion()) left.emplace_back(node->input->iterate->step.get(), nullptr);
  }
  return reads;
}

bool CallsApplication(const QueryData& query) {
  std::unordered_set<const QueryData*> seen;
  std::vector<const QueryData*> left{&query};
  while (!left.empty()) {
    const auto* node = left.back();
    left.pop_back();
    if (!seen.insert(node).second) continue;
    const auto& input = *node->input;
    if (input.HasSource() || input.open || (input.scan && input.scan->ReadsHostFiles())) return true;
    for (const auto* step = &node->StageShape(); step; step = step->upstream.get()) if (step->call) return true;
    ForEachInput(*node, [&](const QueryData& below) { left.push_back(&below); });
    if (node->IsRecursion()) left.push_back(input.iterate->step.get());
  }
  return false;
}

bool HasJoin(const QueryData& query) {
  std::unordered_set<const QueryData*> seen;
  std::vector<const QueryData*> left{&query};
  while (!left.empty()) {
    const auto* node = left.back();
    left.pop_back();
    if (!seen.insert(node).second) continue;
    if (node->input->join) return true;
    ForEachInput(*node, [&](const QueryData& below) { left.push_back(&below); });
    if (node->IsRecursion()) left.push_back(node->input->iterate->step.get());
  }
  return false;
}

std::vector<std::shared_ptr<const QueryData>> KeptParts(const std::shared_ptr<const QueryData>& step,
                                                        const Input& working) {
  Readers changing(working);
  // A LIMIT in the step can end a round before it needs a part, or before the part has run in full. Then
  // only what can be read once is kept, as SharedPlanner does for the shared parts of a query.
  bool limited = false;
  std::unordered_set<const QueryData*> seen;
  {
    std::vector<const QueryData*> stack{step.get()};
    while (!stack.empty()) {
      const auto* node = stack.back();
      stack.pop_back();
      if (!seen.insert(node).second || !changing.Contain(*node)) continue;
      limited = limited || StopsItsInput(*node);
      ForEachInput(*node, [&](const QueryData& input) { stack.push_back(&input); });
    }
  }
  seen.clear();
  KeptNodes kept;
  {
    std::vector<std::shared_ptr<const QueryData>> stack{step};
    while (!stack.empty()) {
      auto node = std::move(stack.back());
      stack.pop_back();
      if (!seen.insert(node.get()).second) continue;
      if (!changing.Contain(*node) && (EvaluatesOnce(*node) || (!limited && HasSharedWork(*node)))) {
        kept.push_back(std::move(node));
        continue;
      }
      if (node->IsRecursion()) {
        const auto& parts = node->input->iterate->kept;
        for (auto it = parts.rbegin(); it != parts.rend(); ++it) stack.push_back(*it);
      }
      if (node->right) stack.push_back(node->right);
      if (node->left) stack.push_back(node->left);
    }
  }
  return kept;
}
}  // namespace quixote::detail
