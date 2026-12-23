// SPDX-License-Identifier: MIT
#include "asof_join.h"
#include "../window_frame.h"
#include "series_index.h"
#include "../vendor/arrow/bit_util.h"

namespace quixote::detail {
namespace {
// With more series than this, a context remembers only where the last match of the current one was.
constexpr size_t kMaxHints = 1U << 16;

class AsofState {
 public:
  AsofState(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const JoinPlan& plan,
            size_t contexts, AsofStepRows steps)
      : resource_(std::move(resource)), budget_(std::move(budget)), plan_(plan), match_(*plan.asof),
        probe_rows_(std::max<size_t>(1, steps.probe)), locals_(contexts, resource_.get()),
        window_(contexts * 2, resource_.get()) {
    index_.emplace(resource_, plan.right.plan->schema, SeriesColumns{plan.right_keys, match_.right_time},
                   std::max<size_t>(1, steps.build));
  }

  InvokeResult Invoke(QueryState& query, size_t context, OutputState& left, OutputState& right, OutputState& output,
                      std::atomic<bool>& built) {
    if (!built.load(std::memory_order_acquire)) return Build(query, right, output, built);
    return Probe(query, context, left, output);
  }

 private:
  // The rows of `left` that a context looks up, and what it needs for that.
  struct Local {
    std::optional<Batch> left;
    uint64_t begin = 0, ordinal = 0;
    size_t count = 0;
    std::pmr::vector<uint32_t> hints;  // For each series, near the last position found in it.
    SeriesIndex::Lookup lookup;
    explicit Local(std::pmr::memory_resource* resource) : hints(resource), lookup(resource) {}
  };

  InvokeResult Build(QueryState& query, OutputState& right, OutputState& output, std::atomic<bool>& built) {
    std::unique_lock lock(mutex_, std::try_to_lock);
    if (!lock || built || advancing_) return InvokeResult::Waiting;
    ProfileScope phase(output.op, "AsofJoin.Build", ProfilePhase::Build);
    if (!tasks_) {
      // One context at a time takes rows, so that the index gets them in their order.
      bool wake = false, finished = false, any = false;
      for (;;) {
        std::optional<Batch> batch;
        {
          std::lock_guard in(right.mutex);
          batch = right.TakeBatch(&wake);
          finished = !batch && right.finished;
        }
        if (!batch) break;
        any = true;
        if (output.op) output.op->Input(batch->num_rows());
        index_->Append(budget_, std::move(*batch));
      }
      if (!finished) {
        lock.unlock();
        if (wake) query.Wake();
        return any ? InvokeResult::Ready : InvokeResult::Waiting;
      }
      return Advance(query, lock, built);
    }
    if (next_task_ == tasks_) return InvokeResult::Waiting;
    const auto task = next_task_++;
    lock.unlock();
    index_->RunTask(task, [&] { return query.IsTerminal(); });
    lock.lock();
    if (++finished_tasks_ == tasks_) return Advance(query, lock, built);
    return InvokeResult::Ready;
  }

  // Starts the next phase of the index. Other contexts must not wait for the lock during the work that
  // one thread has to do in between.
  InvokeResult Advance(QueryState& query, std::unique_lock<std::mutex>& lock, std::atomic<bool>& built) {
    advancing_ = true;
    lock.unlock();
    const auto tasks = index_->NextPhase([&] { return query.IsTerminal(); });
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    lock.lock();
    tasks_ = tasks;
    next_task_ = finished_tasks_ = 0;
    advancing_ = false;
    if (!tasks) built.store(true, std::memory_order_release);
    lock.unlock();
    query.Wake();
    return InvokeResult::Ready;
  }

  InvokeResult Probe(QueryState& query, size_t context, OutputState& left, OutputState& output) {
    std::unique_lock lock(mutex_);
    if (!index_) return InvokeResult::Finished;
    auto& local = locals_[context];
    if (!local) local.emplace(resource_.get());
    bool wake = Publish(output), consumed = false;
    const auto leave = [&](InvokeResult result) {
      lock.unlock();
      if (wake || consumed) query.Wake();
      return result;
    };
    // The window holds each range from the first that is not published to the last that a context took.
    if (assigned_ - published_ == window_.size()) {
      waiting_ = true;
      return leave(InvokeResult::OutputBlocked);
    }
    if (!current_) {
      bool finished;
      {
        std::lock_guard in(left.mutex);
        current_ = left.TakeBatch(&consumed);
        finished = !current_ && left.finished;
      }
      position_ = 0;
      if (current_ && output.op) output.op->ProbeInput(current_->num_rows());
      if (current_ && !current_->num_rows()) current_.reset();
      if (!current_ && finished && assigned_ == published_) return leave(Finish(output));
      if (!current_) return leave(consumed ? InvokeResult::Ready : InvokeResult::Waiting);
    }
    local->left = current_;
    local->begin = position_;
    local->count = std::min<uint64_t>(probe_rows_, current_->num_rows() - position_);
    local->ordinal = assigned_++;
    position_ += local->count;
    if (position_ == current_->num_rows()) current_.reset();
    lock.unlock();
    if (wake || consumed) query.Wake();

    auto batch = Match(*local, output);
    local->left.reset();

    lock.lock();
    window_[local->ordinal % window_.size()].emplace(std::move(batch));
    wake = Publish(output);
    // Whoever publishes the last range lets a context see that there is nothing left to do.
    if (!current_ && assigned_ == published_) wake = true;
    consumed = false;
    return leave(InvokeResult::Ready);
  }

  // Called with the lock held. Hands on the results that are next in order, as far as there is room.
  // Returns whether contexts that wait for a place in the window should look again.
  bool Publish(OutputState& output) {
    const auto before = published_;
    std::lock_guard out(output.mutex);
    while (published_ != assigned_) {
      auto& batch = window_[published_ % window_.size()];
      if (!batch) break;
      if (output.Full()) {
        output.BlockProducer();
        break;
      }
      output.CountOutput(batch->num_rows());
      output.PushBatch(std::move(*batch));
      batch.reset();
      output.Notify();
      ++published_;
    }
    return published_ != before && std::exchange(waiting_, false);
  }

  // Called with the lock held, when every range is published.
  InvokeResult Finish(OutputState& output) {
    index_.reset();
    locals_.clear();
    // Not before: freeing rows can run host code or the cancel hook of a query, and the hook of this one
    // takes the lock.
    std::lock_guard out(output.mutex);
    output.finished = true;
    output.Notify();
    return InvokeResult::Finished;
  }

  Batch Match(Local& local, OutputState& output) const {
    ProfileScope phase(output.op, "AsofJoin.Probe", ProfilePhase::Probe);
    if (output.op) phase.rows = local.count;
    std::pmr::vector<uint32_t> positions(local.count, resource_.get());
    if (match_.forward) {
      if (match_.strict) FindRows<true, true>(local, positions);
      else FindRows<true, false>(local, positions);
    } else {
      if (match_.strict) FindRows<false, true>(local, positions);
      else FindRows<false, false>(local, positions);
    }
    const auto input = Columns(*local.left);
    std::pmr::vector<Column> columns(resource_.get());
    std::pmr::vector<SeriesIndex::Row> rows(resource_.get());
    const auto& fields = plan_.schema.fields;
    columns.reserve(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto source = plan_.output_columns.empty() ? i : plan_.output_columns[i];
      if (source < input.size()) {
        columns.push_back(input[source]);
        columns.back().offset += local.begin;
        continue;
      }
      if (rows.empty()) {
        rows.resize(local.count);
        index_->Locate(positions, rows);
      }
      columns.push_back(index_->Gather(budget_, source - input.size(), rows));
    }
    return MakeSinkBatch(budget_, plan_.schema, local.count, columns);
  }

  // The position of the matching row for each row, or SeriesIndex::none.
  template <bool forward, bool strict>
  void FindRows(Local& local, std::span<uint32_t> positions) const {
    const auto& schema = plan_.left.plan->schema;
    const auto columns = Columns(*local.left);
    const auto& time = columns[match_.left_time];
    std::pmr::vector<uint8_t> changed(local.count, resource_.get());
    MarkSeriesChanges(schema, plan_.left_keys, columns, local.begin, changed);
    std::pmr::vector<int64_t> times(local.count, resource_.get());
    ReadTimes(schema.fields[match_.left_time].type, time, local.begin, times);
    const auto* valid = time.validity.size() ? reinterpret_cast<const uint8_t*>(time.validity.data()) : nullptr;
    const auto* all = index_->times().data();
    const bool hints = index_->series() <= kMaxHints;
    if (hints && local.hints.empty()) local.hints.resize(index_->series());

    // Neighbors with equal keys need only one lookup.
    std::pmr::vector<uint64_t> firsts(resource_.get());
    for (size_t i = 0; i < local.count; ++i)
      if (changed[i]) firsts.push_back(local.begin + i);
    std::pmr::vector<uint32_t> found_series(firsts.size(), resource_.get());
    index_->Find(plan_.left_keys, columns, firsts, found_series, local.lookup);

    uint32_t series = SeriesIndex::none, hint = 0;
    size_t stretch = 0;
    SeriesIndex::Range range{0, 0};
    for (size_t i = 0; i < local.count; ++i) {
      if (changed[i]) {
        if (hints && series != SeriesIndex::none) local.hints[series] = hint;
        series = found_series[stretch++];
        if (series != SeriesIndex::none) {
          range = index_->range(series);
          hint = hints ? local.hints[series] : range.begin;
        }
      }
      positions[i] = SeriesIndex::none;
      if (series == SeriesIndex::none || (valid && !bits::GetBit(valid, time.offset + local.begin + i))) continue;
      // The first row after the time, counting rows with the same time as after it or before it.
      const auto after = SearchTime<forward != strict>(all, range.begin, range.end, times[i], hint);
      hint = after;
      if (forward ? after == range.end : after == range.begin) continue;
      const auto found = forward ? after : after - 1;
      const auto distance = forward ? static_cast<uint64_t>(all[found]) - static_cast<uint64_t>(times[i])
                                    : static_cast<uint64_t>(times[i]) - static_cast<uint64_t>(all[found]);
      if (!match_.within || distance <= *match_.within) positions[i] = found;
    }
    if (hints && series != SeriesIndex::none) local.hints[series] = hint;
  }

  std::shared_ptr<BudgetResource> resource_;
  std::shared_ptr<QueryBudget> budget_;
  const JoinPlan& plan_;
  const AsofMatch match_;
  const size_t probe_rows_;
  std::optional<SeriesIndex> index_;

  // Protects everything below, apart from the Local of the context that runs.
  std::mutex mutex_;
  bool advancing_ = false;
  size_t tasks_ = 0, next_task_ = 0, finished_tasks_ = 0;
  std::optional<Batch> current_;
  uint64_t position_ = 0;
  uint64_t assigned_ = 0, published_ = 0;
  std::pmr::vector<std::optional<Local>> locals_;
  std::pmr::vector<std::optional<Batch>> window_;  // Results by the number of their range.
  bool waiting_ = false;
};
}  // namespace

std::shared_ptr<const JoinPlan> BindAsofJoin(JoinChild left, JoinChild right,
    std::vector<std::string> left_keys, std::vector<std::string> right_keys,
    const std::string& left_time, const std::string& right_time, const AsofOptions& options) {
  if (left_keys.size() != right_keys.size())
    throw EngineError(ErrorCode::Invalid, "an as-of join needs as many keys on the left as on the right");
  left_keys.push_back(left_time);
  right_keys.push_back(right_time);
  auto plan = std::make_shared<JoinPlan>(*BindJoin(std::move(left), std::move(right), left_keys, right_keys,
                                                   JoinType::Left, {}, options.right_suffix));
  AsofMatch match{plan->left_keys.back(), plan->right_keys.back(), options.forward, options.strict, {}};
  plan->left_keys.pop_back();
  plan->right_keys.pop_back();
  CheckSeriesTypes(plan->right.plan->schema, {plan->right_keys, match.right_time});
  if (options.within.offset) {
    WindowFrame frame;
    frame.end = options.within;
    const Type type = plan->right.plan->schema.fields[match.right_time].type;
    const auto bound = BindFrame(frame, {&type, 1});
    // Nothing is bound for a distance of zero.
    const auto edge = bound ? bound->end : FrameEdge{FrameEdge::CurrentRow};
    if (edge.kind == FrameEdge::Offset && (edge.months || edge.beyond))
      throw EngineError(ErrorCode::Invalid, "the distance of an as-of join must have a fixed length, not months");
    if (edge.distance < 0) throw EngineError(ErrorCode::Invalid, "the distance of an as-of join cannot be negative");
    // No two times lie further apart than 64 bits hold.
    match.within = edge.distance > Int128{UINT64_MAX} ? UINT64_MAX : static_cast<uint64_t>(edge.distance);
  }
  plan->asof = match;
  return plan;
}

Invocation MakeAsofPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts) {
  struct Lazy {
    std::once_flag init;
    std::shared_ptr<AsofState> state;
  };
  return [=, steps = asof_step_rows, lazy = std::make_shared<Lazy>()](QueryState& query, size_t index) {
    std::call_once(lazy->init, [&] {
      auto resource = std::make_shared<BudgetResource>(query.budget());
      lazy->state = std::allocate_shared<AsofState>(ResourceAllocator<AsofState>(resource), resource, query.budget(),
                                                    *plan, contexts, steps);
    });
    return lazy->state->Invoke(query, index, *left, *right, *output, *built);
  };
}
}  // namespace quixote::detail
