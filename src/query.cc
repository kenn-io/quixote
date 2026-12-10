// SPDX-License-Identifier: MIT
#include "query.h"
#include "shared_subplan.h"
#include "task_trace.h"
#include "quixote/error.h"
#include <algorithm>
#include <limits>

namespace quixote::detail {
Query QueryAccess::Make(const Session& session, std::shared_ptr<Input> input) {
  auto plan = std::make_shared<BoundPlan>(BindInput(input->schema));
  return Query(std::make_shared<QueryData>(RuntimeAccess::Bind(session), std::move(input), std::move(plan)));
}

// What a request to cancel acts on: the run a stream is on now, whichever that is. A request made
// between two runs is kept, so that no second run starts after it.
struct CancelTarget {
  void Cancel() {
    std::shared_ptr<QueryState> live;
    {
      std::lock_guard lock(mutex);
      requested = true;
      live = query.lock();
    }
    if (live) live->Cancel();
  }
  std::mutex mutex;
  std::weak_ptr<QueryState> query;
  bool requested = false;
};

struct StreamData {
  std::shared_ptr<QueryProfiler> profiler;
  std::shared_ptr<ProfileCompletion> completion;
  void StartProfile(const SessionBinding& binding) {
    profiler = std::make_shared<QueryProfiler>(RuntimeAccess::Ledger(binding), RuntimeAccess::CpuCapacity(binding),
                                               RuntimeAccess::IoCapacity(binding));
    completion = std::make_shared<ProfileCompletion>();
    output->profiler = profiler.get();
  }
  void FinishProfile() {
    if (profiler) {
      completion->Publish(profiler->TakeSnapshot());
      profiler.reset();
    }
  }
  ~StreamData() { try { Close(); } catch (...) {} }
  void Close() {
    again.reset();
    if (closed || !query) return;
    if (query->IsForkedChild()) {
      // A forked child has none of the parent's worker threads; abandon the
      // inherited stream without taking locks or waiting for parent tasks.
      closed = true;
      return;
    }
    (void)query->WaitFor(std::chrono::milliseconds{0});  // Reject worker-thread drain.
    closed = true;
    if (eof) return;
    query->Cancel();
    try { query->Wait(); } catch (...) {}
    FinishProfile();
  }
  std::shared_ptr<Runtime> runtime;
  std::shared_ptr<QueryState> query;
  std::shared_ptr<OutputState> output;
  Schema schema;
  bool closed = false, eof = false;
  std::shared_ptr<CancelTarget> cancel = std::make_shared<CancelTarget>();
  // Set where the query has a plan that needs less memory and can be run again: what to run, and
  // how. It keeps the query's inputs alive, so it is dropped as soon as no second run can follow:
  // when rows are delivered, at the end, on a failure that is not the memory limit, and on close.
  // `delivered` says the caller already holds some of this run's result.
  std::shared_ptr<const QueryData> again;
  ExecutionOptions options;
  std::function<bool()> cancelled;
  bool collect = false, delivered = false, cancel_triggered = false;
};

std::size_t InputContexts(const QueryData& data, ExecutionOptions options) {
  auto contexts = options.max_contexts.value_or(RuntimeAccess::CpuCapacity(data.binding));
  if (!contexts) throw EngineError(ErrorCode::Invalid, "max_contexts must be positive");
  if (data.input->table) {
    const auto rows = data.input->table->num_rows();
    contexts = std::min<uint64_t>(contexts, std::max<uint64_t>(1, rows / 32768 + (rows % 32768 != 0)));
  }
  return contexts;
}

std::unique_ptr<StreamData> StartExecution(const std::shared_ptr<const QueryData>& source, ExecutionOptions options,
                                           bool collect, bool least_memory = false) {
  const auto& data = *source;
  RuntimeAccess::CheckProcess(data.binding);
  const auto contexts = InputContexts(data, options);
  auto execution = std::make_unique<StreamData>();
  execution->runtime = data.binding.runtime;
  execution->output = std::make_shared<OutputState>();
  if (!collect) execution->schema = data.plan->schema;
  if (options.profile) execution->StartProfile(data.binding);
  auto output = execution->output;
  auto pipeline = PrepareQuery(data, output, collect, contexts,
                              RuntimeAccess::MemoryLimit(data.binding, options.memory_limit), least_memory);
  if (pipeline.can_use_less_memory) {
    execution->again = source;
    execution->options = options;
    execution->collect = collect;
  }
  auto cancel = [output, sources = std::move(pipeline.cancel_sources)] {
    output->Fail();
    if (sources) sources();
  };
  execution->query = RuntimeAccess::Start(data.binding, std::move(pipeline.invoke),
      options.memory_limit, std::move(cancel), contexts, pipeline.reservation, pipeline.serial_start, execution->profiler);
  execution->cancel->query = execution->query;
  return execution;
}

// Where `error` is the memory limit, met before the caller got anything from a query that has a
// plan needing less memory, starts that plan in place of the failed run and returns true.
//
// The stream object stays: a caller may hold its schema, its profile's place and a way to cancel
// it. Only the run inside is replaced, and the failed run gives back all it holds first, so the
// second is admitted even where the query's limit is all the runtime has.
bool RunWithLessMemory(StreamData& data, const std::exception_ptr& error) {
  // Whatever happens next, this run's inputs are no longer kept for another.
  const auto again = std::exchange(data.again, nullptr);
  if (!again || data.delivered) return false;
  try {
    std::rethrow_exception(error);
  } catch (const EngineError& failure) {
    if (failure.code() != ErrorCode::ResourceLimit) return false;
  } catch (...) {
    return false;
  }
  {
    // A caller that asked to cancel gets the first run's failure and no second run.
    std::lock_guard lock(data.cancel->mutex);
    if (data.cancel->requested) return false;
  }
  if (data.cancelled && data.cancelled()) {
    data.closed = true;
    throw EngineError(ErrorCode::Cancelled, "statement was cancelled");
  }
  data.profiler.reset();
  data.query.reset();
  data.output.reset();
  std::unique_ptr<StreamData> fresh;
  try {
    fresh = StartExecution(again, data.options, data.collect, true);
  } catch (...) {
    data.closed = true;  // nothing is left to wait for
    throw;
  }
  data.query = std::move(fresh->query);
  data.output = std::move(fresh->output);
  data.profiler = std::move(fresh->profiler);
  // A cursor made from the stream may hold the place its profile will be published; keep that one.
  if (!data.completion) data.completion = std::move(fresh->completion);
  bool cancelled;
  {
    std::lock_guard lock(data.cancel->mutex);
    data.cancel->query = data.query;
    cancelled = data.cancel->requested;
  }
  if (cancelled || (data.cancelled && data.cancelled())) {
    data.cancel_triggered = true;
    data.query->Cancel();
  }
  return true;
}
}  // namespace quixote::detail

namespace quixote {
Query Session::FromTable(Table table) const {
  return detail::QueryAccess::Make(*this, std::make_shared<detail::Input>(std::move(table)));
}
Query Session::FromSource(std::shared_ptr<BatchSource> source) const {
  if (!source) throw EngineError(ErrorCode::Invalid, "missing batch source");
  return detail::QueryAccess::Make(*this, std::make_shared<detail::Input>(std::move(source)));
}
Query::Query(std::shared_ptr<const detail::QueryData> data) : data_(std::move(data)) {}

Query Query::Filter(Expr predicate) const {
  return Query(detail::QueryData::Derive(data_, [predicate = std::move(predicate)](const auto& plan) {
    return detail::BindFilter(plan, predicate);
  }));
}
Query Query::Select(std::vector<Expr> expressions) const {
  return Query(detail::QueryData::Derive(data_, [expressions = std::move(expressions)](const auto& plan) {
    return detail::BindSelect(plan, expressions);
  }));
}
Query Query::Distinct() const {
  return Query(detail::QueryData::Derive(data_, detail::BindDistinct));
}
Query Query::GroupBy(std::vector<Expr> keys, std::vector<Expr> aggregates) const {
  return Query(detail::QueryData::Derive(data_, [keys = std::move(keys), aggregates = std::move(aggregates)](const auto& plan) {
    return detail::BindGroupBy(plan, keys, aggregates);
  }));
}
Query Query::Join(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                  JoinType type, std::optional<Expr> residual_filter, std::string right_suffix) const {
  if (data_->binding.session != right.data_->binding.session)
    throw EngineError(ErrorCode::Invalid, "join inputs must belong to the same session");
  auto join = detail::BindJoin({data_->input, data_->plan}, {right.data_->input, right.data_->plan},
                               left_keys, right_keys, type, residual_filter, right_suffix);
  auto input = std::make_shared<detail::Input>(join->schema, join);
  auto plan = std::make_shared<detail::BoundPlan>(detail::BindInput(join->schema));
  return Query(std::make_shared<detail::QueryData>(data_->binding, std::move(input), std::move(plan), data_, right.data_));
}
Query Query::UnionAll(Query other) const {
  return detail::QueryAccess::SetOperation(*this, other, detail::SetKind::UnionAll);
}
Query Query::Intersect(Query other, bool all) const {
  const auto kind = all ? detail::SetKind::IntersectAll : detail::SetKind::Intersect;
  return detail::QueryAccess::SetOperation(*this, other, kind);
}
Query Query::Except(Query other, bool all) const {
  const auto kind = all ? detail::SetKind::ExceptAll : detail::SetKind::Except;
  return detail::QueryAccess::SetOperation(*this, other, kind);
}
std::function<void()> detail::QueryAccess::CancelHandle(const ResultStream& stream) {
  if (!stream.data_ || !stream.data_->query) return [] {};
  return [target = stream.data_->cancel] { target->Cancel(); };
}
Query detail::QueryAccess::SingleRow(const Query& query) {
  return Query(detail::QueryData::Derive(query.data_, detail::BindSingleRow));
}

bool detail::QueryAccess::BelongsTo(const Session& session, const Query& query) {
  return query.data_ && query.data_->binding.session == detail::RuntimeAccess::Bind(session).session;
}

Query detail::QueryAccess::SetOperation(const Query& left, const Query& other, SetKind kind) {
  const auto& data = left.data_;
  if (data->binding.session != other.data_->binding.session)
    throw EngineError(ErrorCode::Invalid, "set operation inputs must belong to the same session");
  auto schema = left.schema();
  const auto& fields = other.schema().fields;
  if (schema.fields.size() != fields.size())
    throw EngineError(ErrorCode::Invalid, "set operation inputs must have the same column count");
  for (size_t i = 0; i < fields.size(); ++i) {
    auto& field = schema.fields[i];
    if (kind != SetKind::UnionAll && field.type.is_nested())
      throw EngineError(ErrorCode::Type, "nested set comparison keys are unsupported");
    if (field.type != fields[i].type)
      throw EngineError(ErrorCode::Invalid, "set operation column type mismatch at " + field.name);
    field.nullable |= fields[i].nullable;
  }
  auto branches = std::make_shared<detail::SetPlan>(
      JoinChild{data->input, data->plan}, JoinChild{other.data_->input, other.data_->plan}, kind);
  auto plan = std::make_shared<detail::BoundPlan>(detail::BindInput(schema));
  auto input = std::make_shared<detail::Input>(std::move(schema), std::move(branches));
  return Query(std::make_shared<detail::QueryData>(data->binding, std::move(input), std::move(plan),
                                                   data, other.data_));
}

Query Query::Limit(uint64_t rows, uint64_t offset) const {
  return Query(detail::QueryData::Derive(data_, [rows, offset](const auto& plan) {
    return detail::BindLimit(plan, rows, offset);
  }));
}
Query Query::Window(std::vector<std::string> partition_by, std::vector<SortKey> order_by,
                    std::vector<Expr> expressions) const {
  return Query(detail::QueryData::Derive(data_, [partitions = std::move(partition_by),
      order = std::move(order_by), values = std::move(expressions)](const auto& plan) {
    return detail::BindWindow(plan, partitions, order, values);
  }));
}
Query Query::Sort(std::vector<SortKey> keys) const {
  return Query(detail::QueryData::Derive(data_, [keys = std::move(keys)](const auto& plan) {
    return detail::BindSort(plan, keys);
  }));
}
const Schema& Query::schema() const noexcept { return data_->plan->schema; }

namespace {
std::string ExplainPlan(const detail::Input& input, const detail::BoundPlan& plan) {
  std::string result;
  if (input.set_op) {
    const auto& [left, right, kind] = *input.set_op;
    constexpr std::string_view names[] = {"union all", "Intersect", "IntersectAll", "Except", "ExceptAll"};
    result = std::string(names[static_cast<size_t>(kind)]) + " (" + ExplainPlan(*left.input, *left.plan) + ", " +
             ExplainPlan(*right.input, *right.plan) + ")";
  } else if (input.join) {
    const auto& join = *input.join;
    constexpr std::string_view kinds[] = {
        "inner", "left", "semi", "anti", "cross", "right", "full", "right semi", "right anti"};
    result = std::string(kinds[static_cast<unsigned>(join.type)]) + " join (";
    result += ExplainPlan(*join.left.input, *join.left.plan) + ", ";
    result += ExplainPlan(*join.right.input, *join.right.plan) + ")";
  } else {
    result = input.table ? "table" : (input.scan ? "scan" : "stream");
  }
  std::vector<const detail::BoundPlan*> stages;
  for (auto stage = &plan; stage; stage = stage->upstream.get()) stages.push_back(stage);
  for (auto it = stages.rbegin(); it != stages.rend(); ++it) {
    const auto& stage = **it;
    if (stage.window) {
      result += " -> window";
      continue;
    }
    if (stage.single_row) {
      result += " -> single row";
      continue;
    }
    if (stage.distinct == detail::BoundPlan::Distinct::Mark) {
      result += " -> mark distinct";
      continue;
    }
    if (!stage.order.empty()) {
      result += " -> sort [";
      for (std::size_t i = 0; i < stage.order.size(); ++i) {
        const auto& key = stage.order[i];
        if (i) result += ", ";
        result += stage.schema.fields[key.column].name;
        result += key.descending ? " desc" : " asc";
        result += key.nulls_first ? " nulls first" : " nulls last";
      }
      result += "]";
      continue;
    }
    if (stage.row_limit) {
      result += " -> limit " + std::to_string(*stage.row_limit);
      if (stage.row_offset) result += " offset " + std::to_string(stage.row_offset);
      continue;
    }
    if (!stage.predicates.empty()) result += " -> filter";
    result += stage.distinct == detail::BoundPlan::Distinct::Rows ? " -> distinct [" :
              !stage.keys.empty() ? " -> group [" :
              (stage.aggregate ? " -> reduce [" : " -> select [");
    // A group lists its keys, then the values it computes for each group.
    const auto keys = stage.distinct == detail::BoundPlan::Distinct::Rows ? 0 : stage.keys.size();
    for (std::size_t i = 0; i < stage.schema.fields.size(); ++i) {
      if (i != 0) result += keys && i == keys ? "; " : ", ";
      result += stage.schema.fields[i].name;
    }
    result += "]";
  }
  return result;
}

}  // namespace

std::string Query::Explain() const { return ExplainPlan(*data_->input, *data_->plan); }

Table Query::Collect(ExecutionOptions options) const {
  return detail::QueryAccess::StartCollect(*this, options).Finish();
}

ResultStream Query::Stream(ExecutionOptions options) const {
  return ResultStream(detail::StartExecution(data_, options, false));
}
ResultStream::ResultStream(std::unique_ptr<detail::StreamData> data) : data_(std::move(data)) {}
ResultStream::~ResultStream() = default;
ResultStream::ResultStream(ResultStream&&) noexcept = default;
ResultStream& ResultStream::operator=(ResultStream&&) noexcept = default;
const Schema& ResultStream::schema() const {
  if (!data_) throw EngineError(ErrorCode::Invalid, "stream was moved");
  return data_->schema;
}
bool ResultStream::WaitFor(std::chrono::milliseconds duration) {
  const auto deadline = std::chrono::steady_clock::now() + duration;
  for (;;) {
    if (!data_ || data_->closed || data_->eof) return true;
    (void)data_->query->WaitFor(std::chrono::milliseconds{0});
    auto& output = *data_->output;
    std::unique_lock lock(output.mutex);
    if (!output.changed.wait_until(lock, deadline, [&] {
      return output.failed || output.finished || output.batch.has_value();
    })) return false;
    if (!output.failed && output.batch) return true;
    // Terminal pulls drain accepted work. Keep that wait inside the deadline so
    // callers can continue checking signals while a cancelled producer settles.
    lock.unlock();
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
    if (!data_->query->WaitFor(std::max(remaining, std::chrono::milliseconds{0}))) return false;
    // A run that met the memory limit may have another plan to run. The wait goes on for that
    // run's result, within the time the caller gave.
    try {
      data_->query->Wait();
    } catch (...) {
      if (detail::RunWithLessMemory(*data_, std::current_exception())) continue;
    }
    return true;
  }
}
std::optional<Batch> ResultStream::Next() {
  if (!data_ || data_->closed || data_->eof) return {};
  // Waiting is where a run that met the memory limit gives way to the plan that needs less.
  while (!WaitFor(std::chrono::seconds{1})) {}
  if (data_->cancel_triggered) {
    data_->eof = true;
    data_->again.reset();
    data_->query->Wait();
    throw EngineError(ErrorCode::Cancelled, "statement was cancelled");
  }
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  std::optional<Batch> result;
  try {
    auto& output = *data_->output;
    {
      std::unique_lock lock(output.mutex);
      output.changed.wait(lock, [&] { return output.failed || output.finished || output.batch.has_value(); });
      if (!output.failed && output.batch) {
        data_->query->TransferOutput(*output.batch);
        result = std::move(output.batch);
        output.batch.reset();
      }
    }
    if (result) {
      // A run that has delivered rows cannot be replaced, so nothing is kept for another.
      data_->delivered = true;
      data_->again.reset();
      data_->query->Wake();
    } else {
      data_->query->Wait();
      data_->eof = true;
      data_->again.reset();
      data_->FinishProfile();
    }
  } catch (...) {
    data_->query->Fail(std::current_exception());
    data_->query->Wait();
    throw;
  }
  return result;
}
std::optional<QueryProfile> ResultStream::profile() const {
  if (auto completion = detail::QueryAccess::Completion(*this))
    if (auto result = completion->Get()) return *result;
  return {};
}
std::shared_ptr<detail::ProfileCompletion> detail::QueryAccess::Completion(const ResultStream& stream) {
  return stream.data_ ? stream.data_->completion : nullptr;
}
void ResultStream::Close() { if (data_) data_->Close(); }
}  // namespace quixote

namespace quixote::detail {
Collection QueryAccess::StartCollect(const Query& query, ExecutionOptions options, std::function<bool()> cancelled) {
  RuntimeAccess::CheckExternal(query.data_->binding);
  auto execution = StartExecution(query.data_, options, true);
  execution->cancelled = std::move(cancelled);
  return Collection(std::move(execution));
}
ResultStream QueryAccess::StartStream(const Query& query, ExecutionOptions options, std::function<bool()> cancelled) {
  auto execution = StartExecution(query.data_, options, false);
  execution->cancelled = std::move(cancelled);
  return ResultStream(std::move(execution));
}
const Schema& QueryAccess::OutputSchema(const Query& query) { return query.data_->plan->schema; }
const QueryData& QueryAccess::Data(const Query& query) { return *query.data_; }

SinkExecution QueryAccess::StartSink(const Query& query, SinkFactory factory, std::size_t preparations, ExecutionOptions options,
                                     SinkOverlap overlap) {
  const auto& data = *query.data_;
  RuntimeAccess::CheckProcess(data.binding);
  const auto producers = InputContexts(data, options);
  const auto capacity = RuntimeAccess::CpuCapacity(data.binding);
  preparations = std::min({preparations, capacity, options.max_contexts.value_or(capacity)});
  if (!factory || !preparations || preparations == std::numeric_limits<std::size_t>::max() ||
      producers > std::numeric_limits<std::size_t>::max() - preparations - 1)
    throw EngineError(ErrorCode::Invalid, "invalid query sink or context count");
  auto execution = std::make_unique<StreamData>();
  execution->runtime = data.binding.runtime;
  execution->output = std::make_shared<OutputState>();
  execution->output->internal_sink = true;
  if (options.profile) execution->StartProfile(data.binding);
  auto output = execution->output;
  output->retained_rows = overlap.working_bytes ? overlap.retained_rows : 0;
  struct LazySink {
    std::mutex mutex;
    std::shared_ptr<QuerySink> value;
    bool cancelled = false;
  };
  auto lazy = std::make_shared<LazySink>();
  const auto limit = RuntimeAccess::MemoryLimit(data.binding, options.memory_limit);
  auto pipeline = PrepareQuery(data, output, false, producers, limit);
  ProfileSlot* writer = nullptr;
  if (execution->profiler) {
    writer = execution->profiler->Operator("ParquetWrite", overlap.profile_detail);
    output->op->Parent(writer);
  }
  if (output->producer_bound) {
    const size_t count = std::min({overlap.preparations, capacity, options.max_contexts.value_or(capacity)});
    if (count >= preparations && count < std::numeric_limits<size_t>::max() - producers &&
        overlap.working_bytes(*output->producer_bound, count, limit) < limit - output->producer_bound->working_bytes)
      preparations = count;
    else
      output->producer_bound.reset();
  }
  auto cancel = [output, lazy, sources = std::move(pipeline.cancel_sources)] {
    output->Fail();
    std::shared_ptr<QuerySink> sink;
    {
      std::lock_guard lock(lazy->mutex);
      lazy->cancelled = true;
      sink = lazy->value;
    }
    if (sink) sink->RequestCancel();
    if (sources) sources();
  };
  execution->query = RuntimeAccess::Start(data.binding,
      [pipeline = std::move(pipeline.invoke), output, lazy, producers, preparations, schema = data.plan->schema,
       writer, factory = std::move(factory)](QueryState& state, std::size_t index) {
        if (index < producers) {
          const auto result = pipeline(state, index);
          if (output->sink_wake.exchange(false)) state.Wake();
          return result;
        }
        std::shared_ptr<QuerySink> sink;
        {
          std::lock_guard lock(lazy->mutex);
          if (lazy->cancelled) return InvokeResult::Cancelled;
          if (!lazy->value) lazy->value = factory(schema, state.budget(), preparations);
          sink = lazy->value;
        }
        if (!sink) throw EngineError(ErrorCode::Internal, "missing query sink");
        ProfileScope activity(writer);
        return index < producers + preparations ? sink->Prepare(state, *output, index - producers) : sink->Write(state, index);
      }, options.memory_limit, std::move(cancel), producers + preparations + 1, {}, false, execution->profiler);
  return SinkExecution(std::move(execution));
}

SinkExecution::SinkExecution(std::unique_ptr<StreamData> data) : data_(std::move(data)) {}
SinkExecution::~SinkExecution() = default;
SinkExecution::SinkExecution(SinkExecution&&) noexcept = default;
SinkExecution& SinkExecution::operator=(SinkExecution&&) noexcept = default;
void SinkExecution::Cancel() {
  if (data_ && !data_->closed && !data_->eof && data_->query) data_->query->Cancel();
}
void SinkExecution::Close() { if (data_) data_->Close(); }
bool SinkExecution::WaitFor(std::chrono::milliseconds duration) {
  return !data_ || data_->closed || data_->eof || data_->query->WaitFor(duration);
}
std::optional<QueryProfile> SinkExecution::Finish() {
  if (!data_ || data_->closed || data_->eof) throw EngineError(ErrorCode::Invalid, "sink is closed or consumed");
  data_->query->Wait();
  data_->eof = true;
  data_->FinishProfile();
  if (data_->completion) return *data_->completion->Get();
  return {};
}

Collection::Collection(std::unique_ptr<StreamData> data) : data_(std::move(data)) {}
Collection::~Collection() = default;
Collection::Collection(Collection&&) noexcept = default;
Collection& Collection::operator=(Collection&&) noexcept = default;
void Collection::Cancel() {
  if (data_ && !data_->closed && !data_->eof) data_->cancel->Cancel();
}
void Collection::Close() { if (data_) data_->Close(); }
bool Collection::WaitFor(std::chrono::milliseconds duration) {
  const auto deadline = std::chrono::steady_clock::now() + duration;
  for (;;) {
    if (!data_ || data_->closed || data_->eof) return true;
    (void)data_->query->WaitFor(std::chrono::milliseconds{0});
    auto& output = *data_->output;
    std::unique_lock lock(output.mutex);
    if (!output.changed.wait_until(lock, deadline, [&] { return output.failed || output.table.has_value(); })) return false;
    if (!output.failed) return true;
    lock.unlock();
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
    if (!data_->query->WaitFor(std::max(remaining, std::chrono::milliseconds{0}))) return false;
    // A run that met the memory limit may have another plan to run. The wait goes on for that
    // run's result, within the time the caller gave.
    try {
      data_->query->Wait();
    } catch (...) {
      if (RunWithLessMemory(*data_, std::current_exception())) continue;
    }
    return true;
  }
}
Table Collection::Finish() {
  if (!data_ || data_->closed || data_->eof) throw EngineError(ErrorCode::Invalid, "collection is closed or consumed");
  // Waiting is where a run that met the memory limit gives way to the plan that needs less.
  while (!WaitFor(std::chrono::seconds{1})) {}
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  std::optional<Table> result;
  try {
    auto& output = *data_->output;
    QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::output_wait_begin, data_->query.get());)
    {
      std::unique_lock lock(output.mutex);
      output.changed.wait(lock, [&] { return output.failed || output.table.has_value(); });
      QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::output_wait_ready, data_->query.get());)
      if (!output.failed) {
        data_->query->TransferOutput(*output.table);
        result = std::move(output.table);
        output.table.reset();
      }
    }
    QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::output_handoff, data_->query.get());)
    data_->query->FinishOutput();
  } catch (...) {
    data_->query->Fail(std::current_exception());
  }
  // Wait drains accepted work before reporting the first error. Either outcome
  // consumes this handle; destruction need not cancel and drain it again.
  data_->eof = true;
  data_->again.reset();
  data_->query->Wait();
  if (data_->cancel_triggered) throw EngineError(ErrorCode::Cancelled, "statement was cancelled");
  if (!result) throw EngineError(ErrorCode::Internal, "query finished without a collected result");
  data_->FinishProfile();
  if (data_->completion) AttachProfile(*result, data_->completion->Get());
  return *result;
}

}  // namespace quixote::detail
