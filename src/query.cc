// SPDX-License-Identifier: MIT
#include "query.h"
#include "iterate.h"
#include "host_function.h"
#include "shared_subplan.h"
#include "task_trace.h"
#include "utf8.h"
#include "timeseries/asof_join.h"
#include "quixote/error.h"
#include <algorithm>
#include <cmath>
#include <limits>
#include <ranges>
#include <span>
#include <unordered_map>

namespace quixote::detail {
Query QueryAccess::Make(const Session& session, std::shared_ptr<Input> input) {
  auto plan = std::make_shared<BoundPlan>(BindInput(input->schema));
  return Query(std::make_shared<QueryData>(RuntimeAccess::Bind(session), std::move(input), std::move(plan)));
}

// What a request to cancel acts on: the stream's run, while there is one.
struct CancelTarget {
  void Cancel() {
    std::shared_ptr<QueryState> live;
    {
      std::lock_guard lock(mutex);
      live = query.lock();
    }
    if (live) live->Cancel();
  }
  std::mutex mutex;
  std::weak_ptr<QueryState> query;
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
  ~StreamData() {
    if (!query || closed || eof) return;
    if (query->MayWait()) {
      try { Close(); } catch (...) {}
    } else {
      query->Drop();
    }
  }
  void Close() {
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
  std::function<void()> Canceller() const {
    return [query = std::weak_ptr(query)] {
      if (const auto live = query.lock()) live->Cancel();
    };
  }
  std::shared_ptr<Runtime> runtime;
  std::shared_ptr<QueryState> query;
  std::shared_ptr<OutputState> output;
  Schema schema;
  bool closed = false, eof = false;
  std::shared_ptr<CancelTarget> cancel = std::make_shared<CancelTarget>();
};

namespace {
uint64_t Plus(uint64_t a, uint64_t b) { return a > UINT64_MAX - b ? UINT64_MAX : a + b; }
uint64_t Times(uint64_t a, uint64_t b) {
  uint64_t product;
  return __builtin_mul_overflow(a, b, &product) ? UINT64_MAX : product;
}

// What a query over tables can give its threads to do, at most.
class RowLimits {
 public:
  explicit RowLimits(size_t contexts) : contexts_(contexts) {}
  struct Limits {
    uint64_t rows, most;  // that a part gives, and that any step inside it gives or tests
    // Into how many pieces the work is divided. A bound for rows is a bad measure for threads: 3,000 by 3,000
    // rows can become 9 million, but the join hands out its left side in pieces of 4,096 rows, so one thread
    // does it all. 63 others that look for work made that six times slower.
    uint64_t pieces;
    uint64_t texts;  // batches that are work for a thread of their own, however few rows they have
    // The arms of a UNION ALL run one after another, so by itself it has only the pieces and texts of its
    // largest arm. But a step above it can work on the rows of all arms at once.
    uint64_t all_rows, all_texts;
    uint64_t work;     // rows that all tables have, and their texts as so many rows
    uint64_t changes;  // from one arm to the next
    bool slow_rows;    // a step above a union evaluates a regular expression
  };
  // Nothing where it is not certain. How many rows files, streams, tables of the host and recursions have is
  // not known here, and a function of the host may wait, so that other threads have to go on.
  std::optional<Limits> Of(const Input& input, const BoundPlan& plan) {
    CheckStack();
    // A plan can read one part many times. Counting must not take longer than the threads save.
    if (!parts_left_) return {};
    --parts_left_;
    Limits out{};
    if (input.table) {
      out.rows = input.table->num_rows();
      out.pieces = Pieces(out.rows, 4096);
      const auto bytes = TextBytes(*input.table);
      if (!bytes) return {};
      out.texts = out.all_texts = std::min<uint64_t>(input.table->batches().size(), *bytes / kTextPerContext);
      out.all_rows = out.rows;
      out.work = Plus(out.rows, *bytes / 100);
    } else if (input.join) {
      auto left = Of(*input.join->left.input, *input.join->left.plan);
      if (!left) return {};
      auto right = Of(*input.join->right.input, *input.join->right.plan);
      if (!right) return {};
      WorkOnAllArms(*left);
      WorkOnAllArms(*right);
      out = Join(*input.join, *left, *right);
    } else if (input.set_op) {
      const auto left = Of(*input.set_op->left.input, *input.set_op->left.plan);
      if (!left) return {};
      const auto right = Of(*input.set_op->right.input, *input.set_op->right.plan);
      if (!right) return {};
      out = {Plus(left->rows, right->rows), std::max(left->most, right->most), std::max(left->pieces, right->pieces),
             std::max(left->texts, right->texts), Plus(left->all_rows, right->all_rows), Plus(left->all_texts, right->all_texts),
             Plus(left->work, right->work), Plus(Plus(left->changes, right->changes), 1), left->slow_rows || right->slow_rows};
    } else {
      return {};
    }
    if (input.set_op && (input.set_op->kind != SetKind::UnionAll || !IsIdentityProjection(plan, input.schema))) WorkOnAllArms(out);
    // No step gives more rows than it reads, but an aggregate without keys gives one row for none, and so does
    // a subquery that stands for a value. From the last step to the first:
    uint64_t above = UINT64_MAX;
    bool one = false, sorts = false;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) {
      if (stage->call) return {};
      if (out.changes) out.slow_rows = out.slow_rows || UsesRegex(*stage);
      sorts = (sorts || !stage->order.empty() || stage->window) && !stage->aggregate && stage->distinct == BoundPlan::Distinct::None;
      if (stage->row_limit && !one) above = std::min(above, *stage->row_limit);
      one = one || stage->single_row || (stage->aggregate && stage->keys.empty());
    }
    out.most = std::max({out.most, out.rows, uint64_t{one}});
    // Sorts and windows divide the rows that a join gives, which can be many more than it read. Most joins
    // give far fewer than they could, so this is not worth all threads. Groups of these rows are few.
    if (sorts) out.pieces = std::max(out.pieces, std::min(Times(out.pieces, 4), Pieces(out.rows, kRowsPerContext)));
    out.rows = std::min(one ? 1 : out.rows, above);
    out.all_rows = std::min(out.all_rows, out.rows);
    return out;
  }

 private:
  static bool UsesRegex(const BoundExpr& e) {
    CheckStack();
    const auto part = [](const auto& operand) { return operand && UsesRegex(*operand); };
    return e.regex || part(e.left) || part(e.right) || part(e.otherwise) || std::ranges::any_of(e.fields, part);
  }
  static bool UsesRegex(const BoundPlan& stage) {
    const auto any = [](const auto& exprs) { return std::ranges::any_of(exprs, [](const auto& e) { return UsesRegex(*e); }); };
    return any(stage.values) || any(stage.predicates) || any(stage.keys);
  }
  static void WorkOnAllArms(Limits& in) {
    in.pieces = std::max(in.pieces, Pieces(in.all_rows, kRowsPerContext));
    in.texts = std::max(in.texts, in.all_texts);
  }
  static uint64_t Pieces(uint64_t rows, uint64_t size) { return rows / size + (rows % size != 0); }
  // The offsets tell how much text a batch has, without reading it. But a table can have very many batches,
  // and a query may need only the first one.
  std::optional<uint64_t> TextBytes(const Table& table) {
    const auto& fields = table.schema().fields;
    uint64_t bytes = 0;
    for (size_t i = 0; i < fields.size(); ++i) {
      if (!fields[i].type.has_byte_offsets()) continue;
      for (const auto& batch : table.batches()) {
        if (bytes / kTextPerContext >= contexts_) break;
        if (!batches_left_) return {};
        --batches_left_;
        if (!batch.num_rows()) continue;
        const auto& column = Columns(batch)[i];
        bytes += StringOffset(column, column.offset + batch.num_rows()) - StringOffset(column, column.offset);
      }
    }
    return bytes;
  }
  static Limits Join(const JoinPlan& join, const Limits& left, const Limits& right) {
    const auto pairs = Times(left.rows, right.rows);
    Limits out{pairs, std::max(left.most, right.most), Plus(left.pieces, right.pieces), Plus(left.texts, right.texts),
               Plus(left.all_rows, right.all_rows), Plus(left.all_texts, right.all_texts), Plus(left.work, right.work),
               Plus(left.changes, right.changes), left.slow_rows || right.slow_rows};
    switch (join.type) {
      case JoinType::Inner: case JoinType::Cross: break;
      case JoinType::Left: out.rows = join.asof ? left.rows : std::max(pairs, left.rows); break;
      case JoinType::Right: out.rows = std::max(pairs, right.rows); break;
      case JoinType::Full: out.rows = std::max(pairs, Plus(left.rows, right.rows)); break;
      case JoinType::LeftSemi: case JoinType::LeftAnti: out.rows = left.rows; break;
      case JoinType::RightSemi: case JoinType::RightAnti: out.rows = right.rows; break;
    }
    if (join.filter) {
      // Testing pairs takes longer, so the pieces are smaller. Without keys each row meets all others.
      out.most = std::max(out.most, pairs);
      out.pieces = Plus(out.pieces, join.left_keys.empty() ? pairs : Pieces(left.rows, 1024));
      // Above a union this is work for more threads. In an arm it is not: they would all wake for each arm.
      if (out.changes && join.left_keys.empty()) out.work = Plus(out.work, pairs);
      for (const BoundPlan* stage = &*join.filter; stage && out.changes; stage = stage->upstream.get()) out.slow_rows = out.slow_rows || UsesRegex(*stage);
    }
    return out;
  }
  size_t contexts_, parts_left_ = 4096, batches_left_ = 1024;
};
}  // namespace

std::size_t InputContexts(const QueryData& data, ExecutionOptions options) {
  auto contexts = options.max_contexts.value_or(RuntimeAccess::CpuCapacity(data.binding));
  if (!contexts) throw EngineError(ErrorCode::Invalid, "max_contexts must be positive");
  if (contexts == 1) return contexts;
  const auto enough = [&](uint64_t rows, uint64_t rows_per_context) {
    return std::min<uint64_t>(contexts, std::max<uint64_t>(1, rows / rows_per_context + (rows % rows_per_context != 0)));
  };
  if (data.input->table) return enough(data.input->table->num_rows(), kRowsPerContext);
  if (const auto limits = RowLimits(contexts).Of(*data.input, *data.plan)) {
    const uint64_t all = contexts, rows_per_context = RowsPerContext();
    // Tests want contexts that race, also those that find nothing to do.
    const bool in_tests = rows_per_context != kRowsPerContext;
    if (!in_tests) contexts = std::min<uint64_t>(contexts, std::max<uint64_t>(1, limits->pieces));
    const auto busy = std::max<uint64_t>(enough(limits->most, rows_per_context), std::min<uint64_t>(all, limits->texts));
    // A row with a regular expression takes many times as long as others, so there all threads pay.
    if (in_tests || !limits->changes || limits->slow_rows) return busy;
    // Each change to the next arm wakes all threads. So c threads take work / c + changes * c * kRowsPerWake, in
    // the time for one row. That is least where both parts are equal. With 1,000 arms of 1,000 rows, 32 threads
    // made a sort five times slower than 4.
    const auto fastest = std::sqrt(static_cast<double>(limits->work) / static_cast<double>(limits->changes) / kRowsPerWake);
    return fastest >= static_cast<double>(busy) ? busy : std::max<uint64_t>(1, static_cast<uint64_t>(fastest));
  }
  return contexts;
}

std::atomic<uint64_t>& RowsPerContext() {
  static std::atomic<uint64_t> rows = kRowsPerContext;
  return rows;
}

std::unique_ptr<StreamData> StartExecution(const std::shared_ptr<const QueryData>& source, ExecutionOptions options,
                                           bool collect) {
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
                               RuntimeAccess::MemoryLimit(data.binding, options.memory_limit));
  auto cancel = [output, sources = std::move(pipeline.cancel_sources)] {
    output->Fail();
    if (sources) sources();
  };
  execution->query = RuntimeAccess::Start(data.binding, std::move(pipeline.invoke),
      options.memory_limit, std::move(cancel), contexts, pipeline.reservation, pipeline.serial_start, execution->profiler);
  execution->cancel->query = execution->query;
  return execution;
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
Query Session::FromSource(Schema schema, detail::OpenSource open, SourceOptions options) const {
  if (!open) throw EngineError(ErrorCode::Invalid, "missing table source");
  auto input = std::make_shared<detail::Input>(std::move(schema), std::make_shared<const detail::OpenSource>(std::move(open)));
  input->estimated_rows = options.estimated_rows;
  input->allow_join_bounds = options.allow_join_bounds;
  return detail::QueryAccess::Make(*this, std::move(input));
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
Query Query::AsofJoin(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                      std::string left_time, std::string right_time, AsofOptions options) const {
  if (data_->binding.session != right.data_->binding.session)
    throw EngineError(ErrorCode::Invalid, "join inputs must belong to the same session");
  auto join = detail::BindAsofJoin({data_->input, data_->plan}, {right.data_->input, right.data_->plan},
                                   std::move(left_keys), std::move(right_keys), left_time, right_time, options);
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
Query detail::QueryAccess::Nullable(const Query& query) {
  if (std::ranges::all_of(query.schema().fields, &Field::nullable)) return query;
  return Query(QueryData::Derive(query.data_, [](const auto& plan) {
    auto out = BindInput(plan.schema);
    for (auto& field : out.schema.fields) field.nullable = true;
    out.upstream = std::make_shared<BoundPlan>(plan);
    return out;
  }));
}
Query detail::QueryAccess::WithSchema(const Query& query, Schema schema) {
  return Query(QueryData::Derive(query.data_, [schema = std::move(schema)](const auto& plan) {
    auto out = BindInput(plan.schema);
    out.schema = schema;
    out.upstream = std::make_shared<BoundPlan>(plan);
    return out;
  }));
}
Query detail::QueryAccess::ReadWhole(const Query& query) {
  if (query.data_->read_whole) return query;
  auto data = std::make_shared<QueryData>(*query.data_);
  data->read_whole = true;
  return Query(std::move(data));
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
  bool nested = false;
  for (size_t i = 0; i < fields.size(); ++i) {
    auto& field = schema.fields[i];
    if (field.type != fields[i].type)
      throw EngineError(ErrorCode::Invalid, "set operation column type mismatch at " + field.name);
    field.nullable |= fields[i].nullable;
    nested = nested || field.type.is_nested();
  }
  if (nested && kind != SetKind::UnionAll) {
    const auto encode = [](const Query& query) { return Query(QueryData::Derive(query.data_, BindNestedKeys)); };
    const auto keys = SetOperation(encode(left), encode(other), kind);
    return Query(QueryData::Derive(keys.data_, [types = NestedTypes(schema)](const auto& plan) {
      return BindNestedValues(plan, types);
    }));
  }
  auto branches = std::make_shared<detail::SetPlan>(
      JoinChild{data->input, data->plan}, JoinChild{other.data_->input, other.data_->plan}, kind);
  auto plan = std::make_shared<detail::BoundPlan>(detail::BindInput(schema));
  auto input = std::make_shared<detail::Input>(std::move(schema), std::move(branches));
  return Query(std::make_shared<detail::QueryData>(data->binding, std::move(input), std::move(plan),
                                                   data, other.data_));
}

Type detail::WithNullableFields(const Type& type) {
  if (!type.is_nested()) return type;
  std::vector<Field> fields(type.fields().begin(), type.fields().end());
  for (auto& field : fields) {
    field.type = WithNullableFields(field.type);
    field.nullable = true;
  }
  switch (type.id()) {
    case TypeId::kStruct: return Type::Struct(std::move(fields));
    case TypeId::kList: return Type::List(std::move(fields[0]));
    case TypeId::kLargeList: return Type::LargeList(std::move(fields[0]));
    default: {
      auto item = type.item_field();
      item.type = WithNullableFields(item.type);
      item.nullable = true;
      return Type::Map(type.key_field(), std::move(item));
    }
  }
}

bool detail::SameValues(const Type& a, const Type& b) {
  if (!a.is_nested() || a.id() != b.id()) return a == b;
  if (a.id() == TypeId::kMap) return a.key_field().type == b.key_field().type && SameValues(a.item_field().type, b.item_field().type);
  return std::ranges::equal(a.fields(), b.fields(), [&](const Field& x, const Field& y) {
    return (a.is_list() || x.name == y.name) && SameValues(x.type, y.type);
  });
}

bool detail::QueryAccess::Reads(const Query& query, const Query& source) {
  return ReadsInput(*query.data_, *source.data_->input);
}

Query detail::QueryAccess::Iterate(const Query& seed, const std::function<Query(const Query&)>& step, bool distinct,
                                   std::optional<double> expected_rows) {
  const auto& data = seed.data_;
  auto schema = seed.schema();
  if (schema.fields.empty()) throw EngineError(ErrorCode::Invalid, "a recursive query needs a column");
  for (auto& field : schema.fields) {
    if (distinct && field.type.is_nested()) throw EngineError(ErrorCode::Type, "nested distinct keys are unsupported");
    field.type = WithNullableFields(field.type);
    field.nullable = true;
  }
  auto plan = std::make_shared<const BoundPlan>(BindInput(schema));
  auto working = std::make_shared<Input>(schema, expected_rows);
  const auto next = step(Query(std::make_shared<QueryData>(data->binding, working, plan)));
  if (data->binding.session != next.data_->binding.session)
    throw EngineError(ErrorCode::Invalid, "the seed and the step of a recursive query must belong to the same session");
  const auto& fields = next.schema().fields;
  if (schema.fields.size() != fields.size())
    throw EngineError(ErrorCode::Invalid, "the seed and the step of a recursive query must have the same column count");
  for (size_t i = 0; i < fields.size(); ++i)
    if (!SameValues(schema.fields[i].type, fields[i].type))
      throw EngineError(ErrorCode::Invalid, "recursive query column type mismatch at " + schema.fields[i].name);
  // A round has no way to tell the host that it need not finish.
  if (const auto* function = HostFunctionIn(*next.data_))
    throw EngineError(ErrorCode::NotImplemented, "the step of a recursive query cannot call host function '" + function->name + "'");
  auto kept = KeptParts(next.data_, *working);
  auto iterate = std::make_shared<IteratePlan>(JoinChild{data->input, data->plan}, next.data_, std::move(working), distinct,
                                               std::move(kept));
  auto input = std::make_shared<Input>(std::move(schema), std::move(iterate));
  return Query(std::make_shared<QueryData>(data->binding, std::move(input), std::move(plan), data));
}

Query Query::Limit(uint64_t rows, uint64_t offset) const {
  return Query(detail::QueryData::Derive(data_, [rows, offset](const auto& plan) {
    return detail::BindLimit(plan, rows, offset);
  }));
}
Query Query::Window(std::vector<std::string> partition_by, std::vector<SortKey> order_by,
                    std::vector<Expr> expressions, WindowFrame frame) const {
  return Query(detail::QueryData::Derive(data_, [partitions = std::move(partition_by),
      order = std::move(order_by), values = std::move(expressions), frame = std::move(frame)](const auto& plan) {
    return detail::BindWindow(plan, partitions, order, values, frame);
  }));
}
Query detail::QueryAccess::Window(const Query& query, std::vector<std::string> partitions, std::vector<SortKey> order,
                                  std::vector<FramedExpressions> calls) {
  return Query(QueryData::Derive(query.data_, [partitions = std::move(partitions), order = std::move(order),
                                               calls = std::move(calls)](const auto& plan) {
    return BindWindow(plan, partitions, order, calls);
  }));
}
Query detail::QueryAccess::Call(const Query& query, std::shared_ptr<const HostFunction> function,
                                std::vector<Expr> arguments, std::string name) {
  return Query(QueryData::Derive(query.data_, [function = std::move(function), arguments = std::move(arguments),
                                               name = std::move(name)](const auto& plan) {
    return BindCall(plan, function, arguments, name);
  }));
}
Query Query::Sort(std::vector<SortKey> keys) const {
  return Query(detail::QueryData::Derive(data_, [keys = std::move(keys)](const auto& plan) {
    return detail::BindSort(plan, keys);
  }));
}
const Schema& Query::schema() const noexcept { return data_->plan->schema; }

namespace {
// Writes a plan as text. A part with several readers stands in the text once for each of them. If parts
// inside it have several readers too, that multiplies. So a join, set operation or recursion that would
// stand there more than eight times has a number, and only the first place shows its inputs.
class PlanText {
 public:
  std::string Write(const detail::QueryData& query) {
    const Part root{query.input.get(), query.plan.get()};
    Visit(*root.input);
    places_[root.input] = 1;
    for (const auto* input : std::views::reverse(order_)) {
      const auto places = places_.at(input);
      if (places > kMostPlaces) numbers_.emplace(input, 0);
      for (const auto& below : Inputs(*input))
        if (const auto it = places_.find(below.input); it != places_.end())
          it->second = std::min(kMostPlaces + 1, it->second + (places > kMostPlaces ? 1 : places));
    }
    Write(root);
    return std::move(text_);
  }

 private:
  static constexpr size_t kMostPlaces = 8;
  struct Part {
    const detail::Input* input;
    const detail::BoundPlan* plan;
  };
  static std::vector<Part> Inputs(const detail::Input& input) {
    const auto parts = [](const detail::JoinChild& a, const detail::JoinChild& b) {
      return std::vector<Part>{{a.input.get(), a.plan.get()}, {b.input.get(), b.plan.get()}};
    };
    if (input.set_op) return parts(input.set_op->left, input.set_op->right);
    if (input.join) return parts(input.join->left, input.join->right);
    if (input.iterate) return parts(input.iterate->seed, {input.iterate->step->input, input.iterate->step->plan});
    return {};
  }
  static std::string_view Name(const detail::Input& input) {
    if (input.set_op) {
      constexpr std::string_view names[] = {"union all", "Intersect", "IntersectAll", "Except", "ExceptAll"};
      return names[static_cast<size_t>(input.set_op->kind)];
    }
    if (input.join) {
      if (input.join->asof) return input.join->asof->forward ? "forward as-of join" : "as-of join";
      constexpr std::string_view names[] = {"inner join", "left join", "semi join", "anti join", "cross join",
                                            "right join", "full join", "right semi join", "right anti join"};
      return names[static_cast<unsigned>(input.join->type)];
    }
    if (input.iterate) return input.iterate->distinct ? "recursive union" : "recursive union all";
    return input.table ? "table" : input.scan ? "scan" : input.source || input.open ? "stream" : "working table";
  }
  void Visit(const detail::Input& input) {
    detail::CheckStack();
    const auto inputs = Inputs(input);
    if (inputs.empty() || !places_.try_emplace(&input).second) return;
    for (const auto& below : inputs) Visit(*below.input);
    order_.push_back(&input);
  }
  void Write(const Part& part);

  std::unordered_map<const detail::Input*, size_t> places_, numbers_;
  std::vector<const detail::Input*> order_;  // each one after its inputs
  size_t last_number_ = 0;
  std::string text_;
};

void PlanText::Write(const Part& part) {
  detail::CheckStack();
  text_ += Name(*part.input);
  const auto number = numbers_.find(part.input);
  const bool known = number != numbers_.end() && number->second;
  if (number != numbers_.end()) {
    if (!known) number->second = ++last_number_;
    text_ += " #" + std::to_string(number->second);
  }
  if (const auto inputs = Inputs(*part.input); !inputs.empty() && !known) {
    text_ += " (";
    Write(inputs[0]);
    text_ += ", ";
    Write(inputs[1]);
    text_ += ")";
  }
  std::vector<const detail::BoundPlan*> stages;
  for (auto stage = part.plan; stage; stage = stage->upstream.get()) stages.push_back(stage);
  for (auto it = stages.rbegin(); it != stages.rend(); ++it) {
    const auto& stage = **it;
    if (stage.window) {
      text_ += " -> window";
      continue;
    }
    if (stage.call) {
      text_ += " -> call " + stage.call->function->name;
      continue;
    }
    if (stage.single_row) {
      text_ += " -> single row";
      continue;
    }
    if (!stage.order.empty()) {
      text_ += " -> sort [";
      for (std::size_t i = 0; i < stage.order.size(); ++i) {
        const auto& key = stage.order[i];
        if (i) text_ += ", ";
        text_ += stage.schema.fields[key.column].name;
        text_ += key.descending ? " desc" : " asc";
        text_ += key.nulls_first ? " nulls first" : " nulls last";
      }
      text_ += "]";
      continue;
    }
    if (stage.row_limit) {
      text_ += " -> limit " + std::to_string(*stage.row_limit);
      if (stage.row_offset) text_ += " offset " + std::to_string(stage.row_offset);
      continue;
    }
    if (!stage.predicates.empty()) text_ += " -> filter";
    text_ += stage.distinct == detail::BoundPlan::Distinct::Rows ? " -> distinct [" :
              !stage.keys.empty() ? " -> group [" :
              (stage.aggregate ? " -> reduce [" : " -> select [");
    // A group lists its keys, then the values it computes for each group.
    const auto keys = stage.distinct == detail::BoundPlan::Distinct::Rows ? 0 : stage.keys.size();
    for (std::size_t i = 0; i < stage.schema.fields.size(); ++i) {
      if (i != 0) text_ += keys && i == keys ? "; " : ", ";
      text_ += stage.schema.fields[i].name;
    }
    text_ += "]";
  }
}
}  // namespace

std::string Query::Explain() const { return PlanText().Write(*data_); }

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
  if (!data_ || data_->closed || data_->eof) return true;
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  const auto deadline = std::chrono::steady_clock::now() + duration;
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
  return data_->query->WaitFor(std::max(remaining, std::chrono::milliseconds{0}));
}
std::optional<Batch> ResultStream::Next() {
  if (!data_ || data_->closed || data_->eof) return {};
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  std::optional<Batch> result;
  try {
    auto& output = *data_->output;
    bool wake = true;
    {
      std::unique_lock lock(output.mutex);
      output.changed.wait(lock, [&] { return output.failed || output.finished || output.batch.has_value(); });
      if (!output.failed && output.batch) {
        data_->query->TransferOutput(*output.batch);
        result = output.TakeBatch();
        // A longer queue is filled again when half of it is free.
        if (output.max_buffered > 1)
          wake = output.Count() <= output.max_buffered / 2 && std::exchange(output.producer_blocked, false);
      }
    }
    if (result) {
      if (wake) data_->query->Wake();
    } else {
      data_->query->Wait();
      data_->eof = true;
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
Collection QueryAccess::StartCollect(const Query& query, ExecutionOptions options) {
  RuntimeAccess::CheckExternal(query.data_->binding);
  return Collection(StartExecution(query.data_, options, true));
}
ResultStream QueryAccess::StartStream(const Query& query, ExecutionOptions options) {
  return ResultStream(StartExecution(query.data_, options, false));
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
    writer = execution->profiler->Operator(overlap.profile_name, overlap.profile_detail);
    output->op->Parent(writer);
  }
  if (output->producer_bound) {
    auto& bound = *output->producer_bound;
    const size_t count = std::min({overlap.preparations, capacity, options.max_contexts.value_or(capacity)});
    const auto overlaps = [&](uint64_t producer_bytes) {
      return producer_bytes < limit && count >= preparations && count < std::numeric_limits<size_t>::max() - producers &&
             overlap.working_bytes(bound, count, limit) < limit - producer_bytes;
    };
    // What a scan reads ahead takes memory too. If there is not enough for both, a second row group goes first.
    const auto ahead = MaxReadAhead(producers, limit), with_ahead = bound.working_bytes + ahead;
    const bool two_groups = overlaps(bound.working_bytes);
    output->ahead_bytes = (two_groups ? overlaps(with_ahead) : with_ahead < limit / 2) ? ahead : 0;
    if (two_groups) {
      preparations = count;
      bound.working_bytes += output->ahead_bytes;
    } else {
      output->producer_bound.reset();
    }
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
std::function<void()> SinkExecution::Canceller() const { return data_->Canceller(); }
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
std::function<void()> Collection::Canceller() const { return data_->Canceller(); }
void Collection::Cancel() {
  if (data_ && !data_->closed && !data_->eof) data_->cancel->Cancel();
}
void Collection::Close() { if (data_) data_->Close(); }
bool Collection::WaitFor(std::chrono::milliseconds duration) {
  if (!data_ || data_->closed || data_->eof) return true;
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  const auto deadline = std::chrono::steady_clock::now() + duration;
  auto& output = *data_->output;
  std::unique_lock lock(output.mutex);
  if (!output.changed.wait_until(lock, deadline, [&] { return output.failed || output.table.has_value(); })) return false;
  if (!output.failed) return true;
  lock.unlock();
  const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
  return data_->query->WaitFor(std::max(remaining, std::chrono::milliseconds{0}));
}
Table Collection::Finish() {
  if (!data_ || data_->closed || data_->eof) throw EngineError(ErrorCode::Invalid, "collection is closed or consumed");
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
  data_->query->Wait();
  if (!result) throw EngineError(ErrorCode::Internal, "query finished without a collected result");
  data_->FinishProfile();
  if (data_->completion) AttachProfile(*result, data_->completion->Get());
  return *result;
}

Query UnionAllInOrder(std::span<const Query> parts) {
  if (parts.size() == 1) return parts.front();
  const size_t middle = parts.size() / 2;
  return UnionAllInOrder(parts.first(middle)).UnionAll(UnionAllInOrder(parts.subspan(middle)));
}
}  // namespace quixote::detail
