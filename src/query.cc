// SPDX-License-Identifier: MIT
#include "query.h"
#include "query_work.h"
#include "host_defaults.h"
#include "composed_reductions.h"
#include "iterate.h"
#include "join_conditions.h"
#include "kernels_ext.h"
#include "distinct_join.h"
#include "distinct_steps.h"
#include "host_aggregate.h"
#include "host_function.h"
#include "list_unnest.h"
#include "plan_work.h"
#include "shared_subplan.h"
#include "small_start.h"
#include "some_rows.h"
#include "sort.h"
#include "task_trace.h"
#include "utf8.h"
#include "timeseries/asof_join.h"
#include "timeseries/window_join.h"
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
  uint64_t handed_over = 0;
  std::shared_ptr<QueryProfiler> profiler;
  std::shared_ptr<ProfileCompletion> completion;
  void StartProfile(const SessionBinding& binding, std::size_t threads, std::optional<double> seconds) {
    profiler = std::make_shared<QueryProfiler>(RuntimeAccess::Ledger(binding), RuntimeAccess::CpuCapacity(binding),
                                               RuntimeAccess::IoCapacity(binding), threads, seconds);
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
    output->Fail();  // A query that was over already had nothing to cancel, and can have left rows here.
    source.reset();
    FinishProfile();
  }
  // Whether the caller gets something now. With the lock of the output.
  bool HasAnswer() const { return output->failed || output->finished || output->batch.has_value(); }
  // Before the caller waits. A scan can hold back for one that may want only the first rows.
  void AskForRows() {
    if (!query->HasExtraContexts()) return;
    {
      std::lock_guard lock(output->mutex);
      if (HasAnswer() || output->caller_waits.exchange(true, std::memory_order_seq_cst)) return;
    }
    query->CallerAsks(output->caller_waits);
  }
  // While it lives, the caller takes rows or waits for some. In between, an open result can give memory back.
  class Reading {
   public:
    explicit Reading(QueryState& query) noexcept : query_(query) { query_.BeginRead(); }
    ~Reading() { query_.EndRead(took); }
    Reading(const Reading&) = delete;
    Reading& operator=(const Reading&) = delete;
    bool took = false;

   private:
    QueryState& query_;
  };
  using Time = std::chrono::steady_clock::time_point;
  // Waits until `done` holds, with the lock of the output, or until `end`. If the query has no memory to run with, nobody tells this
  // thread when that may be different. So it looks now and then.
  template <class Done>
  bool WaitForOutput(std::unique_lock<std::mutex>& lock, std::optional<Time> end, Done done) const {
    for (;;) {
      if (!query->WaitsForMemory()) {
        // One that has begun with a small part of its memory can have to wait for the rest. SmallStart says so here.
        const auto waits_or_done = [&] { return done() || query->WaitsForMemory(); };
        if (!end) output->changed.wait(lock, waits_or_done);
        else if (!output->changed.wait_until(lock, *end, waits_or_done)) return false;
        if (done()) return true;
      }
      // Before it waits, since a caller can come for a few milliseconds at a time.
      lock.unlock();
      query->LookForMemory();
      lock.lock();
      const auto look = std::chrono::steady_clock::now() + query->LookTime();
      if (output->changed.wait_until(lock, end ? std::min(look, *end) : look, done)) return true;
      if (end && std::chrono::steady_clock::now() >= *end) return false;
    }
  }
  std::function<void()> Canceller() const {
    return [query = std::weak_ptr(query)] {
      if (const auto live = query.lock()) live->Cancel();
    };
  }
  std::shared_ptr<Runtime> runtime;
  std::shared_ptr<const QueryData> source;  // For SmallStart, until the query is over.
  std::shared_ptr<QueryState> query;
  std::shared_ptr<OutputState> output;
  Schema schema;
  bool closed = false, eof = false, took_one = false;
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
  static constexpr uint64_t kFewRows = 4096;  // that one thread takes at a time

 public:
  explicit RowLimits(size_t contexts) : contexts_(contexts) {}
  struct Limits {
    uint64_t rows, most;  // that a part gives, and that any step inside it gives or tests
    // Into how many pieces the work is divided. A bound for rows is a bad measure for threads: 3,000 by 3,000
    // rows can become 9 million, but the join hands out its left side in pieces of 4,096 rows, so one thread
    // does it all. 63 others that look for work made that six times slower.
    uint64_t pieces;
    uint64_t texts;  // batches that are work for a thread of their own, however few rows they have
  };
  // Nothing where it is not certain. How many rows files, streams, tables of the host and recursions have is
  // not known here, and a function of the host may wait, so that other threads have to go on.
  // With `alone`, this part is the whole query.
  std::optional<Limits> Of(const Input& input, const BoundPlan& plan, bool alone = true) {
    CheckStack();
    // A plan can read one part many times. Counting must not take longer than the threads save.
    if (!parts_left_) return {};
    --parts_left_;
    Limits out{};
    if (input.table) {
      out.rows = input.table->num_rows();
      out.pieces = Pieces(out.rows, 4096);
      const auto texts = Texts(*input.table);
      if (!texts) return {};
      out.texts = *texts;
    } else if (input.scan && input.scan->IsInMemory()) {
      out.rows = RowsInMemory(input);
      out.pieces = Pieces(out.rows, 4096);
      if (ReadsText(input, plan) && !(alone && TakesNumbers(input, plan))) out.texts = out.pieces;
    } else if (input.join) {
      const auto left = Of(*input.join->left.input, *input.join->left.plan, false);
      if (!left) return {};
      const auto right = Of(*input.join->right.input, *input.join->right.plan, false);
      if (!right) return {};
      out = Join(*input.join, *left, *right);
    } else if (input.set_op) {
      const auto left = Of(*input.set_op->left.input, *input.set_op->left.plan, false);
      if (!left) return {};
      const auto right = Of(*input.set_op->right.input, *input.set_op->right.plan, false);
      if (!right) return {};
      out = {Plus(left->rows, right->rows), std::max(left->most, right->most), Plus(left->pieces, right->pieces),
             Plus(left->texts, right->texts)};
    } else {
      return {};
    }
    // No step gives more rows than it reads, but an aggregate without keys gives one row for none, and so does
    // a subquery that stands for a value. From the last step to the first:
    uint64_t above = UINT64_MAX;
    bool one = false, sorts = false;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) {
      if (stage->call || stage->host_groups || stage->unnest) return {};
      sorts = (sorts || !stage->order.empty() || stage->window) && !stage->aggregate && stage->distinct == BoundPlan::Distinct::None;
      if (stage->row_limit && !one) above = std::min(above, *stage->row_limit);
      one = one || stage->single_row || (stage->aggregate && stage->keys.empty());
    }
    out.most = std::max({out.most, out.rows, uint64_t{one}});
    // Sorts and windows divide the rows that a join gives, which can be many more than it read. Most joins
    // give far fewer than they could, so this is not worth all threads. Groups of these rows are few.
    if (sorts) out.pieces = std::max(out.pieces, std::min(Times(out.pieces, 4), Pieces(out.rows, kRowsPerContext)));
    out.rows = std::min(one ? 1 : out.rows, above);
    return out;
  }
  // Of a join whose sides have these.
  static Limits Join(const JoinPlan& join, const Limits& left, const Limits& right) {
    const auto pairs = Times(left.rows, right.rows);
    Limits out{pairs, std::max(left.most, right.most), Plus(left.pieces, right.pieces), Plus(left.texts, right.texts)};
    switch (join.type) {
      case JoinType::Inner: case JoinType::Cross: if (join.one_partner) out.rows = left.rows; break;
      case JoinType::Left: out.rows = join.asof || join.one_partner ? left.rows : std::max(pairs, left.rows); break;
      case JoinType::Right: out.rows = std::max(pairs, right.rows); break;
      case JoinType::Full: out.rows = std::max(pairs, Plus(left.rows, right.rows)); break;
      case JoinType::LeftSemi: case JoinType::LeftAnti: out.rows = left.rows; break;
      case JoinType::RightSemi: case JoinType::RightAnti: out.rows = right.rows; break;
    }
    if (join.filter) {
      // Testing pairs takes longer, so the pieces are smaller. Without keys each row meets all others.
      out.most = std::max(out.most, pairs);
      out.pieces = Plus(out.pieces, join.left_keys.empty() ? pairs : Pieces(left.rows, 1024));
    }
    return out;
  }

 private:
  static uint64_t Pieces(uint64_t rows, uint64_t size) { return rows / size + (rows % size != 0); }
  // The offsets tell how much text a batch has, without reading it. But a table can have very many batches,
  // and a query may need only the first one.
  std::optional<uint64_t> Texts(const Table& table) {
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
    return std::min<uint64_t>(table.batches().size(), bytes / kTextPerContext);
  }
  // Nobody knows how long the texts of a scan are before the application hands over its batches.
  static bool ReadsText(const Input& input, const BoundPlan& plan) {
    auto stage = &plan;
    while (stage->upstream) stage = stage->upstream.get();
    bool text = false;
    for (const auto* list : {&stage->predicates, &stage->keys, &stage->values})
      for (const auto& e : *list) text = text || ReadsText(*e, input.schema.fields);
    return text;
  }
  static bool ReadsText(const BoundExpr& e, std::span<const Field> fields) {
    bool text = false;
    VisitColumnRefs(e, [&](size_t c) { text = text || fields[c].type.has_byte_offsets(); });
    return text;
  }
  // Whether a query over one table takes the numbers that stand for its texts, and needs few of the texts themselves. It can group by such a
  // number, test it or hand it on, which is no more work than for any other number. But to compute something from the texts or to write all
  // of them out can be work for all threads. What the steps after a join or a UNION do with a text is not looked at.
  static bool TakesNumbers(const Input& input, const BoundPlan& plan) {
    const auto is_text = [](const Field& field) { return field.type.has_byte_offsets(); };
    bool few = std::ranges::none_of(plan.schema.fields, is_text);
    for (auto stage = &plan; stage; stage = stage->upstream.get()) {
      if (stage->ExtendsRows()) return false;
      few = few || stage->aggregate || (stage->row_limit && *stage->row_limit <= kFewRows);
      const bool reads_table = !stage->upstream;
      const auto& fields = (reads_table ? input.schema : stage->upstream->schema).fields;
      const auto takes_number = [&](size_t c) { return !is_text(fields[c]) || !reads_table || input.scan->ComesAsNumbers(c); };
      const auto hands_on = [&](const auto& value) {
        const bool one = value->op == Op::Count || value->op == Op::Min || value->op == Op::Max;
        const auto& e = one ? *value->left : *value;
        return e.op == Op::Column ? takes_number(e.column) : !ReadsText(e, fields);
      };
      // The scan tests each entry of a dictionary instead of each row: see BindEntryFilters in table_scan.cc.
      const auto tests_entries = [&](const auto& condition) {
        const auto& e = *condition;
        std::optional<size_t> only;
        bool one = true;
        VisitColumnRefs(e, [&](size_t c) { one = one && c == only.value_or(c), only = c; });
        return !ReadsText(e, fields) || (reads_table && one && takes_number(*only) && !CanFailOnAnyRow(e) && !CanMakeLongText(e));
      };
      if (!std::ranges::all_of(stage->keys, hands_on) || !std::ranges::all_of(stage->values, hands_on) ||
          !std::ranges::all_of(stage->predicates, tests_entries)) return false;
    }
    return few;
  }
  size_t contexts_, parts_left_ = 4096, batches_left_ = 1024;
};

// How many threads a UNION ALL of many small tables pays for. Its arms run one after another, and each change to the next
// one wakes all threads of the query, also if there is nothing to do for them. This is only about tables and steps for
// which a row costs about the same everywhere. What a join, a window, a function that goes row by row, or a list costs
// is not known here. Such a query keeps the threads that it has by `RowLimits`.
class UnionThreads {
 public:
  struct Work {
    uint64_t rows, texts;  // and batches with enough text for a thread of their own
    uint64_t busy;     // threads that the largest arm has something for, or a step above that works on the rows of all arms
    uint64_t work;     // rows that all steps read, and their texts as so many rows
    uint64_t changes;  // from one arm to the next
    // With c threads, a query takes work / c for the rows and changes * c * kRowsPerWake for the changes. That is least
    // where both are equal.
    uint64_t Threads() const {
      const auto fastest = std::sqrt(static_cast<double>(work) / static_cast<double>(changes) / kRowsPerWake);
      return std::max<uint64_t>(1, fastest < static_cast<double>(busy) ? static_cast<uint64_t>(fastest) : busy);
    }
  };
  // Nothing if there is anything whose cost is not known.
  std::optional<Work> Of(const Input& input, const BoundPlan& plan) {
    CheckStack();
    if (!parts_left_) return {};
    --parts_left_;
    if (input.set_op && CanStopEarly(plan)) return {};
    Work out{};
    if (input.table) {
      const auto bytes = TextBytes(*input.table);
      if (!bytes) return {};
      const auto rows = input.table->num_rows();
      out = {rows, std::min<uint64_t>(input.table->batches().size(), *bytes / kTextPerContext), 0, rows + *bytes / 100, 0};
      out.busy = Busy(out);
    } else if (input.set_op) {
      const auto left = Of(*input.set_op->left.input, *input.set_op->left.plan);
      if (!left) return {};
      const auto right = Of(*input.set_op->right.input, *input.set_op->right.plan);
      if (!right) return {};
      out = {Plus(left->rows, right->rows), Plus(left->texts, right->texts), std::max(left->busy, right->busy),
             Plus(left->work, right->work), Plus(Plus(left->changes, right->changes), 1)};
      if (input.set_op->kind != SetKind::UnionAll) out.busy = std::max(out.busy, Busy(out));
    } else {
      return {};
    }
    if (IsIdentityProjection(plan, input.schema)) return out;
    out.busy = std::max(out.busy, Busy(out));
    std::vector<const BoundPlan*> stages;
    for (auto stage = &plan; stage; stage = stage->upstream.get()) stages.push_back(stage);
    for (const auto* stage : std::views::reverse(stages)) {
      if (stage->ExtendsRows()) return {};
      size_t parts = 0;
      for (const auto* exprs : {&stage->values, &stage->predicates, &stage->keys})
        for (const auto& e : *exprs) if (!IsPlain(*e, parts)) return {};
      out.work = Plus(out.work, Times(out.rows, 1 + parts / 16));
      if (stage->single_row || (stage->aggregate && stage->keys.empty())) out.rows = 1;
      if (stage->row_limit) out.rows = std::min(out.rows, *stage->row_limit);
    }
    return out;
  }

 private:
  // A limit without a sort or a grouping below it can end the query before the later arms run.
  static bool CanStopEarly(const BoundPlan& plan) {
    bool early = false;  // as the lowest step that decides it says
    for (auto stage = &plan; stage; stage = stage->upstream.get()) {
      if (stage->aggregate || !stage->order.empty()) early = false;
      else if (stage->row_limit) early = true;
    }
    return early;
  }
  static uint64_t Busy(const Work& work) {
    constexpr uint64_t kPiece = 4096;  // which one thread takes at a time
    return std::max(work.rows / kPiece + (work.rows % kPiece != 0), work.texts);
  }
  bool IsPlain(const BoundExpr& e, size_t& parts) {
    CheckStack();
    if (!exprs_left_) return false;
    --exprs_left_;
    ++parts;
    switch (e.op) {
      case Op::Sum: case Op::Count: case Op::CountRows: case Op::Avg: case Op::Min: case Op::Max:
      case Op::BitAnd: case Op::BitOr: case Op::BitXor: break;
      default: if (!RunsInBlocks(e.op)) return false;
    }
    const auto plain = [&](const auto& part) { return !part || IsPlain(*part, parts); };
    return plain(e.left) && plain(e.right) && plain(e.otherwise) && std::ranges::all_of(e.fields, plain);
  }
  // Nothing for a table with lists, structs or maps, or with very many batches.
  std::optional<uint64_t> TextBytes(const Table& table) {
    const auto& fields = table.schema().fields;
    uint64_t bytes = 0;
    for (size_t i = 0; i < fields.size(); ++i) {
      if (fields[i].type.is_nested()) return {};
      if (!fields[i].type.has_byte_offsets()) continue;
      for (const auto& batch : table.batches()) {
        if (!batches_left_) return {};
        --batches_left_;
        if (!batch.num_rows()) continue;
        const auto& column = Columns(batch)[i];
        bytes += StringOffset(column, column.offset + batch.num_rows()) - StringOffset(column, column.offset);
      }
    }
    return bytes;
  }
  // Counting must not take longer than the threads save.
  size_t parts_left_ = 4096, exprs_left_ = 4096, batches_left_ = 4096;
};

// Whether nobody has to look at the rows of a column to hand it on. The offsets in a table were checked when it was made.
bool IsReady(const Field& field, bool in_table) {
  if (!in_table && (field.type.has_byte_offsets() || field.type.is_nested())) return false;
  // Around and inside of nested columns, nulls that must not be there are looked for row by row.
  return !field.type.is_nested() || (field.nullable && std::ranges::all_of(field.type.fields(), [&](const Field& inner) {
    return inner.nullable && IsReady(inner, in_table);
  }));
}

// Whether a query only hands on columns of a table or a stream, without a look at any row. Then a step takes a few
// microseconds, however many rows it has, and to wake a second thread for the next one takes longer.
bool HasNoWorkForRows(const Input& input, const BoundPlan& plan) {
  if (!input.table && !input.HasSource() && !input.open) return false;
  for (auto stage = &plan; stage; stage = stage->upstream.get())
    if (!PassesOn(*stage)) return false;
  // A stream is checked as a whole, also the columns that the query leaves out.
  return std::ranges::all_of((input.table ? plan.schema : input.schema).fields, [&](const Field& field) {
    return IsReady(field, input.table.has_value());
  });
}
}  // namespace

std::size_t InputContexts(const QueryData& data, const ExecutionOptions& options, bool collect) {
  auto contexts = options.max_contexts.value_or(RuntimeAccess::CpuCapacity(data.binding));
  if (!contexts) throw EngineError(ErrorCode::Invalid, "max_contexts must be positive");
  // Tests want contexts that race, also those that find nothing to do.
  const bool in_tests = RowsPerContext() != kRowsPerContext;
  // If the rows go to a caller or a file, one thread can have the next batch ready while the other waits.
  if (!in_tests && HasNoWorkForRows(*data.input, *data.plan)) contexts = std::min<std::size_t>(contexts, collect ? 1 : 2);
  if (contexts == 1) return contexts;
  const auto enough = [&](uint64_t rows, uint64_t rows_per_context) {
    return std::min<uint64_t>(contexts, std::max<uint64_t>(1, rows / rows_per_context + (rows % rows_per_context != 0)));
  };
  if (data.input->table) {
    const auto rows = MostRows(*data.plan, *data.input->table);
    return rows ? enough(*rows, RowsPerContext()) : contexts;
  }
  if (const auto limits = RowLimits(contexts).Of(*data.input, *data.plan)) {
    const uint64_t all = contexts, rows_per_context = RowsPerContext();
    if (!in_tests) contexts = std::min<uint64_t>(contexts, std::max<uint64_t>(1, limits->pieces));
    const auto busy = std::max<uint64_t>(enough(limits->most, rows_per_context), std::min<uint64_t>(all, limits->texts));
    if (in_tests || busy == 1) return busy;
    const auto arms = UnionThreads().Of(*data.input, *data.plan);
    return arms && arms->changes ? std::min(busy, arms->Threads()) : busy;
  }
  return contexts;
}

std::atomic<uint64_t>& RowsPerContext() {
  static std::atomic<uint64_t> rows = kRowsPerContext;
  return rows;
}
std::atomic<uint64_t>& HeapsBytes() {
  static std::atomic<uint64_t> bytes = 16 << 20;
  return bytes;
}

// How many rows a query gives at most, or nothing if that is not certain. A plan can read one part many times, so this looks at no more
// than `parts` parts.
std::optional<uint64_t> MostResultRows(const Input& input, const BoundPlan& plan, size_t& parts) {
  CheckStack();
  if (!parts) return {};
  --parts;
  std::optional<uint64_t> rows;
  // Of a side, or as many as there can be if nobody knows. One side alone can be enough to say how many come.
  const auto side = [&](const auto& child) { return MostResultRows(*child.input, *child.plan, parts).value_or(UINT64_MAX); };
  if (input.table) rows = input.table->num_rows();
  else if (input.scan) rows = input.scan->EstimatedRows();
  else if (input.set_op) {
    const auto kind = input.set_op->kind;
    const auto left = side(input.set_op->left), right = side(input.set_op->right);
    rows = kind == SetKind::UnionAll ? Plus(left, right) : kind == SetKind::Except || kind == SetKind::ExceptAll ? left : std::min(left, right);
  }
  else if (input.join) rows = RowLimits::Join(*input.join, {.rows = side(input.join->left)}, {.rows = side(input.join->right)}).rows;
  if (rows == UINT64_MAX) rows.reset();
  std::vector<const BoundPlan*> steps;
  for (auto step = &plan; step; step = step->upstream.get()) steps.push_back(step);
  for (const auto* step : std::views::reverse(steps)) {
    if (step->unnest) rows.reset();
    // Without keys it is one row, also over none.
    if (step->single_row || (step->aggregate && step->keys.empty()) || (step->host_groups && !step->host_groups->has_keys)) rows = 1;
    if (rows) *rows -= std::min(*rows, step->row_offset);
    if (step->row_limit) rows = std::min(rows.value_or(UINT64_MAX), *step->row_limit);
  }
  return rows;
}

// `usual` is what the input asks for, and `all` is more if the application reads files of the query. The scan decides
// whether the others get anything to do.
// `seconds` is the estimated work, if that is why there are no more.
struct Contexts {
  std::size_t usual, all;
  std::optional<double> seconds = {};
};
// What a sink does with the rows is not in the estimate. It has contexts of its own for that.
Contexts QueryContexts(const QueryData& data, const ExecutionOptions& options, bool collect) {
  auto usual = InputContexts(data, options, collect);
  std::optional<double> seconds;
  const bool may_choose = !options.max_contexts && RowsPerContext() == kRowsPerContext;
  if (may_choose) usual = ThreadsWithRoom(data, usual, RuntimeAccess::MemoryLimit(data.binding, options.memory_limit));
  const bool can_take_fewer = usual > kFewestThreads && may_choose;
  // To count them takes up to some milliseconds on a large machine, once in a process.
  if (const auto cores = can_take_fewer ? PhysicalCores() : 0; cores > kFewestThreads) {
    const auto work = EstimateWork(data, EnoughWork(std::min(usual, cores)));
    const auto worth = WorthThreads(work, usual, cores);
    if (work && worth < std::min(usual, cores)) seconds = work->seconds;
    usual = worth;
  }
  if (!host_files_seen.load(std::memory_order_relaxed)) return {usual, usual, seconds};
  // A context that waits for the application holds no thread. With one for each thread, a slow store would mostly
  // have nothing to do. But each needs memory for what it decodes and for its part of the result.
  constexpr uint64_t kMostReads = 32, kContextBytes = 32 << 20;
  const auto most = std::min(kMostReads, RuntimeAccess::MemoryLimit(data.binding, options.memory_limit) / kContextBytes);
  if (options.max_contexts || usual >= most) return {usual, usual, seconds};
  const auto reads = HostReads(data, most);
  if (reads <= usual) return {usual, usual, seconds};
  // Each read that waits keeps a thread waiting. With many queries, the store and the CPU have enough to do anyway.
  constexpr std::size_t kMostWaiting = 256;
  return {usual, std::max(usual, std::min(reads, kMostWaiting / (RuntimeAccess::Queries(data.binding) + 1)))};
}

// How much memory a query may ask for once its limit is not enough. Others can wait for the memory that it takes, and it must not wait
// for them. So not one that runs code of the application, which can start another query. The caller of a `stream` may never take
// the last rows, but gives back what it does not use, see RuntimeState::AdmitLocked(). It can still use all of it. So it gets a little
// less, and a second and a third one find their quarters beside it, and some room for what callers hold.
uint64_t MostMemory(const QueryData& data, const ExecutionOptions& options, bool stream = false) {
  const auto most = RuntimeAccess::MostMemory(data.binding, options.memory_limit);
  if (!most || CallsApplication(data)) return 0;
  return stream ? most / kMostSixteenths * (kMostSixteenths - 1) : most;
}

std::unique_ptr<StreamData> StartExecution(const std::shared_ptr<const QueryData>& source, const ExecutionOptions& options,
                                           bool collect, std::function<void()> on_stop = {}, bool stored = false) {
  const auto& data = *source;
  RuntimeAccess::CheckProcess(data.binding);
  const auto counts = QueryContexts(data, options, collect);
  const auto contexts = counts.all;
  auto execution = std::make_unique<StreamData>();
  execution->runtime = data.binding.runtime;
  execution->output = std::make_shared<OutputState>();
  if (stored) execution->output->stored = std::make_shared<StoredNumbers>();
  if (!collect) {
    execution->schema = data.plan->schema;
    execution->output->may_stop = OutputState::kCaller;
  }
  if (options.profile) execution->StartProfile(data.binding, contexts, counts.seconds);
  auto output = execution->output;
  const auto limit = RuntimeAccess::MemoryLimit(data.binding, options.memory_limit);
  auto pipeline = PrepareQuery(data, output, collect, contexts, limit);
  // A profile shows one run, so a query with one waits for all of its memory. And rows for a stored table have a second output.
  std::shared_ptr<SmallStart> small;
  if (!stored && !options.profile && !CallsApplication(data, true)) {
    small = std::make_shared<SmallStart>(source, output, collect, contexts, limit);
    execution->source = source;
  }
  auto cancel = [output, small, sources = std::move(pipeline.cancel_sources), on_stop = std::move(on_stop)] {
    output->Fail();
    if (on_stop) on_stop();
    if (small) small->RequestCancel();
    if (sources) sources();
  };
  execution->query = RuntimeAccess::Start(data.binding, std::move(pipeline.invoke),
      options.memory_limit, std::move(cancel), contexts, pipeline.reservation, pipeline.serial_start, execution->profiler,
      counts.usual, &execution->output->complete, MostMemory(data, options, !collect), !collect, options.tag, true, options.cancel, small);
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
Query Session::FromSource(std::shared_ptr<PollBatchSource> source) const {
  if (!source) throw EngineError(ErrorCode::Invalid, "missing poll batch source");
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
  detail::CheckRepeats(std::span(&predicate, 1));
  return Query(detail::QueryData::Derive(data_, [predicate = std::move(predicate)](const auto& plan) {
    return detail::BindFilter(plan, predicate);
  }));
}
Query detail::QueryAccess::Filter(const Query& query, std::vector<Expr> predicates) {
  return Query(QueryData::Derive(query.data_, [predicates = std::move(predicates)](const auto& plan) { return BindFilter(plan, predicates); }));
}
Query Query::Select(std::vector<Expr> expressions) const {
  detail::CheckRepeats(expressions);
  return Query(detail::QueryData::Derive(data_, [expressions = std::move(expressions)](const auto& plan) {
    return detail::BindSelect(plan, expressions);
  }));
}
Query Query::Distinct() const {
  return Query(detail::QueryData::Derive(data_, detail::BindDistinct));
}
Query Query::GroupBy(std::vector<Expr> keys, std::vector<Expr> aggregates) const {
  detail::CheckRepeats({keys, aggregates});
  return detail::QueryAccess::GroupBy(*this, std::move(keys), std::move(aggregates), std::nullopt);
}
namespace {
std::shared_ptr<const detail::QueryData> Joined(const std::shared_ptr<const detail::QueryData>& left, const std::shared_ptr<const detail::QueryData>& right,
                                                const std::function<std::shared_ptr<const detail::JoinPlan>(detail::JoinChild, detail::JoinChild)>& bind) {
  if (left->binding.session != right->binding.session)
    throw EngineError(ErrorCode::Invalid, "join inputs must belong to the same session");
  auto join = bind({left->input, left->plan}, {right->input, right->plan});
  auto input = std::make_shared<detail::Input>(join->schema, join);
  auto plan = std::make_shared<detail::BoundPlan>(detail::BindInput(join->schema));
  return std::make_shared<detail::QueryData>(left->binding, std::move(input), std::move(plan), left, right);
}

// Inside of a join by keys that both sides share, those of `right` have names that no other column has or gets.
std::vector<std::string> PrivateNames(size_t keys, const std::vector<Field>& left, const std::vector<Field>& right, const std::string& suffix) {
  std::string prefix = "key";
  const auto taken = [&](const Field& field) { return field.name.starts_with(prefix) || (field.name + suffix).starts_with(prefix); };
  while (std::ranges::any_of(left, taken) || std::ranges::any_of(right, taken)) prefix += '_';
  std::vector<std::string> names;
  for (size_t i = 0; i < keys; ++i) names.push_back(prefix + std::to_string(i));
  return names;
}

// The columns of such a join, with each key once in its place among those of the left side.
std::vector<Expr> SharedOnce(const Schema& joined, const Schema& left, const std::vector<std::string>& keys, const std::vector<std::string>& right_names, JoinType type) {
  std::vector<Expr> result;
  for (size_t i = 0; i < joined.fields.size(); ++i) {
    const auto& name = joined.fields[i].name;
    if (i >= left.fields.size()) {
      if (std::ranges::find(right_names, name) == right_names.end()) result.push_back(Col(name));
      continue;
    }
    const auto key = static_cast<size_t>(std::ranges::find(keys, name) - keys.begin());
    if (key == keys.size() || (type != JoinType::Right && type != JoinType::Full)) result.push_back(Col(name));
    else if (type == JoinType::Right) result.push_back(Col(right_names[key]).Alias(name));
    else result.push_back(Coalesce({Col(name), Col(right_names[key])}).Alias(name));
  }
  return result;
}
}  // namespace

Query Query::Join(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                  JoinType type, std::optional<Expr> residual_filter, std::string right_suffix) const {
  detail::CheckRepeats(detail::ListOf(residual_filter));
  return Query(Joined(data_, right.data_, [&](detail::JoinChild a, detail::JoinChild b) {
    return detail::BindJoin(std::move(a), std::move(b), left_keys, right_keys, type, residual_filter, right_suffix);
  }));
}
Query Query::JoinUsing(Query right, std::vector<std::string> keys, JoinType type, std::optional<Expr> residual_filter,
                       std::string right_suffix) const {
  // The others have the columns of one side, or no keys.
  if (keys.empty() || (type != JoinType::Inner && type != JoinType::Left && type != JoinType::Right && type != JoinType::Full))
    return Join(std::move(right), keys, keys, type, std::move(residual_filter), std::move(right_suffix));
  detail::CheckRepeats(detail::ListOf(residual_filter));
  const auto names = PrivateNames(keys.size(), schema().fields, right.schema().fields, right_suffix);
  const Query joined(Joined(data_, right.data_, [&](detail::JoinChild a, detail::JoinChild b) {
    return detail::BindJoin(std::move(a), std::move(b), keys, keys, type, residual_filter, right_suffix, names);
  }));
  return joined.Select(SharedOnce(joined.schema(), schema(), keys, names, type));
}
Query Query::AsofJoin(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                      std::string left_time, std::string right_time, AsofOptions options) const {
  return Query(Joined(data_, right.data_, [&](detail::JoinChild a, detail::JoinChild b) {
    return detail::BindAsofJoin(std::move(a), std::move(b), std::move(left_keys), std::move(right_keys), left_time, right_time, options);
  }));
}
Query Query::AsofJoinUsing(Query right, std::vector<std::string> keys, const std::string& left_time, const std::string& right_time,
                           AsofOptions options) const {
  if (keys.empty()) return AsofJoin(std::move(right), {}, {}, left_time, right_time, std::move(options));
  const auto names = PrivateNames(keys.size(), schema().fields, right.schema().fields, options.right_suffix);
  const Query joined(Joined(data_, right.data_, [&](detail::JoinChild a, detail::JoinChild b) {
    return detail::BindAsofJoin(std::move(a), std::move(b), keys, keys, left_time, right_time, options, names);
  }));
  return joined.Select(SharedOnce(joined.schema(), schema(), keys, names, JoinType::Left));
}
namespace {
// For an operator that adds a column for each function: its functions can stand inside of other expressions. `add` adds each different
// one once, and a projection makes the values. A column outside of all functions has to be one of `query`, and not one that `add` makes.
// `unknown` is called with the name of any other.
Query Compose(const Query& query, const std::vector<Expr>& expressions, bool (*is_function)(detail::Op), const char* unnamed,
              const std::function<void(const std::string&)>& unknown, const std::function<Query(std::vector<Expr>)>& add) {
  if (std::ranges::any_of(expressions, [](const Expr& e) { return detail::ExprAccess::Get(e).op != detail::Op::Alias; }))
    throw EngineError(ErrorCode::Invalid, unnamed);
  const auto& own = query.schema().fields;
  const auto taken = [&](const std::string& prefix) { return std::ranges::any_of(own, [&](const Field& f) { return f.name.starts_with(prefix); }); };
  auto parts = detail::SplitReductions(expressions, own.size(), is_function, taken, [&](const detail::ExprNode& column) {
    if (std::ranges::find(own, column.name, &Field::name) == own.end()) unknown(column.name);
  });
  std::vector<Expr> outputs;
  for (size_t i = 0; i < own.size(); ++i) outputs.push_back(detail::ExprAccess::ColumnAt(i));
  std::ranges::move(parts.values, std::back_inserter(outputs));
  return add(std::move(parts.reductions)).Select(std::move(outputs));
}
}  // namespace
Query Query::WindowJoin(Query right, std::vector<std::string> left_keys, std::vector<std::string> right_keys,
                        std::string left_time, std::string right_time, std::vector<Expr> aggregates, TimeRange range) const {
  detail::CheckRepeats({aggregates, detail::ListOf(range.start.offset), detail::ListOf(range.end.offset)});
  return detail::QueryAccess::WindowJoin(*this, right, std::move(left_keys), std::move(right_keys), std::move(left_time), std::move(right_time), std::move(aggregates), std::move(range));
}
Query detail::QueryAccess::WindowJoin(const Query& left, const Query& right, std::vector<std::string> left_keys, std::vector<std::string> right_keys, std::string left_time,
                                      std::string right_time, std::vector<Expr> aggregates, TimeRange range, std::optional<FrameBound> held_until) {
  if (left.data_->binding.session != right.data_->binding.session)
    throw EngineError(ErrorCode::Invalid, "join inputs must belong to the same session");
  if (detail::ComposesReductions(aggregates, detail::ReadsRange))
    return Compose(left, aggregates, detail::ReadsRange, "the aggregates of a window join require an alias", [](const std::string& name) {
      throw EngineError(ErrorCode::Invalid, "'" + name + "' is no column of the left rows. A value of the other side has to stand inside of an aggregate");
    }, [&](std::vector<Expr> parts) {
      return WindowJoin(left, right, std::move(left_keys), std::move(right_keys), std::move(left_time), std::move(right_time), std::move(parts), std::move(range), std::move(held_until));
    });
  const auto has = [](const Query& side, const std::string& name) {
    const auto& fields = side.schema().fields;
    return std::ranges::find(fields, name, &Field::name) != fields.end();
  };
  const auto need_right = [&](const auto& self, const detail::ExprNode& node) -> void {
    detail::CheckStack();
    detail::ChargePlanWork();
    if (node.op == detail::Op::Column && !node.name.empty() && !has(right, node.name) && has(left, node.name))
      throw EngineError(ErrorCode::Invalid, "'" + node.name + "' is a column of the left rows, and an aggregate of a window join reads those of the other side. It can stand outside, as in bid.avg() - " +
                                                node.name + ". For a value of both sides inside of an aggregate, join the two with a condition on the time and group the pairs");
    for (const auto* child : {node.left.get(), node.right.get(), node.otherwise.get()})
      if (child) self(self, *child);
    for (const auto& field : node.fields) self(self, *field.second);
  };
  for (const auto& aggregate : aggregates)
    if (const auto& node = detail::ExprAccess::Get(aggregate); detail::Contains(node, detail::ReadsRange)) need_right(need_right, node);
  // A start or an end that is a time of the left row is a column of it. If the program calculates it, it becomes one for this step.
  std::optional<std::string> moments[2];
  std::vector<Expr> calculated;
  for (const size_t i : {0, 1}) {
    auto& bound = i ? range.end : range.start;
    if (!detail::IsMoment(bound)) continue;
    const auto& node = detail::ExprAccess::Get(*bound.offset);
    if (node.op == detail::Op::Column && !node.name.empty()) {
      moments[i] = node.name;
      continue;
    }
    std::string name = i ? "end of the range" : "start of the range";
    const auto taken = [&] {
      return std::ranges::find(left.schema().fields, name, &Field::name) != left.schema().fields.end() ||
             std::ranges::any_of(aggregates, [&](const Expr& e) { return detail::ExprAccess::Get(e).name == name; });
    };
    while (taken()) name += '_';
    calculated.push_back(std::exchange(bound.offset, Col(name))->Alias(name));
  }
  if (!calculated.empty()) {
    std::vector<Expr> columns, outputs;
    const auto own = left.schema().fields.size(), more = calculated.size();
    for (size_t i = 0; i < own; ++i) columns.push_back(detail::ExprAccess::ColumnAt(i));
    outputs = columns;
    for (size_t i = 0; i < aggregates.size(); ++i) outputs.push_back(detail::ExprAccess::ColumnAt(own + more + i));
    std::ranges::move(calculated, std::back_inserter(columns));
    return WindowJoin(left.Select(std::move(columns)), right, std::move(left_keys), std::move(right_keys), std::move(left_time), std::move(right_time),
                      std::move(aggregates), std::move(range), std::move(held_until)).Select(std::move(outputs));
  }
  // A step of its own, because the planner may bind the right input again on rows that it shares.
  auto inputs = detail::BindRangeInputs(*right.data_->plan, right_keys, right_time, aggregates, range, held_until);
  const auto read = detail::QueryData::Derive(right.data_, [=](const detail::BoundPlan& plan) {
    return detail::BindRangeInputs(plan, right_keys, right_time, aggregates, range, held_until).plan;
  });
  // The results come after the columns of the left rows. The join finds the least or greatest of nested values by keys.
  detail::NestedKeys nested(left.data_->plan->schema.fields.size());
  nested.insert(nested.end(), inputs.nested.begin(), inputs.nested.end());
  auto join = detail::BindWindowJoin({left.data_->input, left.data_->plan}, {read->input, read->plan}, std::move(left_keys),
                                     std::move(left_time), moments[0], moments[1], std::move(inputs));
  auto input = std::make_shared<detail::Input>(join->schema, join);
  auto plan = std::make_shared<detail::BoundPlan>(detail::BindInput(join->schema));
  if (std::ranges::any_of(nested, [](const auto& type) { return type.has_value(); })) *plan = detail::BindNestedValues(*plan, nested);
  return Query(std::make_shared<detail::QueryData>(left.data_->binding, std::move(input), std::move(plan), left.data_, read));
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
  // It is bound again if the rows of a shared part take the place of its input, and nobody says a place then.
  return Query(detail::QueryData::Derive(query.data_, [place = current_place](const auto& plan) {
    const PlaceScope here(place);
    return BindSingleRow(plan);
  }));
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
Query detail::QueryAccess::WithSeen(const Query& query, std::pair<uint32_t, uint32_t> seen) {
  const auto& data = *query.data_;
  const auto note = [&](const auto& self, const BoundPlan& plan) -> std::shared_ptr<const BoundPlan> {
    CheckStack();
    auto copy = std::make_shared<BoundPlan>(plan);
    if (plan.upstream) copy->upstream = self(self, *plan.upstream);
    else copy->seen = seen;
    return copy;
  };
  auto copy = std::make_shared<QueryData>(data);
  copy->plan = note(note, *data.plan);
  return Query(std::move(copy));
}
Query detail::QueryAccess::WithSchema(const Query& query, Schema schema) {
  return Query(QueryData::Derive(query.data_, [schema = std::move(schema)](const auto& plan) {
    auto out = BindInput(plan.schema);
    out.schema = schema;
    out.upstream = std::make_shared<BoundPlan>(plan);
    return out;
  }));
}
namespace {
// The column of the input that this one of the query is, if nothing between them changes its values.
std::optional<size_t> ColumnOfInput(const detail::BoundPlan& last, std::string_view column) {
  const auto* stage = &last;
  const auto field = std::ranges::find(stage->schema.fields, column, &Field::name);
  if (field == stage->schema.fields.end()) return {};
  for (size_t at = field - stage->schema.fields.begin();; stage = stage->upstream.get()) {
    // Each stage that only drops, sorts or renames leaves the values as they are.
    if (stage->aggregate || stage->ExtendsRows() || stage->single_row || at >= stage->values.size() || stage->values[at]->op != detail::Op::Column) return {};
    at = stage->values[at]->column;
    if (!stage->upstream) return at;
  }
}
}  // namespace
bool detail::QueryAccess::HasNoNulls(const Query& query, std::string_view column) {
  const auto& fields = query.schema().fields;
  if (const auto field = std::ranges::find(fields, column, &Field::name); field != fields.end() && !field->nullable) return true;
  const auto at = ColumnOfInput(*query.data_->plan, column);
  if (!at) return false;
  const auto& input = *query.data_->input;
  if (input.scan) return *at < input.schema.fields.size() && input.scan->HasNoNulls(*at);
  return input.table && std::ranges::all_of(input.table->batches(), [&](const auto& batch) { return !Columns(batch)[*at].validity.size(); });
}
detail::NoValues detail::QueryAccess::HasNoValues(const Query& query, std::string_view column) {
  const auto at = ColumnOfInput(*query.data_->plan, column);
  const auto& input = *query.data_->input;
  if (!at || (!input.scan && !input.table) || *at >= input.schema.fields.size()) return NoValues::Unknown;
  if (input.scan) return input.scan->HasNoValues(*at);
  for (const auto& batch : input.table->batches()) {
    const auto& values = Columns(batch)[*at];
    for (uint64_t row = 0; row < batch.num_rows(); ++row)
      if (!values.validity.size() || bits::GetBit(reinterpret_cast<const uint8_t*>(values.validity.data()), values.offset + row)) return NoValues::Unknown;
  }
  return NoValues::InRows;
}
Query detail::QueryAccess::ReadWhole(const Query& query) {
  if (query.data_->read_whole) return query;
  auto data = std::make_shared<QueryData>(*query.data_);
  data->read_whole = true;
  return Query(std::move(data));
}
Query detail::QueryAccess::WithUnread(const Query& query, std::shared_ptr<const UnreadColumns> unread) {
  if (!unread) return query;
  auto data = std::make_shared<QueryData>(*query.data_);
  data->unread = std::move(unread);
  return Query(std::move(data));
}
std::shared_ptr<const detail::UnreadColumns> detail::QueryAccess::UnreadOf(const Query& query) { return query.data_->unread; }

Query detail::QueryAccess::WithJoin(const Query& query, const std::function<void(JoinPlan&)>& change) {
  auto join = std::make_shared<JoinPlan>(*query.data_->input->join);
  change(*join);
  auto data = std::make_shared<QueryData>(*query.data_);
  data->input = std::make_shared<Input>(join->schema, join);
  return Query(std::move(data));
}
Query detail::QueryAccess::KeepOrder(const Query& query) {
  if (!query.data_->input->join) throw EngineError(ErrorCode::Internal, "only a join keeps an order");
  return WithJoin(query, [](JoinPlan& join) { join.keeps_order = true; });
}
Query detail::QueryAccess::OnePartner(const Query& query, std::string message) {
  const auto* join = query.data_->input->join.get();
  if (!join || join->filter || join->asof || (join->type != JoinType::Inner && join->type != JoinType::Left))
    throw EngineError(ErrorCode::Internal, "only an inner or a left join without a filter looks for a second partner");
  return WithJoin(query, [&](JoinPlan& plan) { plan.one_partner = {std::move(message), current_place}; });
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
    if (field.type != fields[i].type && field.name != fields[i].name)
      throw EngineError(ErrorCode::Invalid, "set operation column type mismatch at column " + std::to_string(i + 1) + ": '" + field.name + "' is " +
          field.type.ToString() + " in the first query, and '" + fields[i].name + "' is " + fields[i].type.ToString() +
          " in the second. Columns go together by their place, not by their name. Select them in the same order, or cast one of them");
    if (field.type != fields[i].type)
      throw EngineError(ErrorCode::Invalid, "set operation column type mismatch at " + field.name + ": " + field.type.ToString() +
          " in the first query, and " + fields[i].type.ToString() + " in the second. Cast one of them");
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
Query Query::FillGaps(std::string time, std::vector<std::string> series, FrameBound every, GapOptions options) const {
  return Query(detail::QueryData::Derive(data_, [time = std::move(time), series = std::move(series), every = std::move(every),
                                                 options = std::move(options)](const auto& plan) {
    return detail::BindFillGaps(plan, time, series, every, options);
  }));
}
Query Query::Window(std::vector<std::string> partition_by, std::vector<SortKey> order_by,
                    std::vector<Expr> expressions, WindowFrame frame) const {
  detail::CheckRepeats(expressions);
  if (detail::ComposesReductions(expressions, detail::IsWindowFunction))
    return Compose(*this, expressions, detail::IsWindowFunction, "window outputs require an alias",
                   [&](const std::string& name) { detail::ThrowUnknown("unknown field: ", schema().fields, name); },
                   [&](std::vector<Expr> parts) { return Window(std::move(partition_by), std::move(order_by), std::move(parts), std::move(frame)); });
  return Query(detail::QueryData::Derive(data_, [partitions = std::move(partition_by),
      order = std::move(order_by), values = std::move(expressions), frame = std::move(frame)](const auto& plan) {
    return detail::BindWindow(plan, partitions, order, values, frame);
  }));
}
Query detail::QueryAccess::GroupBy(const Query& query, std::vector<Expr> keys, std::vector<Expr> aggregates, std::optional<bool> many) {
  return Query(QueryData::Derive(query.data_, [rows = query.data_, keys = std::move(keys), aggregates = std::move(aggregates), many](const auto& plan) {
    auto out = BindGroupBy(plan, keys, aggregates);
    // A projection may compute the results from the groups.
    const auto& groups = out.aggregate || !out.upstream ? out : *out.upstream;
    if (many == false || !groups.aggregate || groups.values.size() < 2 ||
        std::ranges::none_of(groups.values, [](const auto& value) { return value->op == Op::CountDistinct; })) return out;
    const auto mark = [&](BoundPlan& stage) {
      // Statistics can be wrong, and then two steps take more memory than one. So the query has to be able to write to disk.
      stage.many_groups = many.value_or(false) && RuntimeAccess::Ledger(rows->binding)->spill;
      stage.look = MakeGroupLook(rows, keys);
    };
    if (&groups == &out) {
      mark(out);
    } else {
      auto copy = std::make_shared<BoundPlan>(groups);
      mark(*copy);
      out.upstream = std::move(copy);
    }
    return out;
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
Query detail::QueryAccess::Unnest(const Query& query, std::vector<std::string> columns, bool keep_empty, std::string position) {
  return Query(QueryData::Derive(query.data_, [columns = std::move(columns), keep_empty, position = std::move(position)](const auto& plan) {
    return BindUnnest(plan, columns, keep_empty, position);
  }));
}
Query Query::Sort(std::vector<SortKey> keys) const {
  return Query(detail::QueryData::Derive(data_, [keys = std::move(keys)](const auto& plan) {
    return detail::BindSort(plan, keys);
  }));
}
const Schema& Query::schema() const& noexcept { return data_->plan->schema; }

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
      if (input.join->asof && input.join->asof->aggregates) return "window join";
      if (input.join->asof) return input.join->asof->forward ? "forward as-of join" : "as-of join";
      constexpr std::string_view names[] = {"inner join", "left join", "semi join", "anti join", "cross join",
                                            "right join", "full join", "right semi join", "right anti join"};
      return names[static_cast<unsigned>(input.join->type)];
    }
    if (input.iterate) return input.iterate->distinct ? "recursive union" : "recursive union all";
    return input.table ? "table" : input.scan ? "scan" : input.HasSource() || input.open ? "stream" : "working table";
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
  if (part.input->join && part.input->join->one_partner) text_ += " with one partner";
  const auto conditions = part.input->join ? detail::SortConditions(*part.input->join) : detail::JoinConditions{};
  const bool left = !conditions.left_key.empty(), right = !conditions.right_key.empty();
  if (left || right) text_ += std::string(", partners only for ") + (left && right ? "left and right" : left ? "left" : "right") + " rows that pass a filter";
  const auto number = numbers_.find(part.input);
  const bool known = number != numbers_.end() && number->second;
  if (number != numbers_.end()) {
    if (!known) number->second = ++last_number_;
    text_ += " #" + std::to_string(number->second);
  }
  if (const auto inputs = Inputs(*part.input); !inputs.empty() && !known) {
    text_ += " (";
    Write(inputs[0]);
    if (!conditions.left_filter.empty()) text_ += " -> filter";
    text_ += ", ";
    Write(inputs[1]);
    if (!conditions.right_filter.empty()) text_ += " -> filter";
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
    if (stage.unnest) {
      std::string names;
      for (const auto list : stage.unnest->lists) names += (names.empty() ? "" : ", ") + stage.upstream->schema.fields[list].name;
      if (stage.unnest->gap) text_ += " -> fill gaps of " + stage.upstream->schema.fields[stage.unnest->gap->time].name;
      else text_ += " -> unnest " + names;
      continue;
    }
    if (stage.host_groups) {
      text_ += " -> group by host [";
      for (std::size_t i = 0; i < stage.schema.fields.size(); ++i) text_ += (i ? ", " : "") + stage.schema.fields[i].name;
      text_ += "]";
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
    if (const auto [rows, passed] = stage.seen; rows) text_ += " (" + std::to_string(passed) + " of " + std::to_string(rows) + " rows that the planner has seen passed)";
    if (detail::AlwaysInTwoSteps(stage) && !detail::DistinctInTwoSteps(stage, *part.input).empty()) text_ += " -> group in two steps [";
    else if ((stage.look || stage.many_groups) && !detail::AlwaysInTwoSteps(stage) &&
        (!detail::DistinctInTwoSteps(stage, *part.input).empty() || !detail::GroupingsByArgument(stage, *part.input).empty()))
      text_ += stage.look ? " -> group in one or two steps [" : " -> group in two steps [";
    else text_ += stage.distinct == detail::BoundPlan::Distinct::Rows ? " -> distinct [" :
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

std::string Query::Explain() const { return detail::QueryAccess::Explain(*this, {}); }

std::string detail::QueryAccess::Explain(const Query& query, std::optional<uint64_t> memory_limit) {
  auto text = PlanText().Write(*query.data_);
  const auto limit = RuntimeAccess::MemoryLimit(query.data_->binding, memory_limit);
  const auto size = [](double bytes) { return std::to_string(static_cast<uint64_t>(std::ceil(bytes / (1 << 20)))) + " MiB"; };
  for (const auto& part : PartsNotHeld(*query.data_, limit))
    text += "\ncomputed " + std::to_string(part.times) + " times: a part with about " + std::to_string(static_cast<uint64_t>(part.rows)) +
            " rows. To hold them would take about " + size(part.bytes) + ", and without a spill directory such parts get " +
            size(static_cast<double>(RoomForParts(limit))) + " together, a quarter of the memory limit of " + size(static_cast<double>(limit));
  return text;
}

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
const Schema& ResultStream::schema() const& {
  if (!data_) throw EngineError(ErrorCode::Invalid, "stream was moved");
  return data_->schema;
}
bool ResultStream::WaitFor(std::chrono::milliseconds duration) {
  if (!data_ || data_->closed || data_->eof) return true;
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  const auto deadline = std::chrono::steady_clock::now() + duration;
  auto& output = *data_->output;
  const detail::StreamData::Reading reading(*data_->query);
  data_->AskForRows();
  std::unique_lock lock(output.mutex);
  if (!data_->WaitForOutput(lock, deadline, [&] { return data_->HasAnswer(); })) return false;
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
    detail::StreamData::Reading reading(*data_->query);
    data_->AskForRows();
    {
      std::unique_lock lock(output.mutex);
      data_->WaitForOutput(lock, {}, [&] { return data_->HasAnswer(); });
      if (!output.failed && output.batch) {
        data_->query->TransferOutput(*output.batch);
        result = output.TakeBatch();
        // A longer queue is filled again when half of it is free.
        if (output.max_buffered > 1)
          wake = output.Count() <= output.max_buffered / 2 && std::exchange(output.producer_blocked, false);
      }
    }
    reading.took = result.has_value();
    if (result) {
      data_->query->CallerGotRows();
      if (wake) data_->query->WakeBusy(true);
      if (std::exchange(data_->took_one, true)) data_->query->WantMore();
    } else {
      data_->query->Wait();
      data_->eof = true;
      data_->source.reset();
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
uint64_t ResultStream::execution_id() const noexcept {
  return (data_ && data_->query) ? data_->query->execution_id() : 0;
}
std::shared_ptr<detail::ProfileCompletion> detail::QueryAccess::Completion(const ResultStream& stream) {
  return stream.data_ ? stream.data_->completion : nullptr;
}
void ResultStream::Close() { if (data_) data_->Close(); }
}  // namespace quixote

namespace quixote::detail {
Collection QueryAccess::StartCollect(const Query& query, const ExecutionOptions& options, bool stored) {
  RuntimeAccess::CheckExternal(query.data_->binding);
  return Collection(StartExecution(query.data_, options, true, {}, stored));
}
ResultStream QueryAccess::StartStream(const Query& query, const ExecutionOptions& options, std::function<void()> on_stop) {
  return ResultStream(StartExecution(query.data_, options, false, std::move(on_stop)));
}
void QueryAccess::End(ResultStream& stream) {
  struct NoMoreRows {};
  auto& data = *stream.data_;
  if (data.closed || data.eof) return;
  data.query->Fail(std::make_exception_ptr(NoMoreRows{}));
  try { data.query->Wait(); }
  catch (const NoMoreRows&) {}
  data.closed = true;
  data.FinishProfile();
}
const Schema& QueryAccess::OutputSchema(const Query& query) { return query.data_->plan->schema; }
const QueryData& QueryAccess::Data(const Query& query) { return *query.data_; }
const std::shared_ptr<const QueryData>& QueryAccess::Share(const Query& query) { return query.data_; }
Query QueryAccess::Of(std::shared_ptr<const QueryData> data) { return Query(std::move(data)); }

SinkExecution QueryAccess::StartSink(const Query& query, SinkFactory factory, std::size_t preparations, const ExecutionOptions& options,
                                     SinkOverlap overlap) {
  const auto& data = *query.data_;
  RuntimeAccess::CheckProcess(data.binding);
  const auto counts = QueryContexts(data, options, false);
  const auto producers = counts.all;
  const auto capacity = RuntimeAccess::CpuCapacity(data.binding);
  const auto limit = RuntimeAccess::MemoryLimit(data.binding, options.memory_limit);
  if (overlap.preparation_bytes) {
    auto most = limit / 3 / overlap.preparation_bytes;
    // To wake 128 threads for a file with a few rows takes longer than to write it.
    size_t parts = 4096;
    if (const auto rows = MostResultRows(*data.input, *data.plan, parts); rows && RowsPerContext() == kRowsPerContext)
      most = std::min(most, Times(overlap.parts, std::max<uint64_t>(1, *rows / overlap.part_rows + (*rows % overlap.part_rows != 0))));
    preparations = std::max<uint64_t>(preparations, most);
  }
  preparations = std::min({preparations, capacity, options.max_contexts.value_or(capacity)});
  if (!factory || !preparations || preparations == std::numeric_limits<std::size_t>::max() ||
      producers > std::numeric_limits<std::size_t>::max() - preparations - 1)
    throw EngineError(ErrorCode::Invalid, "invalid query sink or context count");
  auto execution = std::make_unique<StreamData>();
  execution->runtime = data.binding.runtime;
  execution->output = std::make_shared<OutputState>();
  execution->output->internal_sink = true;
  if (options.profile) execution->StartProfile(data.binding, producers, counts.seconds);
  auto output = execution->output;
  output->retained_rows = overlap.retained_rows;
  output->sink_bytes = overlap.preparation_bytes;
  struct LazySink {
    std::mutex mutex;
    std::shared_ptr<QuerySink> value;
    bool cancelled = false;
  };
  auto lazy = std::make_shared<LazySink>();
  auto pipeline = PrepareQuery(data, output, false, producers, limit);
  ProfileSlot* writer = nullptr;
  if (execution->profiler) {
    writer = execution->profiler->Operator(overlap.profile_name, overlap.profile_detail);
    if (output->op) output->op->Parent(writer);
    else output->op_above = writer;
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
       writer, factory = std::move(factory), before_step = std::move(overlap.before_step)](QueryState& state, std::size_t index) {
        if (before_step) before_step(*state.budget());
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
      }, options.memory_limit, std::move(cancel), producers + preparations + 1, {}, false, execution->profiler,
      counts.usual, nullptr, overlap.calls_application ? 0 : MostMemory(data, options), false, options.tag, true, options.cancel);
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
  if (!data_->WaitForOutput(lock, deadline, [&] { return output.failed || output.table.has_value(); })) return false;
  if (!output.failed) return true;
  lock.unlock();
  const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
  return data_->query->WaitFor(std::max(remaining, std::chrono::milliseconds{0}));
}
uint64_t Collection::HandedOver() const { return data_ ? data_->handed_over : 0; }
Table Collection::Finish() {
  if (!data_ || data_->closed || data_->eof) throw EngineError(ErrorCode::Invalid, "collection is closed or consumed");
  (void)data_->query->WaitFor(std::chrono::milliseconds{0});
  std::optional<Table> result;
  try {
    auto& output = *data_->output;
    QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::output_wait_begin, data_->query.get());)
    {
      std::unique_lock lock(output.mutex);
      data_->WaitForOutput(lock, {}, [&] { return output.failed || output.table.has_value(); });
      QUIXOTE_TRACE(task_trace::Record(task_trace::Kind::output_wait_ready, data_->query.get());)
      if (!output.failed) {
        data_->handed_over = output.handed_over + data_->query->TransferOutput(*output.table);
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
  data_->source.reset();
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
