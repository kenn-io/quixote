// SPDX-License-Identifier: MIT
#include "group_look.h"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <memory_resource>
#include <random>
#include <string>
#include <tuple>
#include <utility>

#include "batch.h"
#include "column_pruning.h"
#include "nested_copy.h"
#include "query.h"
#include "round_gate.h"
#include "scan.h"
#include "scan_predicate.h"
#include "shared_subplan.h"
#include "some_rows.h"
#include "stack_guard.h"

namespace quixote::detail {
namespace {
// Rows that lie together are often alike, so one piece of them says little about the others.
constexpr size_t kPieces = 8, kFewestPieces = 4;
// So many rows for each of eight pieces, but fewer of a small table: the look must not take long beside the query.
uint64_t PieceRows(uint64_t all) { return std::clamp<uint64_t>(all / 1024, 1 << 12, 1 << 14); }

uint64_t RowsOf(const Input& input) {
  if (IsInMemory(input)) return RowsInMemory(input);
  return input.scan ? input.scan->EstimatedRows().value_or(0) : 0;
}

// Chooses the pieces of a look at these columns, from these positions in a file. None if there are too few of them.
void ChoosePieces(GroupLook& look, const Input& input, std::span<const uint64_t> begins, const std::vector<bool>& wanted) {
  const auto all = look.all_rows;
  auto rows = PieceRows(all);
  if (IsInMemory(input)) {
    look.piece_rows = std::min(rows, all / kPieces);
    for (size_t i = 0; i < kPieces; ++i) look.begins.push_back((all - look.piece_rows) * i / (kPieces - 1));
    return;
  }
  if (begins.size() < kFewestPieces) return;
  // Long texts take time to unpack. A quarter of the rows is enough for a good guess.
  constexpr double kLookBytes = 2 << 20;
  std::vector<size_t> columns;
  for (size_t c = 0; c < wanted.size(); ++c) if (wanted[c]) columns.push_back(c);
  if (const auto costs = input.scan->CostsOf(columns))
    rows = std::max(rows / 4, std::min(rows, static_cast<uint64_t>(kLookBytes / kPieces / std::max(1.0, costs->row_bytes))));
  look.piece_rows = std::min(rows, std::max<uint64_t>(1, all / begins.size()));
  const auto count = std::min<size_t>(begins.size(), kPieces * rows / look.piece_rows) & ~size_t{1};
  for (size_t i = 0; i < count; ++i) look.begins.push_back(begins[(2 * i + 1) * begins.size() / (2 * count)]);
}

// Where the text before this row ends.
uint64_t TextEnd(const Column& column, uint64_t row) {
  uint64_t value = 0;  // Offsets are never negative, and the first bytes of a number are its lowest.
  std::memcpy(&value, column.offsets.data() + (column.offset + row) * column.offset_width, column.offset_width);
  return value;
}
uint64_t TextLength(const Column& column, uint64_t row) { return TextEnd(column, row + 1) - TextEnd(column, row); }

// So many rows of each piece, or of each second one, from the first or the second one on.
std::shared_ptr<Input> RowsOfPieces(const GroupLook& look, const std::vector<bool>& wanted, uint64_t rows, size_t first = 0, size_t step = 1) {
  const auto& input = *look.rows->input;
  std::vector<uint64_t> begins;
  for (size_t i = first; i < look.begins.size(); i += step) begins.push_back(look.begins[i]);
  if (!IsInMemory(input)) {
    auto positions = std::make_shared<std::pmr::vector<uint64_t>>();
    uint64_t next = 0;
    for (const auto begin : begins) {
      next = std::max(next, begin);
      for (auto left = rows; left && (next = input.scan->NextVisible(next)) < look.end; --left) positions->push_back(next++);
    }
    return std::make_shared<Input>(input.scan->FetchPositions(std::move(positions)));
  }
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
  const auto resource = std::make_shared<BudgetResource>(budget);
  std::pmr::vector<Batch> batches(resource.get());
  uint64_t all = 0;
  VisitSomeRows(input, wanted, begins, rows, [&](size_t, std::span<const Column> columns, uint64_t row, uint64_t count) {
    std::vector<Column> part(columns.begin(), columns.end());
    for (auto& column : part) column.offset += row;
    batches.push_back(MakeUncheckedBatch(budget, input.schema, count, part));
    all += count;
  });
  if (all < batches.size() * 1024)
    if (auto one = InOneBatch(budget, input.schema, wanted, batches)) batches.assign(1, std::move(*one));
  return std::make_shared<Input>(MakeTable(input.schema, resource, std::move(batches)));
}

// Whether the only key is a column of which the metadata of a file say that.
bool HasFewValues(const QueryData& rows, std::span<const Expr> keys) {
  const auto& full = rows.Plan();
  if (keys.size() != 1 || !rows.input->scan || full->upstream) return false;
  const auto plan = BindSelect(*full, {keys.begin(), keys.end()});
  return !plan.upstream && plan.values.front()->op == Op::Column && rows.input->scan->HasFewValues(plan.values.front()->column);
}

}  // namespace

std::optional<Batch> InOneBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, const std::vector<bool>& wanted, std::span<const Batch> batches) {
  uint64_t rows = 0, bytes = 0;
  for (const auto& batch : batches) rows += batch.num_rows();
  for (size_t c = 0; c < wanted.size(); ++c) {
    if (!wanted[c]) continue;
    const auto& type = schema.fields[c].type;
    if (type.is_nested()) return {};
    bytes += rows / 8 + 1 + (type.has_byte_offsets() ? (rows + 1) * type.offset_width() : (rows * ValueBitWidth(type) + 7) / 8);
    for (const auto& batch : batches) {
      const auto& column = Columns(batch)[c];
      if (column.children || column.value_width) return {};
      if (type.has_byte_offsets()) bytes += TextEnd(column, batch.num_rows()) - TextEnd(column, 0);
    }
  }
  if (bytes > kMostBytesInOneBatch) return {};
  BudgetResource resource(budget);
  std::pmr::vector<ColumnRun> runs(&resource);
  std::vector<Column> all(wanted.size());
  for (size_t c = 0; c < wanted.size(); ++c) {
    if (!wanted[c]) continue;
    runs.clear();
    for (const auto& batch : batches) AddRun(runs, {&Columns(batch)[c], Columns(batch)[c].offset, batch.num_rows()});
    all[c] = CopyRuns(budget, schema.fields[c].type, runs, rows);
  }
  return MakeUncheckedBatch(budget, schema, rows, all);
}

std::vector<bool> ColumnsFor(const Input& input, const BoundPlan& keys, bool filters) {
  JoinChild part{std::make_shared<Input>(input), std::make_shared<const BoundPlan>(keys)};
  std::vector<SharedProducer> none;
  PruneColumns(part, none);
  const auto* bottom = part.plan.get();
  while (bottom->upstream) bottom = bottom->upstream.get();
  std::vector<bool> wanted(input.schema.fields.size());
  for (const auto* all : {&bottom->values, &bottom->predicates}) {
    for (const auto& value : *all) VisitColumnRefs(*value, [&](size_t column) { wanted[column] = true; });
    if (!filters) break;
  }
  return wanted;
}

namespace {
// The same plan with a stage below it that hands on the rows of the input. A scan of chosen rows takes no filters.
std::shared_ptr<const BoundPlan> AfterReading(const BoundPlan& plan, const Schema& schema) {
  CheckStack();
  auto copy = std::make_shared<BoundPlan>(plan);
  if (plan.upstream) copy->upstream = AfterReading(*plan.upstream, schema);
  else copy->upstream = std::make_shared<const BoundPlan>(BindInput(schema));
  return copy;
}

int64_t Int64At(const Column& column, uint64_t row) {
  int64_t value;
  std::memcpy(&value, column.values.data() + (column.offset + row) * sizeof(value), sizeof(value));
  return value;
}
}  // namespace

std::atomic<uint64_t>& RowsForGroupLook() {
  static std::atomic<uint64_t> rows{4'000'000};
  return rows;
}

std::shared_ptr<const GroupLook> MakeGroupLook(std::shared_ptr<const QueryData> rows, std::span<const Expr> keys) {
  const auto& input = *rows->input;
  auto count = RowsOf(input);
  const auto least = RowsForGroupLook().load(std::memory_order_relaxed);
  if (keys.empty() || (!input.table && !input.scan) || count < least) return {};
  // The host can take any time to answer.
  if (input.scan && (input.scan->ReadsHostFiles() || (!input.scan->IsInMemory() && !input.scan->CanFetchPositions()))) return {};
  bool filtered = false;
  const BoundPlan* bottom = nullptr;
  const auto& full = rows->Plan();
  for (const auto* stage = full.get(); stage; stage = stage->upstream.get()) {
    if (stage->aggregate || stage->ExtendsRows() || stage->single_row || stage->row_limit || !stage->order.empty() ||
        stage->host_groups || stage->distinct != BoundPlan::Distinct::None) return {};
    filtered |= !stage->predicates.empty();
    bottom = stage;
  }
  // Statistics can rule out most row groups. Then the query reads few rows, and the look should find them.
  ScanPlan::CheapReads reads;
  if (!IsInMemory(input)) {
    reads = input.scan->CheapPositions(bottom->predicates);
    count = reads.rows;
  }
  if (count < least || HasFewValues(*rows, keys)) return {};
  auto look = std::make_shared<GroupLook>(rows, std::vector<Expr>(keys.begin(), keys.end()));
  look->all_rows = count;
  look->end = reads.end;
  ChoosePieces(*look, input, reads.begins, ColumnsFor(input, BindSelect(*full, look->keys)));
  if (look->begins.empty()) return {};
  look->filtered = filtered;
  return look;
}

bool HasMemoryFor(const GroupLook& look, uint64_t limit) {
  constexpr uint64_t kRowBytes = 512;  // 64 MiB for most looks.
  return limit >= look.begins.size() * look.piece_rows * kRowBytes;
}

std::shared_ptr<const QueryData> LookQuery(const GroupLook& look) {
  std::vector<Expr> columns, keys;
  for (const auto& key : look.keys) {
    const auto& node = ExprAccess::Get(key);
    const auto name = "k" + std::to_string(keys.size());
    columns.push_back((node.op == Op::Alias ? ExprAccess::Share(node.left) : key).Alias(name));
    keys.push_back(Col(name));
  }
  const auto& binding = look.rows->binding;
  const auto& input = look.rows->input;
  const auto& plan = look.rows->Plan();
  const auto wanted = ColumnsFor(*input, BindSelect(*plan, columns));
  const auto after = AfterReading(*plan, input->schema);
  const auto half = [&](size_t half) {
    auto all = columns;
    all.push_back(Lit(static_cast<int64_t>(half)).Alias("half"));
    return QueryAccess::Of(std::make_shared<QueryData>(binding, RowsOfPieces(look, wanted, look.piece_rows, half, 2), after)).Select(std::move(all));
  };
  return QueryAccess::Share(half(0).UnionAll(half(1)).GroupBy(std::move(keys), {CountRows().Alias("rows"), Col("half").Min().Alias("first"), Col("half").Max().Alias("last")}));
}

// How many rows it takes from each piece to count. The columns of a filter are often those by which a table is sorted, and then all
// rows of a piece pass or none. So the number of pieces matters, and not that of their rows.
static uint64_t CountedOfPiece(const GroupLook& look) { return std::max<uint64_t>(1, look.piece_rows / 4); }

std::shared_ptr<const QueryData> CountQuery(const GroupLook& look) {
  const auto& binding = look.rows->binding;
  const auto& input = look.rows->input;
  const auto& plan = look.rows->Plan();
  const std::vector count{CountRows().Alias("rows")};
  auto rows = RowsOfPieces(look, ColumnsFor(*input, BindSelect(*plan, count)), CountedOfPiece(look));
  return QueryAccess::Share(QueryAccess::Of(std::make_shared<QueryData>(binding, std::move(rows), AfterReading(*plan, input->schema))).Select(count));
}

namespace {
// How many rows of the table stand behind one of those that it reads, so many from each piece.
double RowsForEach(const GroupLook& look, uint64_t rows) {
  return std::max(1.0, static_cast<double>(look.all_rows) / static_cast<double>(look.begins.size() * rows));
}
}  // namespace

double CountedRows(const GroupLook& look, const Table& result) {
  return static_cast<double>(Int64At(Columns(result.batches().front()).front(), 0)) * RowsForEach(look, CountedOfPiece(look));
}

GroupGuess Guess(const GroupLook& look, const Table& result) {
  const size_t keys = look.keys.size();
  uint64_t rows = 0, text = 0, groups = 0, first = 0, second = 0;
  for (const auto& batch : result.batches()) {
    const auto columns = Columns(batch);
    groups += batch.num_rows();
    for (uint64_t row = 0; row < batch.num_rows(); ++row) {
      const auto count = static_cast<uint64_t>(Int64At(columns[keys], row));
      rows += count;
      first += !Int64At(columns[keys + 1], row);
      second += Int64At(columns[keys + 2], row);
      for (size_t k = 0; k < keys; ++k)
        if (batch.schema().fields[k].type.has_byte_offsets()) text += count * TextLength(columns[k], row);
    }
  }
  if (!rows) return {};
  const auto part = static_cast<double>(rows), different = static_cast<double>(groups);
  GroupGuess guess;
  guess.rows = part * RowsForEach(look, look.piece_rows);
  // With twice the rows there are so many times the groups, and for the rest of the rows it goes on like that.
  const double growth = std::clamp(std::log2(2.0 * different / static_cast<double>(first + second)), 0.0, 1.0);
  guess.groups = std::min(guess.rows, different * std::pow(guess.rows / part, growth));
  guess.density = different / part;
  // If each half meets a group with a chance of its own, both meet first * second / groups of them. That number varies, and by whole
  // pieces, because rows that lie together often meet others that do. So it counts two standard errors more, and one and a half pieces
  // that could be missing by chance.
  const double both = static_cast<double>(first + second - groups), piece = static_cast<double>(look.piece_rows);
  guess.least = static_cast<double>(first) * static_cast<double>(second) / (both + 2 * std::sqrt(both * piece) + 1.5 * piece);
  const auto fields = std::span(result.schema().fields).first(keys);
  const bool nested = std::ranges::any_of(fields, [](const Field& field) { return field.type.is_nested(); });
  guess.key_bytes = nested ? HUGE_VAL : static_cast<double>(text) / part;
  return guess;
}

std::shared_ptr<const GroupLook> LookAround(const GroupLook& look) {
  constexpr uint64_t kTogether = 32;
  const auto seen = look.begins.size() * look.piece_rows;
  if (!IsInMemory(*look.rows->input) || seen < 2 * kTogether || look.all_rows < kTogether) return {};
  auto around = std::make_shared<GroupLook>(look);
  around->piece_rows = kTogether;
  around->begins.clear();
  std::mt19937_64 random(seen);  // The same places each time, so that a query does not change its mind.
  while (around->begins.size() < seen / kTogether) around->begins.push_back(random() % (look.all_rows - kTogether + 1));
  std::ranges::sort(around->begins);
  uint64_t end = 0;
  std::erase_if(around->begins, [&](uint64_t begin) { return begin < end || (end = begin + kTogether, false); });  // No row twice.
  if (around->begins.size() % 2) around->begins.pop_back();
  return around;
}

double NewInEachTable(const GroupGuess& first, const GroupGuess& around, size_t contexts) {
  const double rows = first.rows / static_cast<double>(contexts), least = around.least;
  return rows > 0 && least > 0 ? -std::expm1(-std::min(first.density, around.density) * rows / least) * least / rows : 0;
}

namespace {
// Whether an expression is a stored text, a field of a struct or a part of one of these. Any other expression can make long texts, also of
// numbers, and in places where the look has not been.
bool IsStored(const BoundExpr& expr) {
  const auto* text = &expr;
  while (TakesPart(text->op) || text->op == Op::StructField) text = text->left.get();
  return text->op == Op::Column;
}

// How many bytes texts take at most in all rows of the input that the statistics leave. That is `certain` if the metadata say it.
constexpr double kTextRoom = 1.25;  // The memory for texts grows in steps.
class TextSizes {
 public:
  // The conditions on the rows of the input are those of the lowest stage of `plan`.
  TextSizes(const Input& input, const BoundPlan& plan) : input_(input), bottom_(&plan) {
    while (bottom_->upstream) bottom_ = bottom_->upstream.get();
  }
  // Adds the only value of this plan, if that is a text. Returns false if nobody can know. Each one counts by itself: several can be
  // pieces of the same text, and each of them can be nearly all of it.
  bool Add(const BoundPlan& alone) {
    if (!alone.values.front()->type.has_byte_offsets()) return true;
    // Rows that two parts of the query share come from another part, and there is nothing yet that could tell.
    if (alone.upstream || !IsStored(*alone.values.front()) || (!input_.scan && !input_.table)) return false;
    const auto wanted = ColumnsFor(input_, alone, false);
    for (size_t c = 0; c < wanted.size(); ++c) {
      const auto type = input_.schema.fields[c].type;
      if (!wanted[c] || (!type.has_byte_offsets() && !type.is_nested())) continue;
      if (input_.scan) {
        const auto all = input_.scan->TextBytes(c, bottom_->predicates);
        certain &= all.certain;
        bytes += all.bytes;
        continue;
      }
      for (const auto& batch : input_.table->batches()) {
        const auto& column = Columns(batch)[c];
        if (column.children) certain = false;  // A dictionary, or a struct with texts.
        else if (batch.num_rows()) bytes += static_cast<double>(TextEnd(column, batch.num_rows()) - TextEnd(column, 0));
      }
    }
    return true;
  }
  double bytes = 0;
  bool certain = true;

 private:
  const Input& input_;
  const BoundPlan* bottom_;
};
std::optional<TextSizes> KeyTextBytes(const GroupLook& look) {
  const auto& plan = *look.rows->Plan();
  TextSizes out(*look.rows->input, plan);
  for (const auto& key : look.keys) if (!out.Add(BindSelect(plan, {key}))) return {};
  return out;
}

// The looks, one after the other, and then the pipeline of the query. A few contexts look, because each piece can be read by one.
class Looks {
 public:
  Looks(std::vector<LookAt> looks, std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit, bool spill,
        std::function<PreparedPipeline(const StageChoices&)> prepare)
      : looks_(std::move(looks)), output_(std::move(output)), limit_(limit), spill_(spill), room_(limit / 2), prepare_(std::move(prepare)),
        gate_(contexts), invocations_(contexts), looking_(std::min<size_t>(contexts, 2)) {}

  InvokeResult Invoke(QueryState& query, size_t context) {
    if (prepared_.load(std::memory_order_acquire)) {
      auto& invoke = invocations_[context];
      if (!invoke) invoke = pipeline_.invoke;
      return invoke(query, context);
    }
    if (query.IsTerminal()) return InvokeResult::Cancelled;
    if (!begun_.load(std::memory_order_relaxed) && !begun_.exchange(true)) return Between(query);
    if (std::exchange(gate_.Held(context), false)) {
      if (failed_.load(std::memory_order_acquire)) gate_.Close();
      if (gate_.Leave()) return Between(query);
    }
    if (context >= looking_.size() || !gate_.Enter()) return InvokeResult::Waiting;
    auto result = InvokeResult::Ready;
    try {
      auto& invoke = looking_[context];
      if (!invoke) invoke = look_.invoke;
      result = invoke(query, context);
    } catch (...) {
      if (query.IsTerminal()) throw;
      failed_.store(true, std::memory_order_release);
    }
    if (look_output_->sink_wake.exchange(false)) {
      std::lock_guard lock(look_output_->mutex);
      if (look_output_->table) gate_.Close();
    }
    const bool reads = query.HasOutstandingIO(context);
    if (failed_.load(std::memory_order_acquire)) gate_.Close();  // Also if the read has just ended.
    if (reads) {
      gate_.Held(context) = true;
      return InvokeResult::Waiting;
    }
    if (gate_.Leave()) return Between(query);
    return result == InvokeResult::Ready || result == InvokeResult::Cancelled ? result : InvokeResult::Waiting;
  }

  void RequestCancel() {
    std::shared_ptr<const std::function<void()>> cancel;
    {
      std::lock_guard lock(cancel_mutex_);
      cancelled_ = true;
      cancel = cancel_;
    }
    if (cancel) (*cancel)();
  }

 private:
  // No look runs, and the caller owns everything here.
  InvokeResult Between(QueryState& query) {
    if (look_output_) {
      std::optional<bool> steps = looks_[next_].many;
      try {
        if (!failed_.exchange(false)) steps = Learn(looks_[next_], *look_output_->table);
      } catch (...) {
        if (query.IsTerminal()) throw;
      }
      EndLook();
      if (steps) Decide(*steps);
    }
    while (next_ < looks_.size()) {
      try {
        PrepareLook(around_ ? *around_ : *looks_[next_].look);
      } catch (...) {
        if (query.IsTerminal()) throw;
        EndLook();
        Decide(looks_[next_].many);
        continue;
      }
      query.ForgiveReads(&failed_);
      gate_.Open();
      query.Wake();
      return InvokeResult::Ready;
    }
    query.ForgiveReads(nullptr);
    SetPipeline(pipeline_, prepare_({spill_, std::make_shared<const std::unordered_map<const GroupLook*, bool>>(std::move(two_steps_))}));
    prepare_ = {};
    if (output_->op && output_->op_above) output_->op->Parent(output_->op_above);
    prepared_.store(true, std::memory_order_release);
    query.Wake();
    return InvokeResult::Ready;
  }

  void PrepareLook(const GroupLook& look) {
    look_output_ = std::make_shared<OutputState>();
    look_output_->internal_sink = true;
    counts_ = !std::exchange(counted_, false) && look.filtered;
    SetPipeline(look_, PrepareQuery(counts_ ? *CountQuery(look) : *LookQuery(look), look_output_, true, looking_.size(), limit_));
  }
  // Whether two steps are better, by the look that has just ended. Nothing if another one has to follow.
  std::optional<bool> Learn(const LookAt& at, const Table& result) {
    if (counts_) {
      counted_ = !IsSmall(CountedRows(*at.look, result));
      return counted_ ? std::nullopt : std::optional(at.many);
    }
    if (around_) return NewInEachTable(guess_, Guess(*around_, result), invocations_.size()) >= EnoughStart(at);
    guess_ = Guess(*at.look, result);
    if (const auto steps = TwoSteps(at, guess_)) return steps;
    around_ = LookAround(*at.look);
    return around_ ? std::nullopt : std::optional(false);
  }
  void Decide(bool two_steps) {
    two_steps_.emplace(looks_[next_++].look.get(), two_steps);
    around_.reset();
  }
  void EndLook() {
    std::ranges::fill(looking_, Invocation());
    SetPipeline(look_, {});
    look_output_.reset();
  }

  void SetPipeline(PreparedPipeline& to, PreparedPipeline pipeline) {
    to = std::move(pipeline);
    const auto cancel = to.cancel_sources ? std::make_shared<const std::function<void()>>(to.cancel_sources) : nullptr;
    bool cancelled;
    {
      std::lock_guard lock(cancel_mutex_);
      cancel_ = cancel;
      cancelled = cancelled_;
    }
    if (cancelled && cancel) (*cancel)();
  }

  // Whether a filter leaves so few rows that both are fast, and that the look finds too few of them for a good guess. In a sorted
  // table that can be wrong, so statistics come first.
  static bool IsSmall(double rows) { return rows < static_cast<double>(RowsForGroupLook().load(std::memory_order_relaxed) / 2); }

  // One step has a set of (group, x) for all groups. With many groups each thread has a part of nearly every one, and to put these
  // together takes longer than the first of two steps, which groups by the keys and x. With few groups it is the other way
  // around, and two steps take up to three times the memory. That can go to disk. If it cannot, half of the limit has to be
  // enough even if no two rows are alike, for all groupings of the query together. That goes by all rows that the statistics
  // leave, and by the length of all texts: the filter can keep, and the keys can have, much more where the look has not been.
  //
  // Nothing if they may need more than that, but one step could need even more. There each thread has a table of its own. If many of its
  // rows start a group in it, a group with several rows is in the tables of several threads, each time with its key, its aggregates
  // and a set. A second look can only find that fewer rows start a group. But beside long texts the rest does not count, and two steps
  // have the text of a min() for each pair. And where a filter decides which rows are left, the looks may have seen others.
  static constexpr double kShortTexts = 170;
  // From this part of the rows on, two steps take less. That is by measurement with 2 to 128 threads. With a third they can take more.
  static double EnoughStart(const LookAt& at) { return *at.texts > 0 ? 0.5 : 0.4; }
  std::optional<bool> TwoSteps(const LookAt& at, const GroupGuess& guess) {
    if (IsSmall(guess.rows)) return at.many;
    // A single thread has nothing to put together. Two steps still find a pair faster than a set with a text for each group.
    const bool alone = invocations_.size() == 1;
    // A guess is often too low if rows with one key lie together. So statistics that say otherwise weigh something too.
    if (guess.groups <= guess.rows * at.costs.least_groups * (alone ? 8.0 : 1.0) / (at.many ? 4.0 : 1.0)) return false;
    if (!spill_) {
      if (alone || !at.costs.row_bytes || !at.texts) return false;
      constexpr double kTables = 128 << 20;  // What the tables of the first step take at least, once there are a million rows.
      const auto rows = static_cast<double>(at.look->all_rows), seen = rows * guess.key_bytes;
      const auto texts = KeyTextBytes(*at.look);
      if (!texts) return false;
      const auto uses = static_cast<double>(at.uses);
      const auto bytes = uses * (kTables + kTextRoom * std::max(texts->certain ? seen : 2 * seen, texts->bytes)) + *at.texts + rows * static_cast<double>(*at.costs.row_bytes);
      if (bytes > static_cast<double>(room_)) {
        if (guess.density < EnoughStart(at) || at.look->filtered || !std::isfinite(guess.key_bytes) || *at.texts > kShortTexts * guess.rows) return false;
        return {};
      }
      room_ -= static_cast<uint64_t>(bytes);
    }
    return true;
  }

  const std::vector<LookAt> looks_;
  const std::shared_ptr<OutputState> output_;
  const uint64_t limit_;
  const bool spill_;
  uint64_t room_;
  std::function<PreparedPipeline(const StageChoices&)> prepare_;
  std::unordered_map<const GroupLook*, bool> two_steps_;
  size_t next_ = 0;
  GroupGuess guess_;
  std::shared_ptr<const GroupLook> around_;  // the second look at the same grouping, if there is one
  bool counts_ = false, counted_ = false;  // Whether the look that runs only counts, and whether that has come before this one.
  std::atomic<bool> failed_{false};        // The look that runs.
  std::atomic<bool> begun_{false};
  RoundGate gate_;
  std::shared_ptr<OutputState> look_output_;
  PreparedPipeline look_, pipeline_;
  std::vector<Invocation> invocations_, looking_;  // Each context runs its own copy.
  std::atomic<bool> prepared_{false};
  std::mutex cancel_mutex_;
  std::shared_ptr<const std::function<void()>> cancel_;
  bool cancelled_ = false;
};
}  // namespace

std::optional<double> TextsBesideKeys(const BoundPlan& grouping, const Input& input) {
  double all = 0;
  bool counted = false;
  for (const auto& value : grouping.values) {
    const bool pair = value->op == Op::CountDistinct;
    if ((!pair && value->op != Op::Min && value->op != Op::Max) || (pair && std::exchange(counted, true))) continue;
    BoundPlan alone{{{{"text", value->left->type, true, {}}}, {}}, {value->left}};
    alone.upstream = grouping.upstream;
    TextSizes sizes(input, grouping);
    if (!sizes.Add(alone) || !sizes.certain) return {};
    all += (pair ? kTextRoom : 2) * sizes.bytes;  // By measurement. Both steps have the texts of a min().
  }
  return all;
}

PreparedPipeline LookFirst(std::vector<LookAt> looks, std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit, bool spill,
                           std::function<PreparedPipeline(const StageChoices&)> prepare) {
  const auto first = std::make_shared<Looks>(std::move(looks), std::move(output), contexts, limit, spill, std::move(prepare));
  return {[first](QueryState& query, size_t context) { return first->Invoke(query, context); }, limit, true, [first] { first->RequestCancel(); }};
}
}  // namespace quixote::detail
