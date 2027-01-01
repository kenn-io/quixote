// SPDX-License-Identifier: MIT
// Scans a Lance table. Lance decodes on the threads of the engine, and takes no conditions. So with a condition, the scan
// first reads only the columns of the condition, and then the others for the rows that pass.
#include "lance/scan_plan.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <numeric>

#include "batch.h"
#include "held_charge.h"
#include "kernels.h"
#include "lance/table.h"
#include "narrow_decimal.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "quixote/lance.h"
#include "runtime.h"
#include "sql/catalog.h"
#include "utf8.h"

namespace quixote::detail::lance {
namespace {
constexpr const char* kFormat = "Lance";

// Planning state shared by every execution of a query.
struct Source {
  std::shared_ptr<const Table> table;
  std::vector<uint32_t> places;  // Of the selected fields among the columns of the table.
  Schema schema;                 // The selected fields in output order.
  ScanSizes sizes;
};

// What a row of a column takes in memory if nothing is known but its type.
double GuessWidth(const Type& type) {
  if (type.is_nested()) {
    double width = 0;
    for (const auto& field : type.fields()) width += GuessWidth(field.type);
    return type.has_list_offsets() ? 4 + 8 * width : width;
  }
  return type.has_byte_offsets() ? 36 : std::max(1., static_cast<double>(ValueBitWidth(type)) / 8);
}

// What rows [begin, begin + rows) of a column take, without what else is in its buffers.
double UsedBytes(const Type& type, const Column& column, uint64_t begin, uint64_t rows) {
  if (!rows) return 0;
  const uint64_t first = column.offset + begin;
  if (type.has_byte_offsets())
    return static_cast<double>(StringOffset(column, first + rows) - StringOffset(column, first)) + 4. * static_cast<double>(rows);
  if (!type.is_nested()) return static_cast<double>(rows) * std::max(1., static_cast<double>(ValueBitWidth(type)) / 8);
  uint64_t from = first, count = rows;
  double bytes = 0;
  if (type.has_list_offsets()) {
    from = static_cast<uint64_t>(StringOffset(column, first));
    count = static_cast<uint64_t>(StringOffset(column, first + rows)) - from;
    bytes = 4. * static_cast<double>(rows);
  }
  for (size_t i = 0; i < type.fields().size(); ++i) bytes += UsedBytes(type.fields()[i].type, column.children->columns[i], from, count);
  return bytes;
}

// Columns that are read together, and what their rows have taken so far. The sizes of texts and lists are not known
// before, and they decide how many rows make a good piece of work.
struct ColumnSet {
  std::vector<size_t> columns;  // Of the scan, in increasing order.
  std::vector<uint32_t> places;
  double guess = 1;
  std::atomic<uint64_t> rows{0}, bytes{0};

  void Fill(const Source& source, std::vector<size_t> wanted) {
    std::ranges::sort(wanted);
    wanted.erase(std::unique(wanted.begin(), wanted.end()), wanted.end());
    columns = std::move(wanted);
    guess = 0;
    for (const auto column : columns) {
      places.push_back(source.places[column]);
      guess += GuessWidth(source.schema.fields[column].type);
    }
    guess = std::max(guess, 1.);
  }
  size_t Position(size_t column) const { return static_cast<size_t>(std::ranges::lower_bound(columns, column) - columns.begin()); }
  void Record(uint64_t n, double size) {
    rows.fetch_add(n, std::memory_order_relaxed);
    bytes.fetch_add(static_cast<uint64_t>(size), std::memory_order_relaxed);
  }
  double Width() const {
    const auto n = rows.load(std::memory_order_relaxed);
    return n ? std::max(1., static_cast<double>(bytes.load(std::memory_order_relaxed)) / static_cast<double>(n)) : guess;
  }
  uint64_t RowsIn(uint64_t size, uint64_t least, uint64_t most) const {
    // Before the first batch the guess can be far too low.
    if (!rows.load(std::memory_order_relaxed)) most = std::clamp<uint64_t>(8192, least, most);
    return static_cast<uint64_t>(std::clamp(static_cast<double>(size) / Width(), static_cast<double>(least), static_cast<double>(most)));
  }
};

class State final : public ScanState {
 public:
  using Positions = std::shared_ptr<const std::pmr::vector<uint64_t>>;

  State(std::shared_ptr<const Source> source, Positions positions, std::shared_ptr<QueryBudget> budget,
        const ScanProjection& projection, size_t contexts)
      : source_(std::move(source)), positions_(std::move(positions)), budget_(std::move(budget)),
        resource_(std::make_shared<BudgetResource>(budget_)), end_(positions_ ? positions_->size() : source_->table->rows()),
        filtering_(projection.filtering), borrowing_(projection.scalar_reduction || projection.grouped_reduction) {
    auto all = projection.filters;
    all.insert(all.end(), projection.outputs.begin(), projection.outputs.end());
    all_.Fill(*source_, all);
    filters_.Fill(*source_, projection.filters);
    outputs_.Fill(*source_, projection.outputs);
    // A second read needs something to save.
    can_probe_ = filtering_ && !positions_ && !projection.require_positions && !filters_.columns.empty() &&
        all_.columns.size() > filters_.columns.size();
    for (const auto column : projection.filters) {
      filters_in_all_.push_back(all_.Position(column));
      filters_in_probe_.push_back(filters_.Position(column));
    }
    for (const auto column : projection.outputs) {
      outputs_in_all_.push_back(all_.Position(column));
      outputs_in_payload_.push_back(outputs_.Position(column));
    }
    // A thousand positions read alone take about as long as a few pieces of them at the same time.
    if (positions_) piece_ = std::clamp<uint64_t>((end_ + contexts - 1) / std::max<size_t>(contexts, 1), kMinFetch, kMaxFetch);
    for (size_t i = 0; i < contexts; ++i) contexts_.push_back(std::make_unique<Context>(resource_.get()));
  }

  ~State() override {
    if (cache_charge_) budget_->state()->ReleaseWorking(cache_charge_);
  }

  ScanResult Next(QueryState& query, size_t index, uint64_t max_rows, ScanWork& work) override {
    if (index >= contexts_.size()) return {ScanStatus::Finished, {}, 0};
    auto& c = *contexts_[index];
    for (;;) {
      if (c.held && c.held_row < c.held->num_rows()) return Slice(c, max_rows);
      c.Drop();
      if (query.IsTerminal()) return {ScanStatus::Yield, {}, 0};
      if (c.kind == Kind::None) {
        if (!Claim(c)) return {ScanStatus::Finished, {}, 0};
        if (all_.columns.empty()) {
          c.kind = Kind::Count;
        } else if (can_probe_ && work.filter_plan && !ManyPass()) {
          if (!Probe(query, c, work)) return {ScanStatus::Yield, {}, 0};
        } else {
          c.kind = Kind::All;
          Start(c);
        }
      }
      if (c.kind == Kind::Count) {
        // The number of rows is known without reading any.
        if (const auto rows = std::min(max_rows, c.end - c.row)) return {ScanStatus::Ready, {}, rows, Advance(c, rows)};
        c.kind = Kind::None;
        continue;
      }
      if (Read(c, work.scan_profile)) continue;
      const uint64_t left = c.end - c.row;
      if (c.kind == Kind::Passed ? c.fetched != c.passed.size() : left != 0)
        throw EngineError(ErrorCode::Internal, "Lance returned too few rows of '" + source_->table->path() + "'");
      c.kind = Kind::None;
      // The rows that did not pass count for the order and the number of rows.
      if (left) return {ScanStatus::Skipped, {}, left, Advance(c, left)};
    }
  }

  std::optional<uint64_t> NextOrdinal(size_t index) const override {
    if (index >= contexts_.size()) return no_more_rows;
    const auto& c = *contexts_[index];
    if (c.kind != Kind::None && c.row < c.end) return c.row;
    const auto next = next_.load(std::memory_order_relaxed);
    return next < end_ ? next : no_more_rows;
  }

  std::optional<std::span<const Column>> BorrowOutput(size_t index, uint32_t rows) override {
    auto& c = *contexts_[index];
    PrepareOutputs(c, rows, borrowing_);
    return std::span<const Column>(c.output);
  }

  ScanOutput Hydrate(size_t index, uint32_t rows, std::span<const uint32_t> selection) override {
    auto& c = *contexts_[index];
    if (c.kind == Kind::All) RecordPassed(rows, selection.size());
    if (selection.size() == rows) {
      PrepareOutputs(c, rows, borrowing_);
      return {c.output, true};
    }
    c.output.clear();
    for (const auto position : OutputPositions(c)) c.output.push_back(Gather(FieldAt(c, position), c.slice[position], selection));
    return {c.output, true};
  }

 private:
  static constexpr uint64_t kMinFetch = 64, kMaxFetch = 2048;
  // Reading rows one by one costs more than their whole range if more than one in so many passes.
  static constexpr uint64_t kSparse = 8;

  // What a context reads for its claim.
  enum class Kind {
    None,
    Count,    // Nothing. Only the number of rows matters.
    All,      // Every column of every row. The caller tests the condition.
    Between,  // The outputs of every row, of which `passed` are needed.
    Passed,   // The outputs of the rows `passed`.
  };

  struct Context {
    explicit Context(std::pmr::memory_resource* resource) : passed(resource), iota(resource), picked(resource) {}
    Kind kind = Kind::None;
    // The rows of the claim that the caller has not seen. For a list of positions, places in it.
    uint64_t row = 0, end = 0;
    std::pmr::vector<uint64_t> passed;  // Rows that pass the condition.
    size_t fetched = 0;                 // How many of them have been asked for, or seen by the caller if Between.
    std::unique_ptr<Reader> all, filters, outputs;
    std::optional<Batch> held;  // Borrows the buffers of Lance, charged while it is here.
    HeldCharge charge;
    uint64_t held_row = 0;
    std::vector<Column> slice, filter, output;
    std::pmr::vector<uint32_t> iota, picked;

    void Drop() {
      slice.clear();
      filter.clear();
      output.clear();
      held.reset();
      charge.Release();
    }
  };

  static uint64_t Advance(Context& c, uint64_t rows) { return std::exchange(c.row, c.row + rows); }

  bool Claim(Context& c) {
    const auto& sizes = source_->sizes;
    uint64_t begin = next_.load(std::memory_order_relaxed), end;
    do {
      if (begin >= end_) return false;
      if (positions_) {
        end = begin + std::min(piece_, end_ - begin);
      } else {
        // While few rows pass, the columns of the condition are nearly all the work.
        const auto& set = can_probe_ && !ManyPass() ? filters_ : all_;
        const auto rows = set.columns.empty() ? UINT64_MAX : set.RowsIn(sizes.claim_bytes, sizes.min_rows, sizes.max_rows);
        const auto last = source_->table->FragmentEnd(begin);
        end = last - begin <= rows ? last : begin + rows;
      }
    } while (!next_.compare_exchange_weak(begin, end, std::memory_order_relaxed));
    c.row = begin;
    c.end = end;
    ChargeCache();
    return true;
  }

  // Whether so many rows pass that it is best to read all columns at once. Later rows can turn that around.
  bool ManyPass() const {
    const auto tested = tested_.load(std::memory_order_relaxed);
    return tested >= source_->sizes.sample_rows && passed_.load(std::memory_order_relaxed) > tested / 4;
  }
  void RecordPassed(uint64_t tested, uint64_t passed) {
    tested_.fetch_add(tested, std::memory_order_relaxed);
    passed_.fetch_add(passed, std::memory_order_relaxed);
  }

  const ColumnSet& SetOf(const Context& c) const { return c.kind == Kind::All ? all_ : outputs_; }
  const std::vector<size_t>& OutputPositions(const Context& c) const { return c.kind == Kind::All ? outputs_in_all_ : outputs_in_payload_; }
  const Field& FieldAt(const Context& c, size_t position) const { return source_->schema.fields[SetOf(c).columns[position]]; }

  Reader& ReaderFor(std::unique_ptr<Reader>& reader, const ColumnSet& set) {
    if (!reader) reader = std::make_unique<Reader>(source_->table, set.places);
    return *reader;
  }
  uint32_t BatchRows(const ColumnSet& set) const {
    return static_cast<uint32_t>(set.RowsIn(source_->sizes.batch_bytes, 64, 32768));
  }

  void Start(Context& c) {
    const auto& set = SetOf(c);
    auto& reader = ReaderFor(c.kind == Kind::All ? c.all : c.outputs, set);
    if (positions_) reader.Start(std::span<const uint64_t>(*positions_).subspan(c.row, c.end - c.row));
    else reader.Start(c.row, c.end, BatchRows(set));
  }

  // Finds the rows of the claim that pass, and decides how to read the outputs. False if the query has ended.
  bool Probe(QueryState& query, Context& c, ScanWork& work) {
    c.passed.clear();
    c.fetched = 0;
    ProfileScope probe(work.scan_profile, "LanceScan.Filter");
    auto& reader = ReaderFor(c.filters, filters_);
    reader.Start(c.row, c.end, BatchRows(filters_));
    uint64_t seen = c.row;
    while (auto batch = reader.Next(Available())) {
      if (query.IsTerminal()) return false;
      const auto columns = Columns(*batch);
      const auto rows = batch->num_rows();
      if (rows > c.end - seen) throw EngineError(ErrorCode::Internal, "Lance returned too many rows");
      HeldCharge charge;
      charge.Charge(budget_->state(), BatchBytes(columns));
      Record(filters_, columns, rows);
      std::vector<Column> input(filters_in_probe_.size());  // Ends with the charge, as it keeps the batch in memory.
      for (uint64_t begin = 0; begin < rows;) {
        const auto count = std::min<uint64_t>(rows - begin, 8192);
        for (size_t i = 0; i < input.size(); ++i) {
          const auto position = filters_in_probe_[i];
          const auto& field = source_->schema.fields[filters_.columns[position]];
          input[i] = columns[position];
          input[i].offset += begin;
          if (Narrowable(field, input[i])) input[i] = NarrowDecimal(budget_, field, input[i], kFormat, count);
        }
        for (const auto row : SelectRows(*work.scratch, *work.filter_plan, input, 0, count, *work.selection, work.filter_profile))
          c.passed.push_back(seen + begin + row);
        begin += count;
      }
      seen += rows;
      probe.rows = seen - c.row;
    }
    if (seen != c.end) throw EngineError(ErrorCode::Internal, "Lance returned too few rows of '" + source_->table->path() + "'");
    const auto rows = c.end - c.row;
    RecordPassed(rows, c.passed.size());
    c.kind = c.passed.size() > rows / kSparse ? Kind::Between : Kind::Passed;
    if (c.kind == Kind::Between) Start(c);
    return true;
  }

  // Holds the next batch of the claim. False after the last one.
  bool Read(Context& c, ProfileSlot* profile) {
    ProfileScope pull(profile, "LanceScan.Read");
    if (c.kind == Kind::Passed) {
      if (c.fetched == c.passed.size()) return false;
      // Few rows are known to pass, but one of them can hold a long text or a vector.
      const auto count = std::min<uint64_t>(c.passed.size() - c.fetched, outputs_.RowsIn(source_->sizes.batch_bytes, 16, 8192));
      ReaderFor(c.outputs, outputs_).Start(std::span<const uint64_t>(c.passed).subspan(c.fetched, count));
      c.fetched += count;
    }
    auto batch = (c.kind == Kind::All ? c.all : c.outputs)->Next(Available());
    if (!batch) return false;
    const auto columns = Columns(*batch);
    const auto rows = batch->num_rows();
    if (rows > c.end - c.row) throw EngineError(ErrorCode::Internal, "Lance returned too many rows");
    c.charge.Charge(budget_->state(), BatchBytes(columns));
    Record(c.kind == Kind::All ? all_ : outputs_, columns, rows);
    c.held = std::move(batch);
    c.held_row = 0;
    pull.rows = rows;
    return true;
  }

  void Record(ColumnSet& set, std::span<const Column> columns, uint64_t rows) {
    double bytes = 0;
    for (size_t i = 0; i < columns.size(); ++i) bytes += UsedBytes(source_->schema.fields[set.columns[i]].type, columns[i], 0, rows);
    set.Record(rows, bytes);
  }

  ScanResult Slice(Context& c, uint64_t max_rows) {
    const auto rows = std::min({max_rows, c.held->num_rows() - c.held_row, uint64_t{1} << 20});
    c.slice.clear();
    c.filter.clear();
    c.output.clear();
    for (const auto& column : Columns(*c.held)) {
      c.slice.push_back(column);
      c.slice.back().offset += c.held_row;
    }
    c.held_row += rows;
    const auto ordinal = Advance(c, rows);
    if (c.kind == Kind::Passed) return {ScanStatus::Ready, {}, rows, ordinal, Iota(c, rows)};
    if (c.kind == Kind::Between) {
      c.picked.clear();
      for (; c.fetched < c.passed.size() && c.passed[c.fetched] < ordinal + rows; ++c.fetched)
        c.picked.push_back(static_cast<uint32_t>(c.passed[c.fetched] - ordinal));
      if (c.picked.empty()) return {ScanStatus::Skipped, {}, rows, ordinal};
      return {ScanStatus::Ready, {}, rows, ordinal, std::span<const uint32_t>(c.picked)};
    }
    if (!filtering_) {
      PrepareOutputs(c, rows, borrowing_);
      return {ScanStatus::Ready, c.output, rows, ordinal};
    }
    for (const auto position : filters_in_all_) {
      const auto& field = FieldAt(c, position);
      auto& column = c.slice[position];
      if (Narrowable(field, column)) column = NarrowDecimal(budget_, field, column, kFormat, rows);
      c.filter.push_back(column);
    }
    return {ScanStatus::Ready, c.filter, rows, ordinal};
  }

  std::span<const uint32_t> Iota(Context& c, uint64_t rows) {
    if (c.iota.size() < rows) {
      const auto size = c.iota.size();
      c.iota.resize(rows);
      std::iota(c.iota.begin() + static_cast<std::ptrdiff_t>(size), c.iota.end(), static_cast<uint32_t>(size));
    }
    return std::span<const uint32_t>(c.iota).first(rows);
  }

  static bool Narrowable(const Field& field, const Column& column) {
    return field.type.id() == TypeId::Decimal128 && field.type.precision() <= 18 && !column.value_width;
  }

  // The same values in memory of the query. All rows if there is no selection.
  Column Gather(const Field& field, const Column& column, std::span<const uint32_t> selection) {
    if (Narrowable(field, column) && !selection.empty()) return NarrowDecimal(budget_, field, column, kFormat, selection.size(), selection);
    return GatherColumn(budget_, field, column, selection, true);
  }

  // The outputs of all rows of the slice. What the caller may keep has to be copied, because the buffers of Lance are
  // charged only while the batch is held.
  void PrepareOutputs(Context& c, uint64_t rows, bool borrow) {
    c.output.clear();
    for (const auto position : OutputPositions(c)) {
      const auto& field = FieldAt(c, position);
      const auto& column = c.slice[position];
      if (Narrowable(field, column)) {
        c.output.push_back(NarrowDecimal(budget_, field, column, kFormat, rows));
      } else if (borrow) {
        c.output.push_back(column);
      } else if (!column.validity.size() && !field.type.is_nested() && !field.type.has_byte_offsets() && field.type != Type::Boolean) {
        const auto width = column.value_width ? column.value_width : ValueBitWidth(field.type) / 8;
        c.output.push_back(Column(Buffer::Copy(budget_, {column.values.data() + column.offset * width, rows * width})));
        c.output.back().value_width = column.value_width;
      } else {
        c.output.push_back(Gather(field, column, Iota(c, rows)));
      }
    }
  }

  uint64_t Available() const { return budget_->state()->Available(); }

  // The cache of the table belongs to the memory of the queries that fill it. It never takes the last of it, because it
  // could be the work of another query.
  void ChargeCache() {
    if (cache_busy_.test_and_set(std::memory_order_acquire)) return;
    struct Done {
      std::atomic_flag& flag;
      ~Done() { flag.clear(std::memory_order_release); }
    } done{cache_busy_};
    const auto bytes = source_->table->cached_bytes();
    if (bytes <= cache_charge_ + (1U << 20) || bytes - cache_charge_ > Available() / 2) return;
    const auto used = budget_->state()->Reserve(bytes - cache_charge_, true);
    if (!used) return;
    cache_charge_ = bytes;
    budget_->state()->ledger->MakeRoom(*used);
  }

  std::shared_ptr<const Source> source_;
  const Positions positions_;  // The rows to read, or null for all.
  std::shared_ptr<QueryBudget> budget_;
  std::shared_ptr<BudgetResource> resource_;
  const uint64_t end_;  // Of the rows, or of the positions.
  uint64_t piece_ = 0;  // How many positions a context takes at once.
  const bool filtering_, borrowing_;
  bool can_probe_ = false;
  ColumnSet all_, filters_, outputs_;
  std::vector<size_t> filters_in_all_, filters_in_probe_, outputs_in_all_, outputs_in_payload_;
  std::atomic<uint64_t> next_{0}, tested_{0}, passed_{0};
  std::atomic_flag cache_busy_;
  uint64_t cache_charge_ = 0;
  std::vector<std::unique_ptr<Context>> contexts_;
};

class Plan final : public ScanPlan {
 public:
  explicit Plan(std::shared_ptr<const Source> source, State::Positions positions = {})
      : source_(std::move(source)), positions_(std::move(positions)) {}
  const Schema& schema() const override { return source_->schema; }
  const char* ProfileName() const override { return "LanceScan"; }
  bool CanFetchPositions() const override { return !positions_; }
  bool IsPositionFetch() const override { return positions_ != nullptr; }
  std::optional<uint64_t> EstimatedRows() const override { return positions_ ? positions_->size() : source_->table->rows(); }
  std::shared_ptr<ScanPlan> FetchPositions(State::Positions requested) const override {
    if (positions_) return {};
    if (!requested) throw EngineError(ErrorCode::Invalid, "position fetch requires positions");
    if (std::ranges::adjacent_find(*requested, std::greater_equal{}) != requested->end())
      throw EngineError(ErrorCode::Invalid, "position fetch requires strictly increasing positions");
    if (!requested->empty() && requested->back() >= source_->table->rows())
      throw EngineError(ErrorCode::Invalid, "position fetch index exceeds scan row count");
    return std::make_shared<Plan>(source_, std::move(requested));
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(source_, positions_, std::move(budget), projection, contexts);
  }

 private:
  std::shared_ptr<const Source> source_;
  State::Positions positions_;
};
}  // namespace

std::shared_ptr<ScanPlan> MakeLanceScan(const std::string& path, const std::optional<std::vector<std::string>>& columns,
                                        std::optional<uint64_t> version, const ScanSizes& sizes) {
  auto source = std::make_shared<Source>();
  source->sizes = sizes;
  source->table = Table::Open(path, version, sizes.cache_bytes);
  std::vector<std::string> names;
  if (columns) names = *columns;
  else for (const auto& column : source->table->columns()) names.push_back(column.name);
  for (const auto& name : names) {
    const auto place = source->table->Find(name);
    if (std::ranges::find(source->places, place) != source->places.end())
      throw EngineError(ErrorCode::Invalid, "duplicate Lance column: " + name);
    source->places.push_back(place);
    source->schema.fields.push_back(*source->table->columns()[place].field);
  }
  return std::make_shared<Plan>(std::move(source));
}
}  // namespace quixote::detail::lance

namespace quixote {
Query ScanLance(const Session& session, const std::string& path, std::optional<std::vector<std::string>> columns,
                LanceScanOptions options) {
  const auto binding = detail::RuntimeAccess::Bind(session);
  detail::lance::ScanSizes sizes;
  // The cache lives as long as the query, so a session with little memory gets a small one.
  sizes.cache_bytes = std::clamp<uint64_t>(detail::RuntimeAccess::MemoryLimit(binding, {}) / 16, 1U << 20, sizes.cache_bytes);
  auto scan = detail::lance::MakeLanceScan(path, columns, options.version, sizes);
  return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(scan)));
}

void EnableLanceSql(Session& session) {
  const auto scan = [](const Session& s, const std::vector<std::string>& paths) {
    if (paths.size() != 1) throw EngineError(ErrorCode::NotImplemented, "read_lance reads one table. Combine several with UNION ALL");
    return ScanLance(s, paths.front());
  };
  detail::FileFormatSqlHooks hooks;
  hooks.scan = [scan](const Session& s, const std::vector<std::string>& paths, const detail::FileScanOptions&,
                      const std::shared_ptr<const detail::OpenedFiles>&) {
    return scan(s, paths);
  };
  hooks.inspect = [scan](const Session& s, const std::vector<std::string>& paths) { return scan(s, paths).schema(); };
  detail::CatalogAccess::SetFormatHooks(session, "lance", std::move(hooks));
}

void RegisterLance(Session& session, std::string name, const std::string& path) {
  detail::lance::RegisterLanceWithKey(session, std::move(name), path, {});
}

void detail::lance::RegisterLanceWithKey(Session& session, std::string name, const std::string& path,
                                         const std::vector<std::string>& primary_key) {
  EnableLanceSql(session);
  auto schema = ScanLance(session, path).schema();
  detail::CatalogAccess::RegisterFileEntry(session, "lance", std::move(name), {path}, std::move(schema), false, primary_key);
}
}  // namespace quixote
