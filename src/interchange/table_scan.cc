// SPDX-License-Identifier: MIT
#include "interchange/table_scan.h"

#include <algorithm>
#include <atomic>
#include <exception>
#include <mutex>
#include <numeric>
#include <optional>

#include "batch.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "runtime.h"
#include "scan.h"
#include "some_rows.h"

namespace quixote::detail::interop {
namespace {
// Threads take at most so many rows at once, from one large batch or from several small ones.
constexpr uint64_t kPartRows = 32768;

// Some of the columns of the batches.
struct Selected {
  Selected(const ForeignBatches& batches, std::span<const size_t> columns) : schema(batches.schema.value) {
    for (const auto column : columns) {
      places.push_back(batches.places.at(column));
      fields.push_back(batches.schema.value.children[places.back()]);
    }
    schema.n_children = static_cast<int64_t>(fields.size());
    schema.children = fields.data();
  }
  Selected(const Selected&) = delete;
  Selected& operator=(const Selected&) = delete;
  std::vector<size_t> places;
  std::vector<ArrowSchema*> fields;
  ArrowSchema schema;  // Not an owner.
};

// `columns` says which columns of `table` the application was asked for.
void CheckBatches(const ForeignBatches& batches, const Schema& table, std::span<const size_t> columns) {
  const auto& schema = batches.schema.value;
  const auto invalid = [] { throw EngineError(ErrorCode::Invalid, "invalid or released Arrow array"); };
  if (!schema.release || !schema.format || std::string_view(schema.format) != "+s") invalid();
  if (std::ranges::any_of(batches.places, [&](size_t place) { return place >= static_cast<size_t>(schema.n_children); })) invalid();
  for (const auto& array : batches.arrays) {
    if (!array.release || array.length < 0 || array.offset < 0 || array.length > INT64_MAX - array.offset ||
        array.n_children != schema.n_children || (array.n_children && !array.children)) invalid();
  }
  // The plan is for the types that the table had before. With others it would read beyond the end of a buffer.
  std::vector<size_t> places(columns.size());
  std::iota(places.begin(), places.end(), size_t{0});
  const Selected selected(batches, places);
  const auto got = ReadSchema(&selected.schema);
  for (size_t i = 0; i < columns.size(); ++i) {
    const auto& want = table.fields[columns[i]];
    if (got.fields[i].type != want.type || (got.fields[i].nullable && !want.nullable))
      throw EngineError(ErrorCode::Type, "the type of an Arrow table has changed since the query was made: column " + want.name + " was " +
                                             want.type.ToString() + " and is " + got.fields[i].type.ToString());
  }
}

// Checks and converts some rows of a batch. The result keeps the memory of the producer.
Batch ReadRows(const std::shared_ptr<const ForeignBatches>& batches, const Selected& columns, size_t index, uint64_t begin, uint64_t rows) {
  struct Part {
    std::shared_ptr<const ForeignBatches> batches;
    std::vector<ArrowArray*> children;
  };
  const auto& whole = batches->arrays[index];
  auto state = std::make_unique<Part>();
  for (const auto place : columns.places) state->children.push_back(whole.children[place]);
  state->batches = batches;
  Owned<ArrowArray> part;
  part.value = whole;
  part.value.offset += static_cast<int64_t>(begin);
  part.value.length = static_cast<int64_t>(rows);
  if (part.value.null_count > 0) part.value.null_count = -1;
  part.value.n_children = static_cast<int64_t>(state->children.size());
  part.value.children = state->children.data();
  part.value.release = [](ArrowArray* array) {
    array->release = nullptr;
    delete static_cast<Part*>(array->private_data);
  };
  part.value.private_data = state.release();
  // Lists and records have all of their items and fields. Each part would check those of the others again.
  const bool cut = begin || static_cast<int64_t>(rows) != whole.length;
  return ReadArray(&columns.schema, &part.value, nullptr, true, cut);
}

class State final : public ScanState {
 public:
  State(std::shared_ptr<const TableInMemory> table, std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts)
      : table_(std::move(table)), budget_(std::move(budget)), filtering_(projection.filtering) {
    const auto add = [](std::vector<size_t>& set, size_t column) {
      const auto at = std::ranges::find(set, column) - set.begin();
      if (at == std::ssize(set)) set.push_back(column);
      return static_cast<size_t>(at);
    };
    if (filtering_) for (const auto column : projection.filters) filters_.push_back(add(first_, column));
    for (const auto column : projection.outputs) {
      // What the condition does not need is only converted if a row passes.
      const bool early = !filtering_ || std::ranges::find(first_, column) != first_.end();
      outputs_.push_back({early, add(early ? first_ : later_, column)});
    }
    for (size_t i = 0; i < contexts; ++i) contexts_.push_back(std::make_unique<Context>());
  }

  ScanResult Next(QueryState& query, size_t index, uint64_t max_rows, ScanWork& work) override {
    auto& c = *contexts_[index];
    if (first_.empty() && later_.empty()) return Count(max_rows);
    if (!ready_.load(std::memory_order_acquire)) OpenOnce();
    while (c.begin == c.rows) {
      c.Drop();
      if (query.IsTerminal()) return {ScanStatus::Yield, {}, 0, 0};
      if (c.part == c.last) {
        const auto claim = next_.fetch_add(1, std::memory_order_relaxed);
        if (claim + 1 >= claims_.size()) return {ScanStatus::Finished, {}, 0, 0};
        c.part = claims_[claim];
        c.last = claims_[claim + 1];
      }
      c.current = parts_[c.part++];
      ProfileScope read(work.scan_profile, "ArrowScan.Read");
      c.first = Read(*first_columns_, c.current);
      c.rows = read.rows = c.current.rows;
    }
    c.count = std::min(max_rows, c.rows - c.begin);
    c.row = c.begin;
    c.begin += c.count;
    c.slice.clear();
    if (filtering_) {
      for (const auto at : filters_) c.slice.push_back(At(*c.first, at, c.row));
    } else {
      Outputs(c);
      std::swap(c.slice, c.output);
    }
    return {ScanStatus::Ready, c.slice, c.count, c.current.ordinal + c.row};
  }

  std::optional<uint64_t> NextOrdinal(size_t index) const override {
    const auto& c = *contexts_[index];
    if (first_.empty() && later_.empty()) {
      const auto row = counted_.load(std::memory_order_relaxed);
      return row < table_->rows ? row : no_more_rows;
    }
    if (!ready_.load(std::memory_order_acquire)) return 0;
    if (c.begin != c.rows) return c.current.ordinal + c.begin;
    if (c.part != c.last) return parts_[c.part].ordinal;
    const auto claim = next_.load(std::memory_order_relaxed);
    return claim + 1 < claims_.size() ? parts_[claims_[claim]].ordinal : no_more_rows;
  }

  std::optional<std::span<const Column>> BorrowOutput(size_t index, uint32_t) override {
    auto& c = *contexts_[index];
    Outputs(c);
    return c.output;
  }
  ScanOutput Hydrate(size_t index, uint32_t rows, std::span<const uint32_t> selection) override {
    auto& c = *contexts_[index];
    if (selection.empty() && !later_.empty() && !c.later) {
      c.output.assign(outputs_.size(), Column{});
      return {c.output, true};
    }
    Outputs(c);
    return {c.output, selection.size() == rows};
  }

 private:
  struct Part {
    size_t batch;
    uint64_t begin, rows, ordinal;
  };
  struct Output {
    bool early;
    size_t at;
  };
  struct alignas(64) Context {
    size_t part = 0, last = 0;  // The parts left of its claim.
    Part current{};
    uint64_t begin = 0, rows = 0;  // The next row of the part, and how many it has.
    uint64_t row = 0, count = 0;   // The rows that Next gave last.
    std::optional<Batch> first, later;
    std::vector<Column> slice, output;
    void Drop() {
      slice.clear();
      output.clear();
      first.reset();
      later.reset();
      begin = rows = 0;
    }
  };

  // One context asks the application, and the others wait for it. If that fails, it fails for all of them. Not with
  // std::call_once, which can leave the others waiting for good after an exception.
  void OpenOnce() {
    std::lock_guard lock(open_mutex_);
    if (open_error_) std::rethrow_exception(open_error_);
    if (ready_.load(std::memory_order_relaxed)) return;
    try {
      Open();
    } catch (...) {
      open_error_ = std::current_exception();
      throw;
    }
  }
  void Open() {
    auto all = first_;
    all.insert(all.end(), later_.begin(), later_.end());
    batches_ = table_->open(all);
    CheckBatches(*batches_, table_->schema, all);
    std::vector<size_t> places(all.size());
    std::iota(places.begin(), places.end(), size_t{0});
    first_columns_.emplace(*batches_, std::span(places).first(first_.size()));
    later_columns_.emplace(*batches_, std::span(places).subspan(first_.size()));
    uint64_t rows = 0, in_claim = 0;
    for (size_t i = 0; i < batches_->arrays.size(); ++i) {
      const auto length = static_cast<uint64_t>(batches_->arrays[i].length);
      for (uint64_t begin = 0; begin < length; begin += kPartRows) {
        const auto count = std::min(kPartRows, length - begin);
        if (claims_.empty() || in_claim + count > kPartRows) {
          claims_.push_back(parts_.size());
          in_claim = 0;
        }
        in_claim += count;
        parts_.push_back({i, begin, count, rows});
        rows += count;
      }
    }
    claims_.push_back(parts_.size());
    if (rows != table_->rows) throw EngineError(ErrorCode::Invalid, "an Arrow table has another number of rows than it said");
    ready_.store(true, std::memory_order_release);
  }

  ScanResult Count(uint64_t max_rows) {
    auto row = counted_.load(std::memory_order_relaxed);
    uint64_t rows;
    do {
      rows = std::min(max_rows, table_->rows - row);
      if (!rows) return {ScanStatus::Finished, {}, 0, 0};
    } while (!counted_.compare_exchange_weak(row, row + rows, std::memory_order_relaxed));
    return {ScanStatus::Ready, {}, rows, row};
  }

  Batch Read(const Selected& columns, const Part& part) {
    const auto batch = ReadRows(batches_, columns, part.batch, part.begin, part.rows);
    BudgetResource scratch(budget_);
    return ImportBatch(budget_, &scratch, batch, false);
  }
  static Column At(const Batch& batch, size_t column, uint64_t row) {
    auto out = Columns(batch)[column];
    out.offset += row;
    return out;
  }
  void Outputs(Context& c) {
    if (!later_.empty() && !c.later) c.later = Read(*later_columns_, c.current);
    c.output.clear();
    for (const auto& output : outputs_) c.output.push_back(At(output.early ? *c.first : *c.later, output.at, c.row));
  }

  const std::shared_ptr<const TableInMemory> table_;
  const std::shared_ptr<QueryBudget> budget_;
  const bool filtering_;
  std::vector<size_t> first_, later_;  // Columns of the table: those that are read at once, and the others.
  std::vector<size_t> filters_;        // Where they are in `first_`.
  std::vector<Output> outputs_;
  std::mutex open_mutex_;
  std::exception_ptr open_error_;
  std::atomic<bool> ready_{false};
  std::shared_ptr<const ForeignBatches> batches_;
  std::optional<Selected> first_columns_, later_columns_;
  std::vector<Part> parts_;
  std::vector<size_t> claims_;  // The first part of each, and the end.
  std::atomic<size_t> next_{0};
  std::atomic<uint64_t> counted_{0};
  std::vector<std::unique_ptr<Context>> contexts_;
};

class Plan final : public ScanPlan {
 public:
  explicit Plan(std::shared_ptr<const TableInMemory> table) : table_(std::move(table)) {}
  const Schema& schema() const override { return table_->schema; }
  const char* ProfileName() const override { return "ArrowScan"; }
  std::optional<uint64_t> EstimatedRows() const override { return table_->rows; }
  bool IsInMemory() const override { return true; }
  // As for a registered table: the rows are memory of the application.
  std::optional<uint64_t> LargestReadBytes(const ScanProjection&, uint64_t) const override { return 0; }
  std::optional<std::vector<PartOfPiece>> SomeRows(const std::vector<bool>& wanted, std::span<const uint64_t> begins, uint64_t rows) const override {
    std::vector<size_t> columns;
    for (size_t c = 0; c < wanted.size() && c < table_->schema.fields.size(); ++c)
      if (wanted[c]) columns.push_back(c);
    if (!table_->look) return {};
    try {
      const auto batches = table_->look(columns, begins, rows);
      if (!batches) return {};
      CheckBatches(*batches, table_->schema, columns);
      std::vector<size_t> places(columns.size());
      std::iota(places.begin(), places.end(), size_t{0});
      const Selected selected(*batches, places);
      const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
      std::vector<PartOfPiece> out;
      // The last pieces can end with the table. If the batches have nothing but the pieces, one follows the other.
      const auto length = [&](size_t piece) { return std::min(rows, table_->rows - std::min(begins[piece], table_->rows)); };
      std::vector<uint64_t> places_of_pieces;
      uint64_t missing = 0;
      for (size_t piece = 0; piece < begins.size(); ++piece) {
        places_of_pieces.push_back(batches->pieces ? missing : begins[piece]);
        missing += length(piece);
      }
      FindPieces(batches->arrays.size(), places_of_pieces, length, [&](size_t i) { return static_cast<uint64_t>(batches->arrays[i].length); },
                 [&](size_t piece, size_t i, uint64_t row, uint64_t count) {
        const auto batch = ReadRows(batches, selected, i, row, count);
        std::vector<Column> all(table_->schema.fields.size());
        for (size_t c = 0; c < columns.size(); ++c) all[columns[c]] = Columns(batch)[c];
        out.push_back({piece, MakeUncheckedBatch(budget, table_->schema, count, all)});
        missing -= count;
      });
      if (missing) return {};  // It has fewer rows than it said.
      return out;
    } catch (const EngineError&) {
      return {};  // If it matters, the query fails when it runs.
    }
  }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(table_, std::move(budget), projection, contexts);
  }

 private:
  const std::shared_ptr<const TableInMemory> table_;
};
}  // namespace

Query ScanTable(const Session& session, std::shared_ptr<const TableInMemory> table) {
  return QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<Plan>(std::move(table))));
}
}  // namespace quixote::detail::interop
