// SPDX-License-Identifier: MIT
#include "interchange/table_scan.h"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <exception>
#include <map>
#include <mutex>
#include <numeric>
#include <optional>
#include <tuple>

#include "batch.h"
#include "interchange/dictionary_keys.h"
#include "pipeline.h"
#include "profile.h"
#include "query.h"
#include "runtime.h"
#include "scan.h"
#include "scan_predicate.h"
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

// A dictionary of a key column. Only the check of its offsets comes later.
struct Dictionary {
  std::shared_ptr<const NestedColumns> entries;
  enum Offsets : uint8_t { kUnknown, kAscend, kBroken };
  mutable std::atomic<Offsets> offsets{kUnknown};
  // The threads that need it at the same time each look, instead of waiting for one of them.
  bool Ascends() const {
    auto known = offsets.load(std::memory_order_relaxed);
    if (known == kUnknown) {
      const bool ok = OffsetsAscend(*entries);
      if (ok && entries->dictionary_identity)
        entries->dictionary_identity->offsets_valid.store(true, std::memory_order_release);
      offsets.store(known = ok ? kAscend : kBroken, std::memory_order_relaxed);
    }
    return known == kAscend;
  }
};

// A text column that a grouping reads as the numbers of dictionary entries. The scan makes these before any thread reads, and
// nothing in them changes until it ends.
struct KeyColumn {
  KeyColumn(const std::shared_ptr<const ForeignBatches>& batches, const Field& field, size_t column,
            const std::shared_ptr<QueryBudget>& budget)
      : field(field), texts(*batches, std::span(&column, 1)) {
    if (!HasTextEntries(schema())) return;
    using Place = std::tuple<const void*, const void*, int64_t, int64_t>;
    // All batches stay where they are, so what is at the same place is the same.
    std::map<Place, uint32_t> known;
    std::vector<size_t> first;  // For each dictionary, the first batch that has it, and whether there are more.
    std::vector<bool> shared;
    Place last{};
    uint64_t rows = 0, entries = 0;
    of_batch.assign(batches->arrays.size(), kTexts);
    for (size_t i = 0; i < of_batch.size(); ++i) {
      const auto& array = batches->arrays[i];
      if (!array.length) continue;
      rows += static_cast<uint64_t>(array.length);
      const auto* values = Array(array) ? Array(array)->dictionary : nullptr;
      if (!values || values->length <= 0 || values->length > UINT32_MAX || values->n_buffers != 3 || !values->buffers) continue;
      const Place place{values->buffers[1], values->buffers[2], values->offset, values->length};
      if (place == last) {
        of_batch[i] = of_batch[i - 1] == kTexts ? known.at(place) : of_batch[i - 1];
        shared[of_batch[i]] = true;
        continue;
      }
      // A thread begins a new table whenever another dictionary follows.
      entries += static_cast<uint64_t>(values->length);
      last = place;
      const auto [at, fresh] = known.try_emplace(place, static_cast<uint32_t>(first.size()));
      if (fresh) first.push_back(i);
      shared.resize(first.size());
      if (!fresh) shared[at->second] = true;
      of_batch[i] = at->second;
    }
    use = !first.empty() && WorthADictionary(static_cast<int64_t>(std::min<uint64_t>(entries, INT64_MAX)), rows);
    if (!use) return;
    // One that a single thread reads needs no description that others can find. There can be thousands of these.
    dictionaries.resize(first.size());
    for (size_t d = 0; d < first.size(); ++d) {
      if (!shared[d] && static_cast<uint64_t>(batches->arrays[first[d]].length) <= kPartRows) continue;
      try {
        auto made = std::make_unique<Dictionary>();
        made->entries = Describe(batches, first[d], budget);
        dictionaries[d] = std::move(made);
      } catch (const EngineError& error) {
        // A damaged one matters only if the query reads a batch that has it. Then this comes again.
        if (error.code() != ErrorCode::Invalid) throw;
      }
    }
  }
  static constexpr uint32_t kTexts = UINT32_MAX;
  const ArrowSchema& schema() const { return *texts.fields.front(); }
  const ArrowArray* Array(const ArrowArray& batch) const { return batch.children[texts.places.front()]; }
  std::shared_ptr<const NestedColumns> Describe(const std::shared_ptr<const ForeignBatches>& batches, size_t batch,
                                                const std::shared_ptr<QueryBudget>& budget) const {
    const std::shared_ptr<void> owner = std::const_pointer_cast<ForeignBatches>(batches);
    return DescribeDictionary(*schema().dictionary, *Array(batches->arrays[batch])->dictionary, field.type, {owner, budget, true});
  }
  Column Read(const std::shared_ptr<const ForeignBatches>& batches, size_t batch, uint64_t begin, uint64_t rows,
              const std::shared_ptr<QueryBudget>& budget) const {
    const auto* known = dictionaries[of_batch[batch]].get();
    auto entries = known ? known->entries : Describe(batches, batch, budget);
    const bool ascends = known ? known->Ascends() : OffsetsAscend(*entries);
    const auto& array = batches->arrays[batch];
    const std::shared_ptr<void> owner = std::const_pointer_cast<ForeignBatches>(batches);
    return ReadKey(schema(), *Array(array), field, array.offset + static_cast<int64_t>(begin), static_cast<int64_t>(rows),
                   {owner, budget, true}, std::move(entries), ascends);
  }
  std::shared_ptr<const NestedColumns> SharedDictionary(const ForeignBatches& batches) const {
    if (!use || dictionaries.size() != 1 || !dictionaries[0]) return nullptr;
    for (size_t i = 0; i < of_batch.size(); ++i)
      if (batches.arrays[i].length > 0 && of_batch[i] != 0) return nullptr;
    return dictionaries[0]->Ascends() ? dictionaries[0]->entries : nullptr;
  }
  Field field;
  Selected texts;
  std::vector<std::unique_ptr<const Dictionary>> dictionaries;  // Null if the thread that reads the batch describes it.
  std::vector<uint32_t> of_batch;                               // Or kTexts, if the texts of the batch are read.
  bool use = false;
};

// A column of the table, as a key or with its texts.
struct Wanted {
  size_t column;
  const KeyColumn* key = nullptr;
  bool Is(const Wanted& other) const { return column == other.column && key == other.key; }
};

// Columns that are read together.
struct ColumnSet {
  ColumnSet(const ForeignBatches& batches, std::span<const size_t> asked, std::span<const Wanted> wanted)
      : size(wanted.size()), others(batches, Others(asked, wanted)) {
    for (size_t slot = 0; slot < size; ++slot) {
      if (wanted[slot].key) keys.push_back({slot, wanted[slot].key});
      else slots.push_back(slot);
    }
  }
  // Where those that are not keys are among the columns that the application was asked for.
  static std::vector<size_t> Others(std::span<const size_t> asked, std::span<const Wanted> wanted) {
    std::vector<size_t> out;
    for (const auto& w : wanted) if (!w.key) out.push_back(static_cast<size_t>(std::ranges::find(asked, w.column) - asked.begin()));
    return out;
  }
  size_t size;
  std::vector<std::pair<size_t, const KeyColumn*>> keys;
  std::vector<size_t> slots;  // Of the others.
  Selected others;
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
      : table_(std::move(table)), budget_(std::move(budget)), filtering_(projection.filtering), wanted_filters_(projection.filters),
        wanted_outputs_(projection.outputs), coded_text_(projection.coded_text), coded_filters_(projection.coded_filters) {
    if (!filtering_) wanted_filters_.clear();
    for (const auto* list : {&wanted_filters_, &wanted_outputs_})
      for (const auto column : *list)
        if (std::ranges::find(columns_, column) == columns_.end()) columns_.push_back(column);
    for (size_t i = 0; i < contexts; ++i) contexts_.push_back(std::make_unique<Context>());
  }

  ScanResult Next(QueryState& query, size_t index, uint64_t max_rows, ScanWork& work) override {
    auto& c = *contexts_[index];
    if (columns_.empty()) return Count(max_rows);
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
      Read(*first_columns_, c.current, c.first);
      c.rows = read.rows = c.current.rows;
    }
    c.count = std::min(max_rows, c.rows - c.begin);
    c.row = c.begin;
    c.begin += c.count;
    c.slice.clear();
    if (filtering_) {
      for (const auto at : filters_) c.slice.push_back(At(c.first, at, c.row));
    } else {
      Outputs(c);
      std::swap(c.slice, c.output);
    }
    return {ScanStatus::Ready, c.slice, c.count, c.current.ordinal + c.row};
  }

  std::optional<uint64_t> NextOrdinal(size_t index) const override {
    const auto& c = *contexts_[index];
    if (columns_.empty()) {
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
    if (selection.empty() && ReadsLater() && c.later.empty()) {
      c.output.assign(outputs_.size(), Column{});
      return {c.output, true};
    }
    Outputs(c);
    return {c.output, selection.size() == rows};
  }
  std::vector<std::shared_ptr<const NestedColumns>> SharedOutputDictionaries() override {
    if (columns_.empty()) return {};
    if (!ready_.load(std::memory_order_acquire)) OpenOnce();
    std::vector<std::shared_ptr<const NestedColumns>> result(output_keys_.size());
    for (size_t i = 0; i < output_keys_.size(); ++i)
      if (output_keys_[i]) result[i] = output_keys_[i]->SharedDictionary(*batches_);
    return result;
  }
  std::optional<uint64_t> EstimatePassingRows(const BoundPlan& filter_plan, KernelScratch& scratch) override {
    if (filter_plan.predicates.empty()) return table_->rows;
    if (!filtering_ || !table_->rows || !ready_.load(std::memory_order_acquire)) return {};
    constexpr uint64_t kPieces = 32, kPieceRows = 128;
    const uint64_t all = table_->rows;
    const uint64_t pieces = std::min<uint64_t>(kPieces, (all + kPieceRows - 1) / kPieceRows);
    std::vector<uint64_t> begins(static_cast<size_t>(pieces), 0);
    for (uint64_t p = 1; p < pieces; ++p)
      begins[static_cast<size_t>(p)] = (all - std::min<uint64_t>(all, kPieceRows)) * p / (pieces - 1);
    const auto length = [&](size_t p) {
      return std::min<uint64_t>(kPieceRows, all - std::min<uint64_t>(begins[p], all));
    };
    std::pmr::monotonic_buffer_resource local_mem;
    std::pmr::vector<uint32_t> selection(&local_mem);
    std::vector<Column> first_cols, slice;
    size_t current = 0;
    uint64_t piece_rows = 0, piece_passed = 0;
    double sum = 0.0, squares = 0.0;
    const auto finish_piece = [&] {
      if (!piece_rows) return;
      const double share = static_cast<double>(piece_passed) / static_cast<double>(piece_rows);
      sum += share;
      squares += share * share;
      piece_rows = piece_passed = 0;
    };
    try {
      FindPieces(batches_->arrays.size(), begins, length,
                 [&](size_t i) { return static_cast<uint64_t>(batches_->arrays[i].length); },
                 [&](size_t piece, size_t batch, uint64_t row, uint64_t count) {
        if (std::exchange(current, piece) != piece) finish_piece();
        Read(*first_columns_, Part{batch, row, count, 0}, first_cols);
        slice.clear();
        for (const auto at : filters_) slice.push_back(first_cols[at]);
        piece_passed += SelectRows(scratch, filter_plan, slice, 0, count, selection, nullptr).size();
        piece_rows += count;
      });
    } catch (const EngineError& error) {
      if (error.code() == ErrorCode::Cancelled) throw;
      return {};
    }
    finish_piece();
    if (!pieces) return {};
    const double mean = sum / static_cast<double>(pieces);
    const double variance = std::max(0.0, squares / static_cast<double>(pieces) - mean * mean);
    const double spread = std::sqrt(variance / static_cast<double>(pieces));
    const double conservative = mean - spread;
    if (conservative <= 0.0) return 0;
    return static_cast<uint64_t>(conservative * static_cast<double>(all));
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
    std::vector<Column> first, later, slice, output;
    void Drop() {
      slice.clear();
      output.clear();
      first.clear();
      later.clear();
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
    batches_ = table_->open(columns_);
    CheckBatches(*batches_, table_->schema, columns_);
    ChooseColumns();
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

  // What is read first, what only if a row passes, and which keys come as numbers.
  void ChooseColumns() {
    const auto contains = [](const std::vector<size_t>& set, size_t column) { return std::ranges::find(set, column) != set.end(); };
    const auto wanted = [&](size_t column, const std::vector<size_t>& coded) {
      Wanted out{column};
      if (!contains(coded, column)) return out;
      auto key = std::ranges::find(keys_, column, [](const auto& known) { return known.first; });
      if (key == keys_.end()) {
        const auto place = static_cast<size_t>(std::ranges::find(columns_, column) - columns_.begin());
        keys_.emplace_back(column, std::make_unique<const KeyColumn>(batches_, table_->schema.fields[column], place, budget_));
        key = std::prev(keys_.end());
      }
      if (key->second->use) out.key = key->second.get();
      return out;
    };
    std::vector<Wanted> first, later;
    const auto find = [](const std::vector<Wanted>& set, const Wanted& column) {
      return std::ranges::find_if(set, [&](const Wanted& other) { return other.Is(column); });
    };
    const auto add = [&](std::vector<Wanted>& set, const Wanted& column) {
      const auto at = find(set, column) - set.cbegin();
      if (at == std::ssize(set)) set.push_back(column);
      return static_cast<size_t>(at);
    };
    for (const auto column : wanted_filters_) filters_.push_back(add(first, wanted(column, coded_filters_)));
    for (const auto column : wanted_outputs_) {
      const auto output = wanted(column, coded_text_);
      const bool early = !filtering_ || find(first, output) != first.cend();
      outputs_.push_back({early, add(early ? first : later, output)});
      output_keys_.push_back(output.key);
    }
    first_columns_.emplace(*batches_, columns_, first);
    later_columns_.emplace(*batches_, columns_, later);
  }

  void Read(const ColumnSet& set, const Part& part, std::vector<Column>& out) {
    BudgetResource scratch(budget_);
    const auto read = [&](const Selected& columns) {
      return ImportBatch(budget_, &scratch, ReadRows(batches_, columns, part.batch, part.begin, part.rows), false);
    };
    // Even without columns, this checks the batch itself.
    const auto others = read(set.others);
    std::vector<Column> columns(set.size);
    for (size_t i = 0; i < set.slots.size(); ++i) columns[set.slots[i]] = Columns(others)[i];
    for (const auto& [slot, key] : set.keys)
      columns[slot] = key->of_batch[part.batch] == KeyColumn::kTexts ? Columns(read(key->texts)).front()
                                                                     : key->Read(batches_, part.batch, part.begin, part.rows, budget_);
    out = std::move(columns);
  }
  static Column At(std::span<const Column> columns, size_t column, uint64_t row) {
    auto out = columns[column];
    out.offset += row;
    return out;
  }
  // Without any column the table is not opened.
  bool ReadsLater() const { return later_columns_ && later_columns_->size; }
  void Outputs(Context& c) {
    if (ReadsLater() && c.later.empty()) Read(*later_columns_, c.current, c.later);
    c.output.clear();
    for (const auto& output : outputs_) c.output.push_back(At(output.early ? c.first : c.later, output.at, c.row));
  }

  const std::shared_ptr<const TableInMemory> table_;
  const std::shared_ptr<QueryBudget> budget_;
  const bool filtering_;
  std::vector<size_t> wanted_filters_, wanted_outputs_, coded_text_, coded_filters_;  // See ScanProjection.
  std::vector<size_t> columns_;                                                       // All columns of the table that are read.
  std::mutex open_mutex_;
  std::exception_ptr open_error_;
  std::atomic<bool> ready_{false};
  std::shared_ptr<const ForeignBatches> batches_;
  std::vector<std::pair<size_t, std::unique_ptr<const KeyColumn>>> keys_;
  std::optional<ColumnSet> first_columns_, later_columns_;  // Those that are read at once, and those that wait for a row to pass.
  std::vector<size_t> filters_;                             // Where they are among the first.
  std::vector<Output> outputs_;
  std::vector<const KeyColumn*> output_keys_;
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
  void ProjectCodedText(const BoundPlan& plan, ScanProjection& projection) const override {
    detail::ProjectCodedText(plan, projection, true);
    std::vector<bool> needs_text(projection.filters.size());
    for (const auto& predicate : plan.predicates)
      if (!WorksOnDictionary(*predicate)) VisitColumnRefs(*predicate, [&](size_t slot) { needs_text[slot] = true; });
    for (size_t slot = 0; slot < needs_text.size(); ++slot)
      if (const auto column = projection.filters[slot]; !needs_text[slot] && std::ranges::find(projection.coded_text, column) != projection.coded_text.end())
        projection.coded_filters.push_back(column);
  }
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
