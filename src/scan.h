// SPDX-License-Identifier: MIT
#pragma once
#include "runtime.h"
#include "expression.h"
#include "batch.h"
#include <algorithm>
#include <atomic>
#include <optional>

namespace quixote::detail {
enum class ScanStatus { Ready, Waiting, Finished, Yield, Skipped };
class RuntimeFilter;
struct ScanKeyFilter {
  size_t column;  // Index in the eager column list.
  const RuntimeFilter* filter;
};
// What a context has seen of one of these filters. A join that compares the keys of all rows itself can do without it, and if nearly every
// row passes, a test of each one costs more than it saves.
struct KeyTrial {
  uint64_t tested = 0, left_out = 0;  // rows since the last decision
  uint64_t rest = 0;                  // rows that pass without a test before the next ones are tested again
};
struct KernelScratch;
struct ProfileSlot;
struct ScanWork {
  // The pipeline owns these per-context filter buffers across I/O suspension.
  const BoundPlan* filter_plan = nullptr;
  std::span<const ScanKeyFilter> runtime_filters{};
  bool fused_reduction = false;
  KernelScratch* scratch = nullptr;
  std::pmr::vector<uint32_t>* selection = nullptr;
  static constexpr std::size_t decode_quantum_bytes = 128U << 10;
  std::size_t read_bytes = 512U << 10;
  std::size_t decode_bytes = decode_quantum_bytes;
  ProfileSlot* filter_profile = nullptr;
  ProfileSlot* scan_profile = nullptr;
  bool count_hidden = false;  // Whether somebody reads ScanResult::hidden.
  // Long texts make fewer rows a batch. A batch has `room` bytes, of which each row takes `row_bytes` and its texts.
  // The scan sets `text_bytes` to what the texts of a row took on average, or at most.
  double room = std::numeric_limits<double>::infinity(), row_bytes = 0, text_bytes = 0;
  // The same for the entries of a dictionary, which are tested once. So a wrong guess costs little there, and what the
  // rows before them took does not count.
  double entry_room = std::numeric_limits<double>::infinity();
  // One for each of `runtime_filters`, or none if all rows have to be tested. The scan counts in them.
  std::span<KeyTrial> key_trials{};
  bool Rests(size_t key) const { return key < key_trials.size() && key_trials[key].rest; }
  bool TestsKeys() const {
    for (size_t k = 0; k < runtime_filters.size(); ++k) if (!Rests(k)) return true;
    return false;
  }
  uint64_t tested_rows = 0;  // For how many rows the scan has just evaluated the predicates.
  bool cut = false;          // Whether there were more rows than fit.
  // Rows that leave unseen take no room. A call can pass so many of them, if that is more than it may take.
  uint64_t unseen_rows = 0;
  // Whether so many rows fit, with more texts of `bytes` together.
  bool Fits(uint64_t rows, double bytes) const { return (row_bytes + text_bytes) * static_cast<double>(rows) + bytes <= room; }
};
// What a scan knows of rows that it has skipped, for the summaries of its projection.
struct ScanSummary {
  explicit ScanSummary(std::pmr::memory_resource* resource) : extremes(resource), present(resource) {}
  std::pmr::vector<Column> extremes;  // Two rows for each output: its least and its greatest value, or two NULLs.
  std::pmr::vector<uint64_t> present;  // For each output, how many values are not NULL.
};
// What metadata say of all values of a column.
struct ColumnTotals {
  uint64_t present = 0;  // How many are not NULL.
  std::shared_ptr<const BoundExpr> least, greatest;  // Constants, or null if there is no value.
};
struct ScanTotals {
  uint64_t rows = 0;
  std::vector<std::optional<ColumnTotals>> columns;  // For each that was asked for. Nothing if the metadata do not tell.
};
struct ScanResult {
  ScanStatus status;
  // Of a Ready slice without a `selection`: the projection's filters if it is filtering, and
  // its outputs if not. The pipeline reads that many of them. With a `selection` it reads none.
  std::span<const Column> columns;
  uint64_t rows, ordinal;
  // When present the scan has already evaluated all predicates for this slice.
  std::optional<std::span<const uint32_t>> selection{};
  // Of a Skipped slice, if the query needs to know more about it than that. Valid until Next, as `columns` are.
  const ScanSummary* summary = nullptr;
  // The first can also be set while a context waits: it reads for its next row group then,
  // so the rows of the last one are complete.
  bool first_in_group = false, last_in_group = false;
  // How many of `rows` the scan hides from the query. EstimatedRows leaves them out, and so do a profile and
  // whoever compares with the estimate. Only counted if the work asks for it.
  uint64_t hidden = 0;
};
struct ScanOutput {
  std::span<const Column> columns;
  bool compacted;
};
// The stage that reads a scan.
class ScanOwner {
 public:
  // Keeps the stage in place, and with it the scan, its plan and its filters.
  virtual std::shared_ptr<const void> Keep() const = 0;

 protected:
  ~ScanOwner() = default;
};

// Private execution seam. Next runs on CPU; storage requests use StartIO.
// Contexts have exclusive state. Ready batches are nonempty; ordinals are source
// row offsets, so a batch advances source order by its unfiltered row count.
// Skipped advances that same source order without publishing or hydrating rows.
// Work counters separately charge reads and codec input/output progress across
// the whole invocation. One codec operation may overshoot its remaining allowance.
// Yield reschedules CPU work. Nonterminal Waiting requires a wakeup or accepted I/O.
// max_rows is the positive remainder of the CPU invocation's row budget. A
// Ready slice must fit it; page boundaries may produce a smaller slice. Column
// views remain valid until the next Next call on that context. Output buffers
// are immutable and can escape through Project's owning batch.
// With little memory not all contexts read a file at once, see State::MayRead() in parquet/scan.cc. The number of contexts that
// read, and what they need together. What those of them still take that have not returned rows yet, and what the rows of the
// others take in the next stage. How many rest, and how often there was room for one of these.
struct ReaderCounts {
  std::atomic<uint32_t> readers{0}, resting{0}, room{0};
  std::atomic<uint64_t> needed{0}, starting{0}, passing{0};
  // Rows of a reader that has ended can still hold its memory. They are in one of these queues, or a step works on them. A
  // step can take them out of a queue just before this looks there, and put them into another one just after. So it starts over
  // if any step has begun or ended meanwhile. To say "in use" would be wrong then: maybe nobody is left to wake the caller.
  bool InUse() const {
    for (;;) {
      const auto before = steps.load(std::memory_order_seq_cst);
      if (static_cast<uint32_t>(before) || std::ranges::any_of(queues, [](const auto* full) { return full->load(std::memory_order_seq_cst); })) return true;
      if (steps.load(std::memory_order_seq_cst) == before) return false;
    }
  }
  void BeginStep() { steps.fetch_add(1, std::memory_order_seq_cst); }
  void EndStep() { steps.fetch_add((uint64_t{1} << 32) - 1, std::memory_order_seq_cst); }
  std::vector<const std::atomic<bool>*> queues;
  std::atomic<uint64_t> steps{0};  // How many run now, in the low half, and how many have ended.
  std::atomic<bool> held_back{false};  // Nobody reads, and somebody waits until nothing is in use.
};

class ScanState {
 public:
  virtual ~ScanState() = default;
  // For a scan with ScanPlan::CountsReaders(). Several scans that run at the same time count their readers together, so that
  // only the first one of all of them starts without room. Comes before the first Next.
  virtual void ShareCounts(std::shared_ptr<ReaderCounts>) {}
  // For a scan with ScanPlan::ReadsHostFiles(). Comes before the first Next.
  virtual void SetOwner(const ScanOwner&) {}
  // Nobody needs more rows. Interrupts reads of the application and does not wait for them. On any thread.
  virtual void RequestCancel() noexcept {}
  // The stage does not look at what this context got from Next any more if RequestCancel has come. After each step that
  // has used all of it.
  virtual void Leave(std::size_t /*context*/) noexcept {}
  // Whether the application reads for this context now. The runtime does not wait for that, so the stage is called
  // meanwhile, and has to leave the context alone.
  virtual bool IsReading(std::size_t /*context*/) const { return false; }
  // Whether Next has nothing for this context for now, until another one or the caller goes on. The query is woken then.
  // A stage asks before it gives the context a place for its rows, which others may wait for.
  virtual bool HasToRest(const QueryState&, std::size_t /*context*/) const { return false; }
  // The same, and the only reason is that there is no room. Then the scan wakes the query as soon as there is.
  virtual bool HasNoRoom(std::size_t /*context*/) const { return false; }
  // Whether `rows` rows that this context and others have read can wait for their turn, and one more batch, beside all that the
  // readers need. Only the context itself asks.
  virtual bool OneMoreCanWait(std::size_t /*context*/, uint64_t /*rows*/) const { return true; }
  // The caller takes the rows as they come, and may want only the first ones. Comes before the first pull.
  virtual void CallerMayStop() {}
  // Called before the first pull. A scan without metadata bounds may check
  // the key during execution. Only mark groups in Next if their interiors
  // are proven disjoint from all other groups, including other files.
  virtual bool EnableKeyOrderCheck(size_t /*column*/) { return false; }
  // Whether the values of this column of the files are surely not in order over all rows that Next returns, also if each part is
  // sorted. False if nobody knows. On any thread.
  virtual bool IsOutOfOrder(size_t /*column*/) const { return false; }
  virtual ScanResult Next(QueryState&, std::size_t context, uint64_t max_rows,
                          ScanWork&) = 0;
  // The first source row that Next would return on this context, which is not reading at the moment. For
  // one between two ranges, that is the start of the next range that any context takes. no_more_rows if
  // Next has nothing but Finished for this context, and nothing if the scan cannot say.
  static constexpr uint64_t no_more_rows = UINT64_MAX;
  virtual std::optional<uint64_t> NextOrdinal(std::size_t /*context*/) const { return {}; }
  // For a consumer that may soon have enough, while the rows before `ordinal` are out. If reads are slow, those of the first part
  // that is still open should not wait behind many others. So only as many parts can be open as have ended, and `more`. This gives
  // the source row that has to be out before this context takes another part, or nothing if it need not wait.
  virtual std::optional<uint64_t> WaitsForRow(std::size_t /*context*/, uint64_t /*ordinal*/, std::size_t /*more*/) const { return {}; }
  // Consume all rows and borrow immutable source-positioned output, or miss
  // without advancing any payload. Call once after Ready, instead of Hydrate.
  virtual std::optional<std::span<const Column>> BorrowOutput(std::size_t context,
                                                             uint32_t rows) = 0;
  // A fused decimal reduction can consume source-positioned 4/8-byte decimal
  // columns, including decoded pages. A miss leaves all payloads for Hydrate.
  virtual std::optional<std::span<const Column>> ReadNarrowDecimalOutput(std::size_t,
                                                                         uint32_t) { return {}; }
  // For a filtered scan, Next returns filter columns. Hydrate immediately follows
  // on the same context. Output is compacted to survivors, or retains source
  // positions with compacted=false when borrowing avoids materialization.
  // Both consume every source row, including when selection is empty.
  virtual ScanOutput Hydrate(std::size_t context, uint32_t rows,
                             std::span<const uint32_t> selection) = 0;
  // Additional charged storage after Open, including growth and lease overlap.
  // cap means no certificate. Consumers must not retain the input batches.
  virtual uint64_t ReductionWorkingBytes(uint64_t cap) const { return cap; }
  // For an in-memory scan whose output slots each share a single validated
  // dictionary across all batches, returns that dictionary per output slot (or
  // nullptr for slots that do not). May open the scan; call without locks held.
  virtual std::vector<std::shared_ptr<const NestedColumns>> SharedOutputDictionaries() { return {}; }
  // Conservative lower-bound estimate of rows passing `filter_plan.predicates`
  // from a small sample of an in-memory scan, or nullopt if unsure. Call
  // without locks held after SharedOutputDictionaries().
  virtual std::optional<uint64_t> EstimatePassingRows(const BoundPlan& /*filter_plan*/,
                                                      KernelScratch& /*scratch*/) { return {}; }
#if defined(__APPLE__)
  // Called before publication only when the complete reduction bound fits.
  virtual void EnableAdaptiveIO() {}
#endif
};
struct ScanColumnStats {
  bool has_int_bounds = false;
  int64_t min_int = 0;
  int64_t max_int = 0;
  int64_t null_count = -1;  // -1 when unknown across surviving groups
  bool has_total_bounds = false;
  int64_t total_min_int = 0;
  int64_t total_max_int = 0;
};
struct ScanFilterEstimate {
  uint64_t total_rows = 0;
  uint64_t surviving_rows = 0;
  size_t total_groups = 0;
  size_t surviving_groups = 0;
  std::vector<ScanColumnStats> columns;
};

// What it takes to read whole columns, estimated from metadata.
struct ScanCosts {
  struct Column {
    double bytes = 0;  // To decompress and to decode: the size in the file, and that without compression.
    double plain = 0;  // Without compression.
    double pages = 1;  // The scan leaves out a page that has no row it needs.
  };
  double rows = 0, parts = 1;  // Statistics can exclude a part of the rows as a whole.
  // Of these columns together, decoded. The two differ if the size of a text column is not known.
  double row_bytes = 0, most_row_bytes = 0;
  std::vector<Column> columns;
};

// Set as soon as a scan reads a file of the application. Before that, no query has to look for one in its plan.
inline std::atomic<bool> host_files_seen{false};

// A column of a file that Quixote cannot read. It is not in the schema of the scan.
struct UnreadColumn {
  size_t place;           // Among all columns of the file.
  std::string name, type, why;  // The type as the file or the data call it, and a sentence for an error.
  bool is_struct;
  ErrorCode code = ErrorCode::NotImplemented;
  bool no_values = false;  // Its type has none, as that of a column of only None in PyArrow.
  bool nullable = true;
  bool operator==(const UnreadColumn&) const = default;
};
using UnreadColumns = std::vector<UnreadColumn>;
// Where the `count` columns that can be read stand among all of them. Null if there are no others.
inline std::vector<size_t> PlacesOfOthers(const UnreadColumns* unread, size_t count) {
  std::vector<size_t> places;
  places.reserve(count);
  for (size_t place = 0, next = 0; places.size() < count; ++place) {
    if (unread && next < unread->size() && (*unread)[next].place == place) ++next;
    else places.push_back(place);
  }
  return places;
}

// A field of a struct in a column. `path` has its place in the struct, then its place in that field if this is a struct too, and
// so on. It does not go through a list or a map.
struct FieldPath {
  size_t column;
  std::vector<size_t> path;
  auto operator<=>(const FieldPath&) const = default;
};

// A value that a scan computes from the texts of one column: see ScanPlan::WithEntryValues.
struct EntryValue {
  size_t column;                              // of the scan, with the texts
  std::shared_ptr<const BoundExpr> value;     // reads them as its column 0
  std::shared_ptr<const BoundExpr> original;  // the same over the columns of the scan
  // A value that is a text has at most about `times` as many bytes as the text that it is made of, and `bytes` more.
  double times = 1, bytes = 0;
};

// What a query reads of a nested value: all of it, or only some fields of the structs in it. Of a list it always knows the number of
// elements, and of each value whether it is NULL.
struct Parts {
  bool all = true;
  std::vector<size_t> places;  // Of the fields of a struct, in their order, or 0 for the elements of a list.
  std::vector<Parts> parts;    // What is read of each.
  bool operator==(const Parts&) const = default;
};
// The type of a value of which only these parts are read.
Type Narrowed(const Type& type, const Parts& parts);

// Whether it is known before the first row that a column has no value: not known, or all rows are null, or its type has none.
enum class NoValues : uint8_t { Unknown, InRows, OfType };

class ScanPlan {
 public:
  virtual ~ScanPlan() = default;
  virtual const Schema& schema() const = 0;
  // The columns that the files have besides, in their order, or null if there are none. Whoever plans a query over all
  // columns must not leave them out without a word.
  virtual std::shared_ptr<const UnreadColumns> unread() const { return nullptr; }
  virtual const char* ProfileName() const { return "Scan"; }
  // Whether the application reads any of the files. Then a stage tells its ScanState when to stop.
  virtual bool ReadsHostFiles() const { return false; }
  // Whether not more contexts read than there is memory for.
  virtual bool CountsReaders() const { return false; }
  // Two execution-local views may reuse pages when the first scan feeds the
  // build side of a join and the second scans the same open file afterwards.
  virtual std::pair<std::shared_ptr<ScanPlan>, std::shared_ptr<ScanPlan>>
  ReusePagesWith(const ScanPlan&, bool /*complete_semi_probe*/) const { return {}; }
  // An unfiltered build can release a probe after observing every integer key
  // in a covering range. The callback runs before the build emits its last batch.
  using PublishRange = std::function<void(QueryState&, int64_t, int64_t)>;
  virtual std::shared_ptr<ScanPlan> ObserveCoveringRange(size_t, size_t, const ScanPlan&, size_t,
                                                        PublishRange) const { return {}; }
  // Complete row groups belong to one context. When certified for this key,
  // only their endpoints can also belong to any other row group.
  virtual bool HasDisjointKeyInteriors(size_t) const { return false; }
  // Distributed endpoints from ordered row groups, for estimating the cost of
  // a second membership check. A scan may decline to supply a sample.
  virtual size_t SampleKeyBounds(size_t, std::span<int64_t>) const { return 0; }
  // A true result commits this scan to dropping null keys and applying Mask
  // to every delivered row for this binding. An exact bitmap can settle a
  // single-key semi join when the scan enforces it.
  virtual bool NeedsRuntimeFilter(size_t, const RuntimeFilter&) const { return false; }
  // The bounds of an integer column without nulls, if a caller may start to
  // filter it through ScanWork::runtime_filters between two calls of Next.
  virtual std::optional<std::pair<int64_t, int64_t>> LateFilterBounds(size_t) const { return {}; }
  // Complete charged scan storage, including Open. cap means no certificate.
  virtual uint64_t ReductionWorkingBytes(const ScanProjection&, std::size_t contexts,
                                         uint64_t cap) const { return cap; }
  // Whether contexts that read in parallel can hand on the rows in order without waiting for
  // each other for long, if each can hold back about this many rows until its turn.
  virtual bool KeepsOrderWithin(uint64_t /*rows*/) const { return true; }
  // Whether this scan can fetch an arbitrary sorted set of rows by global source position.
  virtual bool CanFetchPositions() const { return false; }
  // Such positions from which on it reads some rows without much work for those before them. They are spread over all rows that
  // the metadata do not rule out for these conditions, `rows` in all. Positions go up to `end`. They count hidden rows, which
  // `rows` does not.
  struct CheapReads { std::vector<uint64_t> begins; uint64_t rows = 0, end = 0; };
  virtual CheapReads CheapPositions(std::span<const std::shared_ptr<const BoundExpr>> /*predicates*/) const { return {}; }
  // The first position from this one on whose row is not hidden. It can be behind the last one.
  virtual uint64_t NextVisible(uint64_t position) const { return position; }
  // How many bytes the texts of a column, or in a nested one, take at most in the rows that the metadata do not rule out for these conditions.
  // It can be more, and is not `certain`, if a file has a text that repeats only once and does not say so, or does not have the column.
  struct TextSize { double bytes = 0; bool certain = false; };
  virtual TextSize TextBytes(size_t /*column*/, std::span<const std::shared_ptr<const BoundExpr>> /*predicates*/) const { return {}; }
  // Whether metadata tell that each part of the file has at most one different value of a column for 256 rows.
  virtual bool HasFewValues(size_t /*column*/) const { return false; }
  // About how many different values a column has at most, if it has few: then each one has many rows. It can be several times the real number,
  // but is rarely less. As many as there are rows if it has many: a writer uses dictionaries for a column with few. Nothing if nobody knows.
  virtual std::optional<double> MostValues(size_t /*column*/) const { return {}; }
  // Whether the texts of a column come as the numbers of dictionary entries to a step that takes these. Then a row with such a text costs
  // little to hand on.
  virtual bool ComesAsNumbers(size_t /*column*/) const { return false; }
  // Whether these dictionaries have at most one entry for four rows, so that it is less work to compute something for each entry than for each row.
  // With more entries it took up to 1.25 times the instructions. To find out can take a call of the application.
  virtual bool HasFewEntries(size_t /*column*/) const { return false; }
  // Nothing if metadata does not tell.
  virtual std::optional<ScanCosts> CostsOf(std::span<const size_t> /*columns*/) const { return {}; }
  // Whether the scan can test rows against a top-K whose first sort key is this column.
  virtual bool CanUseCutoff(size_t /*column*/) const { return false; }
  // A scan that can supply lengths directly may replace exclusive uses of
  // ByteLength(column) with an Int64 output slot after input pruning.
  virtual void ProjectByteLengths(BoundPlan&, ScanProjection&) const {}
  // A scan that can hand over the numbers of dictionary entries may call the function of this name.
  virtual void ProjectCodedText(const BoundPlan&, ScanProjection&) const {}
  // True for a scan plan produced by FetchPositions (or a deferred proxy for one).
  virtual bool IsPositionFetch() const { return false; }
  // Whether the metadata say that no row has a null in this column. False if they do not tell.
  virtual bool HasNoNulls(size_t /*column*/) const { return false; }
  virtual NoValues HasNoValues(size_t /*column*/) const { return NoValues::Unknown; }
  // Whether Next leaves out rows of the source even if the query has no condition.
  virtual bool HidesRows() const { return false; }
  // How many row groups of files that the application reads can have a row for `predicates`, but at most `most`.
  virtual size_t HostGroups(std::span<const std::shared_ptr<const BoundExpr>> /*predicates*/, size_t /*most*/) const { return 0; }
  // Total row count from metadata when known without reading data. It is exact, or an error follows if there are more rows:
  // that a sum fits is proven with it, see distinct_steps.cc. What an application says of its table is no such number.
  virtual std::optional<uint64_t> EstimatedRows() const { return {}; }
  // The most that one context holds of its input while it reads these columns,
  // other than the text it decodes. Nothing if the scan cannot tell.
  virtual std::optional<uint64_t> LargestReadBytes(const ScanProjection&, uint64_t /*cap*/) const { return {}; }
  // Removes conditions that metadata proves for every row that the others leave.
  // Column indices are in scan schema coordinates.
  virtual void DropSettled(std::vector<std::shared_ptr<const BoundExpr>>& /*predicates*/) const {}
  // Metadata-only filter selectivity and surviving-group column bounds without data I/O.
  // Predicate column indices must be in scan schema coordinates. `wanted` has an entry for
  // each column of the schema. The bounds of a column that is not wanted stay unknown,
  // because reading them from a large footer takes most of the time to plan a join.
  // Who needs only a rough number asks for a sample of at most `most_groups` row groups from all over the scan, as there can be
  // many thousands. Then the surviving rows and groups are scaled up to the whole scan, and bounds can be too narrow.
  virtual std::optional<ScanFilterEstimate> EstimateScan(
      std::span<const std::shared_ptr<const BoundExpr>> /*predicates*/,
      const std::vector<bool>& /*wanted*/, size_t /*most_groups*/ = SIZE_MAX) const {
    return {};
  }
  // What the metadata alone say of all rows, so that a query need not read them. It fails like a scan if a file is no longer
  // the one that was planned. Nothing if that cannot be told, or if the metadata do not describe the rows of a query.
  virtual std::optional<ScanTotals> Totals(std::span<const std::pair<size_t, SummaryNeed>> /*columns*/) const { return {}; }
  // Whether the rows are in memory, like those of a table.
  virtual bool IsInMemory() const { return false; }
  // So many rows from each of `begins`, which increase. A piece can come in several batches, and each says to which one it
  // belongs. They have the whole schema, but only the wanted columns have values. Nothing if the scan has none at hand.
  struct PartOfPiece {
    size_t piece;
    Batch batch;
  };
  virtual std::optional<std::vector<PartOfPiece>> SomeRows(const std::vector<bool>& /*wanted*/, std::span<const uint64_t> /*begins*/,
                                                     uint64_t /*rows*/) const { return {}; }
  // Some rows for the planner, if the metadata do not tell how many pass a condition: `rows` from a few places, which are spread
  // over all rows that the metadata leave for these conditions. Always the same places. All of it happens on this thread and in at most
  // `memory` bytes. It takes nothing of the runtime, where all threads and all memory can belong to a query that waits for this plan. Nothing
  // if nobody knows how long a read takes. It can fail where the query does not. With four row groups or more the rows are the first ones of
  // theirs. If each row group is sorted, these have its least values. `inside` gives those of two places inside of row groups, and nothing
  // where the other places are there anyway.
  struct SomeOfFile {
    std::vector<Column> columns;  // Those that are not wanted have no values.
    uint32_t rows;
    uint32_t places = 1;  // For how many of the places these rows stand.
  };
  virtual std::vector<SomeOfFile> ReadSome(const std::vector<bool>& /*wanted*/, std::span<const std::shared_ptr<const BoundExpr>> /*predicates*/,
                                           uint32_t /*rows*/, uint64_t /*memory*/, bool /*inside*/ = false) const { return {}; }
  // The same scan with one more column for each of these fields, behind its own ones. So a query can read a field without the
  // rest of its struct, and test it like any other column. A field that is itself nested comes as its struct with nothing else
  // in it. Null if the scan cannot do that.
  virtual std::shared_ptr<ScanPlan> WithFields(std::span<const FieldPath>) const { return {}; }
  // The same scan with one more column for each of these values, behind its own ones. Where the texts come as the numbers of dictionary entries,
  // it computes a value once for each entry, and a value that is a text comes as such a number again. Null if the scan cannot do that.
  virtual std::shared_ptr<ScanPlan> WithEntryValues(std::span<const EntryValue>) const { return {}; }
  // Those of this scan, in the order of their columns. These are the last ones of the schema.
  virtual std::span<const EntryValue> EntryValues() const { return {}; }
  // The same scan with fewer fields in its nested columns, which have the types from Narrowed(). `parts` has one entry for each
  // column. Null if the scan cannot do that.
  virtual std::shared_ptr<ScanPlan> WithParts(std::span<const Parts> /*parts*/) const { return {}; }
  // Build a scan over the same schema that delivers exactly the rows at the
  // strictly increasing global source positions, in position order.
  virtual std::shared_ptr<ScanPlan> FetchPositions(
      std::shared_ptr<const std::pmr::vector<uint64_t>>) const { return {}; }
  virtual std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>,
      const ScanProjection&, std::size_t contexts, std::span<const ScanKeyFilter>) const = 0;
};
}  // namespace quixote::detail
