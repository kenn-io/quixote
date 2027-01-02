// SPDX-License-Identifier: MIT
#pragma once
#include "memory.h"
#include <atomic>
#include <algorithm>
#include <cassert>
#include <cstring>
#include <functional>
#include <mutex>
#include <vector>
#include "quixote/batch.h"

namespace quixote::detail {
std::size_t ValueBitWidth(Type type);
struct NestedColumns;
struct Column {
  Column() = default;
  Column(Buffer values, Buffer validity = {}, uint64_t offset = 0, uint8_t value_width = 0,
         Buffer offsets = {}, uint8_t offset_width = 4)
      : values(std::move(values)), validity(std::move(validity)), offset(offset),
        value_width(value_width), offset_width(offset_width), offsets(std::move(offsets)) {}
  Buffer values;
  Buffer validity;
  uint64_t offset = 0;
  // Nonzero only for narrow private decimal scan values; published batches use 0.
  uint8_t value_width = 0;
  uint8_t offset_width = 4;
  Buffer offsets{};
  // Of a nested type. A text column can have one of two others here, and most have none. In a slot that
  // ScanProjection::coded_text names it has only numbers and no text: see Dictionary. In a stored table it can have
  // TextEntries beside its text, so nothing has to know of them. These must go when the buffers are replaced: a column
  // that is computed or copied is a new one. They have no member of their own, because all columns would be larger for it.
  std::shared_ptr<const NestedColumns> children;
  bool ChargedTo(const QueryBudget&) const;
};

// Lazy per-dictionary metadata shared by filter, grouping, and join paths.
struct DictionaryIdentity {
  explicit DictionaryIdentity(std::pmr::memory_resource* resource)
      : id(NextId().fetch_add(1, std::memory_order_relaxed)), canonical(resource) {}
  static std::atomic<uint64_t>& NextId() {
    static std::atomic<uint64_t> next{1};
    return next;
  }
  const uint64_t id;
  std::mutex mutex;
  std::atomic<bool> offsets_valid{false};
  // Packed lock-free empty-string summary: bit 34 = checked, bits 32..33 = count (0, 1, or 2 for >=2),
  // bits 0..31 = single empty code when count == 1.
  std::atomic<uint64_t> empty_info{0};
  std::atomic<bool> identity_checked{false};
  bool unique = false;
  // Empty when unique == true; otherwise canonical[i] maps every entry to one representative code with identical text.
  // Charged to the owning NestedColumns BudgetResource.
  std::pmr::vector<uint32_t> canonical;
};

// Children have their own logical origin. A struct row indexes each child at
// parent.offset + row. List offsets index the child independently of its offset.
struct NestedColumns {
  // Child layouts are checked once before sharing this storage with parent slices.
  static std::shared_ptr<const NestedColumns> Make(const std::shared_ptr<QueryBudget>&,
      const Type&, uint64_t length, const std::function<Column(size_t)>& make_child);
  // The entries of a dictionary, for the columns whose rows are numbers of them.
  static std::shared_ptr<const NestedColumns> MakeDictionary(const std::shared_ptr<QueryBudget>&, const Type& text,
                                                             uint64_t entries, Column texts);
  NestedColumns(std::shared_ptr<BudgetResource> r, const Type& type, uint64_t length)
      : resource(std::move(r)), columns(resource.get()), type(type), length(length) {}
  // Without columns, and so without a resource.
  explicit NestedColumns(const Type& type) : type(type), length(0) {}
  std::shared_ptr<BudgetResource> resource;
  std::pmr::vector<Column> columns;
  Type type;
  uint64_t length;
  mutable std::unique_ptr<DictionaryIdentity> dictionary_identity;
};

// Whether every entry of a dictionary lies within its texts. In one of the application, nobody has looked at the entries that no row has,
// and they can be anything.
bool EntriesAreValid(const NestedColumns& dict) noexcept;
// Counts empty entries in a dictionary (0, 1, or 2 for >=2) and returns the single empty code when count == 1.
std::pair<uint32_t, uint32_t> DictionaryEmptyInfo(const NestedColumns& dict);

// Cooperative multi-context zero-copy uniqueness / canonicalization work for one or more dictionaries.
class DictCanonicalizer {
 public:
  enum class StepResult : uint8_t { Worked, WakeAndContinue, Waiting, Done };

  DictCanonicalizer(std::pmr::memory_resource* resource,
                    std::vector<std::shared_ptr<const NestedColumns>> dicts, size_t contexts);
  // Runs one slice or partition step on `context`.
  StepResult Step(size_t context);
  void Abort() noexcept { aborted_.store(true, std::memory_order_release); }
  bool Aborted() const noexcept { return aborted_.load(std::memory_order_acquire); }
  bool Done() const noexcept { return done_.load(std::memory_order_acquire); }

 private:
  struct Entry { uint32_t h32; uint32_t code; };
  struct Job {
    explicit Job(std::pmr::memory_resource* r) : buckets(r), dups(r) {}
    std::shared_ptr<const NestedColumns> dict;
    std::pmr::vector<std::pmr::vector<std::pmr::vector<Entry>>> buckets;
    std::vector<uint8_t> worker_reserved;
    std::pmr::vector<std::pmr::vector<std::pair<uint32_t, uint32_t>>> dups;
    uint64_t total_slices = 0;
    std::atomic<uint64_t> next_slice{0};
    std::atomic<uint64_t> slices_done{0};
    std::atomic<size_t> next_part{0};
    std::atomic<size_t> parts_done{0};
    std::atomic<uint64_t> dup_count{0};
    std::atomic<uint32_t> empty_count{0};
    std::atomic<uint32_t> empty_code{0};
    std::atomic<bool> finished{false};
  };
  static constexpr size_t kPartitions = 256;
  static constexpr uint64_t kSliceEntries = 65536;
  std::pmr::memory_resource* resource_;
  std::vector<std::shared_ptr<const NestedColumns>> dicts_;
  std::vector<std::unique_ptr<Job>> jobs_;
  size_t workers_ = 1;
  std::atomic<size_t> jobs_done_{0};
  std::atomic<bool> done_{false};
  std::atomic<bool> aborted_{false};
};

// Which entry of a dictionary each row of a text column has. All batches that come from the same dictionary share it, so
// that a grouping can tell by its address that it has met the entries before. Its type is that of the numbers, which no
// other children have.
struct TextEntries : NestedColumns {
  static constexpr uint32_t kMost = 1 << 16;
  static uint8_t WidthFor(uint64_t entries) { return entries <= 256 ? 1 : 2; }
  // Whether a thread that groups so many rows is faster with the numbers. They save it the look at the text of each row, but
  // it looks once at each entry that it meets. Both ways took the same time where it met each entry twice. A few entries
  // cost nothing, and so small tables take the same way as large ones.
  static bool Pays(uint64_t entries, uint64_t rows) { return entries <= 64 || 2 * entries <= rows; }
  // What the numbers may cost. The number of a row takes one byte, or two if there are more than 256 entries. The entries, which have so many
  // `bytes`, take at most half as much again, or a kilobyte, which is about what a batch takes without any values. So a text column takes
  // at most 1.5 or 3 bytes more for each row.
  static bool WorthKeeping(uint64_t entries, uint64_t bytes, uint64_t rows) {
    return Pays(entries, rows) && bytes <= std::max<uint64_t>(1024, WidthFor(entries) * rows / 2);
  }
  // And all of this in a table together takes at most a tenth of the table, or this many bytes in a small one.
  static constexpr uint64_t kMostOfTable = 10, kSmall = 16384;
  // But a column always keeps numbers that take at most 2/7 of its own texts with their offsets. These are 2 bytes beside 3 characters, as the
  // codes of airports and currencies have. Or a table of few narrow columns has none, and the same grouping is four times slower than with one
  // more column. With its dictionary, a column gets larger by at most 3/7.
  static bool FewBesideTexts(uint64_t numbers, uint64_t texts) { return 7 * numbers <= 2 * texts; }
  // For at least one row. `numbers` are of 4 bytes, and can begin anywhere.
  static std::shared_ptr<const TextEntries> Make(const std::shared_ptr<QueryBudget>&, const std::byte* numbers, uint64_t rows,
                                                 std::shared_ptr<const NestedColumns> dictionary);
  TextEntries(const std::shared_ptr<MemoryLedger>& ledger, Buffer numbers, uint8_t width, uint64_t dictionary_rows,
              std::shared_ptr<const NestedColumns> dictionary)
      : NestedColumns(width == 1 ? Type::UInt8 : Type::UInt16), numbers(std::move(numbers)), width(width),
        dictionary_rows(dictionary_rows), dictionary(std::move(dictionary)), metadata(Borrow(ledger), sizeof(TextEntries)) {}
  // Says how many rows of the whole table have the dictionary, or with zero that the table does without these numbers. Only while `open`:
  // the statement that makes the table has made them, and nobody else can see them yet.
  void Settle(uint64_t rows) const {
    assert(open);
    dictionary_rows = rows;
    if (!rows) numbers = {}, dictionary.reset();
  }
  mutable Buffer numbers;  // In the same places as the rows in the buffers of the column. Any number under a null. Empty if they have gone.
  uint8_t width;           // Of a number, 1 or 2 bytes.
  uint32_t Number(uint64_t row) const {
    if (width == 1) return static_cast<uint32_t>(numbers.data()[row]);
    uint16_t number;
    std::memcpy(&number, numbers.data() + row * 2, 2);
    return number;
  }
  mutable uint64_t dictionary_rows;  // About how many rows of all batches have an entry of this dictionary.
  mutable std::shared_ptr<const NestedColumns> dictionary;
  mutable bool open = false;
  MetadataCharge metadata;  // The last member, because the numbers keep its ledger.
};
// The numbers that a query makes for the rows of a stored table. If it runs out of memory, all of them go.
class StoredNumbers {
 public:
  ~StoredNumbers();
  // What goes with the texts of a batch in this column, which came as these numbers of `given`. Or null.
  std::shared_ptr<const TextEntries> Keep(const std::shared_ptr<QueryBudget>&, size_t column, const std::byte* numbers, uint64_t rows,
                                          const std::shared_ptr<const NestedColumns>& given);
  // The same for what `make` returns. It may run out of memory.
  std::shared_ptr<const TextEntries> Keep(const std::shared_ptr<QueryBudget>&, const std::function<std::shared_ptr<const TextEntries>()>& make);
  // Nothing goes any more, because others can have the rows now.
  void Close() noexcept;
 private:
  // The parts of a row group each have a copy of the same dictionary. The table keeps one of them, and so a grouping meets its entries
  // only once. Null if an entry does not fit the texts.
  std::shared_ptr<const NestedColumns> Common(const std::shared_ptr<QueryBudget>&, size_t column, const std::shared_ptr<const NestedColumns>& given);
  void GiveBack() noexcept;
  struct Known {
    std::weak_ptr<const NestedColumns> given;  // one copy, as long as a batch or a scan has it
    std::shared_ptr<const NestedColumns> kept;
  };
  std::mutex mutex_;  // Taken once for each column of a batch. Nobody asks for memory of the query under it: see BudgetState::AddSpare.
  std::vector<std::vector<Known>> columns_;
  std::vector<std::shared_ptr<const TextEntries>> made_;
  std::shared_ptr<BudgetState> budget_;  // once it knows of these numbers
  bool gave_back_ = false;
};
// Rows for a stored table: writes out the texts that come as numbers of dictionary entries, and leaves the numbers beside them.
Batch StoreTexts(const std::shared_ptr<QueryBudget>&, const Batch&, StoredNumbers&);

// Whether the children of a column are TextEntries, and so neither those of a nested type nor a dictionary in place of the texts. They stay
// there when the numbers have gone.
inline bool HasTextEntries(const Column& column) {
  return column.children && !column.children->type.is_nested() && !column.children->type.has_byte_offsets();
}
// Those of a text column, or null.
inline const TextEntries* TextEntriesOf(const Column& column) {
  const auto* entries = HasTextEntries(column) ? static_cast<const TextEntries*>(column.children.get()) : nullptr;
  return entries && entries->dictionary ? entries : nullptr;
}

Batch BuildBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, uint64_t rows,
                 const std::function<Column(size_t)>& make_column);
Batch MakeBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                uint64_t rows, std::span<const Column> columns);
// The same rows with other names and null rules, which they must fit. It keeps `batch`, so whoever counts the memory of that
// one counts about as much for the new one. The new description of the columns is charged to `budget`.
Batch WithSchema(const std::shared_ptr<QueryBudget>& budget, const Batch& batch, const Schema& schema);
// Checks nothing. For columns that are checked before anything uses them, see QueryReads.
Batch MakeUncheckedBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                         uint64_t rows, std::span<const Column> columns);
// Sink-only batches may retain native 4/8-byte decimal columns in working memory.
Batch MakeSinkBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                    uint64_t rows, std::span<const Column> columns);
// `checked` says of each column whether its offsets were read before, because it is a part of a batch that cannot change.
// Reading all of them again can take longer than the rest of a query.
Batch MakeProjectedBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, uint64_t rows,
                         std::span<const Column> columns, std::span<const uint8_t> checked, bool sink);
void RequireCanonicalBatch(const Batch&);
std::span<const Column> Columns(const Batch& batch);
// Whether a batch has memory that is not from this query, so that dropping it can call a release function of the
// application.
bool IsForeign(const Batch&, const QueryBudget&);
// Whether the query that made the batch also made the storage of a column, and did not take it from a table.
bool HasOwnStorage(const Batch& batch, size_t column);
// How much memory the query gets back when this batch or column goes. What something else keeps as well, such as the result
// of a WITH that is read twice, does not count.
uint64_t OwnedBytes(const Batch&, const QueryBudget&);
uint64_t OwnedBytes(const Column&, const QueryBudget&);
// Both return the bytes that the caller holds now and did not before (Buffer::Export).
uint64_t ExportBatch(const Batch& batch);
// The first `known` batches have this schema already, as those of another table with it do.
Table MakeTable(Schema schema, std::shared_ptr<BudgetResource> resource,
                std::pmr::vector<Batch> batches, std::size_t known = 0);
// Whether rows of `from` can be rows of `to`: the names and kinds of values are the same, also inside structs. Which fields
// may be null, metadata, whether offsets have 64 bits, and the names inside a list or map say nothing about that. Keys that
// are sorted can be rows of a map that does not promise it, but not the other way around.
bool SameColumns(const Schema& to, const Schema& from);
// Programs note other Arrow types for the same column: whether offsets have 64 bits, how the items of a list are called,
// whether the keys of a map are sorted, that a field inside is never null, or that the numbers of a BIGINT are lengths of
// time. If only one says that, they are numbers, or with `keep_lengths` lengths. This is the type for the values of both, and
// nothing if the types differ in anything else. It does not depend on their order.
std::optional<Type> TypeForBoth(const Type& a, const Type& b, bool keep_lengths = false);
// The table's leading columns under `schema`, with its names, metadata, null rules and size of offsets. The types must be
// the same but for these. A null where `schema` allows none throws. Only offsets of another size are made anew, and values
// are never copied. A batch becomes several if it has more than offsets of 32 bits can count.
Table WithSchema(const Table& table, const Schema& schema);
// Takes the bits that say which rows are NULL from all columns in which none is. An expression makes them if its values could be NULL
// for all that the types say. Most steps are slower with them, and some have a short way only without. A query would have to look for
// each batch, but whoever stores rows does it once for all later queries. Values inside lists and structs keep theirs.
void DropIdleBits(std::span<Column> columns, uint64_t rows);
// Of a whole table, whose memory `ledger` counts. What describes the new batches is counted there too. If there is no room for that, or if a
// query waits for memory, the bits stay.
Table WithoutIdleBits(const std::shared_ptr<MemoryLedger>& ledger, const Table& table);
void AttachProfile(Table&, std::shared_ptr<const QueryProfile>);
// How many bytes of its rows a stored table can lose before a statement has to add up again whether they are worth the
// storage that they keep (sql::ApplyChanges). If that is not known, minus the number of values that statements have
// made anew since then without adding up. Set only on a table that no other thread has.
int64_t SpareBytes(const Table&);
void SetSpareBytes(Table&, int64_t);
uint64_t ExportTableBuffers(const Table& table);
// Takes a batch over into a query. Whatever made it has checked it, but host code that delivers batches can still
// write to their memory, so these are checked again. That reads all offsets of all texts and lists, also in columns
// that the query leaves out, and takes longer than many queries do. So the batches of a table, which stay as they
// are, go without. So do those that a query hands on as they are, because it checks its output.
// With `needed`, one for each column, those that nothing reads stay empty. A column of which the numbers of dictionary entries are enough
// comes as these if it has them and that is the shorter way when so many `threads` divide the table: see Dictionary in utf8.h. No other
// column of the new batch has TextEntries, except for the rows of another stored table, which keep theirs (AsStored).
enum class Needed : uint8_t { No, AsText, AsNumbers, AsStored };
Batch ImportBatch(const std::shared_ptr<QueryBudget>& budget, BudgetResource* scratch,
                  const Batch& input, bool check = true, std::span<const Needed> needed = {}, size_t threads = 1);
// Each batch that goes from one stage to the next costs a few microseconds and wakes threads. That is more than it takes to copy a small
// one. So if a table has at least kManyBatches with at most SmallBytes() on average, a step copies some of them into one. Only the
// columns count that the query reads. Batches of 128 KiB gained from it with sorts and joins, and some of 200 KiB lost.
inline constexpr uint64_t kManyBatches = 16;
// If the next stage can keep the copies as they are, a sort takes up to twice the memory, for it would only point to the rows of the
// table. With batches of 100 KiB it got a third faster for that, with 25 KiB two to three times, and with fewer bytes up to 20 times.
constexpr uint64_t SmallBytes(bool copies_stay) { return copies_stay ? 32 << 10 : 128 << 10; }
// How large that one is. The order of some results follows from it, so it does not depend on how many threads there are, nor on the
// memory that is free right now.
uint64_t JoinedBytes(const BudgetState& budget);
// Whether the next stage can keep the copies of all rows, `row_bytes` for each. A sort keeps them all, while it only points to the batches
// of the table, and from a third of the memory on it may have to write them to disk. So all `tables` of a query whose copies can stay
// share a quarter of it. What the stage notes for each row counts too.
bool CopiesFit(const BudgetState& budget, uint64_t tables, uint64_t rows, double row_bytes);
// Copies the rows of these batches into one. With `needed`, only the columns that somebody reads, all as texts. The others stay empty. None of them may be
// nested.
Batch JoinBatches(const std::shared_ptr<QueryBudget>& budget, std::span<const Batch> batches, std::span<const Needed> needed = {});
}  // namespace quixote::detail
