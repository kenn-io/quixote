// SPDX-License-Identifier: MIT
#pragma once
#include "memory.h"
#include <algorithm>
#include <cstring>
#include <functional>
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
  // Whether a table may keep a dictionary for so many rows. It must take no more than their numbers, or a kilobyte, which
  // is about what a batch takes without any values. `bytes` are those of the entries.
  static bool WorthKeeping(uint64_t entries, uint64_t bytes, uint64_t rows) {
    return Pays(entries, rows) && bytes <= std::max<uint64_t>(1024, WidthFor(entries) * rows);
  }
  // For at least one row.
  static std::shared_ptr<const TextEntries> Make(const std::shared_ptr<QueryBudget>&, std::span<const uint32_t> numbers,
                                                 uint64_t dictionary_rows, std::shared_ptr<const NestedColumns> dictionary);
  TextEntries(const std::shared_ptr<MemoryLedger>& ledger, Buffer numbers, uint8_t width, uint64_t dictionary_rows,
              std::shared_ptr<const NestedColumns> dictionary)
      : NestedColumns(width == 1 ? Type::UInt8 : Type::UInt16), numbers(std::move(numbers)), width(width),
        dictionary_rows(dictionary_rows), dictionary(std::move(dictionary)), metadata(Borrow(ledger), sizeof(TextEntries)) {}
  Buffer numbers;  // In the same places as the rows in the buffers of the column. Any number under a null.
  uint8_t width;   // Of a number, 1 or 2 bytes.
  uint32_t Number(uint64_t row) const {
    if (width == 1) return static_cast<uint32_t>(numbers.data()[row]);
    uint16_t number;
    std::memcpy(&number, numbers.data() + row * 2, 2);
    return number;
  }
  uint64_t dictionary_rows;  // About how many rows of all batches have an entry of this dictionary.
  std::shared_ptr<const NestedColumns> dictionary;
  MetadataCharge metadata;  // The last member, because the numbers keep its ledger.
};
// Those of a text column, or null.
inline const TextEntries* TextEntriesOf(const Column& column) {
  if (!column.children || column.children->type.is_nested() || column.children->type.has_byte_offsets()) return nullptr;
  return static_cast<const TextEntries*>(column.children.get());
}

Batch BuildBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, uint64_t rows,
                 const std::function<Column(size_t)>& make_column);
Batch MakeBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                uint64_t rows, std::span<const Column> columns);
// The same rows with other names and null rules, which they must fit. It keeps `batch`, so whoever counts the memory of that
// one counts about as much for the new one. The new description of the columns is charged to `budget`.
Batch WithSchema(const std::shared_ptr<QueryBudget>& budget, const Batch& batch, const Schema& schema);
// Checks nothing. For columns that are checked before anything uses them, see UncheckedReads.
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
// Whether rows of `from` can be rows of `to`: the names and types are the same, also inside structs. Which fields may
// be null, metadata, and the name for the elements of a list say nothing about that.
bool SameColumns(const Schema& to, const Schema& from);
// The table's leading columns under `schema`, with its names, metadata and null rules. The types must be the same but
// for these. A null where `schema` allows none throws. No column data is copied.
Table WithSchema(const Table& table, const Schema& schema);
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
// With `needed`, one for each column, those that nothing reads stay empty. A column that is needed as a group key alone
// comes as numbers of dictionary entries if it has them and that is the shorter way when so many `threads` divide the
// table: see Dictionary in utf8.h. No column of the new batch has TextEntries.
enum class Needed : uint8_t { No, Yes, AsGroupKey };
Batch ImportBatch(const std::shared_ptr<QueryBudget>& budget, BudgetResource* scratch,
                  const Batch& input, bool check = true, std::span<const Needed> needed = {}, size_t threads = 1);
}  // namespace quixote::detail
