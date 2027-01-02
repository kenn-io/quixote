// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string_view>
#include "bloom_filter.h"
#include "file.h"
#include "held_bytes.h"
#include "scan.h"
#include "dremel.h"

namespace quixote::detail::parquet_scan {
class MadeUpColumn;
class HiddenRows;
class TableColumns;
enum class Codec { Uncompressed, Zstd, Snappy, Lz4Raw, Gzip, Brotli, Unsupported };
struct ValueEncoding {
  uint8_t bytes;
  bool big_endian;
  // Not 0 if the numbers in the file have another width than those of the column: that width. The reader converts each
  // page and the footer each bound, so that whatever comes after them only sees numbers of `bytes`.
  uint8_t stored = 0;
  // Not 0 for texts and bytes that are all as long, so that the file has no lengths: how many bytes each has there. The
  // reader puts a length before each one, and whatever comes after it sees them as in a BYTE_ARRAY.
  uint32_t fixed = 0;
  // Each file has several of these for each column, so they are small.
  bool uuid : 1 = false;  // The column has the texts of these UUIDs.
  bool unmarked : 1 = false;  // The file has bytes and does not say what they are.
  bool only_nulls : 1 = false;  // The file says that the column has no values.
  // More about `stored` numbers: whether they are integers and those of the column DOUBLE, whether they are UINT32 or UINT64,
  // whether they are days and those of the column ticks, and how often the unit of the column is a thousandth of theirs.
  bool integers : 1 = false, no_sign : 1 = false, days : 1 = false;
  uint8_t thousandths = 0;
  // Whether the column is a DECIMAL and they are integers, or decimals with fewer digits behind the point: how many fewer, and whether
  // their bytes begin with the highest one.
  bool decimals : 1 = false, stored_big_endian : 1 = false;
  uint8_t zeros = 0;
  // How many ticks of the column one of them is.
  int64_t factor() const {
    int64_t ticks = days ? 86400 : 1;
    for (int i = 0; i < thousandths; ++i) ticks *= 1000;
    return ticks;
  }
  // How many bytes each of them has in the column.
  uint32_t fixed_length() const { return uuid ? 36 : fixed; }
};
static_assert(sizeof(ValueEncoding) == 12);
constexpr uint32_t kUuidBytes = 16;
// Writes 36 characters: lower case, with hyphens. Texts have the same order as the bytes.
void WriteUuid(const std::byte* from, std::byte* to);
// The width of an INT96, which only holds timestamps, of files from before there was a type for them.
constexpr uint8_t kInt96Bytes = 12;
// Turns the numbers of a file into those of a column of type `to_type`: integers into wider ones or DOUBLE, FLOAT into DOUBLE,
// FLOAT16 into either of FLOAT and DOUBLE, INT96 into a timestamp, days or ticks into those of a finer unit, and integers or decimals
// into decimals with more digits. False if a time or decimal does not fit, or if a DOUBLE is not exactly the integer.
bool ConvertNumbers(Type to_type, const ValueEncoding&, std::span<const std::byte> from, std::byte* to);
constexpr int32_t kLargestIndex = 16 << 20;  // Nobody reads a longer block.
struct IndexBlock {
  int64_t offset = 0;
  int32_t length = 0;
  bool valid(int64_t end) const {
    return offset >= 4 && offset < end && length > 0 && length <= end - offset;
  }
  bool operator==(const IndexBlock&) const = default;
};
struct PageLocation {
  int64_t offset, first_row;
  int32_t size, rows;
};
struct ColumnRange {
  int64_t offset, length, values;
  Codec codec;
  bool external, encrypted, supported_encoding;
  int64_t null_count = -1;
  std::optional<std::string_view> lower, upper;  // In the footer, which FooterColumns holds.
  int64_t nan_count = -1;
  bool exact_bounds = false;  // Both are marked as values of the chunk.
  bool extremes = false;      // Both are the least and the greatest value of the chunk. A bound need not be.
  int32_t wire_codec = 0;  // Names an unsupported codec in the error.
  int64_t uncompressed_bytes = -1, logical_string_bytes = -1;
  int64_t data_pages = 0;  // Zero if the footer does not tell.
  IndexBlock offset_index;  // As in Indexes(), for those who only want to know about how many pages there are.
  int64_t dictionary_bytes = 0;  // As in the file. Zero if there is none, or the footer does not tell.
  // The chunk begins with a dictionary, and the footer says that every data page has the numbers of its entries.
  bool all_coded = false;
  bool full_dictionary = false;  // The same, or the list of encodings has no other one for values.
  // Nobody says so, and the list has PLAIN as well. That can be the encoding of the dictionary itself, or of pages that do not use it.
  bool plain_or_dictionary = false;
  void Validate(int64_t rows, int64_t footer_start) const;
  bool operator==(const ColumnRange&) const = default;
};
struct ColumnIndexes {
  IndexBlock offsets, bounds;
  int64_t data_offset = 0;
  bool operator==(const ColumnIndexes&) const = default;
};

// For tests: if it is set, it counts how often somebody decodes what a footer says of a column in a row group. That takes longer than to
// work with it, so a scan must not do it for all columns again and again.
std::atomic<std::atomic<uint64_t>*>& EntriesDecoded();

// The metadata of the selected columns of one file. A footer describes every
// column of every row group, and a query reads few of them. This keeps the
// footer's bytes and decodes an entry when it is asked for. Planning goes
// through all row groups of a column, often several times. Keep decodes such
// a column once. Threads may call every member at the same time.
class FooterColumns {
 public:
  // Where a column's leaves are in `positions`, and what decides how to read their bounds. A column that the
  // file does not have has no leaves.
  struct Source {
    struct Leaf { size_t slot; bool type_order; uint32_t fixed_length; BloomType bloom_type = BloomType::None; };  // The last one as in ValueEncoding.
    Type type;
    std::vector<Leaf> leaves;
    ValueEncoding encoding{0, false};  // Of a column that is not nested.
  };
  using Sources = std::vector<Source>;

  // The columns that the file does not have, and null for the others. Empty if it has all.
  using MadeUpColumns = std::vector<std::shared_ptr<const MadeUpColumn>>;

  // `positions` holds, for each row group, where the chunk of each leaf begins in `footer`.
  // Every chunk has been checked.
  FooterColumns(std::shared_ptr<const uint8_t[]> footer, size_t footer_bytes, std::shared_ptr<const Sources> sources,
                std::vector<int64_t> rows, std::vector<uint32_t> positions, MadeUpColumns made_up,
                std::shared_ptr<MemoryLedger> ledger, bool has_bloom = false)
      : FooterColumns(std::move(footer), footer_bytes, std::move(sources), std::move(rows), std::move(positions),
                      std::move(made_up), std::move(ledger), nullptr, has_bloom, {}) {}
  // The same with more columns, whose leaves are among those of `all`.
  FooterColumns(const std::shared_ptr<const FooterColumns>& all, std::span<const Source> more);
  // The same with other leaves for its columns, which are among those of `all`.
  FooterColumns(const std::shared_ptr<const FooterColumns>& all, std::shared_ptr<const Sources> sources);
  ~FooterColumns();
  FooterColumns(const FooterColumns&) = delete;
  FooterColumns& operator=(const FooterColumns&) = delete;
  void Keep(size_t column) const;
  // Adds to `held` all that this keeps in memory, and later what it decodes more. Call it once, before other threads have this.
  void CountIn(std::shared_ptr<HeldBytes> held) const;
  // Whether the file ends with this footer, byte for byte.
  bool IsFooterOf(const File&) const;
  const MadeUpColumn* MadeUp(size_t column) const { return made_up_.empty() ? nullptr : made_up_[column].get(); }
  // Blank for a nested column, which has no chunk of its own.
  ColumnRange Range(size_t column, size_t group) const {
    const auto* kept = columns_[column].load(std::memory_order_acquire);
    return kept ? kept->ranges[group] : ReadRange(column, group);
  }
  // Bounds of the values of each row group, side by side, for a column whose bounds are numbers of at most 64 bits. To choose the order of joins the
  // planner goes through all row groups for each query, and in the ranges they lie far apart and as bytes.
  struct Integers {
    enum State : uint8_t { Unknown, Known, NoValue };
    Type type;
    std::vector<int64_t> low, high;
    std::vector<State> states;
    int64_t least = 0, greatest = 0;  // Of all row groups together.
    State together = NoValue;         // Unknown if one of them is.
    std::optional<MetadataCharge> charge;
  };
  // Those of a column as `type`. Null if they are there for another type. They are made when somebody asks for the first time, and with `only_kept`
  // not even then.
  const Integers* IntegersOf(size_t column, const Type& type, bool only_kept) const;
  // What all row groups say together about a column that Keep() has kept, or null.
  struct Together {
    // As of one row group with the values that each of them may have, as far as they have bounds. What it does not exclude, none of them does.
    // None if there is no such value.
    std::optional<ColumnRange> shared;
    int64_t nulls = 0;  // -1 if one of them does not say.
  };
  const Together* TogetherOf(size_t column) const {
    const auto* kept = columns_[column].load(std::memory_order_acquire);
    return kept ? &kept->together : nullptr;
  }
  ColumnIndexes Indexes(size_t column, size_t group) const;
  bool has_bloom() const noexcept { return has_bloom_; }
  BloomCache* bloom_cache() const noexcept { return bloom_cache_.get(); }
  BloomDescriptor Bloom(size_t column, size_t group) const;
  // The leaves of a nested column.
  std::vector<ColumnRange> Nested(size_t column, size_t group) const;
  // The size of a column in a row group, with its leaves. The number of data pages is a guess from the size if the
  // writer does not say.
  struct Extent {
    double compressed = 0, plain = 0, pages = 1;
    double decoded = 0, most_decoded = 0;  // These differ if the size of the texts is not known.
    double text = 0;                       // Of the texts alone. If that is not certain, the same as `plain`.
    bool text_certain = true;
  };
  Extent ExtentOf(size_t column, size_t group) const;
  const Source& source(size_t column) const { return (*sources_)[column]; }
  size_t groups() const { return rows_.size(); }

 private:
  // `counted` holds the same footer, and its bytes are part of the memory that it has reported.
  FooterColumns(std::shared_ptr<const uint8_t[]> footer, size_t footer_bytes, std::shared_ptr<const Sources>,
                std::vector<int64_t> rows, std::vector<uint32_t> positions, MadeUpColumns,
                std::shared_ptr<MemoryLedger>, std::shared_ptr<const FooterColumns> counted,
                bool has_bloom, std::shared_ptr<BloomCache> bloom_cache);
  struct Column {
    std::vector<ColumnRange> ranges;
    Together together;
    // The bounds side by side. In the footer they are too far apart to go through quickly.
    std::vector<char> bounds;
    std::optional<MetadataCharge> charge;
  };
  ColumnRange ReadRange(size_t column, size_t group) const;
  // With the bounds as they are in the file.
  ColumnRange ReadStoredRange(const Source& source, size_t group) const;
  const uint8_t* Position(size_t group, const Source::Leaf& leaf) const {
    return footer_.get() + positions_[group * slots_ + leaf.slot];
  }
  std::shared_ptr<const FooterColumns> counted_;
  std::shared_ptr<const uint8_t[]> footer_;
  size_t footer_bytes_;
  std::shared_ptr<const Sources> sources_;
  std::vector<int64_t> rows_;
  std::vector<uint32_t> positions_;
  MadeUpColumns made_up_;
  // For each column whose values are not as in the file: both bounds of each row group, side by side.
  std::vector<std::vector<char>> converted_bounds_;
  size_t slots_;
  std::shared_ptr<MemoryLedger> ledger_;  // May be null.
  std::optional<MetadataCharge> charge_;
  mutable std::shared_ptr<HeldBytes> held_;  // See CountIn.
  std::unique_ptr<std::atomic<const Column*>[]> columns_;
  std::unique_ptr<std::atomic<const Integers*>[]> integers_;
  bool has_bloom_ = false;
  std::shared_ptr<BloomCache> bloom_cache_;
};

struct RowGroup {
  int64_t rows;
  uint64_t ordinal;
  const FooterColumns* footer;
  size_t index;          // In its file.
  bool indexed;          // Whether a selected column has a page index.
  size_t file_index = 0;
  ColumnRange Column(size_t c) const { return footer->Range(c, index); }
  ColumnIndexes Indexes(size_t c) const { return footer->Indexes(c, index); }
  BloomDescriptor Bloom(size_t c) const { return footer->Bloom(c, index); }
  std::vector<ColumnRange> Nested(size_t c) const { return footer->Nested(c, index); }
  // For a column that the file does not have, or null. No bytes of the file belong to such a column.
  const MadeUpColumn* MadeUp(size_t c) const { return footer->MadeUp(c); }
};
struct NestedLeaf { ParquetLeaf path; ValueEncoding encoding; };
struct FileLayout {
  Schema schema;
  std::vector<ValueEncoding> encodings;
  int64_t footer_start;
  std::vector<std::vector<NestedLeaf>> leaves;  // Of a column that is not nested only if it is a field of a struct.
  std::shared_ptr<const FooterColumns> columns;
  // The other columns of the file, if nobody has chosen some and Quixote cannot read these.
  std::shared_ptr<const UnreadColumns> unread;
  // The definition level of the values of a column that is not nested.
  int16_t Definition(size_t c) const { return leaves[c].empty() ? schema.fields[c].nullable : leaves[c].front().path.definition; }
};
// The same with a column for each field, see ScanPlan::WithFields. The types are those of `scan`. The groups of a FileMetadata
// still refer to the old columns.
FileLayout WithFields(const FileLayout& file, std::span<const FieldPath> fields, const Schema& scan);
// The same with fewer fields in its nested columns, see ScanPlan::WithParts.
FileLayout WithParts(const FileLayout& file, std::span<const Parts> parts);
// The new column for a field, with the type that it has in `schema`.
Field ColumnOf(const FieldPath& field, const Schema& schema);
struct FileMetadata : FileLayout {
  std::vector<RowGroup> groups;
  uint32_t footer_bytes;
};
// The end of a file, read but not decoded.
struct Footer {
  std::shared_ptr<const uint8_t[]> bytes;
  uint32_t length;
  int64_t start;
};
// Throws an error about a file, with its name if it has one.
[[noreturn]] void RefuseFile(ErrorCode code, std::string_view why, std::string_view file);
// Reads the footers of a data set into shared blocks of memory. With a buffer for each
// file, the kernel took longer to provide their pages than to copy the bytes.
class FooterReader {
 public:
  explicit FooterReader(size_t files) : files_(files) {}
  Footer Read(const File&);
 private:
  uint8_t* Place(size_t bytes);
  size_t files_;  // Left to read.
  std::shared_ptr<uint8_t[]> block_;
  size_t used_ = 0, size_ = 0;
};
// Decodes the footers of one data set. The first file sets the column order when no
// projection is supplied. Then every other file must have the same columns, also those that cannot be read.
// With the columns of a `table`, every file must have those instead or a value for them.
// With `each_whole`, and neither a projection nor a table, each file has its own columns, as if it was alone.
struct TableFile {
  std::string_view name;  // for errors, also without a `table`
  const std::map<std::string, Value>* values = nullptr;  // see ParquetFile
  const ParquetFieldIds* field_ids = nullptr;  // there too
  size_t number = 0;  // its place in the list
  // What it calls each column of the scan, if not all files do that alike, see CommonColumns. Otherwise a column has the same name.
  const std::vector<std::optional<std::string>>* names = nullptr;
  const std::vector<Value>* behind = nullptr;  // Its values for the columns `behind` the others.
};
// The columns `behind` the others are in no file. Each file has one value for each of them in its TableFile.
std::vector<FileMetadata> DecodeFooters(std::vector<Footer>, std::optional<std::vector<std::string>> columns,
                                        const std::shared_ptr<MemoryLedger>&, const Share& = {},
                                        const TableColumns* table = nullptr, std::span<const TableFile> table_files = {},
                                        bool binary_as_string = false, bool each_whole = false, std::span<const Field> behind = {});
struct PageSelection {
  explicit PageSelection(std::pmr::memory_resource* resource) : ranges(resource), locations(resource) {}
  // Half-open candidate intervals in source-row order.
  std::pmr::vector<std::pair<int64_t, int64_t>> ranges;
  std::pmr::vector<std::pmr::vector<PageLocation>> locations;
};
bool ReadLocations(const File&, const ColumnRange&, const ColumnIndexes&, int64_t footer_start,
                   int64_t rows, std::pmr::vector<PageLocation>&);
// `bounded` are the places in `columns` of those that the predicates, the filters and the hints ask about. `before_rest` runs if rows are
// left, before the pages of the other columns are read.
void SelectPages(const File&, const FileLayout&, const RowGroup&, std::span<const size_t> columns,
                 std::span<const size_t> bounded, std::span<const std::shared_ptr<const BoundExpr>> predicates,
                 std::span<const ScanKeyFilter>, std::span<const std::shared_ptr<const BoundExpr>> hints, PageSelection&,
                 int64_t begin, int64_t end,
                 const HiddenRows* hidden = nullptr,
                 const std::function<void()>& before_rest = {});
bool ContradictoryRanges(const ScanProjection&);
// A value of an integer, date, timestamp or decimal column between its bounds, or zero if it has none.
Int128 ValueWithinBounds(const ColumnRange&, ValueEncoding);
// Of a column of this type. Nothing for UINT64 if it has numbers beyond INT64_MAX.
std::optional<std::pair<int64_t, int64_t>> IntegerBounds(const ColumnRange&, ValueEncoding, const Type&);
// Whether the bounds of a column can be numbers of at most 64 bits, by its type alone and as it is in a file.
bool HasIntegerBounds(const Type&);
inline bool HasIntegerBounds(const Type& type, ValueEncoding encoding) { return encoding.bytes > 0 && encoding.bytes <= 8 && HasIntegerBounds(type); }
// The least and the greatest number of a chunk, if the statistics are sure to name them and not only limits.
std::optional<std::pair<Int128, Int128>> ExtremeNumbers(const ColumnRange&, ValueEncoding, Type);
// Which values that sort oddly are in a dictionary. It can have entries that no row uses. So this shows what a column does not have,
// and never what it has.
struct FloatEntries {
  bool nan = false, zero = false, minus_zero = false;
};
// The same for REAL and DOUBLE, as the bits of the numbers. Statistics leave out NaN, which is the greatest value here, and may name
// either zero. So the bounds count only with a proof that there is no NaN, and for a bound of zero that the column has one kind of it.
// The footer can say the first. The entries of a dictionary that all pages use can show both.
std::optional<std::pair<Int128, Int128>> ExtremeFloats(const ColumnRange&, ValueEncoding, Type, const FloatEntries* entries);
// The same for text and binary values.
std::optional<std::pair<std::string_view, std::string_view>> ExtremeStrings(const ColumnRange&, Type);
// The statistics of one row group. Each look at them decodes a part of the footer, so this keeps the first few.
class GroupStats {
 public:
  void Begin(const RowGroup& group) { group_ = &group; count_ = 0; }
  ColumnRange Column(size_t c) {
    for (size_t i = 0; i < count_; ++i) if (kept_[i].first == c) return kept_[i].second;
    const auto range = group_->Column(c);
    if (count_ < kept_.size()) kept_[count_++] = {c, range};
    return range;
  }
 private:
  const RowGroup* group_ = nullptr;
  size_t count_ = 0;
  std::array<std::pair<size_t, ColumnRange>, 4> kept_;
};
// These may take the statistics from `kept`, which has begun with the group.
bool MayMatch(const FileLayout&, const RowGroup&, std::span<const size_t> filters,
              std::span<const std::shared_ptr<const BoundExpr>> predicates, GroupStats* kept = nullptr);
// A condition that is true for exactly the rows for which `expr` is false. Nothing if statistics cannot decide it.
std::shared_ptr<const BoundExpr> Negation(const std::shared_ptr<const BoundExpr>& expr);
// Whether the statistics prove that a condition is false for every row, and null for none.
bool NoneMatches(const FileLayout&, const RowGroup&, std::span<const size_t> columns, const BoundExpr& expr,
                 GroupStats* kept = nullptr);
// Without the conditions that exclude no row group of the file, as far as that is known without a look at each.
std::vector<std::shared_ptr<const BoundExpr>> ThatMayExclude(const FileLayout&, std::span<const size_t> filters,
                                                              std::span<const std::shared_ptr<const BoundExpr>> predicates);
// The first condition that excludes every row, according to the statistics.
const BoundExpr* Excluding(const FileLayout&, const RowGroup&, std::span<const size_t> filters,
                           std::span<const std::shared_ptr<const BoundExpr>> predicates, GroupStats* kept = nullptr);
FileMetadata ReadMetadata(const File&, const std::optional<std::vector<std::string>>& columns,
                          const std::shared_ptr<MemoryLedger>& = nullptr, const Share& = {}, bool binary_as_string = false);
}  // namespace quixote::detail::parquet_scan
