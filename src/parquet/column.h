// SPDX-License-Identifier: MIT
#pragma once
#include "file_metadata.h"
#include "rle.h"
#include "scan_predicate.h"
#include "delta.h"
#include "batch.h"
#include "page.h"
#include "block_codec.h"
#include "brotli_codec.h"
#include "gzip_codec.h"
#include <atomic>
#include <unordered_map>

namespace quixote::detail::parquet_scan {
// How many bytes a page may have once its values are converted: as many as one in a file. A test can set less.
std::atomic<uint64_t>& LargestConvertedPage();
// How many dictionaries went to a consumer that keeps all rows (see ColumnReader::AllowCoded), for tests.
std::atomic<uint64_t>& DictionariesThatStay();
// For tests: if it is set, it counts the texts of which NextTextBytes looks up the length. A step of a few rows must not do that for all
// rows that are left in the page.
std::atomic<std::atomic<uint64_t>*>& TextLengthsRead();
// Retain successful decompressions only. An exact comparison of compressed
// bytes also detects an in-place edit between the two reads.
class DecodedPages {
 public:
  explicit DecodedPages(std::shared_ptr<QueryBudget> budget)
      : budget_(std::move(budget)), resource_(budget_), pages_(&resource_),
        limit_(std::min<uint64_t>(128ULL << 20, budget_->state()->limit / 8)) {}
  void Save(int64_t offset, const Page&, const Buffer& decoded);
  Buffer Take(int64_t offset, const Page&);
 private:
  struct Entry { Buffer compressed, decoded; int32_t prefix; };
  std::shared_ptr<QueryBudget> budget_;
  BudgetResource resource_;
  std::mutex mutex_;
  std::pmr::unordered_map<int64_t, Entry> pages_;
  uint64_t bytes_ = 0, limit_;
};

// One scratch owner per scan context, reused across sequential columns/pages.
class ZstdDecoder {
 public:
  explicit ZstdDecoder(std::shared_ptr<QueryBudget> budget) : budget_(std::move(budget)) {}
  void Begin(std::span<const std::byte> input, std::span<std::byte> output);
  bool Advance(std::size_t& available_bytes);
  bool pending() const { return pending_; }
  std::size_t produced() const { return output_position_; }
 private:
  std::shared_ptr<QueryBudget> budget_;
  MutableBuffer workspace_;
  std::span<const std::byte> input_;
  std::span<std::byte> output_;
  std::size_t input_position_ = 0, output_position_ = 0;
  bool next_frame_ = true, pending_ = false;
};

// Flat numeric storage. Prepare may suspend for input or codec work. Reads consume only
// the prepared page, so hydration never performs I/O or crosses a page boundary.
struct PageLevels {
  PageLevels(std::pmr::memory_resource* resource, const ParquetLeaf& leaf)
      : definitions(resource), repetitions(resource), max_def(leaf.definition), max_rep(leaf.repetition) {}
  virtual ~PageLevels() = default;
  // Use the levels of a new page, and keep only the definitions of the events
  // to read a row for. Without lists around the leaf these are all events.
  virtual void Take() {}
  // A page was passed, in which so many rows begin. Its header says so, or its repetition levels, and nothing else of it was looked at.
  // `within` says that it goes on with a row of the page before.
  virtual void Pass(int64_t /*rows*/, bool /*within*/) {}
  int64_t to_pass = 0;      // So many rows more are not needed.
  bool taken = false;       // Whether there was a page since somebody has set this to false. It can have no value to read.
  bool whole_rows = false;  // Whether the page ends where a row does. If not, nobody knows before the next one.
  std::pmr::vector<int16_t> definitions, repetitions;
  int16_t max_def, max_rep;
  int32_t Decode(const Page&, std::span<const uint8_t> bytes, bool v2);
  // How many rows begin in a page. `bytes` are its repetition levels.
  std::pair<int64_t, bool> CountRows(const Page&, std::span<const uint8_t> bytes) const;
};

class NestedReader;
class ColumnReader {
 public:
  struct ReadBuffers {
    MutableBuffer values, validity;
  };
  // `definition` is the level at which a value is there: 0 without NULLs, 1 for a nullable column, and more for a field of a
  // struct that can be NULL itself.
  ColumnReader(std::shared_ptr<QueryBudget>, ZstdDecoder&,
      Type type, int16_t definition, int64_t rows,
      Codec, ValueEncoding, DecodedPages* pages = nullptr, bool save_pages = false);
  // For errors. The names must outlive the reader.
  void SetSource(std::string_view column, std::string_view file) { name_ = column; file_ = file; }
  // Delivers these values, which are all alike, in place of those in the file, and never needs a page. They
  // have the width of StorageWidth and are enough for one batch.
  void SetConstant(Buffer values) {
    constant_ = std::move(values);
    page_left_ = std::min<int64_t>(INT32_MAX, rows_left_);
  }
  bool constant() const { return constant_.size() != 0; }
  // False means codec suspension when decoding(), otherwise a pending input read. With levels of its own, it stops after each page.
  bool Prepare(PageInput&, std::size_t& decode_bytes, uint64_t skip_rows = 0);
  // Reads nothing but the dictionary, with which the input has to begin, and says what is in it. For REAL and DOUBLE.
  FloatEntries ReadFloatEntries(PageInput& dictionary);
  void StartAt(int64_t row, int64_t page_start = 0) {
    rows_left_ -= page_start;
    prefix_ = row - page_start;
  }
  bool SkipPrefix(std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices) {
    if (prefix_) {
      const auto count = std::min<int64_t>(prefix_, BatchSize());
      Skip(count, levels, indices);
      prefix_ -= count;
    }
    return !prefix_ && page_left_;
  }
  void SetPageLevels(PageLevels& levels) { page_levels_ = &levels; }
  // Behind the last value. Checks what Prepare checks before it goes on to the next page.
  void CheckEnd() const { if (seen_data_ && !dropped_) CheckPageEnd(); }
  // Nobody needs the rest of the page. What is in it stays unchecked, as in a page that was passed.
  void DropPage() {
    rows_left_ -= std::exchange(page_left_, 0);
    dropped_ = true;
  }
  // The pages are not from the file, so a profile must not count them.
  void SetMadeUp() { made_up_ = true; }
  bool made_up() const { return made_up_; }
  bool decoding() const;
  // For a look at a few rows, once Prepare has stopped in the packed values of a page: unpacks only what the next `rows` rows need, and leaves
  // zeros for those after them. Nobody may read these. False if it cannot tell where the rows are, or in a dictionary. Then all of it is needed.
  bool UnpackStart(uint32_t rows);
  // Begins with the first row of the page where the prefix ends. Returns how many rows that is earlier.
  int64_t StayAtPage() { return std::exchange(prefix_, 0); }
  bool InPackedPage() const;  // And not in the dictionary.
  // Whether all texts that were read since UnpackStart were there.
  bool ReadOnlyUnpacked() const { return !plain_strings_ || page_.size() - plain_strings_->size() <= unpacked_; }
  bool skipped() const { return skipped_page_; }
  // A suspended page that uses the context's Zstd state or holds a Brotli window.
  bool owns_decoder() const;
  void SetNestedReader(std::shared_ptr<NestedReader> reader) { assembled_ = std::move(reader); }
  const NestedReader* nested_reader() const { return assembled_.get(); }
  // Reserve decoded payloads without advancing the page. A validity buffer
  // means Read may also need count entries of shared definition-level scratch.
  ReadBuffers ReserveRead(uint32_t count) const;
  Column Read(uint32_t count, std::pmr::vector<int16_t>& levels, ReadBuffers buffers = {});
  Column ReadSelected(uint32_t count, std::span<const uint32_t> selection,
                      std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  // For text or binary data: as Read, but the rows that are not in `selection` have no bytes.
  Column ReadSpread(uint32_t count, std::span<const uint32_t> selection,
                    std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  // Set before Prepare. The terms belong to the scan and apply to this
  // column for the whole row group, including dictionary-to-PLAIN changes.
  // With entry_filters the caller tests more conditions on the dictionary's
  // entries. The column then reads as IDs, but only on dictionary pages.
  void SetStringFilter(std::span<const StringPredicate> predicates, bool projected, bool entry_filters = false) {
    string_filters_ = predicates;
    project_strings_ = projected || entry_filters;
    entry_filters_ = entry_filters;
    filter_rows_ = rows_left_;
  }
  // How long the next `rows` texts of the loaded page are together. The first is a limit that costs nothing. The second
  // looks at each of them. Zero for other types, and for nested values: their reader has decoded them already, and not
  // many at a time.
  uint64_t MostTextBytes(uint32_t rows);
  uint64_t NextTextBytes(uint32_t rows);
  uint32_t DictionarySize() const { return dictionary_size_; }
  // Not before it is known whether the dictionary, which comes first if there is one, has an entry that the filter accepts.
  bool NeedsAllPages() const { return !entries_rejected_ && (!skip_rejected_ || seen_dictionary_ || seen_data_); }
  uint32_t EntryBytes(uint32_t entry) const;
  // Testing entries costs more than testing rows when few entries repeat. The
  // number of rows is that of the whole chunk, some of which may be PLAIN.
  bool MostlyDistinct() const { return entry_filters_ && dictionary_size_ > filter_rows_ / 4 * 3; }
  Column DictionaryEntries(std::span<const uint32_t> ids) const;
  // The texts of `count` rows that were read as IDs. The rows that are not in `selection` have no bytes.
  Column EntriesOfRows(const Column& ids, std::span<const uint32_t> selection, uint32_t count) const;
  bool CanFilterStrings() const {
    if (entry_filters_) return dictionary_indices_ && !MostlyDistinct();
    return !string_filters_.empty() && (dictionary_indices_ || plain_strings_ || delta_strings_);
  }
  // Set before Prepare to skip dictionary-encoded pages if no entry of the
  // dictionary passes the string filter or, on another type, the predicates of
  // dictionary_test over this column alone. Those predicates must reject null and
  // are not tried on more than max_entries.
  void SkipRejectedPages(const BoundPlan* dictionary_test, int64_t max_entries) {
    skip_rejected_ = true;
    dictionary_test_ = dictionary_test;
    max_entries_ = max_entries;
  }
  // Whether Skip needs nothing from the page: it was skipped, or ends there.
  bool CanSkipUnread(uint32_t count) const {
    return constant() || skipped_page_ || (type_ != Type::Boolean && count == uint32_t(page_left_));
  }
  // Rows left in a page that was skipped because every one of them is rejected.
  uint32_t RejectedRows() const { return rejected_page_ ? page_left_ : 0; }
  // Set before Prepare if the output needs each string's length and not its
  // bytes. The dictionary then keeps only the lengths of its entries.
  void ProjectLengths() { project_lengths_ = true; }
  Column ReadLengths(uint32_t count, std::optional<std::span<const uint32_t>> selection,
                     std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  // Set before Prepare if the output can have the numbers of dictionary entries: see Dictionary in utf8.h. The
  // reader is asked for the rows of a part of the row group, `part_rows` in all. If the rows `stay` until the input has ended, as in
  // a sort, so does the dictionary. Then it must not take more memory with its numbers than the texts would.
  void AllowCoded(int64_t part_rows, bool stay = false) { coded_rows_ = part_rows, coded_stay_ = stay; }
  // Whether the output has numbers if it takes `rows` of the next `count` ones.
  bool PaysCoded(uint32_t count, size_t rows);
  // As Read, ReadSelected or GatherStrings for the numbers. Returns nothing, and has read nothing, if the page has
  // no dictionary or too few of the rows share an entry: then the text of each row is the shorter way.
  std::optional<Column> ReadCoded(uint32_t count, std::optional<std::span<const uint32_t>> selection,
                                  std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  std::optional<Column> GatherCoded(const Column& ids, uint32_t count, std::span<const uint32_t> selected);
  // GatherStrings, for lengths.
  Column GatherLengths(const Column& ids, std::span<const uint32_t> selected) const;
  Column FilterStrings(uint32_t rows, std::pmr::vector<int16_t>& levels, std::span<uint64_t> matches);
  Column GatherStrings(const Column& ids, std::span<const uint32_t> selected);
  void SkipFilterRows(uint32_t rows, std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  void Skip(uint32_t rows, std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  uint32_t PageRowsLeft() const { return page_left_; }
  int64_t RowsLeft() const { return rows_left_; }
  uint32_t BatchSize() const { return std::min<int32_t>(32768, page_left_); }
  bool CanBorrow(uint32_t count) const;
  bool ContainsConsecutiveKeys(int64_t first, uint32_t rows) const;
  uint8_t PrivateWidth() const { return type_.id() == TypeId::Decimal128 && StorageWidth() < 16 ? StorageWidth() : 0; }
 private:
  bool AdvanceDecoder(size_t& quantum);
  // How many bytes of the page are unpacked, and goes on until there are so many, or all.
  size_t Unpacked() const;
  bool Unpack(size_t end);
  // If nobody may need a row of this page, unpacks the levels at its start to find out. Returns whether the page was passed, or is unpacked now.
  bool LookAtStart();
  bool PassPage(const Page& page, std::span<const uint8_t> start);
  void FinishDecoded();
  void CheckDictionary(const Page&) const;
  void LoadPage(Page);
  void CheckPageEnd() const;
  void CheckBooleansEnd() const;
  void FinishPage(Page);
  uint32_t CountPresent(uint32_t rows) const;
  void Convert(std::span<const std::byte> from, std::byte* to) const;
  // Writes values of a fixed length as those of a BYTE_ARRAY, and UUIDs as their texts.
  void AddLengths(std::span<const uint8_t> values, std::byte* to) const;
  template <class Word> void ReadValues(Word* out, int count);
  template <class Word> void CheckDecimals(const Word* values, size_t count) const;
  template <class Word> Column ReadTyped(uint32_t count, std::pmr::vector<int16_t>& levels,
                                         ReadBuffers& buffers);
  template <class Word> Column ReadSelectedTyped(uint32_t count, std::span<const uint32_t> selection,
      std::pmr::vector<int16_t>& levels, std::pmr::vector<uint32_t>& indices);
  Column PackNarrow(Column physical, size_t rows) const;
  Column ReadBooleans(uint32_t count, std::pmr::vector<int16_t>& levels,
                      std::optional<std::span<const uint32_t>> selection = {});
  Buffer constant_;
  bool boolean_rle_ = false;
  uint32_t boolean_offset_ = 0;
  std::shared_ptr<NestedReader> assembled_;
  int64_t nested_offset_ = 0;
  PageLevels* page_levels_ = nullptr;
  bool dropped_ = false, looked_ = false;  // Whether the page was dropped, and whether LookAtStart has been there.
  int32_t expected_booleans_ = -1;
  Column ReadStrings(uint32_t count, std::pmr::vector<int16_t>& levels,
                     std::optional<std::span<const uint32_t>> selection = {});
  Column DecodeStringPage(std::span<const uint8_t> data, uint32_t rows);
  size_t ReadStringLengths(std::span<int32_t> out);
  void FinishStringPage(uint32_t count) const;
  template<class Offset>
  Column ReadDeltaStrings(uint32_t count, uint32_t present, std::span<const int16_t> levels,
                          std::optional<std::span<const uint32_t>> selection);
  void FilterDeltaStrings(uint32_t rows, uint32_t present, std::span<const int16_t> levels,
                          std::span<uint64_t> matches, uint32_t* offsets);
  [[noreturn]] void InvalidText() const;
  void CheckDictionaryText(std::span<const uint8_t> entries) const;
  Column CheckText(Column strings, size_t rows) const;
  void FilterDictionary(std::span<const uint8_t> entries);
  bool MayPassDictionary() const;
  const BoundPlan* dictionary_test_ = nullptr;
  int64_t max_entries_ = 0;
  bool skip_rejected_ = false, entries_rejected_ = false, rejected_page_ = false;
  std::string_view name_, file_;
  std::span<const StringPredicate> string_filters_;
  bool project_strings_ = false, project_lengths_ = false, entry_filters_ = false;
  Buffer dictionary_lengths_;  // One int32 per dictionary entry.
  int64_t filter_rows_ = 0;
  Column Coded(MutableBuffer numbers, size_t rows, bool has_nulls);
  int64_t coded_rows_ = 0;
  bool coded_stay_ = false;
  static constexpr uint32_t kSampledRows = 8192;  // With fewer, one long text among the first rows makes all others look long.
  bool EntriesRepeat(uint32_t count, size_t rows) const;
  bool NumbersTakeLess(uint32_t count, size_t rows, double text_of_row) const;
  bool NumbersTakeLess(uint32_t count, std::span<const uint32_t> numbers) const;
  std::optional<double> text_of_row_;  // How many bytes the text of a row has, about, once somebody has asked.
  std::shared_ptr<const NestedColumns> shared_dictionary_;  // Of string_dictionary_, once a batch refers to it.
  std::optional<uint32_t> longest_entry_;  // Of string_dictionary_, once somebody has asked.
  Column strings_, string_dictionary_;
  Buffer dictionary_matches_;
  std::optional<std::span<const uint8_t>> plain_strings_;
  // Unread bytes of a DELTA_LENGTH_BYTE_ARRAY page. delta_ holds their lengths.
  std::optional<std::span<const uint8_t>> delta_strings_;
  uint32_t string_index_ = 0, string_count_ = 0;
  bool dictionary_indices_ = false;
  // The width every entry of the string dictionary has, or zero when they differ.
  int32_t dictionary_string_width_ = 0;
  void ReadIndices(std::span<uint32_t> out);
  int ReadLevels(int count, std::pmr::vector<int16_t>& levels);
  uint8_t StorageWidth() const { return encoding_.bytes <= 4 ? 4 : encoding_.bytes <= 8 ? 8 : 16; }
  std::shared_ptr<QueryBudget> budget_;
  ZstdDecoder& decoder_;
  parquet_block::Decoder block_decoder_;
  std::shared_ptr<parquet_gzip::Decoder> gzip_;
  std::shared_ptr<parquet_brotli::Decoder> brotli_;
  DecodedPages* pages_;
  bool save_pages_, made_up_ = false;
  int64_t page_offset_ = 0;
  Page encoded_;
  MutableBuffer decoded_;
  size_t unpacked_ = SIZE_MAX;  // Of a page that UnpackStart has left.
  bool decoding_ = false;
  Buffer page_;
  Codec codec_;
  Type type_;
  ValueEncoding physical_, encoding_;
  ValueEncoding dictionary_encoding_;  // Of the entries. A decimal can have other ones than its plain pages.
  bool dictionary_fits_ = false;  // Every INT32 entry fits the column's narrower integer type.
  Buffer dictionary_;
  uint32_t dictionary_size_ = 0;
  DefinitionLevels definitions_;
  RleDecoder indices_;
  DeltaDecoder delta_;
  const uint8_t* plain_ = nullptr;
  int32_t plain_bytes_ = 0, page_left_ = 0;
  int64_t rows_left_, prefix_ = 0;
  bool skipped_page_ = false;
  int16_t definition_;
  bool nullable_, seen_data_ = false, seen_dictionary_ = false, late_dictionary_ = false, borrowed_ = false, delta_active_ = false;
};
}  // namespace quixote::detail::parquet_scan
