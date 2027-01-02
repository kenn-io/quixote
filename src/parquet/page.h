// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <atomic>
#include <chrono>
#include <optional>
#include <span>
#include "memory.h"
#include "file.h"
#include "file_metadata.h"

namespace quixote::detail::parquet_scan {
// Optional storage operation for two pending page reads. The gap belongs
// to a consumed prefix or an unprojected interval and fits in the second buffer.
class VectoredFile : public File {
 public:
  virtual void ReadPair(int64_t offset, std::span<std::byte> first,
                        size_t gap, std::span<std::byte> second) const = 0;
  // Asks for these bytes to be in memory soon, and does not wait for them. It may do nothing.
  virtual void Prepare(int64_t /*offset*/, int64_t /*bytes*/) const noexcept {}
  // Whether the system by itself reads at least this many bytes ahead. Most disks have a setting of 128 KiB.
  virtual bool ReadsAhead(int64_t /*bytes*/) const noexcept { return false; }
};

// Per-context hysteresis: a single scheduling interruption must not widen reads.
class ReadAheadPolicy {
 public:
  void Observe(std::chrono::nanoseconds elapsed) noexcept {
    if (preferred_) return;
    slow_reads_ = elapsed >= std::chrono::microseconds{64} ? slow_reads_ + 1 : 0;
    preferred_ = slow_reads_ == 2;
  }
  bool preferred() const noexcept { return preferred_; }
 private:
  uint8_t slow_reads_ = 0;
  bool preferred_ = false;
};

// Numeric page fields only; no statistics or public Parquet object model.
struct Page {
  Buffer data;
  int32_t type = 0, encoding = 0, num_values = 0, uncompressed_size = 0;
  int32_t definition_encoding = 0, repetition_encoding = 0, num_rows = 0, num_nulls = 0;
  // Without statistics for a column, parquet-java 1.15 to 1.17 wrote this for `num_nulls` into each of its V2 pages.
  static constexpr int32_t kNobodyCounted = -1;
  int32_t definition_bytes = 0, repetition_bytes = 0;
  bool compressed = true, skipped = false;
  bool late = false;  // A dictionary that was put off, now read for a data page after it.
  size_t backing_bytes = 0;  // Full allocation, or unknown for an externally supplied window.
};

// The page of a column that has the first row of a part of its row group, for a file that has no index of the pages. Whoever comes
// there first sets it. The place is zero until then.
struct PageMark {
  int64_t row = 0;  // Of the part. Set before any context reads.
  std::atomic<int64_t> offset{0}, first_row{0};
  void Set(int64_t page, int64_t begins) noexcept {
    first_row.store(begins, std::memory_order_relaxed);
    offset.store(page, std::memory_order_release);
  }
};
// Finds the data pages with the rows from `begin` to `end` of a column without lists, and before them page 0, which can come
// without its size. Goes from one header to the next, and begins at the last of the marks that is known. Reads only what is in
// memory already. False if a header is not, or if anything about them looks wrong.
bool FindPages(const File&, const ColumnRange&, int64_t rows, int64_t begin, int64_t end, std::span<PageMark> marks,
               std::pmr::vector<PageLocation>& pages);

// CPU owns decoding state. A pending request allocates storage on first use;
// its admitted I/O task may allocate/fill it before CPU calls CompleteRead.
class PageInput {
 public:
  static constexpr std::size_t kLookahead = 16 << 10;
  static constexpr int64_t kReadAhead = 1 << 20;  // As long as most pages, so that the next one is on its way.
  PageInput(std::shared_ptr<QueryBudget> budget, int64_t offset, int64_t length, uint32_t initial_probe = kLookahead);
  // All of the chunk is there already, so this never has to read.
  PageInput(std::shared_ptr<QueryBudget> budget, int64_t offset, Buffer column)
      : PageInput(std::move(budget), offset, column.size()) { window_ = std::move(column); }
  size_t indexed_pages_left(int64_t begin = 0) const {
    return locations_.size() - (!locations_.empty() && locations_.front().first_row < begin);
  }
  void UseLocations(std::span<const PageLocation> pages) { locations_ = pages; }
  // Return the first row of the data page containing begin. A dictionary
  // before the data pages is still read at the original chunk offset.
  int64_t UseRange(std::span<const PageLocation> pages, int64_t begin, int64_t end);
  void UseRemainingLocations(std::span<const PageLocation> pages, int64_t row) {
    auto next = std::ranges::lower_bound(pages, offset_, {}, &PageLocation::offset);
    // A gap before the first indexed page is the dictionary. A disagreement
    // with an already consumed data header leaves sequential reading in charge.
    if (next != pages.end() && next->first_row == row && (next->offset == offset_ || next == pages.begin()))
      locations_ = {next, pages.end()};
  }
  // For a reader that begins in the middle of the chunk. The writer may have
  // given up the dictionary before that row, and then no page needs it. Take
  // returns a large dictionary as skipped, and with its data right before the
  // first page that has indices to be read.
  void PutOffDictionary() { put_off_ = true; }
  // For a column with lists. Its values are not its rows, and only V2 pages tell how many of these they have. But pyarrow before 12 wrote the
  // number of values there, and let such a page end inside of a row. So the number counts only if there are fewer rows than values.
  void SetRepeated(bool repeated) { repeated_ = repeated; }
  // Skips the body of a data page that ends within skip_rows, or whose values
  // are dictionary indices if skip_indices is set. Its num_rows is right then.
  bool Prepare(uint64_t skip_rows = 0, bool skip_indices = false);
  Page Take();
  // A sequential chunk can contain index pages after its final leaf value.
  bool FinishChunk();
  int64_t page_offset() const { return offset_; }
  // Where what is read one after the other ends: the chunk, or with locations the page or what comes before the pages.
  int64_t part_end() const { return offset_ + remaining_; }
  // The first byte that it has not read yet.
  int64_t next_offset() const { return pending() ? read_offset() : offset_ + static_cast<int64_t>(window_.size()); }
  std::span<const PageLocation> locations() const { return locations_; }
  void EnableReadAhead() noexcept {
#if defined(__APPLE__)
    read_ahead_ = true;
#endif
  }
  bool pending() const { return read_bytes_ != 0; }
  int64_t read_offset() const { return offset_ + prefix_bytes_; }
  size_t read_size() const { return read_bytes_ - prefix_bytes_; }
  std::span<std::byte> read_buffer();
  void WidenProbe(uint32_t chunk_limit);
  // The range of the pending read and of up to `most` bytes after it, as far as the reader will need them too. With `all`
  // it needs every page from here on. Without, it is taken to go on for as many bytes as it has read without a gap. It needs
  // no row from `end_row` on, which only matters if it has the locations of the pages. Leaves out what an earlier call returned.
  std::pair<int64_t, int64_t> Expected(int64_t most, bool all, int64_t end_row);
  // Whether the reader has needed every page of the chunk. If so, it will probably need all of the next chunk of this column.
  bool NeededAll() const { return in_a_row_ && !skipped_ && !remaining_ && locations_.empty(); }
  void ExpectAll() { expects_all_ = true; }
  bool expects_all() const { return expects_all_; }
  void AdvanceRead(std::size_t bytes);
  void CompleteRead();
 private:
  // Where the input is, and the page there.
  struct Position {
    int64_t offset, remaining;
    Page page;
    uint32_t header_bytes, page_bytes;
    Buffer window = {};
    size_t backing_bytes = 0;
  };
  void MoveTo(Position position);
  bool PreparePage(uint64_t skip_rows, bool skip_indices, bool trailing = false);
  void Request(std::size_t bytes);
  std::shared_ptr<QueryBudget> budget_;
  int64_t offset_, remaining_;
  int64_t first_data_ = 0;
  std::span<const PageLocation> locations_;
  Buffer window_;
  size_t backing_bytes_ = 0;
  MutableBuffer pending_;
  Page page_;
  bool put_off_ = false, repeated_ = false;
  bool skips_ = false;      // Whether the last Prepare was allowed to skip pages.
  int64_t in_a_row_ = 0;    // Bytes of data pages that were read since one was skipped.
  bool skipped_ = false;    // Whether one was.
  bool expects_all_ = false;
  int64_t expected_ = 0;    // Where the last range of Expected ended.
  // A dictionary that was put off, and the data page to go back to after it.
  std::optional<Position> dictionary_, data_page_;
  // A signed 32-bit Parquet page body plus the bounded header and lookahead
  // fits in a 32-bit window. File offsets and remaining chunk lengths are 64-bit.
  uint32_t initial_probe_ = kLookahead;
  uint32_t header_bytes_ = 0, page_bytes_ = 0;
  uint32_t prefix_bytes_ = 0, read_bytes_ = 0;
#if defined(__APPLE__)
  bool read_ahead_ = false;
#endif
};
}  // namespace quixote::detail::parquet_scan
