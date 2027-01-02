// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>
#include "file_scan_options.h"
#include "memory.h"
#include "quixote/cancel_token.h"
#include "quixote/parquet.h"
#include "scan.h"

namespace quixote::detail::parquet_scan {
// Threads that can help to decode footers.
struct Share {
  // Runs `work` here and on up to `helpers` other threads. It takes tasks from a shared counter.
  std::function<void(size_t helpers, const std::function<void()>& work)> run;
  size_t piece_bytes = 64 << 10;  // About 0.1 ms of work.
  // For tests. Row groups that no piece held, so that the caller read them again alone, and how
  // many bytes the pieces may have looked at.
  struct Counts { std::atomic<size_t> read_again{0}, looked_at{0}; };
  Counts* counts = nullptr;
  // As `run`, with threads that may wait as long as the application takes.
  std::function<void(size_t helpers, const std::function<void()>& work)> run_waiting = {};
};

// Private storage boundary; implementations perform exact positional reads.
class File {
 public:
  virtual ~File() = default;
  virtual int64_t size() const = 0;
  // For errors: the path, or another name of the file. Can be empty.
  virtual std::string_view path() const { return {}; }
  virtual bool CanReadAvailable() const noexcept = 0;
  // Return an immediately available prefix; zero leaves the suffix for I/O. A file can leave all reads for I/O that are longer than this.
  static constexpr std::size_t kSmallRead = 4096;
  virtual std::size_t ReadAvailable(int64_t offset, std::span<std::byte>) const = 0;
  virtual void Read(int64_t offset, std::span<std::byte>) const = 0;
  // Whether nothing was written since the file was opened. Renaming or deleting an
  // open file does not change what a reader finds in it.
  virtual bool SameContent() const { return true; }
  // Whether each read is a request that can take long, so that a few large ones are better than many small ones.
  virtual bool IsSlow() const { return false; }
};
// Runs `read(i, cancel)` for every i below `count`, up to `at_once` of them at the same time, and waits for all. The first
// one that throws ends the others, as `cancel` does, and is thrown here.
void ReadTogether(size_t count, size_t at_once, const CancelToken& cancel,
                  const std::function<void(size_t helpers, const std::function<void()>& work)>& run_waiting,
                  const std::function<void(size_t i, const CancelToken& cancel)>& read);

struct FileRange {
  int64_t begin, end;
  int64_t size() const { return end - begin; }
};
// The requests for `wanted`. Two ranges can share one that is not longer than `most`, and then it also brings what lies
// between them. That is at most `gap` bytes, and in one request never more than what is wanted of it, unless it is at most
// `always` bytes. A range that is longer than `most` needs several requests.
std::vector<FileRange> PlanRequests(std::vector<FileRange> wanted, int64_t always, int64_t gap, int64_t most);

// How a scan reads ahead of such a file, in bytes. A test sets less.
struct ReadAhead {
  // The most that a context keeps. With 0 it reads page by page.
  std::atomic<int64_t> window{16 << 20};
  // The longest request. Longer ones gain hardly anything, but hold rows back.
  std::atomic<int64_t> request{8 << 20};
  // A store takes about as long to begin with an answer as it then needs for several megabytes. So it costs less to read
  // this much for nothing than to ask once more.
  std::atomic<int64_t> cheap{1 << 20};
  // From how many nanoseconds of waiting on, a request is long enough that others are worth sending meanwhile.
  std::atomic<int64_t> long_wait{1'000'000};
};
ReadAhead& HostReadAhead();

// How long the application lets a request wait lately, as the mean of about 16. All files of a table share it, and all
// queries over them, so the footers already tell the first query. On a busy machine, a request that reads from memory can
// stand in line for a core for many milliseconds. So a single one never counts for much. Many threads note their requests
// here. If two do at once, one of the notes can get lost, which does not matter.
class RequestTimes {
 public:
  void Note(int64_t waited) noexcept {
    constexpr int64_t kNotes = 16, kMost = 8'000'000;
    const auto notes = std::min(notes_.load(std::memory_order_relaxed) + 1, kNotes);
    const auto before = average_.load(std::memory_order_relaxed);
    average_.store(before + (std::min(waited, kMost) - before) / notes, std::memory_order_relaxed);
    notes_.store(notes, std::memory_order_relaxed);
  }
  bool AreLong() const noexcept { return average_.load(std::memory_order_relaxed) >= HostReadAhead().long_wait.load(std::memory_order_relaxed); }

 private:
  std::atomic<int64_t> average_{0}, notes_{0};
};

// What a context has read ahead and not yet used.
class Windows {
 public:
  explicit Windows(std::shared_ptr<BudgetState> budget) : budget_(std::move(budget)) {
    budget_->AddSpare(this, [](void* self) noexcept { static_cast<Windows*>(self)->Clear(); });
  }
  ~Windows() { budget_->RemoveSpare(this); }
  Windows(const Windows&) = delete;
  Windows& operator=(const Windows&) = delete;
  // `left` says how much of it somebody can still need. It goes when so much has been taken from it.
  void Add(int64_t begin, MutableBuffer bytes, uint64_t left);
  void Clear() noexcept;
  bool empty() const;
  bool Has(const FileRange& range) const;
  // How many bytes from there on are here without a gap.
  int64_t Ahead(int64_t offset) const;
  // Lets those go of which nothing is needed any more.
  void Keep(std::span<const FileRange> needed);
  size_t bytes() const;
  // Copies what comes first of `to`, and returns how much.
  size_t Take(int64_t offset, std::span<std::byte> to);

 private:
  struct Window {
    int64_t begin;
    MutableBuffer bytes;
    uint64_t left;
  };
  const std::shared_ptr<BudgetState> budget_;
  mutable std::mutex mutex_;  // The query can take the memory back on another thread.
  std::vector<Window> windows_;
};

// A file that the application reads. A read can take any time.
class HostFile final : public File {
 public:
  HostFile(std::shared_ptr<RandomAccessFile> file, CancelToken cancel,
           std::shared_ptr<RequestTimes> times = std::make_shared<RequestTimes>());
  // The same file for one context of an execution. Asks the application nothing.
  HostFile(const HostFile& planned, CancelToken cancel, Windows* windows = nullptr)
      : file_(planned.file_), name_(planned.name_), size_(planned.size_), cancel_(std::move(cancel)), windows_(windows),
        times_(planned.times_) {}
  const RequestTimes& times() const { return *times_; }
  int64_t size() const override { return size_; }
  std::string_view path() const override { return *name_; }
  bool IsSlow() const override { return true; }
  const CancelToken& cancel() const { return cancel_; }
  // Reads ranges ahead into the windows. `needed` has all that can still be asked for.
  void Fetch(const std::vector<FileRange>& requests, std::span<const FileRange> needed, const std::shared_ptr<QueryBudget>& budget,
             size_t at_once, const std::function<void(size_t helpers, const std::function<void()>& work)>& run_waiting);
  bool CanReadAvailable() const noexcept override { return windows_ && !windows_->empty(); }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> to) const override { return windows_ ? windows_->Take(offset, to) : 0; }
  void Read(int64_t offset, std::span<std::byte> to) const override;
  // Whether the last read has thrown what the application threw.
  bool failed() const { return failed_; }

 private:
  void Request(int64_t offset, std::span<std::byte> to, const CancelToken& cancel, ProfileSlot* profile) const;
  std::shared_ptr<RandomAccessFile> file_;
  std::shared_ptr<const std::string> name_;
  int64_t size_;
  CancelToken cancel_;
  Windows* windows_ = nullptr;
  std::shared_ptr<RequestTimes> times_;
  mutable bool failed_ = false;
};
std::shared_ptr<File> OpenFile(const std::string& path);
// One of the files of a scan: `file`, or if that is null, the local file at `path`, opened when it is read.
struct ScanFile {
  std::string path;
  std::shared_ptr<File> file;
  std::vector<RowRange> hidden = {};
  std::map<std::string, Value> values = {};
  std::shared_ptr<const ParquetFieldIds> field_ids = {};
};
inline constexpr uint32_t kRangeRows = 65536;
std::shared_ptr<ScanPlan> MakeScan(std::shared_ptr<File>, std::shared_ptr<MemoryLedger>,
    std::optional<std::vector<std::string>> columns = std::nullopt, uint32_t range_rows = kRangeRows,
    const Share& = {}, bool binary_as_string = false);
class TableColumns;
// Of at least one file. With a `table`, the scan has its columns, and `columns` is not used. For `options`, see
// ParquetScanOptions.
std::shared_ptr<ScanPlan> MakeScan(const std::vector<ScanFile>&, std::shared_ptr<MemoryLedger>,
    std::optional<std::vector<std::string>> columns = std::nullopt, uint32_t range_rows = kRangeRows,
    const Share& = {}, const TableColumns* table = nullptr, FileScanOptions options = {});
// ScanParquet of paths and patterns, with options of ParquetScanOptions.
Query ScanParquetPaths(const Session&, const std::vector<std::string>& paths,
                       std::optional<std::vector<std::string>> columns, FileScanOptions options);
// A session keeps the footers only of files that have not changed for a while. A test cannot wait for that, so it sets this clock ahead
// on its thread.
inline thread_local std::chrono::seconds footer_clock_ahead{0};
// RegisterParquet with a declared primary key, in one step. A wrong key changes nothing.
void RegisterParquetWithKey(Session&, std::string name, const std::vector<std::string>& paths,
                            const std::vector<std::string>& primary_key);
}  // namespace quixote::detail::parquet_scan
