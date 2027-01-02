// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <exception>
#include <filesystem>
#include <memory>
#include <mutex>
#include <vector>

#include "batch.h"

namespace quixote::detail {

// A file descriptor, or on Windows a HANDLE. Both use -1 for no file.
#if defined(_WIN32)
using SpillHandle = intptr_t;
#else
using SpillHandle = int;
#endif

class SpillDirectory;

#if !defined(_WIN32)
// One temporary file in place of many, for when a process has too many files open. Each of its users gets regions of it, as many as it needs, and gives
// them back at the end for others. The file has holes where a region is not full. It ends with the last region that somebody has, so the disk gets back
// what is behind that.
class SharedSpillFile {
 public:
  explicit SharedSpillFile(const SpillDirectory& directory);
  ~SharedSpillFile();
  SharedSpillFile(const SharedSpillFile&) = delete;
  int fd() const { return fd_; }
  // The regions of one user, which stand for one file after the other.
  class Regions {
   public:
    explicit Regions(SharedSpillFile& file) : file_(file) {}
    ~Regions() { KeepFirst(0); }
    // Where the bytes from `offset` on are, and how many of them lie together. Several threads may ask for it. It takes the regions that are missing.
    struct Place { uint64_t offset, bytes; };
    Place At(uint64_t offset);
    // Gives back what is behind this many bytes.
    void KeepFirst(uint64_t bytes);

   private:
    SharedSpillFile& file_;
    std::mutex mutex_;
    std::vector<uint32_t> numbers_;
  };

 private:
  const int fd_;
  const uint64_t region_bytes_;
  const uint64_t epoch_;  // See CurrentForkEpoch(). A child only has a copy of `taken_`, and the file itself belongs to its parent.
  std::mutex mutex_;
  std::vector<bool> taken_;  // For each region up to the last one that somebody has.
};
#endif

// For tests.
struct SpillLimits {
  std::atomic<uint64_t> own_files{UINT64_MAX};       // How many temporary files of their own the process may have, if less than a quarter of its limit.
  std::atomic<uint64_t> region_bytes{16 << 20};
};
SpillLimits& TestSpillLimits();

// Keep the directory open so all runs use the same directory object.
class SpillDirectory {
 public:
  explicit SpillDirectory(const std::filesystem::path& path);
  ~SpillDirectory();
  SpillDirectory(const SpillDirectory&) = delete;
  // Sets `full` if it fails because the disk or a quota is full. If the process can open no more files, it only fails without `crowded`, and sets that
  // otherwise.
  SpillHandle Create(bool* full = nullptr, bool* crowded = nullptr) const;
#if !defined(_WIN32)
  // The one for all who do not get a file of their own. Nothing if the process may not write such a long one.
  SharedSpillFile* Shared() const;
#endif
 private:
  std::filesystem::path path_;
#if !defined(_WIN32)
  int fd_ = -1;
  std::unique_ptr<SharedSpillFile> shared_;  // Open from the start, as there may be no room for it later.
#endif
};

// Anonymous regular file. A run owns its descriptor and live disk charge.
class SpillFile {
 public:
  explicit SpillFile(std::shared_ptr<MemoryLedger> ledger);
  // No file if the disk or a quota is full.
  static std::optional<SpillFile> TryCreate(const std::shared_ptr<MemoryLedger>& ledger);
  SpillFile(SpillFile&& other) noexcept;
  // The C++ library of Xcode 16 needs this to compile a vector of vectors of files.
  SpillFile& operator=(SpillFile&& other) noexcept;
  ~SpillFile();
  SpillFile(const SpillFile&) = delete;
  uint64_t size() const { return size_; }
  uint64_t rows() const { return rows_; }
  void Append(std::span<const std::byte> bytes);
  // The same for several threads at once. Returns where the bytes are. Nobody else may append meanwhile.
  uint64_t AppendShared(std::span<const std::byte> bytes, uint64_t rows);
  void Read(uint64_t offset, std::span<std::byte> bytes) const;
  // Whether these rows go to disk so that the others of their sort can stay in memory. Then the query does not count as one
  // that goes to disk.
  bool keeps_others = false;
  // Drops what was appended after the file had this size.
  void Truncate(uint64_t size, uint64_t rows);
 private:
  friend class SpillWriter;
  SpillFile(std::shared_ptr<MemoryLedger> ledger, bool* full);
  void Discard() noexcept;
  template <class Full, class Failed>
  uint64_t WriteAt(uint64_t offset, std::span<const std::byte> bytes, const Full& full, const Failed& failed);
  std::shared_ptr<MemoryLedger> ledger_;
  SpillHandle fd_ = -1;
#if !defined(_WIN32)
  std::unique_ptr<SharedSpillFile::Regions> regions_;  // If `fd_` is the shared one.
#endif
  struct ProfileSlot* profile_;
  uint64_t size_ = 0;
  uint64_t rows_ = 0;
  std::exception_ptr failure_;  // Why SpillWriter::Write() has lost the file.
  bool optional_ = false;  // While TryWrite writes.
  bool no_room_ = false;   // Whether the last append failed because the disk or the limit is reached.
};

// Frames are private to a query. The caller supplies its bound schema on read.
// Each frame normalizes slices and checksums the row count, lengths and data.
class SpillWriter {
 public:
  // A failure loses the whole file. Each later call fails with the same error, because the threads of a query share files,
  // and any of them can be the first to say why it ends.
  static void Write(SpillFile& file, const Batch& batch, const std::shared_ptr<QueryBudget>& budget);
  // For rows that can stay in memory. A failure loses only this batch. False if there is no more room, on the
  // disk or within half of `max_spill_bytes`.
  static bool TryWrite(SpillFile& file, const Batch& batch, const std::shared_ptr<QueryBudget>& budget);
  // The bytes that Write() would write, in `into`, which grows if it is too short.
  static std::span<const std::byte> Encode(const Batch& batch, const std::shared_ptr<QueryBudget>& budget, MutableBuffer& into);
  // Several threads can write to a file like this at once. Returns where the frame is.
  static uint64_t WriteEncoded(SpillFile& file, std::span<const std::byte> frame, uint64_t rows, const std::shared_ptr<QueryBudget>& budget);
 private:
  static void WriteFrame(SpillFile& file, const Batch& batch, const std::shared_ptr<QueryBudget>& budget);
};

class SpillReader {
 public:
  SpillReader() = default;
  explicit SpillReader(uint64_t offset) : offset_(offset) {}
  std::optional<Batch> Next(const SpillFile& file, const Schema& schema,
                            const std::shared_ptr<QueryBudget>& budget);
  uint64_t offset() const noexcept { return offset_; }
  // Appends consecutive frames until they cover `target` file bytes or the
  // file ends, so one I/O task serves many small frames. Appends nothing only
  // at the end of the file. A frame that does not fit the budget is left for
  // the next call; only the first one fails the call.
  void Next(const SpillFile& file, const Schema& schema, const std::shared_ptr<QueryBudget>& budget,
            uint64_t target, std::pmr::vector<Batch>& frames);
 private:
  struct Staging;
  std::optional<Batch> Read(const SpillFile& file, const Schema& schema,
                            const std::shared_ptr<QueryBudget>& budget, Staging& staging);
  uint64_t offset_ = 0;
};

}  // namespace quixote::detail
