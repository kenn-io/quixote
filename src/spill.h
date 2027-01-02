// SPDX-License-Identifier: MIT
#pragma once
#include <exception>
#include <filesystem>

#include "batch.h"

namespace quixote::detail {

// A file descriptor, or on Windows a HANDLE. Both use -1 for no file.
#if defined(_WIN32)
using SpillHandle = intptr_t;
#else
using SpillHandle = int;
#endif

// Keep the directory open so all runs use the same directory object.
class SpillDirectory {
 public:
  explicit SpillDirectory(const std::filesystem::path& path);
  ~SpillDirectory();
  SpillDirectory(const SpillDirectory&) = delete;
  // Sets `full` if it fails because the disk or a quota is full.
  SpillHandle Create(bool* full = nullptr) const;
 private:
  std::filesystem::path path_;
#if !defined(_WIN32)
  int fd_ = -1;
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
  SpillFile(std::shared_ptr<MemoryLedger> ledger, SpillHandle file);
  void Discard() noexcept;
  template <class Full, class Failed>
  uint64_t WriteAt(uint64_t offset, std::span<const std::byte> bytes, const Full& full, const Failed& failed);
  std::shared_ptr<MemoryLedger> ledger_;
  SpillHandle fd_;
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
