// SPDX-License-Identifier: MIT
#pragma once
#include <chrono>
#include <optional>
#include "scan.h"

namespace quixote::detail::parquet_scan {
// Private storage boundary; implementations perform exact positional reads.
class File {
 public:
  virtual ~File() = default;
  virtual int64_t size() const = 0;
  // For errors. Empty if the bytes do not come from a path.
  virtual std::string_view path() const { return {}; }
  virtual bool CanReadAvailable() const noexcept = 0;
  // Return an immediately available prefix; zero leaves the suffix for I/O.
  virtual std::size_t ReadAvailable(int64_t offset, std::span<std::byte>) const = 0;
  virtual void Read(int64_t offset, std::span<std::byte>) const = 0;
  // Whether nothing was written since the file was opened. Renaming or deleting an
  // open file does not change what a reader finds in it.
  virtual bool SameContent() const { return true; }
};
std::shared_ptr<File> OpenFile(const std::string& path);
inline constexpr uint32_t kRangeRows = 65536;
std::shared_ptr<ScanPlan> MakeScan(std::shared_ptr<File>, std::shared_ptr<MemoryLedger>,
    std::optional<std::vector<std::string>> columns = std::nullopt, uint32_t range_rows = kRangeRows);
// RegisterParquet at another time than now. The first statement gets the footers of files that have
// not changed for a while, and a test cannot wait for that.
void RegisterParquetAt(Session&, std::string name, std::vector<std::string> paths,
                       std::chrono::system_clock::time_point now);
}  // namespace quixote::detail::parquet_scan
