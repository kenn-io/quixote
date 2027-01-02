// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>

#include "quixote/batch.h"
#include "vortex/ffi.h"

namespace quixote::detail::vortex {
class ArrowFilter;
struct MappedFile;

// One local Vortex file: its columns and exact row count, read at open.
class FileSource {
 public:
  // A column the engine cannot represent keeps its error until it is selected.
  struct Column {
    std::string name;
    std::optional<Field> field;
    ErrorCode code = ErrorCode::NotImplemented;
    std::string error;
  };
  static FileSource Open(const SessionHandle& session, const std::string& path);
  const std::vector<Column>& columns() const noexcept { return columns_; }
  const Column* Find(const std::string& name) const noexcept;
  // Throws for an unknown or unsupported column, naming it.
  const Field& Select(const std::string& name) const;
  // Every column; throws for the first unsupported one.
  Schema schema() const;
  PartitionHandle Scan(const vx_scan_options& options) const;
  uint64_t rows() const noexcept { return rows_; }
  const std::string& path() const noexcept { return path_; }
  const vx_data_source* get() const noexcept { return source_.get(); }
  const std::shared_ptr<const MappedFile>& mapping() const noexcept { return mapping_; }

 private:
  FileSource(std::shared_ptr<const MappedFile> mapping, DataSourceHandle source, std::string path,
             std::vector<Column> columns, uint64_t rows);
  // Declared before source_ so vx_data_source_free runs before unmapping.
  std::shared_ptr<const MappedFile> mapping_;
  DataSourceHandle source_;
  std::string path_;
  std::vector<Column> columns_;
  uint64_t rows_ = 0;
};

// Reads rows [begin, end) of selected columns, or strictly increasing file-local
// row positions when `rows` is provided, in file order, as engine batches.
// An empty column list yields zero-column batches that carry row counts.
// With a filter, Vortex returns only the rows for which it is true.
class RangeReader {
 public:
  RangeReader(const SessionHandle& session, const FileSource& source,
              std::span<const std::string> columns, uint64_t begin, uint64_t end,
              std::optional<std::span<const uint64_t>> rows = std::nullopt,
              const vx_expression* filter = nullptr);
  RangeReader(RangeReader&&) noexcept;
  RangeReader& operator=(RangeReader&&) noexcept;
  ~RangeReader();
  // Converting string views and dictionaries allocates; max_converted_bytes
  // bounds that storage, failing with ResourceLimit beyond it.
  // With strings, the returned batch borrows the other columns and must
  // be released before the caller destroys that ArrowFilter.
  std::optional<Batch> Next(uint64_t max_converted_bytes = UINT64_MAX, ArrowFilter* strings = nullptr);

 private:
  std::shared_ptr<const MappedFile> mapping_;
  std::string path_;
  ArrowArrayStream stream_{};
  ArrowSchema schema_{};
};
}  // namespace quixote::detail::vortex
