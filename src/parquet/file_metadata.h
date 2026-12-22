// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include "scan.h"
#include "dremel.h"

namespace quixote::detail::parquet_scan {
class File;
enum class Codec { Uncompressed, Zstd, Snappy, Lz4Raw, Gzip, Brotli, Unsupported };
struct ValueEncoding { uint8_t bytes; bool big_endian; };
struct IndexBlock {
  int64_t offset = 0;
  int32_t length = 0;
  bool valid(int64_t end) const {
    return offset >= 4 && offset < end && length > 0 && length <= end - offset;
  }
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
  std::optional<std::string> lower, upper;
  int64_t nan_count = -1;
  bool exact_bounds = false;
  int32_t wire_codec = 0;  // Names an unsupported codec in the error.
  int64_t uncompressed_bytes = -1, logical_string_bytes = -1;
  void Validate(int64_t rows, int64_t footer_start) const;
};
struct ColumnIndexes {
  IndexBlock offsets, bounds;
  int64_t data_offset = 0;
};
struct RowGroup {
  int64_t rows;
  uint64_t ordinal;
  std::vector<ColumnRange> columns;
  size_t file_index = 0;
  std::vector<ColumnIndexes> indexes; // Empty for unindexed files.
  std::vector<std::vector<ColumnRange>> nested;
};
struct NestedLeaf { ParquetLeaf path; ValueEncoding encoding; };
struct FileLayout {
  Schema schema;
  std::vector<ValueEncoding> encodings;
  int64_t footer_start;
  std::vector<std::vector<NestedLeaf>> leaves;
};
struct FileMetadata : FileLayout {
  std::vector<RowGroup> groups;
  uint32_t footer_bytes;
};
// One projection for a sequence of files. The first file sets the column
// order when no projection is supplied.
class DatasetMetadataReader {
 public:
  explicit DatasetMetadataReader(std::optional<std::vector<std::string>> columns);
  ~DatasetMetadataReader();
  FileMetadata Read(const File&);
 private:
  struct State;
  std::unique_ptr<State> state_;
};
struct PageSelection {
  explicit PageSelection(std::pmr::memory_resource* resource) : ranges(resource), locations(resource) {}
  // Half-open candidate intervals in source-row order.
  std::pmr::vector<std::pair<int64_t, int64_t>> ranges;
  std::pmr::vector<std::pmr::vector<PageLocation>> locations;
};
bool ReadLocations(const File&, const ColumnRange&, const ColumnIndexes&, int64_t footer_start,
                   int64_t rows, std::pmr::vector<PageLocation>&);
void SelectPages(const File&, const FileLayout&, const RowGroup&, std::span<const size_t> columns,
                 size_t eager, std::span<const std::shared_ptr<const BoundExpr>> predicates,
                 std::span<const ScanKeyFilter>, PageSelection&, int64_t begin, int64_t end);
bool ContradictoryRanges(const ScanProjection&);
std::optional<std::pair<int64_t, int64_t>> IntegerBounds(const ColumnRange&, ValueEncoding);
bool MayMatch(const FileLayout&, const RowGroup&, std::span<const size_t> filters,
              std::span<const std::shared_ptr<const BoundExpr>> predicates);
FileMetadata ReadMetadata(const File&, const std::optional<std::vector<std::string>>& columns,
                          bool require_all = false);
}  // namespace quixote::detail::parquet_scan
