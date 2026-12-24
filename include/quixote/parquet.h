// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "quixote/query.h"

namespace quixote {
// Reads local-file metadata now; data reads/decode run when the query executes.
// The file must remain unchanged for the lifetime of queries derived from it.
// Column names define output order. Omit columns to select all fields;
// an empty vector preserves rows without reading value columns.
QUIXOTE_EXPORT Query ScanParquet(const Session& session, const std::string& path,
    std::optional<std::vector<std::string>> columns = std::nullopt);
// Scan a nonempty list in path order. Selected fields match by name and type.
QUIXOTE_EXPORT Query ScanParquet(const Session& session, const std::vector<std::string>& paths,
    std::optional<std::vector<std::string>> columns = std::nullopt);

// EXPERIMENTAL: from here to the next ScanParquet, everything can still change.
// One version of a file, which never changes. For now, MemoryFile() is the only way to get one.
class RandomAccessFile;
// A file whose bytes are in memory. They must stay as they are while a query can read them, and each
// query made from the file keeps `owner` alive for that. The last query can release it on any thread.
// The bytes do not count toward a memory limit and appear in MemoryStats::imported_logical_bytes.
// `name` is what error messages call the file.
QUIXOTE_EXPORT std::shared_ptr<RandomAccessFile> MemoryFile(std::span<const std::byte> bytes,
    std::shared_ptr<const void> owner, std::string name = {});
// Rows of one file, counted from 0. `end` is the first one behind them.
struct RowRange { uint64_t begin, end; };
// A file to scan: either a path or a file object.
struct ParquetFile {
  std::string path = {};  // One file, taken as it is written here: no directory and no pattern.
  std::shared_ptr<RandomAccessFile> file = {};
  // Rows that no query sees, such as those that a table format has marked as deleted. The ranges are in
  // order, not empty, and do not overlap. A condition or an expression cannot fail on such a row, and no
  // row count of a profile includes it.
  std::vector<RowRange> hidden = {};
};
// Scan a nonempty list in its order, as above. Paths and file objects can be mixed.
QUIXOTE_EXPORT Query ScanParquet(const Session& session, std::vector<ParquetFile> files,
    std::optional<std::vector<std::string>> columns = std::nullopt);

enum class ParquetCompression { Uncompressed, Zstd, Snappy, Lz4Raw, Gzip };
struct ParquetWriteOptions {
  ParquetCompression compression = ParquetCompression::Zstd;
  uint32_t row_group_rows = 131072;
  uint32_t page_rows = 8192;
  bool overwrite = false;
};
QUIXOTE_EXPORT void WriteParquet(const Query&, const std::string& path,
    ParquetWriteOptions = {}, ExecutionOptions = {});
QUIXOTE_EXPORT QueryProfile WriteParquetWithProfile(const Query&, const std::string& path,
    ParquetWriteOptions = {}, ExecutionOptions = {});
// Enables read_parquet(...) and COPY ... TO ... (FORMAT PARQUET) on this session.
QUIXOTE_EXPORT void EnableParquetSql(Session& session);
// Registers a Parquet file or directory of .parquet files as a catalog table.
QUIXOTE_EXPORT void RegisterParquet(Session& session, std::string name, const std::string& path);
QUIXOTE_EXPORT void RegisterParquet(Session& session, std::string name, const std::vector<std::string>& paths);
}  // namespace quixote
