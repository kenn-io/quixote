// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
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
enum class ParquetCompression { Uncompressed, Zstd, Snappy, Lz4Raw, Gzip };
struct ParquetWriteOptions {
  ParquetCompression compression = ParquetCompression::Zstd;
  uint32_t row_group_rows = 131072;
  uint32_t page_rows = 8192;
  bool overwrite = false;
  // For Zstd only: from 1, the fastest and the default, to 22, the smallest files.
  std::optional<int> compression_level;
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
