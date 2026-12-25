// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include "quixote/file.h"
#include "quixote/query.h"
#include "quixote/value.h"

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
  bool overwrite = false;  // Only for a path.
  // Numbers that lakes know the columns by, whatever their names are. Empty: none. Otherwise a list for each column:
  // its own ID and then those of the fields inside it, depth first. A list or a map has the IDs of its element, or of
  // its key and its value, after its own. No ID is negative, and none occurs twice.
  std::vector<std::vector<int32_t>> field_ids = {};
};
QUIXOTE_EXPORT void WriteParquet(const Query&, const std::string& path,
    ParquetWriteOptions = {}, ExecutionOptions = {});
QUIXOTE_EXPORT QueryProfile WriteParquetWithProfile(const Query&, const std::string& path,
    ParquetWriteOptions = {}, ExecutionOptions = {});

// EXPERIMENTAL: from here to the next WriteParquet, everything can still change.
// What a new file says about one stored column. A column with fields inside it has one of these for each field that
// holds values, and none for itself.
struct ParquetColumnInfo {
  std::vector<std::string> path = {};    // As in the file: {"price"}, or {"tags", "list", "element"}.
  std::optional<int32_t> field_id = {};
  Type type = Type::Int64;
  uint64_t bytes = 0;                    // Stored size, with dictionaries and page headers.
  // Inside a list, each element is a value, and a list without elements counts as one NULL.
  uint64_t values = 0, nulls = 0;        // The NULLs are among the values.
  std::optional<uint64_t> nans = {};     // Only for floating-point types.
  // No value is smaller than `min` or larger than `max`, except NaN, which neither of them counts: `x > 5` is true
  // for NaN, so look at `nans` before you skip a file because of `max`. Not set if there is no value, or if no limit
  // is known.
  std::optional<Value> min = {}, max = {};
  // Whether the column has this very value. Long texts have a shorter limit. Floating-point limits are never exact.
  bool min_exact = false, max_exact = false;
};
struct ParquetFileInfo {
  uint64_t rows = 0;
  uint64_t bytes = 0;         // Of the whole file.
  uint64_t footer_bytes = 0;  // Of the metadata, without the 8 bytes behind it.
  std::vector<ParquetColumnInfo> columns = {};
};
// Writes one Parquet file to `file`. Waits for a slow one with little memory. A temporary file on the local disk
// holds the page indexes until the end.
QUIXOTE_EXPORT ParquetFileInfo WriteParquet(const Query&, std::shared_ptr<OutputFile> file,
    ParquetWriteOptions = {}, ExecutionOptions = {});
// Enables read_parquet(...) and COPY ... TO ... (FORMAT PARQUET) on this session.
QUIXOTE_EXPORT void EnableParquetSql(Session& session);
// Registers a Parquet file or directory of .parquet files as a catalog table.
QUIXOTE_EXPORT void RegisterParquet(Session& session, std::string name, const std::string& path);
QUIXOTE_EXPORT void RegisterParquet(Session& session, std::string name, const std::vector<std::string>& paths);
}  // namespace quixote
