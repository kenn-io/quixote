// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <span>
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

// EXPERIMENTAL: from here to the next ScanParquet, everything can still change.
// A file whose bytes are in memory. They must stay as they are while a query can read them, and each
// query made from the file keeps `owner` alive for that. The last query can release it on any thread.
// The bytes do not count toward a memory limit and appear in MemoryStats::imported_logical_bytes.
// `name` is what error messages call the file.
QUIXOTE_EXPORT std::shared_ptr<RandomAccessFile> MemoryFile(std::span<const std::byte> bytes,
    std::shared_ptr<const void> owner, std::string name = {});
// Rows of one file, counted from 0. `end` is the first one behind them.
struct RowRange { uint64_t begin, end; };
// A set of rows in one file, supplied by the application, such as a deletion vector.
// Its contents must never change. Quixote calls Mark and Count from any thread, concurrently and in any order,
// without holding any lock of its own. Neither call may do I/O or wait for a query of the same runtime.
// An exception from either fails the query with that error (first error or cancellation wins).
// The last query that uses the mask can destroy it on any thread.
class QUIXOTE_EXPORT RowMask {
 public:
  virtual ~RowMask() = default;
  // Marks the rows in [begin, end) that are in this set, counted from 0 in the file as in RowRange
  // (always begin < end <= rows of the file, and begin is a multiple of 64).
  // `words` has (end - begin + 63) / 64 elements, is zeroed before the call, and is valid only during the call.
  // Set bit (i % 64) of words[i / 64] for each row `begin + i` in this set; bits at or past `end - begin`
  // are ignored.
  virtual void Mark(uint64_t begin, uint64_t end, std::span<uint64_t> words) const = 0;
  // Optional exact number of rows in [begin, end) that are in this set, counted from 0 in the file
  // (always begin <= end <= rows of the file; boundaries need not be multiples of 64).
  // Return std::nullopt if not cheap to compute; Quixote may then use Mark or skip an optimization.
  // A count above end - begin is an error. If Count and Mark disagree, the query result is undefined,
  // though Quixote will not crash.
  virtual std::optional<uint64_t> Count(uint64_t /*begin*/, uint64_t /*end*/) const { return std::nullopt; }
};
// The field IDs of the table for the names in a file, such as one that was written before it came into the table.
struct ParquetFieldIds {
  // By the names that lead to a field: {"price"}, or {"address", "city"} for a field of a struct. The items of a
  // list are its {"element"}, and a map has a {"key"} and a {"value"}, whatever the file calls them. A field that
  // is not here is none of the table. Several old names can have one ID if a file has only one of them.
  std::map<std::vector<std::string>, int32_t> by_name = {};
  // False: only for a file that has no field ID at all, as with the name mapping of Iceberg.
  // True: also for a file that has some, which do not count then, as with a mapping of DuckLake.
  bool always = false;
};
// A file to scan: either a path or a file object.
struct ParquetFile {
  std::string path = {};  // One file, taken as it is written here: no directory and no pattern.
  std::shared_ptr<RandomAccessFile> file = {};
  // Rows that no query sees, such as those that a table format has marked as deleted. The ranges are in
  // order, not empty, and do not overlap. A condition or an expression cannot fail on such a row, and no
  // row count of a profile includes it.
  std::vector<RowRange> hidden = {};
  // By the name of a column of ParquetScanOptions: its value in all rows of this file, if the file does not have
  // the column, or if only `field_ids` below find it. For example the value of a partition, which Hive and most
  // Delta tables keep outside of the file.
  std::map<std::string, Value> values = {};
  // Without them, a file that has no field IDs is an error if the columns of the table have some. Files can share
  // them. If they find a column that `values` has too, the value counts and not the file, as in Iceberg.
  std::shared_ptr<const ParquetFieldIds> field_ids = {};
  // Additional hidden rows of this file, as a bitmap. Can be combined with `hidden`; a row in both is hidden once.
  // Files can share one if they hide the same positions.
  std::shared_ptr<const RowMask> hidden_mask = {};
};
// Scan a nonempty list in its order, as above. Paths and file objects can be mixed.
QUIXOTE_EXPORT Query ScanParquet(const Session& session, std::vector<ParquetFile> files,
    std::optional<std::vector<std::string>> columns = std::nullopt);
// A column of a table, whatever its files call it.
struct ParquetColumn {
  std::string name;
  // The unit of a Duration has to be the one that a file notes, as nothing is converted. A file that notes none has this one.
  Type type;
  bool nullable = true;
  // What finds the column in a file: its field ID, and after it those of the fields inside it, depth first,
  // as `type` lists them. A struct {a, b} has three. So does a map, for itself, its keys and its values. A list
  // has two. Without IDs, the name finds it.
  std::vector<int32_t> field_ids = {};
  // The value for the rows of a file that does not have the column, with its type. Value::Null(type) says NULL.
  // Without it, such a file is an error, unless ParquetFile::values has one. A text can have up to 1 MiB. Not for
  // a struct, list or map yet.
  std::optional<Value> missing = {};
};
struct ParquetScanOptions {
  // The columns of the table, in its order. Empty: the columns of the first file, by name, as above.
  // - Either all have field IDs or none. With IDs, the name of a column in a file does not matter, and a file that
  //   has no IDs is an error: a name could belong to a column that was dropped. ParquetFile::field_ids can tell.
  //   Without IDs, no name may have belonged to another column before.
  // - A file that has a column must have it with this type or a narrower one: an integer with fewer bits and as
  //   signed or unsigned, Float32 for Float64, or a decimal with fewer digits and the same scale. A UUID in the file
  //   can be Type::Utf8, as SQL reads it, or Type::Binary() with its 16 bytes.
  // - A struct, list or map must have the same fields inside, whose types can be narrower too. What a file calls
  //   the items of a list and the keys and values of a map does not matter. No map can be one with sorted keys,
  //   which a scan does not check.
  // - A column that is not nullable here is nullable in the query if a file could hold a null.
  std::vector<ParquetColumn> columns = {};
  // The names of two more columns behind these, if not empty: the place of the file in the list, and that of the row in
  // its file. So they say which row it is, whatever a query leaves out. Both count from 0, and hidden rows count too. They
  // are Int64 and not nullable, and never come from a file, whatever its columns are called. Only with `columns`.
  std::string file_number_column = {}, row_number_column = {};
  // Read bytes as text where a file does not say what they are. Old writers left that out for texts. A query fails if it
  // reads such a text that is not valid UTF-8. In `columns`, only those with the type of a text are read so.
  bool binary_as_string = false;
  // Without `columns`: read all columns of all files, in the order in which they appear. A column is NULL where a file does not
  // have it, and gets the type that UNION ALL gives it if the files have several: DOUBLE for BIGINT and DOUBLE. A query fails if
  // it reads a page with a value that this type does not have, such as 2^53 + 1, also if that row is hidden or filtered out. Without this option, a query that reads a column fails if
  // the files do not all have it, with one type. Names that differ in upper and lower case only are one column,
  // unless one of the files has two of them. Then each is a column of its own.
  bool union_by_name = false;
};
// Scan the files of a table. If `columns` are given, `files` can be empty: a table without rows.
QUIXOTE_EXPORT Query ScanParquet(const Session& session, std::vector<ParquetFile> files, ParquetScanOptions options);

enum class ParquetCompression { Uncompressed, Zstd, Snappy, Lz4Raw, Gzip };
struct ParquetWriteOptions {
  ParquetCompression compression = ParquetCompression::Zstd;
  uint32_t row_group_rows = 131072;
  uint32_t page_rows = 8192;
  bool overwrite = false;  // Only for a path.
  // For Zstd only: from 1, the fastest and the default, to 22, the smallest files.
  std::optional<int> compression_level = {};
  // Numbers that lakes know the columns by, whatever their names are. Empty: none. Otherwise a list for each column:
  // its own ID and then those of the fields inside it, depth first. A list or a map has the IDs of its element, or of
  // its key and its value, after its own. No ID is negative, and none occurs twice.
  std::vector<std::vector<int32_t>> field_ids = {};
  // Top-level integer, text or binary columns to write split-block Bloom filters for.
  // Empty (the default): write no Bloom filters.
  std::vector<std::string> bloom_filter_columns = {};
  // Target false positive ratio in (0, 1). Default 0.01 when bloom_filter_columns is non-empty.
  std::optional<double> bloom_filter_false_positive_ratio = {};
  // Maximum bitset size in bytes for one column in one row group, rounded down to a power of two
  // in [32, 8 MiB] (excluding the header). Default 1 MiB when bloom_filter_columns is non-empty.
  std::optional<uint32_t> bloom_filter_max_bytes = {};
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
  uint64_t bloom_filters_omitted = 0;  // Requested column chunks whose Bloom filter did not fit the memory limit.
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
