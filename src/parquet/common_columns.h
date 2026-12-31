// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "file_metadata.h"
#include "quixote/parquet.h"

namespace quixote::detail::parquet_scan {
// What files have in common whose columns differ. The columns are those of the first file, in its order, and then those
// that only later files have.
struct CommonColumns {
  std::vector<ParquetColumn> columns;
  // For each file, what it calls each of `columns`, and nothing for one that it does not have or that has no value there.
  std::vector<std::vector<std::optional<std::string>>> names;
  UnreadColumns left_out;  // The others, which are an error for a query that reads them.
};
// `files` are the metadata of whole files, and `names` say which ones. Two names that differ in upper and lower case only are one
// column, unless a file has both. Without `union_by_name`, all files must have a column, and with one type. With it, a column
// is NULL where a file does not have it, and its type is the common one if every number of the files has a place there.
CommonColumns CompareFiles(std::span<const FileMetadata> files, std::span<const std::string_view> names, bool union_by_name);
}  // namespace quixote::detail::parquet_scan
