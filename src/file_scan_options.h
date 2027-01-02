// SPDX-License-Identifier: MIT
#pragma once
#include <compare>
#include <string>

namespace quixote::detail {
// The arguments of read_<format>(path, name => value) that have a name. Only Parquet has some.
struct FileScanOptions {
  bool binary_as_string = false, union_by_name = false;  // See ParquetScanOptions.
  bool hive_partitioning = false;  // Behind the columns of the files, one for each folder such as year=2024.
  std::string filename_column = {};  // The last column, with the path of the file that has the row. None if empty.
  auto operator<=>(const FileScanOptions&) const = default;
};
}  // namespace quixote::detail
