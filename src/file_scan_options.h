// SPDX-License-Identifier: MIT
#pragma once
#include <compare>

namespace quixote::detail {
// The arguments of read_<format>(path, name => value) that have a name. Only Parquet has some.
struct FileScanOptions {
  bool binary_as_string = false, union_by_name = false;  // See ParquetScanOptions.
  auto operator<=>(const FileScanOptions&) const = default;
};
}  // namespace quixote::detail
