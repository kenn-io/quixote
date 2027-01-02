// SPDX-License-Identifier: MIT
#pragma once
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "quixote/batch.h"
#include "quixote/value.h"

namespace quixote::detail::parquet_scan {
// The columns that the folders of some files give, as trips/year=2024/month=05/a.parquet gives `year` and `month`.
struct FolderColumns {
  std::vector<Field> fields;  // In the order of the first path. Empty if no path has such a folder.
  std::vector<std::vector<Value>> values;  // For each file, one for each of the fields.
  std::vector<std::pair<std::string, size_t>> without;  // The names that the path of a file does not have, with the place of the file.
};
// The type of a column is BIGINT if all values are whole numbers without zeros in front, DATE if all are like 2024-05-01, and else
// VARCHAR. Fails if the paths do not all have the same names. With `union_by_name`, a value is NULL where a path does not have its name.
FolderColumns ColumnsOfFolders(std::span<const std::string_view> paths, bool union_by_name);
}  // namespace quixote::detail::parquet_scan
