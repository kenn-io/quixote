// SPDX-License-Identifier: MIT
#pragma once
#include <string>
#include <vector>
#include "arrow_schema.h"
#include "quixote/parquet.h"

namespace quixote::detail::parquet_scan {
// The fields inside a type that have a field ID in a file: those of a struct, the items of a list, and the keys
// and the values of a map. Not the pairs of a map, which are no field of their own.
std::vector<const Field*> FieldsInside(const Type& type);

// The columns of a table, which a scan looks for in each of its files. See ParquetScanOptions.
class TableColumns {
 public:
  // Fails if the columns contradict each other.
  explicit TableColumns(std::vector<ParquetColumn> columns);
  const std::vector<ParquetColumn>& columns() const { return columns_; }
  // Whether they are found by field ID, and not by name.
  bool by_id() const { return by_id_; }
  // For the width of its offsets, which a file leaves open.
  const ArrowFieldHint& hint(size_t column) const { return hints_[column]; }
  Schema schema() const;

 private:
  std::vector<ParquetColumn> columns_;
  std::vector<ArrowFieldHint> hints_;
  bool by_id_;
};
}  // namespace quixote::detail::parquet_scan
