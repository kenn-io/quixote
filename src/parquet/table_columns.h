// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>
#include "arrow_schema.h"
#include "quixote/parquet.h"

namespace quixote::detail::parquet_scan {
class ConstantColumn;
// The columns of a table, which a scan looks for in each of its files. See ParquetScanOptions.
class TableColumns {
 public:
  // Fails if the columns contradict each other.
  explicit TableColumns(std::vector<ParquetColumn> columns);
  const std::vector<ParquetColumn>& columns() const { return columns_; }
  // Whether they are found by field ID, and not by name.
  bool by_id() const { return by_id_; }
  // For the names inside a column and the width of its offsets, which a file leaves open.
  const ArrowFieldHint& hint(size_t column) const { return hints_[column]; }
  Schema schema() const;
  // The values of the columns that a file does not have, for FooterColumns. `values` are those of the file.
  // Fails if there is none, or one for a column that the file has.
  std::vector<std::shared_ptr<const ConstantColumn>> Values(const std::function<bool(size_t)>& has,
                                                            const std::map<std::string, Value>* values) const;

 private:
  std::vector<std::shared_ptr<const ConstantColumn>> missing_;  // Of ParquetColumn::missing, or null.
  std::vector<ParquetColumn> columns_;
  std::vector<ArrowFieldHint> hints_;
  bool by_id_;
};
}  // namespace quixote::detail::parquet_scan
