// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <vector>
#include "arrow_schema.h"
#include "quixote/parquet.h"

namespace quixote::detail {
struct MemoryLedger;
}
namespace quixote::detail::parquet_scan {
class ConstantColumn;
class MadeUpColumn;
// The fields inside a type that have a field ID in a file: those of a struct, the items of a list, and the keys
// and the values of a map. Not the pairs of a map, which are no field of their own.
std::vector<const Field*> FieldsInside(const Type& type);

// The columns of a table, which a scan looks for in each of its files. See ParquetScanOptions.
class TableColumns {
 public:
  // Fails if the columns contradict each other. A `ledger` counts the values of missing columns.
  explicit TableColumns(ParquetScanOptions options, std::shared_ptr<MemoryLedger> ledger = {});
  // The columns that some files have in common, as CompareFiles() says.
  static TableColumns OfFiles(std::vector<ParquetColumn> columns, std::shared_ptr<MemoryLedger> ledger);
  bool of_files() const { return of_files_; }
  // With those for the number of the file and of the row, which come last.
  const std::vector<ParquetColumn>& columns() const { return columns_; }
  // Whether a column holds such numbers, and nothing from a file.
  bool numbers(size_t column) const { return column >= stored_; }
  // Whether they are found by field ID, and not by name.
  bool by_id() const { return by_id_; }
  // For the width of its offsets, which a file leaves open.
  const ArrowFieldHint& hint(size_t column) const { return hints_[column]; }
  Schema schema() const;
  // The columns that a file does not have, for FooterColumns: from `values`, which are those of the file, or else
  // from the table, and the numbers. `rows` are those of the row groups of the file, and `file` is its place in the list.
  // Fails if a column has no value.
  std::vector<std::shared_ptr<const MadeUpColumn>> MadeUp(const std::function<bool(size_t)>& has, const std::map<std::string, Value>& values,
                                                          std::span<const int64_t> rows, size_t file) const;

 private:
  TableColumns() = default;
  std::shared_ptr<MemoryLedger> ledger_;
  std::vector<std::shared_ptr<const ConstantColumn>> missing_;  // Of ParquetColumn::missing, or null.
  std::vector<ParquetColumn> columns_;
  std::vector<ArrowFieldHint> hints_;
  size_t stored_ = 0;  // How many of the columns are not numbers.
  bool numbers_files_ = false, by_id_ = false, of_files_ = false;
};
}  // namespace quixote::detail::parquet_scan
