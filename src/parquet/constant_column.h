// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <string>
#include "file_metadata.h"
#include "memory.h"
#include "quixote/value.h"

namespace quixote::detail::parquet_scan {
// A column that a file does not have, or whose values nobody needs, with one value for all of its rows. A scan
// reads it like the columns that are there: from pages with a dictionary of one entry and a single run. So
// whatever holds for a column of a file holds for this one, also its statistics. Only its bytes are made and not
// read.
class ConstantColumn {
 public:
  // Fails if a Parquet file cannot have a column of this type, or if it is nested.
  // A `ledger` counts its memory.
  explicit ConstantColumn(const Value& value, const std::shared_ptr<MemoryLedger>& ledger = {});
  // Zero or an empty text, for each type that is not nested.
  static Value Zero(const Type& type);
  bool null() const { return null_; }
  // How the value is stored.
  ValueEncoding encoding() const { return encoding_; }
  // As for a chunk of a row group with this many rows, but at no place in the file.
  ColumnRange Range(int64_t rows) const;
  Buffer Pages(const std::shared_ptr<QueryBudget>&, int64_t rows) const;

 private:
  // A slice ends where a page does. So this bounds the text in one of them.
  static constexpr int64_t kPageText = 4 << 20;
  int64_t PageRows() const;
  Type type_;
  bool null_;
  ValueEncoding encoding_{};
  std::string value_;  // As statistics have it. In a page, the length comes before a text.
  std::optional<MetadataCharge> charge_;
};
}  // namespace quixote::detail::parquet_scan
