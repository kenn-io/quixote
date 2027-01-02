// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include "file_metadata.h"
#include "memory.h"
#include "quixote/value.h"

namespace quixote::detail::parquet_scan {
// A column that a file does not have, or whose values nobody needs. A scan reads it like the columns that are there,
// from pages. So whatever holds for a column of a file holds for this one, also its statistics. Only its bytes are made
// and not read.
class MadeUpColumn {
 public:
  virtual ~MadeUpColumn() = default;
  // Whether all rows have the same value.
  virtual bool constant() const = 0;
  virtual bool null() const { return false; }
  // What it keeps in memory, if a ledger counts that.
  virtual uint64_t held_bytes() const = 0;
  // How the values are stored.
  virtual ValueEncoding encoding() const = 0;
  // As for the chunk of a row group with `rows` rows, but at no place in the file.
  virtual ColumnRange Range(size_t group, int64_t rows) const = 0;
  // The pages for `rows` rows of the group, from its row `begin` on.
  virtual Buffer Pages(const std::shared_ptr<QueryBudget>&, size_t group, int64_t begin, int64_t rows) const = 0;
};

// One value for all rows: a dictionary of one entry and a single run.
class ConstantColumn final : public MadeUpColumn {
 public:
  // Fails if a Parquet file cannot have a column of this type, or if it is nested.
  // A `ledger` counts its memory.
  explicit ConstantColumn(const Value& value, const std::shared_ptr<MemoryLedger>& ledger = {});
  // Zero or an empty text, for each type that is not nested.
  static Value Zero(const Type& type);
  bool constant() const override { return true; }
  bool null() const override { return null_; }
  uint64_t held_bytes() const override { return charge_ ? charge_->bytes() : 0; }
  ValueEncoding encoding() const override { return encoding_; }
  ColumnRange Range(size_t group, int64_t rows) const override;
  Buffer Pages(const std::shared_ptr<QueryBudget>&, size_t group, int64_t begin, int64_t rows) const override;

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

// The place of each row in its file, from 0 (ParquetScanOptions::row_number_column). All differences are 1, so the delta encoding
// needs two bytes for a block of them.
class RowNumberColumn final : public MadeUpColumn {
 public:
  // `rows` are those of the row groups of the file. A `ledger` counts the memory.
  explicit RowNumberColumn(std::span<const int64_t> rows, const std::shared_ptr<MemoryLedger>& ledger = {});
  bool constant() const override { return false; }
  uint64_t held_bytes() const override { return charge_ ? charge_->bytes() : 0; }
  ValueEncoding encoding() const override { return {8, false}; }
  ColumnRange Range(size_t group, int64_t rows) const override;
  Buffer Pages(const std::shared_ptr<QueryBudget>&, size_t group, int64_t begin, int64_t rows) const override;

 private:
  struct Bounds { int64_t first, last; };
  std::vector<Bounds> groups_;  // As statistics have them.
  std::optional<MetadataCharge> charge_;
};
}  // namespace quixote::detail::parquet_scan
