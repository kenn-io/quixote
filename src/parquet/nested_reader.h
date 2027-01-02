// SPDX-License-Identifier: MIT
#pragma once
#include "column.h"

namespace quixote::detail::parquet_scan {
class HiddenRows;
// About what the values of a leaf take for a whole row group once they are decoded.
double LeafBytes(const NestedLeaf& leaf, const ColumnRange& column);

// Puts a nested column together, piece by piece. For a ColumnReader, a piece is what a page is for other columns.
class NestedReader {
 public:
  // A piece has about so many bytes, the first one fewer, and so many rows at most. But it has at least one row, whatever that takes.
  static constexpr uint64_t kFirstPiece = 256 << 10, kLargestPiece = 1 << 20;
  static constexpr int64_t kMostRows = 32768;
  static constexpr int64_t kFewRows = 2048;  // With fewer, it goes on behind the page.
  // Reads a field of a file as `type`, which can have other offsets, names and rules for nulls inside (TypeForBoth).
  NestedReader(std::shared_ptr<QueryBudget>, ZstdDecoder&, const Field&, const Type& type, int64_t rows,
               std::span<const NestedLeaf>, std::vector<ColumnRange>, int64_t footer,
               std::string_view column, std::string_view file,
               // Text in these rows is read as empty. `first_row` is the first one of the row group there.
               const HiddenRows* hidden = nullptr, uint64_t first_row = 0);
  ~NestedReader();
  // Makes the next piece. With `skip_rows`, these are passed instead, and the piece has no values.
  bool Prepare(PageInput&, size_t& quantum, uint64_t skip_rows);
  bool computing() const;
  // What is left to read of each leaf. `input` is that of the column.
  std::vector<FileRange> Rest(const PageInput& input) const;
  bool owns_decoder() const;
  // Of the last piece.
  const Column& column() const { return result_; }
  uint32_t rows() const { return rows_; }
  bool skipped() const { return skipped_; }
 private:
  struct Assembly;
  BudgetResource resource_;
  std::shared_ptr<Assembly> assembly_;
  Column result_;
  uint32_t rows_ = 0;
  bool skipped_ = false;
};
}
