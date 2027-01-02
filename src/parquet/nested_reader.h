// SPDX-License-Identifier: MIT
#pragma once
#include "column.h"

namespace quixote::detail::parquet_scan {
class HiddenRows;
// About what the values of a leaf take for a whole row group once they are decoded.
double LeafBytes(const NestedLeaf& leaf, const ColumnRange& column);

// A piece of a nested column has at most about so many bytes and so many rows. But it has at least one row, whatever that takes, and if it has
// few, it goes on behind the page. A test can set less.
struct PieceLimits {
  std::atomic<int64_t> bytes{1 << 20}, rows{32768}, few_rows{2048};
};
PieceLimits& NestedPieces();

// Puts a nested column together, piece by piece. For a ColumnReader, a piece is what a page is for other columns.
class NestedReader {
 public:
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
  // What is left to read of each leaf, in the order in which it goes on with them. `soon` is about what it needs of one before the next one has its
  // turn: a page, or all up to the row behind those that it passes. `input` is that of the column.
  struct LeafRest {
    FileRange range;
    int64_t page, soon;
  };
  std::vector<LeafRest> Rest(const PageInput& input) const;
  bool passes() const;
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
