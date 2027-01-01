// SPDX-License-Identifier: MIT
#pragma once
#include "column.h"
#include "hidden_rows.h"

namespace quixote::detail::parquet_scan {
class NestedReader {
 public:
  // Reads a field of a file as `type`, which can have other offsets, names and rules for nulls inside (TypeForBoth).
  NestedReader(std::shared_ptr<QueryBudget>, ZstdDecoder&, const Field&, const Type& type, int64_t rows,
               std::span<const NestedLeaf>, std::vector<ColumnRange>, int64_t footer,
               std::string_view column, std::string_view file,
               // Text in these rows is read as empty. `first_row` is the first one of the row group there.
               const HiddenRows* hidden = nullptr, uint64_t first_row = 0,
               HiddenRows::CancelCheck cancelled = {});
  ~NestedReader();
  bool Prepare(PageInput&, size_t& quantum);
  bool computing() const;
  bool owns_decoder() const;
  const Column& column() const { return result_; }
 private:
  struct Assembly;
  BudgetResource resource_;
  std::shared_ptr<Assembly> assembly_;
  Column result_;
};
}
