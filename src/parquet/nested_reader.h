// SPDX-License-Identifier: MIT
#pragma once
#include "column.h"

namespace quixote::detail::parquet_scan {
class NestedReader {
 public:
  NestedReader(std::shared_ptr<QueryBudget>, ZstdDecoder&, const Field&, int64_t rows,
               std::span<const NestedLeaf>, std::vector<ColumnRange>, int64_t footer,
               std::string_view column, std::string_view file);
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
