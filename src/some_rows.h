// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstdint>
#include <span>
#include <vector>

#include "batch.h"
#include "pipeline.h"
#include "scan.h"

namespace quixote::detail {
// Whether the planner can look at rows of this input.
inline bool IsInMemory(const Input& input) { return input.table || (input.scan && input.scan->IsInMemory()); }
inline uint64_t RowsInMemory(const Input& input) {
  return input.table ? input.table->num_rows() : input.scan->EstimatedRows().value_or(0);
}

// Calls see(columns, row, count) for `rows` rows from each of `begins`, which increase, or for fewer if a batch ends before.
// Of the columns only the wanted ones need to have values. The rows are the same whether the application registered its
// table or a query brings it along, so both get the same plan. False if there are none at hand.
template <class See>
bool VisitSomeRows(const Input& input, const std::vector<bool>& wanted, std::span<const uint64_t> begins, uint64_t rows, See&& see) {
  if (!input.table) {
    const auto pieces = input.scan->SomeRows(wanted, begins, rows);
    if (!pieces) return false;
    for (const auto& piece : *pieces) see(Columns(piece), uint64_t{0}, piece.num_rows());
    return true;
  }
  uint64_t first = 0;
  auto begin = begins.begin();
  for (const auto& batch : input.table->batches()) {
    for (; begin != begins.end() && *begin < first + batch.num_rows(); ++begin)
      see(Columns(batch), *begin - first, std::min(rows, first + batch.num_rows() - *begin));
    first += batch.num_rows();
  }
  return true;
}
}  // namespace quixote::detail
