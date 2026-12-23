// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"

namespace quixote::detail {
// `count` rows of a column from `begin` on, where the column's own offset is part of `begin`. Without a
// column, as many nulls.
struct ColumnRun {
  const Column* column;
  uint64_t begin, count;
};
// Adds a row, or a null without a column. Rows that follow each other in a column become one run.
inline void AddRow(std::pmr::vector<ColumnRun>& runs, const Column* column, uint64_t row) {
  const auto begin = column ? column->offset + row : 0;
  if (!runs.empty() && runs.back().column == column && (!column || runs.back().begin + runs.back().count == begin))
    ++runs.back().count;
  else
    runs.push_back({column, begin, 1});
}

// A new column with these rows, `count` in all, of any type. It shares no buffer with them.
Column CopyRuns(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<const ColumnRun> runs,
                uint64_t count);
Column GatherNested(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Column& column,
                    std::span<const uint32_t> rows);
}  // namespace quixote::detail
