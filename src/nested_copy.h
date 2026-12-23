// SPDX-License-Identifier: MIT
#pragma once
#include "batch.h"

namespace quixote::detail {
class QueryState;
// `count` rows of a column from `begin` on, where the column's own offset is part of `begin`. Without a
// column, as many nulls.
struct ColumnRun {
  const Column* column;
  uint64_t begin, count;
};
// Rows that follow each other in a column become one run, and so do nulls.
inline void AddRun(std::pmr::vector<ColumnRun>& runs, const ColumnRun& run) {
  if (!runs.empty() && runs.back().column == run.column &&
      (!run.column || runs.back().begin + runs.back().count == run.begin))
    runs.back().count += run.count;
  else
    runs.push_back(run);
}
// Adds a row, or a null without a column.
inline void AddRow(std::pmr::vector<ColumnRun>& runs, const Column* column, uint64_t row) {
  AddRun(runs, {column, column ? column->offset + row : 0, 1});
}

// A field of a struct, or the elements of a list, as stored. A field that may not be null has nulls only where
// the whole struct is null. It gets no bitmap for them, because a reader of the field alone takes such a bitmap
// for an error.
inline Column StoredField(const Field& field, Column column) {
  if (!field.nullable) column.validity = {};
  return column;
}

// A new column with these rows, `count` in all, of any type but no private narrow decimals. It shares no
// buffer with them. A caller that repeats rows gives its query, so that a cancel does not wait for gigabytes
// of long lists.
Column CopyRuns(const std::shared_ptr<QueryBudget>& budget, const Type& type, std::span<const ColumnRun> runs,
                uint64_t count, const QueryState* query = nullptr);
Column GatherNested(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Column& column,
                    std::span<const uint32_t> rows, const QueryState* query = nullptr);
}  // namespace quixote::detail
