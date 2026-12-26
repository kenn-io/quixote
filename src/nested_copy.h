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
// Rows that follow each other in a column become one run, and so do nulls. A run ends after 64 MB of the widest
// values at the latest, because a copy asks only between two runs if its query has stopped. Runs of an eighth
// of that copied a long list at half the speed.
inline constexpr uint64_t kRunRows = 1 << 22;
inline void AddRun(std::pmr::vector<ColumnRun>& runs, ColumnRun run) {
  if (!runs.empty() && runs.back().column == run.column && runs.back().count + run.count <= kRunRows &&
      (!run.column || runs.back().begin + runs.back().count == run.begin)) {
    runs.back().count += run.count;
    return;
  }
  for (; run.count > kRunRows; run.begin += kRunRows, run.count -= kRunRows)
    runs.push_back({run.column, run.begin, kRunRows});
  runs.push_back(run);
}
// Adds a row, or a null without a column.
inline void AddRow(std::pmr::vector<ColumnRun>& runs, const Column* column, uint64_t row) {
  AddRun(runs, {column, column ? column->offset + row : 0, 1});
}

// Stops a loop over long values soon after its query is cancelled.
class StopCheck {
 public:
  StopCheck(const QueryState* query, const char* message) : query_(query), message_(message) {}
  // Call it before the work on so many bytes.
  void Add(uint64_t bytes) {
    if (bytes < kEvery - bytes_) bytes_ += bytes;
    else Look(bytes);
  }

 private:
  static constexpr uint64_t kEvery = 8 << 20;
  void Look(uint64_t bytes);
  const QueryState* query_;
  const char* message_;
  uint64_t bytes_ = kEvery;  // The first call checks.
};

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
