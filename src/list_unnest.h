// SPDX-License-Identifier: MIT
#pragma once
#include "pipeline.h"
#include "timeseries/gaps.h"

namespace quixote::detail {
// A plan step that gives a row for each element of the lists in a row. The lists of one row go side by
// side, and the shorter ones end with nulls. Or it gives the rows that are missing after each row of a time series.
struct UnnestPlan {
  struct Output {
    size_t column;  // of the input
    bool elements;  // the elements of that list, or else its value once for each of them
    bool series = false;  // The column has Op::SeriesParts, and the elements are counted.
  };
  std::vector<size_t> lists;     // all of them, as each can be the longest one
  std::optional<Gap> gap;        // in place of lists. Each output row then has its own time
  std::vector<Output> outputs;   // in the order of the output columns
  bool keep_empty = false;       // a row without elements stays once, with nulls
  bool position = false;         // a last output column: the place of the element, from 1
};
// What one context works on: the rows of an input batch from `row` on, before `end`.
struct UnnestPart {
  // Where the next batch of output starts: an input row, and a place in its lists.
  uint64_t row = 0, element = 0, end = 0;
  uint64_t bytes = 0;  // of the last batch of output, if it has wide rows
  // For a gap, the number of output rows for each row of the part from `first` on, once they are counted.
  std::optional<std::pmr::vector<uint64_t>> counts;
  uint64_t first = 0;
};
// See QueryAccess::Unnest.
BoundPlan BindUnnest(const BoundPlan& input, const std::vector<std::string>& columns, bool keep_empty, const std::string& position);

// The most rows that a step of `plan` over this table can have, to choose the number of threads. An unnest gives more
// than it reads. Nothing if a list is computed in a way that does not say how long it is.
std::optional<uint64_t> MostRows(const BoundPlan& plan, const Table& table);

// The most rows in one batch of output. Tests lower it on the thread that starts a query.
inline thread_local uint32_t unnest_rows = 32768;
PreparedPipeline MakeUnnestPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                    std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit);
}  // namespace quixote::detail
