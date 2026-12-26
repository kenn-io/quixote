// SPDX-License-Identifier: MIT
#pragma once
#include "pipeline.h"

namespace quixote::detail {
// A plan step that gives a row for each element of the lists in a row. The lists of one row go side by
// side, and the shorter ones end with nulls. Or it repeats each row as often as a number in it says.
struct UnnestPlan {
  struct Output {
    size_t column;  // of the input
    bool elements;  // the elements of that list, or else its value once for each of them
  };
  std::vector<size_t> lists;     // all of them, as each can be the longest one
  std::optional<size_t> times;   // in place of lists, an Int64 column of the input. Null and less than zero are zero
  std::vector<Output> outputs;   // in the order of the output columns
  bool keep_empty = false;       // a row without elements stays once, with nulls
  bool position = false;         // a last output column: the place of the element, from 1
};
// See QueryAccess::Unnest.
BoundPlan BindUnnest(const BoundPlan& input, const std::vector<std::string>& columns, bool keep_empty, const std::string& position);
// See QueryAccess::Repeat.
BoundPlan BindRepeat(const BoundPlan& input, const std::string& times, bool keep_empty, const std::string& position);

// The most rows that a step of `plan` over this table can have, to choose the number of threads. An unnest gives more
// than it reads. Nothing if a list is computed in a way that does not say how long it is.
std::optional<uint64_t> MostRows(const BoundPlan& plan, const Table& table);

// The most rows in one batch of output. Tests lower it on the thread that starts a query.
inline thread_local uint32_t unnest_rows = 32768;
PreparedPipeline MakeUnnestPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                    std::shared_ptr<OutputState> output, size_t contexts, uint64_t limit);
}  // namespace quixote::detail
