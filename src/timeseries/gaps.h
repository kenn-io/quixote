// SPDX-License-Identifier: MIT
#pragma once
#include "../kernels.h"

namespace quixote::detail {
// The time of a row and the next one of its series. A plan step gives the row, and one more for each time in between
// at whole steps after it.
struct Gap {
  size_t time, next;           // columns of the input, of one type
  uint64_t every;              // in units of that type
  std::vector<size_t> series;  // the columns to name in an error
};
// The number of rows that each input row from `begin` on gives, itself included. Throws if the next time is not whole
// steps away.
void CountGapRows(const Gap& gap, const Schema& schema, std::span<const Column> columns, uint64_t begin,
                  std::span<uint64_t> counts, const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource);

// See Query::FillGaps.
BoundPlan BindFillGaps(const BoundPlan& input, const std::string& time, const std::vector<std::string>& series,
                       const FrameBound& every, const GapOptions& options);
}  // namespace quixote::detail
