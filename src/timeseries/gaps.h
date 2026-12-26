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
struct UnnestPart;
// Where the part of a batch ends that starts at row `begin` and gives about `most` rows. Every part has a row.
uint64_t EndOfGapPart(const Gap& gap, const Schema& schema, const Batch& batch, uint64_t begin, uint64_t most,
                      const std::shared_ptr<QueryBudget>& budget, BudgetResource* resource);
// The next batch of output of a part, of at most `most_rows` rows and about `most_bytes` bytes in columns without a fixed
// width. Throws if the next time of a row is not whole steps away. Nothing if the part is at its end.
std::optional<Batch> ExpandGap(const BoundPlan& plan, const Schema& schema, const Batch& batch, UnnestPart& part,
                               uint32_t most_rows, uint64_t most_bytes, const std::shared_ptr<QueryBudget>& budget,
                               BudgetResource* resource);

// See Query::FillGaps.
BoundPlan BindFillGaps(const BoundPlan& input, const std::string& time, const std::vector<std::string>& series,
                       const FrameBound& every, const GapOptions& options);
}  // namespace quixote::detail
