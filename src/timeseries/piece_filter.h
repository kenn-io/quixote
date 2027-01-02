// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include "../batch.h"
#include "../decimal.h"

namespace quixote::detail {
class BudgetResource;
class QueryBudget;

// Tells which right rows of a window join or an as-of join can lie in the range of some left row. Time is cut into pieces of one length,
// about that of a range, and the filter has the pieces that the range of each left row touches, each together with its series. No left row
// takes a right row of another piece. Some others that no left row takes pass too, and the join itself finds that out.
class PieceFilter {
 public:
  // The ends of the range of a left row: columns with its times, and what is added to them.
  struct Ends {
    size_t first, last;
    Int128 add_to_first, add_to_last;
  };
  // Nothing if no left row has a range, or if most right rows would pass. To say that, it has to know that the right rows lie in the time
  // from the first range to the last one: `inside`.
  static std::shared_ptr<const PieceFilter> Make(const std::shared_ptr<BudgetResource>& resource, const Schema& schema, std::span<const size_t> keys,
                                                 const Ends& ends, std::span<const Batch> batches, uint64_t right_rows, bool inside);

  // The rows of a batch of the right side that can count. Nothing if it is not worth it to leave out the others.
  std::optional<Batch> Select(const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<BudgetResource>& resource, const Schema& schema,
                              std::span<const size_t> keys, size_t time, const Batch& batch) const;

 private:
  PieceFilter(const std::shared_ptr<BudgetResource>& resource, int shift, uint64_t pieces, uint64_t right_rows);
  // Whether there is memory for a copy of these rows of the batch in its place.
  bool MayCopy(const QueryBudget& budget, const Schema& schema, const Batch& batch, std::span<const uint32_t> chosen) const;

  const std::shared_ptr<BudgetResource> resource_;
  const int shift_;  // of a time, for the number of its piece
  std::pmr::vector<uint64_t> words_;
  int word_shift_;
  const uint64_t right_rows_;
  // To see whether the test is worth its time.
  mutable std::atomic<uint64_t> batches_{0}, tested_{0}, passed_{0};
};
}  // namespace quixote::detail
