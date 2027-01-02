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

// Tells which right rows of a window join or an as-of join can count for some left row. Time is cut into pieces of one length, and the
// filter has the pieces that the range of each left row touches, each together with its series. All rows in these can count. Some others
// pass too, and the join itself finds that out. If the ranges touch most of the time, the filter only has the series.
class PieceFilter {
 public:
  // The ends of the range of a left row: columns with its times, and what is added to them. An as-of join looks for a row from one moment on.
  struct Ends {
    size_t first, last;
    std::optional<Int128> add_to_first, add_to_last;  // Nothing for an end that the range does not have.
    // What a left row takes from before or after its range: nothing, the newest row before it, or the oldest one after it. Of a piece that no
    // range touches that can only be the newest or the oldest one of a series.
    enum class Beyond : uint8_t { Nothing, Newest, Oldest } beyond = Beyond::Nothing;
  };
  // Nothing if it is not worth it. `inside` says that the scan leaves out the right rows before and after the time of all ranges.
  static std::shared_ptr<const PieceFilter> Make(const std::shared_ptr<BudgetResource>& resource, const Schema& schema, std::span<const size_t> keys,
                                                 const Ends& ends, std::span<const Batch> batches, uint64_t right_rows, bool inside);

  // The rows of a batch of the right side that can count. Nothing if it is not worth it to leave out the others.
  std::optional<Batch> Select(const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<BudgetResource>& resource, const Schema& schema,
                              std::span<const size_t> keys, size_t time, const Batch& batch) const;

 private:
  PieceFilter(const std::shared_ptr<BudgetResource>& resource, Ends::Beyond beyond, int64_t earliest, int64_t latest, uint64_t right_rows)
      : resource_(resource), beyond_(beyond), earliest_(earliest), latest_(latest), words_(resource_.get()), right_rows_(right_rows) {}
  // Whether there is memory for a copy of these rows of the batch in its place.
  bool MayCopy(const QueryBudget& budget, const Schema& schema, const Batch& batch, std::span<const uint32_t> chosen) const;
  // Chooses those of `rows` rows from `first` on that pass, in their order. Returns how many, or nothing if they are too many to be worth it.
  std::optional<size_t> Choose(const std::shared_ptr<BudgetResource>& resource, const Schema& schema, std::span<const size_t> keys, size_t time, const Batch& batch,
                uint64_t first, uint64_t rows, std::span<uint32_t> chosen) const;

  static constexpr int kPatience = 8;
  const std::shared_ptr<BudgetResource> resource_;
  const Ends::Beyond beyond_;
  const int64_t earliest_, latest_;  // of all ranges
  int shift_ = 0;                    // of a time, for the number of its piece
  // Two bits for each piece, and for each series that a left row has. If the ranges touch most pieces, only the series are there, and every row of
  // these from the earliest to the latest time passes. Empty if there are no keys either.
  std::pmr::vector<uint64_t> words_;
  bool only_series_ = false;
  int word_shift_ = 0;
  const uint64_t right_rows_;
  // How many more batches it tests although only few rows of the last ones could go. Each batch of which more could go adds some.
  mutable std::atomic<int> patience_{kPatience};
  mutable std::atomic<uint64_t> batches_{0};
};
}  // namespace quixote::detail
