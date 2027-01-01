// SPDX-License-Identifier: MIT
#pragma once
#include <deque>

#include "../sort.h"
#include "series_probe.h"

namespace quixote::detail {
// An as-of join whose right input does not fit into memory. The rows of both inputs go through one sort by series and time.
// After it, the match of a left row is the last right row above it in its series. A forward join sorts the times downward for
// that. A second sort puts the left rows back into their order. Both sorts go to disk if they have to, and need no key with
// few rows for that.
class AsofSpill final : public SeriesSpill {
 public:
  // `ordered` says whether the right rows come in their order. Otherwise each batch has its place.
  AsofSpill(std::shared_ptr<BudgetResource> resource, std::shared_ptr<QueryBudget> budget, const JoinPlan& plan, size_t contexts,
            SortStepRows steps, bool ordered);
  void Add(uint64_t place, Batch batch) override { held_.emplace_back(place, std::move(batch)); }
  InvokeResult Invoke(QueryState& query, size_t context, OutputState& left, OutputState& right, OutputState& output,
                      std::atomic<bool>& built) override;

 private:
  // The steps between the sorts. Only the first context takes them.
  InvokeResult Feed(QueryState& query, OutputState& left, OutputState& right, OutputState& output, std::atomic<bool>& built);
  InvokeResult Match(QueryState& query);
  InvokeResult Deliver(QueryState& query, OutputState& output);

  void StartBatch();
  void EndBatch();
  Batch View(const Batch& batch, std::span<const size_t> slots) const;
  uint64_t RowBytes(std::span<const size_t> slots, const Batch& batch, uint64_t row) const;

  static constexpr size_t kNone = SIZE_MAX;
  const std::shared_ptr<BudgetResource> resource_;
  const std::shared_ptr<QueryBudget> budget_;
  const JoinPlan& plan_;
  const AsofMatch match_;
  // The rows of both inputs have the same columns: the keys, the time, the number of the left row or -1 for a right one, and
  // then the other columns of either input, which are null in the rows of the other one.
  Schema rows_schema_;
  const size_t keys_;
  std::vector<size_t> keys_slots_;
  std::vector<size_t> from_left_, from_right_;  // For each of these columns the one of the input.
  std::vector<size_t> left_out_, right_out_;    // The columns that the result takes from a left row and from its match.
  Schema keys_schema_, left_schema_, right_schema_, matched_schema_;
  std::shared_ptr<OutputState> rows_, sorted_, matched_, ordered_;
  Invocation sort_rows_, sort_back_;
  const uint64_t batch_bytes_;

  // Of Feed.
  std::deque<std::pair<uint64_t, Batch>> held_;
  std::optional<Batch> input_;
  uint64_t place_ = 0, offset_ = 0;
  int64_t next_number_ = 0;
  size_t step_rows_;
  std::vector<Column> nulls_;  // One for each column, for as many rows as a step takes.
  Column no_numbers_;
  bool right_done_ = false;

  // Of Match.
  std::optional<Batch> current_;
  uint64_t row_ = 0;
  std::pmr::vector<uint8_t> changed_;
  std::pmr::vector<int64_t> times_;
  bool matches_ = false;      // Whether no key of the current series is null.
  bool begun_ = false;
  std::optional<Batch> tail_;  // The keys of the last row of the batch before.
  // The match of the next left row: a row of the current batch, or the only one of `kept_`.
  std::optional<Batch> kept_;
  bool has_match_ = false;
  uint64_t match_row_ = kNone;
  int64_t match_time_ = 0;
  std::optional<Batch> nothing_;  // One row of nulls, for left rows without a match.
};
}  // namespace quixote::detail
