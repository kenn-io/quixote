// SPDX-License-Identifier: MIT
#pragma once
#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "../join.h"
#include "../one_row.h"
#include "piece_filter.h"

namespace quixote::detail {
// How many left rows are few. Tests set less.
struct FewRowsLimits {
  std::atomic<uint64_t> rows{1 << 20};
  std::atomic<uint64_t> bytes{64 << 20};  // and no more than a sixteenth of the query's memory
  std::atomic<uint64_t> trial{1 << 16};   // of right rows, until a thread knows if it is worth it to test their keys
};
FewRowsLimits& FewRows();

// A few left rows of a window join or an as-of join need only a part of the right table: a range of time, and some keys. So the join looks at
// the left side first, and the right one waits. If the left side ends soon, the scan on the right starts with conditions for these times and
// keys. They leave out rows that no left row can take, and nothing else, so the join itself does not change. If there are more rows, the
// scan starts without the conditions. Either way the join then takes all left rows from their channel, as always.
class LeftFirst {
 public:
  // Nothing if the left rows say nothing about the right ones, or if that could take memory from the right side which it needs. `limit` is the
  // memory of the query.
  static std::shared_ptr<LeftFirst> Make(const JoinPlan& join, uint64_t limit, size_t contexts);

  // For the rows of the right side. A scan that gets any of them waits for gate().
  const WaitingConditions& conditions() const { return conditions_; }
  const std::shared_ptr<std::atomic<bool>>& gate() const { return values_->gate(); }
  // Whether pieces() can have something. Then the join begins with the left rows even if no scan waits for them. The right side is a table or a
  // scan, so it has no part that the left side needs, too.
  bool MakesPieces() const { return ends_ && right_rows_; }
  // With what a scan on the right tests its rows. If that are both ends of the time, it leaves out the rows before and after that of all left ones.
  // A scan does not hear of a time that a view computes, if that can fail, or of an unsigned one.
  void ScanReads(std::span<const WaitingConditions::Value> values);
  // Of the scan on the right, which waits for gate(). They get the keys of the left rows, if these are few beside its own rows. `time_column` is its
  // column with the time, if it has one.
  void Fill(std::shared_ptr<JoinFilters> filters, std::optional<size_t> time_column) { filters_ = std::move(filters), time_column_ = time_column; }
  // After Look() has said so: tells more about single right rows, if the left ones are few beside them and each has a range.
  const PieceFilter* pieces() const { return pieces_.get(); }
  // Looks at the rows that have come. Returns whether it is known if they are few. All contexts call this until then.
  bool Look(QueryState& query, OutputState& left);

 private:
  // A number with a smallest and a largest value over the left rows: a column, or the time with what is added to it.
  struct Numbers {
    size_t column;
    std::optional<Int128> add_to_first, add_to_last;  // Nothing for an end that the join does not have.
    Type type;                                        // of the right column
    size_t place;                                     // of its first value, and the last one comes after it
    int64_t first = INT64_MAX, last = INT64_MIN;
  };
  // A key that is a text, which only says something if all rows have the same.
  struct Text {
    size_t column;
    Type type;
    size_t place;
    std::optional<std::string> value = {};
    bool differ = false;
  };
  explicit LeftFirst(const JoinPlan& join) : join_(join) {}
  void AddNumbers(size_t left, size_t right, std::optional<Int128> add_to_first, std::optional<Int128> add_to_last);
  std::shared_ptr<const BoundExpr> ValueAt(size_t place, const Type& type);
  void Add(const Batch& batch, const QueryBudget& budget);
  void SetValues();
  void MakePieces(QueryState& query);
  void MakeFilters(QueryState& query);
  // The conditions on the time of a scan, and how many rows its row groups have that these leave.
  struct TimeRange {
    std::vector<std::shared_ptr<const BoundExpr>> conditions;
    uint64_t rows;
  };
  std::optional<TimeRange> ShortTimeRange() const;

  const JoinPlan& join_;
  std::shared_ptr<OnlyRow> values_ = std::make_shared<OnlyRow>(std::make_shared<std::atomic<bool>>(false));
  WaitingConditions conditions_;
  std::vector<Numbers> numbers_;  // The times come first.
  size_t times_ = 0;              // how many of them are times
  std::vector<Text> texts_;
  size_t places_ = 0;
  std::optional<PieceFilter::Ends> ends_;
  uint64_t right_rows_ = 0;  // of a table or a scan
  std::vector<size_t> time_places_;  // of the ends of the time
  bool scan_knows_times_ = false;
  std::shared_ptr<JoinFilters> filters_;
  std::optional<size_t> time_column_;
  std::shared_ptr<const PieceFilter> pieces_;
  std::atomic<bool> known_{false}, looks_{false};
  // Of the context that looks.
  std::pmr::vector<Batch> batches_;
  uint64_t rows_ = 0, bytes_ = 0;
  std::vector<const void*> buffers_;  // of the last batch
};
}  // namespace quixote::detail
