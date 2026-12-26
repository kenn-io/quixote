// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"
#include <memory>
#include <span>
#include <vector>

namespace quixote::detail {
// The filter of a join for one row of a side, and a run of rows of the other side. The columns of the one row are constants in
// it. So nobody has to copy the two rows of each pair, and a comparison reads one column.
class PairFilter {
 public:
  // Whether a filter has nothing but comparisons, logic and simple arithmetic on numbers, dates and times, and cannot fail.
  static bool Takes(const BoundPlan& filter);
  // The first `left_columns` columns of the filter are those of the left side. The one row is of that side if `left` is true.
  PairFilter(const BoundPlan& filter, size_t left_columns, bool left);
  PairFilter(const PairFilter&) = delete;
  PairFilter& operator=(const PairFilter&) = delete;

  void SetRow(std::span<const Column> side, uint64_t row);
  // The rows from `begin` on, less `begin`, that fit the row that was set.
  std::span<const uint32_t> Select(KernelScratch& scratch, std::span<const Column> side, uint64_t begin, uint64_t count,
                                   std::pmr::vector<uint32_t>& selection) const {
    return SelectRows(scratch, plan_, side, begin, count, selection, nullptr);
  }

 private:
  struct Constant { size_t column; BoundExpr* literal; };
  std::shared_ptr<BoundExpr> Copy(const BoundExpr& expr);
  void AddPredicate(const BoundExpr& expr);

  const size_t left_columns_;
  const bool left_;
  BoundPlan plan_;
  std::vector<Constant> constants_;  // nodes of `plan_`
};
}  // namespace quixote::detail
