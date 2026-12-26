// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// Op::Series: for each row the list of the values between two ends, in even steps or steps of months.
Vector MakeSeriesLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                       uint64_t begin, uint64_t count, Selection selection);
// Op::IfElse or Op::Coalesce of nested values, where an arm makes such a list. It is computed only for the rows that take it.
Vector ChooseSeriesLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch,
                         uint64_t begin, uint64_t count, Selection selection);
// Op::SeriesParts, for these rows: a struct of the start and the step of each row. Unlike other structs the column has
// offsets, as the lists would have, but always of 64 bits. They say how long each list would be. A NULL list has no elements.
Type SeriesPartsType();
Column PackSeriesParts(KernelScratch& scratch, const std::shared_ptr<QueryBudget>& budget, const BoundExpr& expr,
                       std::span<const Column> batch, uint64_t begin, uint64_t count, Selection selection);
// The next `count` elements of such series, from row `begin` on. Each of these rows takes as many places as `heights` says,
// the first one from its element `place` on. Where a series ends before that, the rest is null.
Column CountElements(const std::shared_ptr<QueryBudget>& budget, const Column& series, uint64_t begin, std::span<const uint64_t> heights,
                     uint64_t place, uint64_t count);
}  // namespace quixote::detail
