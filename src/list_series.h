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
}  // namespace quixote::detail
