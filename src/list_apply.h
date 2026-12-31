// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include "kernels.h"

namespace quixote::detail {
// Op::ListApply. An error in an element is one of its row.
Vector ApplyToLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                    uint64_t count, Selection selection);
// Throws the error of the first element that fails in the list of this row. Does nothing if none does.
void ThrowElementFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin, uint64_t count,
                         uint64_t row);
// How many elements are computed at once. A test can set less.
std::atomic<uint64_t>& ElementsAtOnce();
}  // namespace quixote::detail
