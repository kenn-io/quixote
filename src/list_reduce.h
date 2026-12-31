// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// Op::ListReduce: one value of each list, by the aggregate in `value`.
Vector ReduceLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                   uint64_t count, Selection selection);
}  // namespace quixote::detail
