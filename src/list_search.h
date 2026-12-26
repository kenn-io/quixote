// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// Op::ListPosition and Op::ListAny. The value has the type of the elements, or both are decimals.
Vector SearchLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                   uint64_t count, Selection selection);
}  // namespace quixote::detail
