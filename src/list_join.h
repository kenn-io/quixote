// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// Op::ListConcat of the lists that are the fields of the expression.
Vector JoinLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                 uint64_t count, Selection selection);
}  // namespace quixote::detail
