// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// Op::FormatNested: a list, struct or map as SQL writes it in a text, such as [1, 2], {'a': 1} and {k=1}.
Vector FormatNested(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                    uint64_t count, Selection selection);
}  // namespace quixote::detail
