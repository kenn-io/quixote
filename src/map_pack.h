// SPDX-License-Identifier: MIT
#pragma once
#include <string>
#include "kernels.h"

namespace quixote::detail {
// Op::MapPack: a map for each row, of a list of keys and a list of values.
Vector MakeMaps(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                uint64_t count, Selection selection);
// What is wrong with the lists of a row that MakeMaps marked as an error.
std::string MapFailure(KernelScratch& scratch, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                       uint64_t count, uint64_t row);
}  // namespace quixote::detail
