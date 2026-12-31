// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// Op::ListOrder: the elements of each list in another order, or each value once.
Vector OrderLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                  uint64_t count, Selection selection);
// Op::ListFlatten: the elements of the lists in each list, one after the other.
Vector FlattenLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                    uint64_t count, Selection selection);
// Op::ListZip: the first elements of all lists in one struct, then the second ones, and so on.
Vector ZipLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                uint64_t count, Selection selection);
// Op::ListMeet: what the values of two lists have to do with each other. Their elements have the same type.
Vector MeetLists(KernelScratch& scratch, size_t slot, const BoundExpr& expr, std::span<const Column> batch, uint64_t begin,
                 uint64_t count, Selection selection);
}  // namespace quixote::detail
