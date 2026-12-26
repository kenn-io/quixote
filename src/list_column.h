// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// These rows of computed lists as a column, if their elements are not nested and lie in one vector, or all lists have
// one element in each of a few. Without a selection, the first `count` rows. PackCells takes any other lists, but asks
// for each element on its own.
std::optional<Column> PackLists(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& lists,
                                uint64_t count, Selection selection, const QueryState* query);
}  // namespace quixote::detail
