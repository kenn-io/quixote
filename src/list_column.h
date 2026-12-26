// SPDX-License-Identifier: MIT
#pragma once
#include "kernels.h"

namespace quixote::detail {
// These rows of a computed list, struct or map as a column. Without a selection, the first `count` rows. Nothing for values
// in a form that only PackCells knows, which asks for each value on its own.
std::optional<Column> PackNested(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Vector& values,
                                 uint64_t count, Selection selection, const QueryState* query);
}  // namespace quixote::detail
