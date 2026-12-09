// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <span>
#include <string>

#include "expression.h"
#include "vortex/source.h"

namespace quixote::detail::vortex {
// Vortex's form of the conjunction of `predicates`, or an empty handle when
// any term lacks an exact Vortex equivalent. Predicate column i names the
// file column columns[i]. Only comparisons, IN lists, null tests and their
// AND/OR/NOT combinations of integer, date, decimal and (for equality) string
// columns translate; Vortex then evaluates them on its encoded data.
ExpressionHandle TranslateFilter(const FileSource& source,
                                 std::span<const std::shared_ptr<const BoundExpr>> predicates,
                                 std::span<const std::string> columns);
}  // namespace quixote::detail::vortex
