// SPDX-License-Identifier: MIT
#pragma once
#include <memory>
#include <span>
#include <string>
#include <vector>

#include "expression.h"
#include "vortex/source.h"

namespace quixote::detail::vortex {
struct TranslatedFilter {
  ExpressionHandle pushed;
  std::vector<std::shared_ptr<const BoundExpr>> residual;
};

// Predicate column i names the file column columns[i]. The residual keeps
// those same slots until the scan plans its projection for pushed ranges.
TranslatedFilter TranslateFilter(const FileSource& source,
                                 std::span<const std::shared_ptr<const BoundExpr>> predicates,
                                 std::span<const std::string> columns);
}  // namespace quixote::detail::vortex
