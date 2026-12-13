// SPDX-License-Identifier: MIT
#pragma once
#include "range_selection.h"
#include "string_ops.h"

namespace quixote::detail {
struct StringPredicate {
  const BoundExpr* expr = nullptr;
  size_t column = 0;
  bool negate = false;
  LikeLiterals literals{};
  LiteralSearch search = nullptr;
  // For comparisons with '', the length alone decides whether a value matches.
  std::optional<bool> require_empty{};
  static std::optional<StringPredicate> Bind(const BoundExpr&);
  bool Matches(std::string_view) const;
};

bool IsNonThrowingScanExpr(const BoundExpr&);
void SplitScanConjunctions(BoundPlan&);
FilterRanges BindScanRanges(std::span<const std::shared_ptr<const BoundExpr>> predicates,
                           std::span<const Column> columns, uint64_t begin);
}
