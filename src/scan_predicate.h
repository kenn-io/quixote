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

bool IsNonThrowingScanExpr(const BoundExpr&, Overflow overflow = Overflow::Fails);
void SplitScanConjunctions(BoundPlan&);
// The conditions of a filter over rows in memory, with the simple ones on numbers before the first costly one on a text,
// as far as no error can appear or vanish by that. All others keep their order. Nothing if none moves. Not for a scan of
// a file: a condition on a text can cost nothing there, because the scan tests each entry of a dictionary once, and
// another column would have to be read first.
std::optional<std::vector<std::shared_ptr<const BoundExpr>>> OrderConditions(
    std::span<const std::shared_ptr<const BoundExpr>> conditions);
FilterRanges BindScanRanges(std::span<const std::shared_ptr<const BoundExpr>> predicates,
                           std::span<const Column> columns, uint64_t begin);
}
