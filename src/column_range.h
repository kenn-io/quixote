// SPDX-License-Identifier: MIT
#pragma once
#include <memory>

namespace quixote::detail {
struct BoundExpr;

// A comparison of a conversion of a column with constants, such as date_trunc('month', d) = DATE '2020-03-01' or n * 10 > 70, as one of
// the column itself: d BETWEEN DATE '2020-03-01' AND DATE '2020-03-31' and n >= 8. It costs less, and tells which parts of a file or a
// table cannot have such a row. The same condition if it is no such comparison.
std::shared_ptr<const BoundExpr> OnColumn(std::shared_ptr<const BoundExpr> condition);
// Whether that works for a comparison of this value with a constant that is not too far away.
bool ConvertsColumn(const BoundExpr& value);
}  // namespace quixote::detail
