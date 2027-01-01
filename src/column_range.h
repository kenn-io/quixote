// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <utility>

#include "expression.h"

namespace quixote::detail {

// A comparison of a conversion of a column with constants, such as date_trunc('month', d) = DATE '2020-03-01' or n * 10 > 70, as one of
// the column itself: d BETWEEN DATE '2020-03-01' AND DATE '2020-03-31' and n >= 8. It costs less, and tells which parts of a file or a
// table cannot have such a row. The same condition if it is no such comparison.
std::shared_ptr<const BoundExpr> OnColumn(std::shared_ptr<const BoundExpr> condition);
// Whether that works for a comparison of this value with a constant that is not too far away.
bool ConvertsColumn(const BoundExpr& value);
// The least and the greatest value that a column has, or nothing if that is not known for sure.
using ColumnBounds = std::function<std::optional<std::pair<int64_t, int64_t>>(size_t column)>;
// The same for each comparison in a condition that can fail, if the conversion cannot fail for any value between the bounds:
// second * 1000 of a BIGINT that has the seconds of a year.
std::shared_ptr<const BoundExpr> OnColumn(const std::shared_ptr<const BoundExpr>& condition, const ColumnBounds& bounds);

// The way from the result of such a conversion back to the column, for a bound that changes while the query runs.
struct WayBack {
  std::size_t column;
  Type type;        // of the column
  bool turned;      // The result goes down when the column goes up.
  bool one_to_one;  // No two values of the column give the same result.
  // For a result that some row has: the last value of the column, in the order of the results, that gives the same one. Those of the
  // results go up, or down with `descending`. Nothing if all values come before it, or if it is too far away to tell.
  std::function<std::optional<Int128>(Int128 result, bool descending)> last;
  // Nothing if the value is no conversion of a column, or if it could fail for a value between the bounds.
  static std::shared_ptr<const WayBack> Of(const BoundExpr& value, const ColumnBounds& bounds);
};
}  // namespace quixote::detail
