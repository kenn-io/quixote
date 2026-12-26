// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "quixote/query.h"

namespace quixote::sql {

// What the statistics of the files say about the values of a column. Filters are left out.
struct ColumnDomain {
  std::optional<double> ndv;  // The number of distinct values.
  // The smallest and the largest value, for whole numbers and dates.
  std::optional<std::pair<double, double>> range;
};

struct RowEstimate {
  double rows = 0.0;
  double base_rows = 0.0;  // Without filters.
  // The part of the rows that filters have left. Nothing else changes it. So a step that says nothing about it counts
  // as one without a filter, also if it drops rows.
  double filtered = 1.0;
  // A filter leaves so many rows.
  void Filter(double left) {
    if (left > 0.0 && rows > 0.0) filtered *= left / rows;
    rows = left;
  }
};

struct QueryStats : RowEstimate {
  bool has_parquet_probe = false;
  // One per output column, empty when unknown or not asked for.
  std::vector<ColumnDomain> domains;
  // Sets of output columns in which no two rows agree, as far as the plan tells.
  std::vector<std::vector<size_t>> unique;
};

// Metadata-only cardinality and column-NDV estimation (performs no data I/O). It gives
// the domains of the output columns named in `columns`, and reads the bounds of no others,
// apart from those that decide how many rows there are.
QueryStats EstimateQueryStats(const Query& query, std::span<const std::string> columns = {});
double EstimateCardinality(const Query& query);

// The domain of a key that two joined tables share. The first one gives the NDV.
ColumnDomain SharedDomain(const ColumnDomain& first, const ColumnDomain& second);

// Estimate the output of an equi-join on pairs of (left, right) keys.
RowEstimate EstimateEquiJoinCardinality(
    const RowEstimate& left_in, const RowEstimate& right_in,
    const std::vector<std::pair<ColumnDomain, ColumnDomain>>& keys);

}  // namespace quixote::sql
