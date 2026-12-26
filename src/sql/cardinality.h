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

struct QueryStats {
  double rows = 0.0;
  double base_rows = 0.0;
  bool has_parquet_probe = false;
  // One per output column, empty when unknown or not asked for.
  std::vector<ColumnDomain> domains;
  // Sets of output columns in which no two rows agree, as far as the plan tells.
  std::vector<std::vector<size_t>> unique;
};

struct JoinCardEstimate {
  double rows = 0.0;
  double base_rows = 0.0;
};

// Metadata-only cardinality and column-NDV estimation (performs no data I/O). It gives
// the domains of the output columns named in `columns`, and reads the bounds of no others,
// apart from those that decide how many rows there are.
QueryStats EstimateQueryStats(const Query& query, std::span<const std::string> columns = {});
double EstimateCardinality(const Query& query);

// The domain of a key that two joined tables share. The first one gives the NDV.
ColumnDomain SharedDomain(const ColumnDomain& first, const ColumnDomain& second);

// Estimate output (rows, base_rows) for an equi-join on pairs of (left, right) keys.
JoinCardEstimate EstimateEquiJoinCardinality(
    double left_rows, double left_base_rows,
    double right_rows, double right_base_rows,
    const std::vector<std::pair<ColumnDomain, ColumnDomain>>& keys);

}  // namespace quixote::sql
