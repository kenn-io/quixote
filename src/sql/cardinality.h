// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "quixote/query.h"

namespace quixote::sql {

struct QueryStats {
  double rows = 0.0;
  double base_rows = 0.0;
  bool has_parquet_probe = false;
  // Full-domain NDV per output column (std::nullopt when unknown or not asked for).
  std::vector<std::optional<double>> col_ndv;
  // The least and the greatest value of an output column, if it comes from a file and holds whole numbers or dates.
  // Filters are left out here too. Only known if the plan filters and selects columns, and does nothing else.
  std::vector<std::optional<std::pair<double, double>>> col_range;
  // Sets of output columns in which no two rows agree, as far as the plan tells.
  std::vector<std::vector<size_t>> unique;
};

struct JoinCardEstimate {
  double rows = 0.0;
  double base_rows = 0.0;
};

// Metadata-only cardinality and column-NDV estimation (performs no data I/O). It gives
// the NDV of the output columns named in `columns`, and reads the bounds of no others,
// apart from those that decide how many rows there are.
QueryStats EstimateQueryStats(const Query& query, std::span<const std::string> columns = {});
double EstimateCardinality(const Query& query);

// Estimate output (rows, base_rows) for an equi-join on pairs of (left_ndv, right_ndv).
JoinCardEstimate EstimateEquiJoinCardinality(
    double left_rows, double left_base_rows,
    double right_rows, double right_base_rows,
    const std::vector<std::pair<std::optional<double>, std::optional<double>>>& key_ndvs);

}  // namespace quixote::sql
