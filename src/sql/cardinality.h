// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <utility>
#include <vector>

#include "quixote/query.h"

namespace quixote::sql {

struct QueryStats {
  double rows = 0.0;
  double base_rows = 0.0;
  bool has_parquet_probe = false;
  // Full-domain NDV per output column (std::nullopt when unknown).
  std::vector<std::optional<double>> col_ndv;
};

struct JoinCardEstimate {
  double rows = 0.0;
  double base_rows = 0.0;
};

// Metadata-only cardinality and column-NDV estimation (performs no data I/O).
QueryStats EstimateQueryStats(const Query& query);
double EstimateCardinality(const Query& query);

// Estimate output (rows, base_rows) for an equi-join on pairs of (left_ndv, right_ndv).
JoinCardEstimate EstimateEquiJoinCardinality(
    double left_rows, double left_base_rows,
    double right_rows, double right_base_rows,
    const std::vector<std::pair<std::optional<double>, std::optional<double>>>& key_ndvs);

}  // namespace quixote::sql
