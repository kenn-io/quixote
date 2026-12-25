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
  // Of a grouping by several columns: how many it has, and which output columns are among them without statistics
  // of their own. Their NDV is the number of groups, although many groups can agree in one of them.
  size_t group_keys = 0;
  std::vector<bool> is_group_key;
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
