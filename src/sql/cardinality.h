// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "quixote/query.h"

namespace quixote::detail {
struct BoundPlan;
struct Input;
class ScanPlan;
struct BoundExpr;
}  // namespace quixote::detail
namespace quixote::sql {

using ValueRange = std::pair<double, double>;  // The least and the greatest value.

struct QueryStats {
  double rows = 0.0;
  double base_rows = 0.0;
  bool has_parquet_probe = false;
  // The rows are those of a table in memory, of which some may be filtered out, and the planner has looked at a few of them.
  bool looked_at = false;
  // Of a scan or a table: how many rows a query reads, as far as the metadata tell.
  double rows_to_read = 0.0;
  // Of a file: how many rows the planner has seen for its first filter, and how many of them passed.
  std::pair<uint32_t, uint32_t> seen{};
  // Full-domain NDV per output column (std::nullopt when unknown or not asked for).
  std::vector<std::optional<double>> col_ndv;
  // The least and the greatest value of an output column, if it comes from a file and holds whole numbers or dates.
  // Filters are left out here too. Only known if the plan filters and selects columns, and does nothing else.
  std::vector<std::optional<std::pair<double, double>>> col_range;
  // Of a table in memory: how many rows that stand together have the same value on average, such as the lines of an order. Known like the range.
  std::vector<std::optional<double>> col_run;
  // About how many different values an output column has at most, as far as somebody has counted or knows its bounds: as many as there are
  // rows if it has many. Nobody knows it of computed values. See NdvOfKeys for what it says about a join.
  std::vector<std::optional<double>> col_most;
  // Sets of output columns in which no two rows agree, as far as the plan tells.
  std::vector<std::vector<size_t>> unique;
};

struct JoinCardEstimate {
  double rows = 0.0;
  double base_rows = 0.0;
};

// Metadata-only cardinality and column-NDV estimation (performs no data I/O). It gives
// the NDV of the output columns named in `columns`, and reads the bounds of no others,
// apart from those that decide how many rows there are. With `look`, it also looks at a few
// rows of each table in memory, which has no metadata but its number of rows.
struct FileLooks;
QueryStats EstimateQueryStats(const Query& query, std::span<const std::string> columns = {}, bool look = false, FileLooks* files = nullptr);
double EstimateCardinality(const Query& query);
// The same for parts of a query. What several of them read is estimated once.
class PartEstimates {
 public:
  PartEstimates();
  ~PartEstimates();
  double RowsOf(const detail::Input& input, const detail::BoundPlan& plan);

 private:
  struct Known;
  std::unique_ptr<Known> known_;
};
// The share of those rows of a scan that pass its `own` conditions which pass these too. It is a guess, apart from the parts of the scan
// that the metadata rule out.
double EstimateShare(const detail::ScanPlan& scan, std::span<const std::shared_ptr<const detail::BoundExpr>> own,
                     std::span<const std::shared_ptr<const detail::BoundExpr>> conditions);
// Joins of fewer rows together are done before a better order could save the time that a look at their tables takes. Tests set
// less.
std::atomic<uint64_t>& RowsWorthALook();
// The planner looks into a file if a query has to read at least so many rows of it, and of another table that it is joined with. With fewer,
// the query can be so short that the look takes a good part of its time.
std::atomic<uint64_t>& RowsWorthAFileLook();
// How much memory such a look can take. Nobody counts it as memory of a query.
std::atomic<uint64_t>& MemoryOfFileLook();

// What the planner has seen in files for one statement. It plans parts of a statement several times, and looks only once.
struct FileLooks {
  static constexpr size_t kMost = 8;  // For the whole statement. Further tables are estimated without.
  struct One {
    std::shared_ptr<const void> scan;  // Keeps it, so that no other one gets its address.
    std::vector<std::shared_ptr<const detail::BoundExpr>> predicates;
    std::optional<double> share;  // None if the look has failed.
    double error;
    std::pair<uint32_t, uint32_t> seen;
  };
  std::vector<One> done;
  // How many different values a column of a file has, see CountValues. None if the look has failed.
  struct Values {
    std::shared_ptr<const void> scan;
    size_t column;
    std::optional<double> count;
  };
  static constexpr size_t kMostValues = 16;  // A few keys with a better number beside many with a bad one can make the order worse.
  std::vector<Values> values;
};
// About how many different values a column of a table or a file has, from a few thousand of its rows. With gaps between its numbers the
// bounds of a key tell nothing about that. None if the column is computed, or if nobody can look at it. At most as many as there are rows,
// and so many if no value comes twice.
std::optional<double> CountValues(const Query& query, const std::string& column, FileLooks& looks);
// But among three tables or more, a bad order can first join two that have little to do with each other. Then fewer rows are worth a look
// as well, if two of the tables have so many pairs.
inline constexpr double kPairsWorthALook = 1e7;

// The NDVs of two columns that a join compares. Bounds can be far too high, so they only make NDVs smaller than they are without them. The
// larger one of the two counts. So a join gets more rows than without bounds if both columns have few values, and never fewer. If one of
// them may be the key of a table, each row has one partner, however few values the other one has.
std::pair<std::optional<double>, std::optional<double>> NdvOfKeys(const QueryStats& left, size_t left_column, const QueryStats& right, size_t right_column);

// What is known of a key on one side of a join.
struct SideKey {
  std::optional<double> ndv;
  std::optional<ValueRange> range;
  // Only the values in the other range are left, at least one. Returns which part of all it is.
  double Narrow(const std::optional<ValueRange>& other) {
    if (!range || !other) return 1.0;
    const double low = std::max(range->first, other->first), high = std::max(low, std::min(range->second, other->second));
    const double part = (high - low + 1.0) / (range->second - range->first + 1.0);
    if (part >= 1.0) return 1.0;
    if (ndv) ndv = std::max(1.0, *ndv * part);
    range = {low, high};
    return part;
  }
};

// Estimate output (rows, base_rows) for an equi-join on pairs of (left_ndv, right_ndv).
JoinCardEstimate EstimateEquiJoinCardinality(
    double left_rows, double left_base_rows,
    double right_rows, double right_base_rows,
    const std::vector<std::pair<std::optional<double>, std::optional<double>>>& key_ndvs);

}  // namespace quixote::sql
