// SPDX-License-Identifier: MIT
#pragma once
#include "../join.h"
#include "../window.h"

namespace quixote::detail {
// Aggregates over the right rows of a series whose time lies in a range around that of a left row. The
// right input of the join has one column for each function, which that function reads. After these come
// the columns that some functions read besides, such as what an arg_max compares, and then its keys and its
// time.
struct RangeAggregates {
  std::vector<WindowFunction> functions;
  // Distances from the time of the left row, negative before it.
  std::optional<Int128> start, end;
  bool include_start, include_end;
  bool valid_at_start = false;   // Whether the last row before the start counts too, if none lies exactly there.
  bool between_units = false;    // Whether no row of the range can lie exactly at the start, as when that lies between two units of the time.
  std::optional<Int128> oldest;  // The distance of the earliest such row.
  // For a mean over time, which always begins with the row that was valid at the start: distances that are not rounded, in parts of the unit of the time.
  struct Holding {
    Int128 unit;  // So many of these parts are one unit.
    std::optional<Int128> start, valid_for;
    Int128 end;
    bool with_valid;  // Whether the range does not end before it starts.
  };
  std::optional<Holding> holding;
};
// Marks the columns that these aggregates read besides, where `needed` has the marks of their first ones.
void NeedSecondColumns(const RangeAggregates& all, std::span<uint8_t> needed);
// The aggregates that read these right columns, in the order that is left when no others remain.
std::shared_ptr<const RangeAggregates> KeepAggregates(const RangeAggregates& all, std::span<const size_t> columns);

// The right input of a window join, made from any right rows, with its columns in the order of RangeAggregates.
struct RangeInputs {
  BoundPlan plan;
  RangeAggregates aggregates;
  std::vector<Field> outputs;  // The results, with their names.
  NestedKeys nested;  // For each result that is the key of a nested value or a sum of lengths of time, the type of that. See BindNestedValues.
  std::vector<std::string> keys;
};
RangeInputs BindRangeInputs(const BoundPlan& right, const std::vector<std::string>& keys, const std::string& time,
                            const std::vector<Expr>& aggregates, const TimeRange& range, const std::optional<FrameBound>& held_until = {});
// `right` has the plan of `inputs`.
std::shared_ptr<const JoinPlan> BindWindowJoin(JoinChild left, JoinChild right, std::vector<std::string> left_keys,
                                               const std::string& left_time, RangeInputs inputs);

Invocation MakeWindowJoinPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts);
}  // namespace quixote::detail
