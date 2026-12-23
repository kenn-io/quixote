// SPDX-License-Identifier: MIT
#pragma once
#include "../join.h"
#include "../window.h"

namespace quixote::detail {
// Aggregates over the right rows of a series whose time lies in a range around that of a left row. The
// right input of the join has one column for each function, which that function reads. Its keys and its
// time come after these.
struct RangeAggregates {
  std::vector<WindowFunction> functions;
  // Distances from the time of the left row, negative before it.
  std::optional<Int128> start, end;
  bool include_start, include_end;
};
// The aggregates that read these right columns, in the order that is left when no others remain.
std::shared_ptr<const RangeAggregates> KeepAggregates(const RangeAggregates& all, std::span<const size_t> columns);

std::shared_ptr<const JoinPlan> BindWindowJoin(JoinChild left, JoinChild right,
    const std::vector<std::string>& left_keys, const std::vector<std::string>& right_keys,
    const std::string& left_time, const std::string& right_time, const std::vector<Expr>& aggregates,
    const TimeRange& range);

Invocation MakeWindowJoinPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts);
}  // namespace quixote::detail
