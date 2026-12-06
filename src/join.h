// SPDX-License-Identifier: MIT
#pragma once
#include "pipeline.h"

namespace quixote::detail {
// Per execution. The join writes filters before opening the left stage gate.
struct JoinKeyFilter {
  size_t key, source_column;
  std::shared_ptr<const RuntimeFilter> filter;
};
struct JoinFilters {
  std::shared_ptr<const ScanPlan> scan;
  std::vector<JoinKeyFilter> keys;
  std::shared_ptr<const JoinFilters> downstream;
  // Only a build scan that can prove full coverage has a separate probe gate.
  std::shared_ptr<std::atomic<bool>> probe_gate;
};

struct JoinChild {
  std::shared_ptr<Input> input;
  std::shared_ptr<const BoundPlan> plan;
};
struct JoinPlan {
  JoinChild left, right;
  JoinType type;
  Schema schema, combined;
  std::vector<std::size_t> left_keys, right_keys;
  std::optional<BoundPlan> filter;
  std::vector<std::size_t> output_columns;
};
std::shared_ptr<const JoinPlan> BindJoin(JoinChild left, JoinChild right,
    const std::vector<std::string>& left_keys, const std::vector<std::string>& right_keys,
    JoinType type, const std::optional<Expr>& filter, const std::string& suffix);
Invocation MakeJoinPipeline(std::shared_ptr<const JoinPlan> plan,
    std::shared_ptr<OutputState> left, std::shared_ptr<OutputState> right,
    std::shared_ptr<OutputState> output, std::shared_ptr<std::atomic<bool>> built,
    std::size_t contexts, std::shared_ptr<JoinFilters> filters);
}  // namespace quixote::detail
