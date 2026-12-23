// SPDX-License-Identifier: MIT
#pragma once
#include "../join.h"

namespace quixote::detail {
// `left` and `right` name the columns with the time.
std::shared_ptr<const JoinPlan> BindAsofJoin(JoinChild left, JoinChild right,
    std::vector<std::string> left_keys, std::vector<std::string> right_keys,
    const std::string& left_time, const std::string& right_time, const AsofOptions& options);

Invocation MakeAsofPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts);
}  // namespace quixote::detail
