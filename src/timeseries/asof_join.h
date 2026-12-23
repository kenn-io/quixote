// SPDX-License-Identifier: MIT
#pragma once
#include "../join.h"

namespace quixote::detail {
// `left` and `right` name the columns with the time.
std::shared_ptr<const JoinPlan> BindAsofJoin(JoinChild left, JoinChild right,
    std::vector<std::string> left_keys, std::vector<std::string> right_keys,
    const std::string& left_time, const std::string& right_time, const AsofOptions& options);

// Indexes all rows of `right` by series and time and then looks up each row of `left`, in any order of
// these. The output has the rows of `left` in their order.
Invocation MakeAsofPipeline(std::shared_ptr<const JoinPlan> plan, std::shared_ptr<OutputState> left,
    std::shared_ptr<OutputState> right, std::shared_ptr<OutputState> output,
    std::shared_ptr<std::atomic<bool>> built, size_t contexts);

// MakeAsofPipeline reads these on the submitting thread. Tests can lower them to split small inputs.
struct AsofStepRows {
  size_t probe = 32768, build = 65536;
};
inline thread_local AsofStepRows asof_step_rows;
}  // namespace quixote::detail
