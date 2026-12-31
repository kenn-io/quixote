// SPDX-License-Identifier: MIT
#pragma once
#include "expression.h"
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace quixote::detail {
struct Input;
// A grouping with count(DISTINCT x) and other aggregates in two steps, for many groups: group by the keys and x,
// with a part of each other aggregate, and put the parts together by the keys. These are the stages in place of `stage`, the
// last one first. None if two steps could give anything else than one: a second distinct argument, an aggregate that has no
// parts, a sum of floating-point numbers or long decimals, or equal values that differ, of which another one could come first.
// It has to run after everything that reasons about the plan. `input` is what the stages below read.
std::vector<std::shared_ptr<const BoundPlan>> DistinctInTwoSteps(const BoundPlan& stage, const Input& input);
struct TwoStepCosts {
  // About what each row takes at most, if several threads share the work and no two rows have the same keys and x. The texts of the
  // keys come on top. Nothing for texts in x, in min() or in max(): nobody knows how long they are.
  std::optional<uint64_t> row_bytes;
  // With fewer groups for each row, one step is faster. Each other aggregate has to be put together again for every pair.
  double least_groups;
};
TwoStepCosts CostsOfTwoSteps(const BoundPlan& stage);
}  // namespace quixote::detail
