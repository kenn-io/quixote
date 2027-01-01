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
// A list of each x once is such an aggregate as well, see CollectsEachOnce. Then there may be no keys.
// It has to run after everything that reasons about the plan. `input` is what the stages below read.
std::vector<std::shared_ptr<const BoundPlan>> DistinctInTwoSteps(const BoundPlan& stage, const Input& input);
// Whether two steps are better however many groups there are: a list of each x once would else keep all rows until the end.
bool AlwaysInTwoSteps(const BoundPlan& stage);
// For the stage above, if its input has become two steps: an aggregate that reads a list of the different x themselves need not look for
// equal values again. One of something made of x must, since two x can give the same.
std::shared_ptr<const BoundPlan> ReadingEachOnce(const std::shared_ptr<const BoundPlan>& above, const BoundPlan& stage);
struct TwoStepCosts {
  // About what each row takes at most, if several threads share the work and no two rows have the same keys and x. The bytes of
  // texts come on top. Nothing for lists, structs and maps: nobody knows how long they are.
  std::optional<uint64_t> row_bytes;
  // With fewer groups for each row, one step is faster. Each other aggregate has to be put together again for every pair.
  double least_groups;
};
TwoStepCosts CostsOfTwoSteps(const BoundPlan& stage);
}  // namespace quixote::detail
