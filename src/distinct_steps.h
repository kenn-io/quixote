// SPDX-License-Identifier: MIT
#pragma once
#include "expression.h"
#include <memory>
#include <vector>

namespace quixote::detail {
struct Input;
// A grouping with count(DISTINCT x) and other aggregates in two steps, for BoundPlan::many_groups: group by the keys and x,
// with a part of each other aggregate, and put the parts together by the keys. These are the stages in place of `stage`, the
// last one first. None if two steps could give anything else than one: a second distinct argument, an aggregate that has no
// parts, a sum of parts that may not be exact, or equal values that differ, of which another one could come first.
// It has to run after everything that reasons about the plan. `input` is what the stages below read.
std::vector<std::shared_ptr<const BoundPlan>> DistinctInTwoSteps(const BoundPlan& stage, const Input& input);
}  // namespace quixote::detail
