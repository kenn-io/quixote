// SPDX-License-Identifier: MIT
#pragma once
#include <vector>
#include "expression.h"

namespace quixote::detail {
struct Input;
struct JoinChild;
struct SharedProducer;
struct StageChoices;
// A grouping that counts the different values of two or three arguments keeps a set of each for every group. With many groups it is
// faster to group once for each argument, in the two steps of distinct_steps.h, and to join the results by the keys. These are the
// groupings, each with one argument. The first one has all other aggregates. None if the grouping stays as it is: if a part has no two
// steps, if a key is no good join key, or if the input is no table or file, or would take too long to read again. The number of the
// values of a key, which is one or zero for each group, needs no grouping of its own. So there can be a single one.
std::vector<BoundPlan> GroupingsByArgument(const BoundPlan& stage, const Input& input);
// Puts these joins into a plan. This is the last change of it, because only the query knows whether there are many groups, once it has
// looked at some rows. Nothing that reasons about joins may come later: it would meet some that nobody has written.
void JoinDistinctCounts(JoinChild& root, std::vector<SharedProducer>& producers, const StageChoices& choices);
}  // namespace quixote::detail
