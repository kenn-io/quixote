// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <unordered_set>
#include <utility>
#include <vector>
#include "iterate.h"
#include "shared_subplan.h"
#include "stack_guard.h"

namespace quixote::detail {
// Looks for a part of the plan, and into each part only once, because many branches can share one.
template <class Fits>
class PartSearch {
 public:
  explicit PartSearch(Fits fits) : fits_(std::move(fits)) {}
  bool Finds(const JoinChild& child) {
    CheckStack();
    const auto& input = *child.input;
    if (!seen_.insert(&input).second || input.shared) return false;  // The part that is shared is among the producers.
    if (fits_(input)) return true;
    if (input.join) return Finds(input.join->left) || Finds(input.join->right);
    if (input.set_op) return Finds(input.set_op->left) || Finds(input.set_op->right);
    return input.iterate && (Finds(input.iterate->seed) || Finds(input.iterate->round.root) || Finds(input.iterate->inputs) || Finds(input.iterate->round.producers));
  }
  bool Finds(const std::vector<SharedProducer>& producers) {
    return std::ranges::any_of(producers, [&](const auto& part) { return Finds({part.input, part.plan}); });
  }

 private:
  const Fits fits_;
  std::unordered_set<const Input*> seen_;
};
}  // namespace quixote::detail
