// SPDX-License-Identifier: MIT
#pragma once
#include "pipeline.h"

namespace quixote::detail {
struct WindowFunction {
  Op op;
  size_t column = 0;
  uint64_t offset = 0;
  std::shared_ptr<const BoundExpr> fallback, aggregate;
};
struct WindowPlan {
  std::vector<BoundPlan::OrderKey> keys;
  size_t partition_keys;
  std::vector<WindowFunction> functions;
  // Optional input column indices for pass-through output columns when pruning
  // leaves partition/order/function-only columns interleaved before them.
  std::vector<size_t> pass_through;
};
Invocation MakeWindowPipeline(std::shared_ptr<Input>, std::shared_ptr<const BoundPlan>,
                              std::shared_ptr<OutputState>, size_t contexts = 1);
}  // namespace quixote::detail
