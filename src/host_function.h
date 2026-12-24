// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <string>
#include <vector>
#include "pipeline.h"

namespace quixote::detail {
using OpenEvaluator = std::function<std::shared_ptr<FunctionEvaluator>()>;

// A function that the host computes (Session::RegisterFunction).
struct HostFunction {
  std::string name;
  std::vector<Type> arguments;
  Type result;
  OpenEvaluator open;
};

// A plan step that adds the result of one call to its rows, as the last column. It is a step
// of its own because a call can be a remote request: an expression can be moved, copied and
// evaluated early, and it runs on a CPU worker.
struct CallPlan {
  std::shared_ptr<const HostFunction> function;
  BoundPlan arguments;  // A projection of the step's input.
  // The input columns that the step passes on, in order.
  std::vector<size_t> pass_through;
  static bool Claim(FunctionEvaluator& evaluator) { return !evaluator.used_.exchange(true); }
};

// Adds the column `name`. The arguments must have the types that the function declares.
BoundPlan BindCall(const BoundPlan& input, std::shared_ptr<const HostFunction> function,
                   const std::vector<Expr>& arguments, const std::string& name);

// The most rows in one call. Tests lower it on the thread that starts a query.
inline thread_local uint64_t host_call_rows = 32768;
PreparedPipeline MakeCallPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                  std::shared_ptr<OutputState> output, std::size_t contexts, uint64_t limit);
}  // namespace quixote::detail
