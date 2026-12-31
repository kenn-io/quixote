// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <unordered_map>
#include <vector>
#include "shared_subplan.h"

namespace quixote::detail {
// What a stage of a plan does. The rows of SingleRow, Sort and Limit have the columns of their input, in its order. Window and
// Call add columns behind them.
enum class StageKind { SingleRow, Window, Call, HostGroups, Unnest, Sort, Limit, Aggregate, Project };
StageKind Classify(const BoundPlan& stage);
// Whether a window function reads the column that it names. One that only counts rows does not.
bool WindowFunctionHasInput(Op op);
// Prune unused columns top-down across joins, set operations, unary stages,
// and shared producers, preserving root output schemas. What nobody reads is
// not computed, so it cannot fail. Only scalar subqueries are still checked.
// Also gives each table of a host its narrowed source for this execution.
void PruneColumns(JoinChild& root, std::vector<SharedProducer>& producers);
// For each stage of a plan, which of its columns anybody needs. The step of a recursion that is not planned yet is left out.
using NeededColumns = std::unordered_map<const BoundPlan*, std::vector<uint8_t>>;
NeededColumns NeededOf(const JoinChild& root, const std::vector<SharedProducer>& producers);
// The columns that a first stage reads of its input, and the stage for an input that has only those.
struct NarrowedStage {
  std::vector<size_t> columns;
  std::shared_ptr<const BoundPlan> stage;
};
NarrowedStage Narrow(const BoundPlan& stage, size_t input_columns);
// SQL projects a temporary join key beside the original column. Both names
// refer to the same input slot, even when only the original is selected.
bool IsKeyAlias(const BoundPlan& plan, size_t column, size_t key);
}  // namespace quixote::detail
