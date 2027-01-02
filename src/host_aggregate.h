// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>
#include "pipeline.h"
#include "quixote/aggregate_function.h"

namespace quixote::detail {
// An aggregate function that the host computes (Session::RegisterAggregate).
struct HostAggregate {
  std::string name;
  AnyAggregate function;
  std::vector<std::string> parameter_types;
  std::string return_type;
};

// A plan step that groups rows, for a GROUP BY that calls at least one host aggregate. It is a step of its
// own beside the ordinary grouping: that one has many special ways to group fast, and each of them would
// have to know about states that only the host can read. This one has a single way.
struct HostGroupPlan {
  // The keys and the built-in aggregates, over the rows of the step's input. Without GROUP BY there is one
  // key, a constant, which is not a column of the result.
  BoundPlan groups;
  bool has_keys = true;
  struct Call {
    std::shared_ptr<const HostAggregate> aggregate;
    BoundPlan arguments;  // A projection of the step's input. Its predicate is the FILTER of the call.
  };
  std::vector<Call> calls;
};
// The columns of the result are the keys and then the aggregates, in the order given.
BoundPlan BindHostGroups(const BoundPlan& input, const std::vector<Expr>& keys, const std::vector<Expr>& aggregates);
PreparedPipeline MakeHostGroupPipeline(std::shared_ptr<Input> input, std::shared_ptr<const BoundPlan> plan,
                                       std::shared_ptr<OutputState> output, std::size_t contexts, uint64_t limit);

// For tests and measurements. Zero stands for the normal choice.
struct HostGroupSettings {
  uint64_t batch_rows = 0;    // The most rows in one update.
  uint64_t result_bytes = 0;  // The size of the results that a finish is meant to give.
  uint64_t first_groups = 0;  // How many groups the first finish of a part is about.
  int merge_in_pairs = 0;     // Whether to merge as for a few groups (1) or as for many (-1).
  // Called with "in" when a context has found that the query goes on, or with "last" if there are no more batches
  // then. With "empty" when the last context has left the step, before it looks whether the step has ended, with
  // "out" after that and at the end of any other visit, and with "stopped" when nobody needs more results.
  // A pointer, because Apple's linker rejects an inline thread_local variable that needs a constructor.
  const std::function<void(std::string_view)>* on_visit = nullptr;
};
static_assert(std::is_trivially_copyable_v<HostGroupSettings>);
inline thread_local HostGroupSettings host_group_settings;
}  // namespace quixote::detail
