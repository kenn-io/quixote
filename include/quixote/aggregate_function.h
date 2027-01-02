// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <functional>
#include <memory>
#include <memory_resource>
#include <new>
#include <span>
#include <type_traits>
#include <utility>
#include <vector>

#include "quixote/batch.h"
#include "quixote/query.h"

namespace quixote {
class AggregateFunction;
struct AggregateRequest;
namespace detail {
// An Aggregate<State> without its type.
struct AnyAggregate {
  std::vector<Type> arguments;
  Type result;
  std::size_t state_size = 0, state_alignment = 1;
  // Makes this many states, one after the other in memory.
  std::function<void(const AggregateRequest&, std::byte* place, std::size_t count)> create;
  void (*destroy)(void* state) noexcept = nullptr;  // Null if there is nothing to do.
  std::function<void(const Batch&, std::span<void* const>)> update;
  std::function<void(std::span<void* const>, std::span<void* const>)> merge;
  std::function<Batch(std::span<void* const>)> finish;
  FunctionMetadata metadata{};
};
}  // namespace detail

// EXPERIMENTAL: everything in this file can still change.

struct AggregateRequest {
  // Memory that counts against the query's limit. It lives as long as the states that are made with it, so keep it
  // nowhere else: another GROUP BY of the same query has its own. Several threads can use it at once. An allocation
  // beyond the limit throws an EngineError of ErrorCode::ResourceLimit. Memory from elsewhere is not counted.
  std::pmr::memory_resource* memory = nullptr;
};

// The states that one call is about. Valid during the call.
template <class State>
class AggregateStates {
 public:
  explicit AggregateStates(std::span<void* const> states) : states_(states) {}
  std::size_t size() const noexcept { return states_.size(); }
  State& operator[](std::size_t i) const { return *static_cast<State*>(states_[i]); }

 private:
  std::span<void* const> states_;
};

// An aggregate function for Session::RegisterAggregate. A State is what the function keeps for the rows that it
// has seen of one group. Quixote makes, stores and destroys the states. Threads group their rows independently
// of each other, so a group can have several states until they are merged.
//
// The calls run on CPU threads and must not wait for anything. No two of them use the same state at the same
// time, but calls with other states can run meanwhile, so guard what the functions share. An exception ends the
// query and reaches its caller unchanged. After an exception or a cancel, states are only destroyed.
//
// A state never moves in memory, so its type needs no move constructor. Any thread can destroy it, and its
// destructor must not throw or wait.
template <class State>
struct Aggregate {
  std::vector<Type> arguments;
  Type result;
  // Returns the state of a group that has seen no rows. Runs for each group, so it should be cheap. Some states
  // never see a row: that of a group whose rows a FILTER drops, and that of a query without GROUP BY which
  // reads no rows.
  std::function<State(const AggregateRequest& request)> create;
  // Adds rows. `arguments` has one column for each argument, any of which can hold nulls, and between 1 and
  // 32768 rows. Row i belongs to states[i], and rows of one group share a state. Rows come in no particular
  // order. Release what you exported from `arguments` before returning, and keep no pointer into it.
  std::function<void(const Batch& arguments, AggregateStates<State> states)> update;
  // Adds from[i] to into[i], for each i. No state is there twice. Those in `from` are destroyed right after, so
  // their contents can be moved. Which states meet, and in which order, differs from run to run.
  std::function<void(AggregateStates<State> from, AggregateStates<State> into)> merge;
  // Returns one column of the type `result` with one row for each state, in order. Its name does not matter. It
  // must not refer to the states or to AggregateRequest::memory. It can be called again for the same states, for
  // example if there is no memory for a copy of the results.
  std::function<Batch(AggregateStates<const State> states)> finish;
  FunctionMetadata metadata{};
};

// Any Aggregate<State>.
class AggregateFunction {
 public:
  template <class State>
  AggregateFunction(Aggregate<State> aggregate) {
    static_assert(std::is_object_v<State> && std::is_nothrow_destructible_v<State>,
                  "the state of an aggregate function needs a destructor that does not throw");
    any_.arguments = std::move(aggregate.arguments);
    any_.result = std::move(aggregate.result);
    any_.metadata = std::move(aggregate.metadata);
    any_.state_size = sizeof(State);
    any_.state_alignment = alignof(State);
    if constexpr (!std::is_trivially_destructible_v<State>)
      any_.destroy = [](void* state) noexcept { static_cast<State*>(state)->~State(); };
    if (aggregate.create)
      any_.create = [create = std::move(aggregate.create)](const AggregateRequest& request, std::byte* place,
                                                           std::size_t count) {
        std::size_t made = 0;
        try {
          for (; made < count; ++made) ::new (static_cast<void*>(place + made * sizeof(State))) State(create(request));
        } catch (...) {
          while (made) reinterpret_cast<State*>(place + --made * sizeof(State))->~State();
          throw;
        }
      };
    if (aggregate.update)
      any_.update = [update = std::move(aggregate.update)](const Batch& arguments, std::span<void* const> states) {
        update(arguments, AggregateStates<State>(states));
      };
    if (aggregate.merge)
      any_.merge = [merge = std::move(aggregate.merge)](std::span<void* const> from, std::span<void* const> into) {
        merge(AggregateStates<State>(from), AggregateStates<State>(into));
      };
    if (aggregate.finish)
      any_.finish = [finish = std::move(aggregate.finish)](std::span<void* const> states) {
        return finish(AggregateStates<const State>(states));
      };
  }

 private:
  friend class Session;
  detail::AnyAggregate any_;
};
}  // namespace quixote
