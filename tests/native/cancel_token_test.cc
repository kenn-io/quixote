// SPDX-License-Identifier: MIT
// CancelToken and CancelCallback, which tell host code that nobody needs its answer any more.
#include <atomic>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <thread>
#include <vector>

#include "check.h"
#include "run_test.h"
#include "failing_new.h"
#include "quixote/bind_context.h"
#include "cancel_token.h"

using namespace quixote;

namespace {
void Cancel(detail::CancelSource& source) {
  detail::CancelledTokens to_tell;
  source.Cancel(to_tell);
  to_tell.Tell();
}

void CallbacksRunOnce() {
  detail::CancelSource source;
  const CancelToken copy = source.token();
  int calls = 0;
  const auto first = copy.OnCancel([&] { ++calls; });
  const auto second = source.token().OnCancel([&] { calls += 10; });
  CHECK(!copy.cancelled() && calls == 0);
  Cancel(source);
  Cancel(source);
  CHECK(copy.cancelled() && calls == 11);
  // From then on a callback runs where it is given.
  std::thread::id ran_on;
  const auto late = copy.OnCancel([&] { ran_on = std::this_thread::get_id(); });
  CHECK(ran_on == std::this_thread::get_id());
}

// The decision and the calls are two steps. Between them, new callbacks run at once and older ones wait. They
// run also if nobody has the source any more.
void ADecisionRunsNoCallback() {
  auto first = std::make_unique<detail::CancelSource>();
  detail::CancelSource second;
  const auto token = first->token();
  int older = 0, newer = 0;
  const auto callback = token.OnCancel([&] { ++older; });
  const auto other = second.token().OnCancel([&] { older += 10; });
  detail::CancelledTokens to_tell, again;
  first->Cancel(to_tell);
  second.Cancel(to_tell);
  first->Cancel(again);
  CHECK(token.cancelled() && second.token().cancelled() && older == 0);
  const auto late = token.OnCancel([&] { ++newer; });
  CHECK(older == 0 && newer == 1);
  first.reset();
  again.Tell();
  CHECK(older == 0);  // they belong to the one that cancelled first
  to_tell.Tell();
  CHECK(older == 11 && newer == 1);
}

// The token follows an outer one until its own work has ended. After that nothing changes it.
void AnEndedTokenStaysAsItIs() {
  detail::CancelSource outer;
  detail::CancelSource running(outer.token()), ended(outer.token());
  int calls = 0;
  const auto callback = ended.token().OnCancel([&] { ++calls; });
  ended.End();
  Cancel(outer);
  CHECK(running.token().cancelled() && !ended.token().cancelled());
  Cancel(ended);
  CHECK(!ended.token().cancelled() && calls == 0);
}

// Ending a child whose outer token was already cancelled preserves cancellation and fires retained callbacks.
void EndedChildWithCancelledOuterFiresRetainedCallback() {
  quixote::CancelSource outer;
  detail::CancelSource child(outer.token());
  std::atomic<int> calls{0};
  const auto held = child.token().OnCancel([&] { ++calls; });
  outer.Cancel();
  child.End();
  CHECK(child.token().cancelled());
  CHECK(calls.load() == 1);
  // A second End() or Cancel() is a no-op and does not re-run callbacks.
  child.End();
  Cancel(child);
  CHECK(child.token().cancelled() && calls.load() == 1);
}

// Concurrent outer Cancel() and child End() must be monotonic for readers and never lose callbacks.
void ConcurrentEndAndOuterCancelStayMonotonic() {
  for (int run = 0; run < 2000; ++run) {
    quixote::CancelSource outer;
    quixote::CancelSource extra;
    const bool use_dag = (run & 1) != 0;
    detail::CancelSource child = use_dag ? detail::CancelSource(outer.token(), extra.token())
                                         : detail::CancelSource(outer.token());
    const CancelToken token = child.token();
    std::atomic<int> calls{0};
    const auto held = token.OnCancel([&] { ++calls; });
    std::latch start{3};
    std::atomic<bool> done_cancel{false}, done_end{false};
    bool reverted = false;
    bool reader_saw_true = false;
    std::thread canceller([&] {
      start.arrive_and_wait();
      if (use_dag) extra.Cancel();
      else outer.Cancel();
      done_cancel.store(true, std::memory_order_release);
    });
    std::thread ender([&] {
      start.arrive_and_wait();
      child.End();
      done_end.store(true, std::memory_order_release);
    });
    std::thread reader([&] {
      start.arrive_and_wait();
      while (!done_cancel.load(std::memory_order_acquire) || !done_end.load(std::memory_order_acquire)) {
        const bool c = token.cancelled();
        if (reader_saw_true && !c) reverted = true;
        if (c) reader_saw_true = true;
      }
      const bool final_c = token.cancelled();
      if (reader_saw_true && !final_c) reverted = true;
    });
    canceller.join();
    ender.join();
    reader.join();
    CHECK(!reverted);
    const bool final_cancelled = token.cancelled();
    if (reader_saw_true) CHECK(final_cancelled);
    CHECK(calls.load() == (final_cancelled ? 1 : 0));
  }
}

// Allocation failure during End() must still follow extra_outer across deep single-parent chains
// and across > 64 two-parent DAG nodes, keeping cancellation sticky and running retained callbacks.
void EndUnderAllocationFailurePreservesExtraOuter() {
  // 1. 65 single-parent descendants of a two-parent node whose extra parent is cancelled.
  {
    quixote::CancelSource outer, extra;
    std::vector<std::unique_ptr<detail::CancelSource>> chain;
    chain.push_back(std::make_unique<detail::CancelSource>(outer.token(), extra.token()));
    for (int i = 0; i < 65; ++i)
      chain.push_back(std::make_unique<detail::CancelSource>(chain.back()->token()));
    const CancelToken leaf = chain.back()->token();
    std::atomic<int> calls{0};
    const auto held = leaf.OnCancel([&] { ++calls; });
    extra.Cancel();
    CHECK(leaf.cancelled());
    FailNewAfter(0);
    chain.back()->End();
    FailNewAfter(-1);
    CHECK(leaf.cancelled());
    CHECK(calls.load() == 1);
  }
  // 2. 300 nested two-parent nodes (exceeding kInline = 64 and arbitrary small fixed stacks)
  //    with only the deepest extra parent cancelled.
  {
    quixote::CancelSource outer, deepest_extra;
    std::vector<std::unique_ptr<quixote::CancelSource>> side_parents;
    std::vector<std::unique_ptr<detail::CancelSource>> dag;
    dag.push_back(std::make_unique<detail::CancelSource>(outer.token(), deepest_extra.token()));
    for (int i = 0; i < 300; ++i) {
      side_parents.push_back(std::make_unique<quixote::CancelSource>());
      dag.push_back(std::make_unique<detail::CancelSource>(dag.back()->token(), side_parents.back()->token()));
    }
    const CancelToken leaf = dag.back()->token();
    std::atomic<int> calls{0};
    const auto held = leaf.OnCancel([&] { ++calls; });
    deepest_extra.Cancel();
    CHECK(leaf.cancelled());
    const int failed_before = FailedNewCount();
    FailNewAfter(0);
    dag.back()->End();
    FailNewAfter(-1);
    CHECK(FailedNewCount() > failed_before);
    CHECK(leaf.cancelled());
    CHECK(calls.load() == 1);
  }
  // 3. 68 chained diamonds with distinct single-parent wrappers under allocation failure.
  //    Each parent of the leaf reaches 67 two-parent diamonds (> kInline = 64), forcing the
  //    OOM fallback; without visited tracking this would explore 2^67 paths and hang.
  for (bool cancel_root : {false, true}) {
    quixote::CancelSource root;
    std::vector<std::unique_ptr<detail::CancelSource>> nodes;
    CancelToken current = root.token();
    for (int i = 0; i < 68; ++i) {
      nodes.push_back(std::make_unique<detail::CancelSource>(current));
      const CancelToken left = nodes.back()->token();
      nodes.push_back(std::make_unique<detail::CancelSource>(current));
      const CancelToken right = nodes.back()->token();
      nodes.push_back(std::make_unique<detail::CancelSource>(left, right));
      current = nodes.back()->token();
    }
    std::atomic<int> calls{0};
    const auto held = current.OnCancel([&] { ++calls; });
    if (cancel_root) {
      root.Cancel();
      CHECK(current.cancelled());
    }
    const int failed_before = FailedNewCount();
    FailNewAfter(0);
    nodes.back()->End();
    FailNewAfter(-1);
    CHECK(FailedNewCount() > failed_before);
    CHECK(current.cancelled() == cancel_root);
    CHECK(calls.load() == (cancel_root ? 1 : 0));
  }
}

// Shared-ancestor diamond: ending one branch while root cancels must still see root via the
// remaining open branch and stay monotonic across concurrent leaf End().
void ConcurrentSharedAncestorDiamondStaysMonotonic() {
  // Deterministic check: left ends first, root cancels, leaf ends — surviving right path wins.
  {
    quixote::CancelSource root;
    detail::CancelSource left(root.token());
    detail::CancelSource right(root.token());
    detail::CancelSource leaf(left.token(), right.token());
    const CancelToken token = leaf.token();
    std::atomic<int> calls{0};
    const auto held = token.OnCancel([&] { ++calls; });
    left.End();
    root.Cancel();
    CHECK(token.cancelled());
    leaf.End();
    CHECK(token.cancelled());
    CHECK(calls.load() == 1);
  }
  for (int run = 0; run < 1000; ++run) {
    quixote::CancelSource root;
    detail::CancelSource left(root.token());
    detail::CancelSource right(root.token());
    detail::CancelSource leaf(left.token(), right.token());
    const CancelToken token = leaf.token();
    std::atomic<int> calls{0};
    const auto held = token.OnCancel([&] { ++calls; });
    std::latch start{4};
    std::atomic<bool> done_root{false}, done_left{false}, done_leaf{false};
    bool reverted = false;
    bool reader_saw_true = false;
    std::thread t_root([&] {
      start.arrive_and_wait();
      root.Cancel();
      done_root.store(true, std::memory_order_release);
    });
    std::thread t_left([&] {
      start.arrive_and_wait();
      left.End();
      done_left.store(true, std::memory_order_release);
    });
    std::thread t_leaf([&] {
      start.arrive_and_wait();
      leaf.End();
      done_leaf.store(true, std::memory_order_release);
    });
    std::thread reader([&] {
      start.arrive_and_wait();
      while (!done_root.load(std::memory_order_acquire) || !done_left.load(std::memory_order_acquire) ||
             !done_leaf.load(std::memory_order_acquire)) {
        const bool c = token.cancelled();
        if (reader_saw_true && !c) reverted = true;
        if (c) reader_saw_true = true;
      }
      if (reader_saw_true && !token.cancelled()) reverted = true;
    });
    t_root.join();
    t_left.join();
    t_leaf.join();
    reader.join();
    CHECK(!reverted);
    const bool final_cancelled = token.cancelled();
    if (reader_saw_true) CHECK(final_cancelled);
    CHECK(calls.load() == (final_cancelled ? 1 : 0));
  }
}

void TokensWithoutASourceStayQuiet() {
  const CancelToken never;
  int calls = 0;
  const auto callback = never.OnCancel([&] { ++calls; });
  CHECK(!never.cancelled() && calls == 0);
  // The token outlives its source, which can no longer cancel it.
  auto source = std::make_unique<detail::CancelSource>();
  const auto left = source->token();
  const auto held = left.OnCancel([&] { ++calls; });
  source.reset();
  CHECK(!left.cancelled() && calls == 0);
  const auto empty = left.OnCancel(nullptr);
}

void TakenBackCallbacksDoNotRun() {
  detail::CancelSource source;
  int calls = 0;
  const auto guard = std::make_shared<int>(0);
  { const auto callback = source.token().OnCancel([&calls, guard] { ++calls; }); }
  CHECK(guard.use_count() == 1);
  CancelCallback replaced = source.token().OnCancel([&calls, guard] { calls += 10; });
  replaced = source.token().OnCancel([&calls] { calls += 100; });
  CHECK(guard.use_count() == 1);
  CancelCallback moved = std::move(replaced);
  Cancel(source);
  CHECK(calls == 100);
}

// The destructor returns only when a callback that runs on another thread has returned. So the host can free
// what the callback uses right after it.
void TakingBackWaitsForARunningCallback() {
  for (int run = 0; run < 200; ++run) {
    detail::CancelSource source;
    std::latch running{1};
    auto used = std::make_unique<std::atomic<int>>(0);
    std::optional<CancelCallback> callback = source.token().OnCancel([&] {
      running.count_down();
      for (int i = 0; i < 100; ++i) ++*used;
    });
    std::thread canceller([&] { Cancel(source); });
    running.wait();
    callback.reset();
    CHECK(*used == 100);
    used.reset();
    canceller.join();
  }
}

// A callback lets go of what it owns as soon as it has run, and before anybody hears that it has. Otherwise the
// thread that cancels could still destroy it after the host has taken the callback back and freed the rest.
void CallbacksLetGoOfWhatTheyOwn() {
  detail::CancelSource source;
  auto owned = std::make_shared<int>(0);
  const std::weak_ptr<int> alive = owned;
  const auto held = source.token().OnCancel([owned = std::move(owned)] {});
  CHECK(!alive.expired());
  Cancel(source);
  CHECK(alive.expired());  // although `held` is still here
}

// Giving up must work in particular when memory is short.
void ALateCallbackNeedsNoMemory() {
  detail::CancelSource source;
  Cancel(source);
  int calls = 0;
  std::function<void()> callback = [&calls] { ++calls; };
  FailNewAfter(0);
  try { const auto held = source.token().OnCancel(std::move(callback)); }
  catch (const std::bad_alloc&) { calls = -100; }
  FailNewAfter(-1);
  CHECK(calls == 1);
}

void ACallbackCanTakeItselfBack() {
  detail::CancelSource source;
  int calls = 0;
  std::optional<CancelCallback> callback;
  callback = source.token().OnCancel([&] {
    ++calls;
    callback.reset();
  });
  Cancel(source);
  CHECK(calls == 1 && !callback);
}

void ExceptionsAreIgnored() {
  detail::CancelSource source;
  int calls = 0;
  std::vector<CancelCallback> callbacks;
  for (int i = 0; i < 3; ++i)
    callbacks.push_back(source.token().OnCancel([&] {
      ++calls;
      throw std::runtime_error("the connection is already closed");
    }));
  Cancel(source);
  CHECK(calls == 3);
  callbacks.push_back(source.token().OnCancel([] { throw std::runtime_error("too late"); }));
}

// As the guide shows it, for a library that takes a std::stop_token.
void AStandardTokenCanFollow() {
  detail::CancelSource source;
  std::stop_source standard;
  const auto callback = source.token().OnCancel([&] { standard.request_stop(); });
  const auto token = standard.get_token();
  CHECK(!token.stop_requested());
  Cancel(source);
  CHECK(token.stop_requested());
}
}  // namespace

int main() {
  try {
    RUN(CallbacksRunOnce());
    RUN(ADecisionRunsNoCallback());
    RUN(AnEndedTokenStaysAsItIs());
    RUN(EndedChildWithCancelledOuterFiresRetainedCallback());
    RUN(ConcurrentEndAndOuterCancelStayMonotonic());
    RUN(EndUnderAllocationFailurePreservesExtraOuter());
    RUN(ConcurrentSharedAncestorDiamondStaysMonotonic());
    RUN(TokensWithoutASourceStayQuiet());
    RUN(TakenBackCallbacksDoNotRun());
    RUN(TakingBackWaitsForARunningCallback());
    RUN(CallbacksLetGoOfWhatTheyOwn());
    RUN(ALateCallbackNeedsNoMemory());
    RUN(ACallbackCanTakeItselfBack());
    RUN(ExceptionsAreIgnored());
    RUN(AStandardTokenCanFollow());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
