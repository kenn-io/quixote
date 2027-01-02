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
#include "small_stack.h"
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

// Concurrent outer Cancel() and child End() must never lose a callback, let observed cancellation
// disappear, or disagree with the final state.
void ConcurrentEndAndOuterCancelNeverLoseCallbacks() {
  for (int run = 0; run < 2000; ++run) {
    quixote::CancelSource outer;
    quixote::CancelSource extra;
    const bool use_two_parents = (run & 1) != 0;
    detail::CancelSource child = use_two_parents ? detail::CancelSource(outer.token(), extra.token())
                                                 : detail::CancelSource(outer.token());
    const CancelToken token = child.token();
    std::atomic<int> calls{0};
    const auto held = token.OnCancel([&] { ++calls; });
    std::latch start{3};
    std::atomic<bool> done_cancel{false}, done_end{false};
    std::atomic<bool> saw_cancelled{false}, disappeared{false};
    std::thread canceller([&] {
      start.arrive_and_wait();
      if (use_two_parents) extra.Cancel();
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
      bool ever_true = false;
      while (!done_cancel.load(std::memory_order_acquire) || !done_end.load(std::memory_order_acquire)) {
        if (token.cancelled()) ever_true = true;
        else if (ever_true) disappeared.store(true, std::memory_order_relaxed);
      }
      saw_cancelled.store(ever_true, std::memory_order_release);
    });
    canceller.join();
    ender.join();
    reader.join();
    const bool final_cancelled = token.cancelled();
    CHECK(!disappeared.load(std::memory_order_acquire));
    if (saw_cancelled.load(std::memory_order_acquire)) CHECK(final_cancelled);
    CHECK(calls.load() == (final_cancelled ? 1 : 0));
  }

  // Multi-level chain: ending an intermediate token concurrently with root cancellation keeps
  // observations on both intermediate and leaf tokens monotonic and consistent with callbacks.
  for (int run = 0; run < 1000; ++run) {
    quixote::CancelSource root;
    detail::CancelSource mid(root.token());
    detail::CancelSource leaf(mid.token());
    const CancelToken mid_token = mid.token();
    const CancelToken leaf_token = leaf.token();
    std::atomic<int> mid_calls{0}, leaf_calls{0};
    const auto hold_mid = mid_token.OnCancel([&] { ++mid_calls; });
    const auto hold_leaf = leaf_token.OnCancel([&] { ++leaf_calls; });
    std::latch start{4};
    std::atomic<bool> done_cancel{false}, done_mid{false}, done_leaf{false};
    std::atomic<bool> saw_mid{false}, saw_leaf{false}, mid_gone{false}, leaf_gone{false};
    std::thread canceller([&] {
      start.arrive_and_wait();
      root.Cancel();
      done_cancel.store(true, std::memory_order_release);
    });
    std::thread end_mid([&] {
      start.arrive_and_wait();
      mid.End();
      done_mid.store(true, std::memory_order_release);
    });
    std::thread end_leaf([&] {
      start.arrive_and_wait();
      leaf.End();
      done_leaf.store(true, std::memory_order_release);
    });
    std::thread reader([&] {
      start.arrive_and_wait();
      bool ever_mid = false, ever_leaf = false;
      while (!done_cancel.load(std::memory_order_acquire) || !done_mid.load(std::memory_order_acquire) ||
             !done_leaf.load(std::memory_order_acquire)) {
        if (mid_token.cancelled()) ever_mid = true;
        else if (ever_mid) mid_gone.store(true, std::memory_order_relaxed);
        if (leaf_token.cancelled()) ever_leaf = true;
        else if (ever_leaf) leaf_gone.store(true, std::memory_order_relaxed);
      }
      saw_mid.store(ever_mid, std::memory_order_release);
      saw_leaf.store(ever_leaf, std::memory_order_release);
    });
    canceller.join();
    end_mid.join();
    end_leaf.join();
    reader.join();
    const bool final_mid = mid_token.cancelled();
    const bool final_leaf = leaf_token.cancelled();
    CHECK(!mid_gone.load(std::memory_order_acquire));
    CHECK(!leaf_gone.load(std::memory_order_acquire));
    if (saw_mid.load(std::memory_order_acquire)) CHECK(final_mid);
    if (saw_leaf.load(std::memory_order_acquire)) CHECK(final_leaf);
    CHECK(mid_calls.load() == (final_mid ? 1 : 0));
    CHECK(leaf_calls.load() == (final_leaf ? 1 : 0));
  }
}

// Keeping both direct parents ensures a child still sees an ancestor's cancellation when a
// descendant parent finishes normally first and notification is delayed, while diamond DAGs
// avoid exponential re-traversal.
void AncestorAndDescendantParentsStayIndependent() {
  // Both parameter orders: (ancestor, descendant) and (descendant, ancestor).
  for (const bool ancestor_first : {true, false}) {
    detail::CancelSource a;
    detail::CancelSource b(a.token());
    detail::CancelSource c = ancestor_first
        ? detail::CancelSource(a.token(), b.token())
        : detail::CancelSource(b.token(), a.token());
    const CancelToken ct = c.token();
    std::atomic<int> calls{0};
    const auto held = ct.OnCancel([&] { ++calls; });

    // Descendant B finishes normally before A is cancelled.
    b.End();
    CHECK(!b.token().cancelled());
    CHECK(!ct.cancelled());

    // Cancel A without delivering callbacks yet (delayed notification).
    detail::CancelledTokens delayed;
    a.Cancel(delayed);
    CHECK(!b.token().cancelled());
    CHECK(ct.cancelled());

    // Ending C while A is cancelled (even before A's callbacks run) marks C cancelled and runs C's callback.
    c.End();
    CHECK(ct.cancelled());
    CHECK(calls.load() == 1);
    delayed.Tell();
  }

  // Deep diamond / Fibonacci DAG must traverse in linear time without repeated work.
  detail::CancelSource t0;
  detail::CancelSource t1(t0.token());
  std::vector<std::unique_ptr<detail::CancelSource>> dag;
  dag.push_back(std::make_unique<detail::CancelSource>(t1.token(), t0.token()));
  for (int i = 0; i < 200; ++i) {
    const CancelToken prev = dag.back()->token();
    const CancelToken prev2 = i == 0 ? t1.token() : dag[dag.size() - 2]->token();
    dag.push_back(std::make_unique<detail::CancelSource>(prev, prev2));
  }
  const CancelToken tip = dag.back()->token();
  CHECK(!tip.cancelled());
  detail::CancelledTokens delayed;
  t0.Cancel(delayed);
  CHECK(tip.cancelled());
  delayed.Tell();
}

// Replacing a saved token across many sequential executions skips ended parents and
// releases deep live chains iteratively without overflowing a small thread stack.
void LongChainedTokensDoNotOverflowStack() {
  OnSmallStack([] {
    constexpr int kDepth = 50000;
    CancelToken saved;
    for (int i = 0; i < kDepth; ++i) {
      detail::CancelSource step(saved);
      saved = step.token();
      step.End();
    }
    CHECK(!saved.cancelled());
    saved = {};

    // Also verify a live root combined with many sequential ended tokens.
    quixote::CancelSource root;
    saved = root.token();
    for (int i = 0; i < kDepth; ++i) {
      detail::CancelSource step(root.token(), saved);
      saved = step.token();
      step.End();
    }
    CHECK(!saved.cancelled());
    saved = {};

    // Deep chain of un-ended tokens through both outer and extra_outer on a small stack.
    CancelToken live;
    for (int i = 0; i < kDepth; ++i) {
      detail::CancelSource step(live);
      live = step.token();
    }
    CHECK(!live.cancelled());
    live = {};

    detail::CancelSource base;
    CancelToken extra_chain = base.token();
    for (int i = 0; i < kDepth; ++i) {
      detail::CancelSource step(base.token(), extra_chain);
      extra_chain = step.token();
    }
    CHECK(!extra_chain.cancelled());
    Cancel(base);
    CHECK(extra_chain.cancelled());
    extra_chain = {};
  });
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
    RUN(ConcurrentEndAndOuterCancelNeverLoseCallbacks());
    RUN(AncestorAndDescendantParentsStayIndependent());
    RUN(LongChainedTokensDoNotOverflowStack());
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
