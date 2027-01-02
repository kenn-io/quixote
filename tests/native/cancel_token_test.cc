// SPDX-License-Identifier: MIT
// CancelToken and CancelCallback, which tell host code that nobody needs its answer any more.
#include <atomic>
#include <deque>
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

// Calls each of `steps` with every round from 0 on, each on a thread of its own, and lets all of them begin a round at the same moment. The threads stay
// for all rounds and look for each other without sleeping. To start new ones for each round, or to wake them, takes most of the time on a full machine.
void Together(int rounds, const std::vector<std::function<void(int)>>& steps) {
  std::vector<std::atomic<int>> begun(steps.size());
  std::vector<std::jthread> threads;
  for (size_t t = 0; t < steps.size(); ++t)
    threads.emplace_back([&, t] {
      for (int round = 0; round < rounds; ++round) {
        begun[t].store(round + 1, std::memory_order_release);
        for (const auto& other : begun)
          for (int looks = 0; other.load(std::memory_order_acquire) <= round; ++looks)
            if (looks > 10'000) std::this_thread::yield();  // It has no processor now.
        steps[t](round);
      }
    });
}

// What one thread sees of a token while others end and cancel it.
struct Seen {
  bool cancelled = false, disappeared = false;
  void Look(const CancelToken& token) {
    if (token.cancelled()) cancelled = true;
    else if (cancelled) disappeared = true;
  }
  void Check(const CancelToken& token, int calls) const {
    const bool final_cancelled = token.cancelled();
    CHECK(!disappeared);
    if (cancelled) CHECK(final_cancelled);
    CHECK(calls == (final_cancelled ? 1 : 0));
  }
};

// Concurrent outer Cancel() and child End() must never lose a callback, let observed cancellation
// disappear, or disagree with the final state.
void ConcurrentEndAndOuterCancelNeverLoseCallbacks() {
  struct Pair {
    explicit Pair(bool two_parents)
        : cancels(two_parents ? extra : outer),
          child(two_parents ? detail::CancelSource(outer.token(), extra.token()) : detail::CancelSource(outer.token())) {}
    quixote::CancelSource outer, extra;
    quixote::CancelSource& cancels;
    detail::CancelSource child;
    const CancelToken token = child.token();
    std::atomic<int> calls{0}, running{2};
    const CancelCallback held = token.OnCancel([this] { ++calls; });
    Seen seen;
  };
  std::deque<Pair> pairs;
  for (int round = 0; round < 1000; ++round) pairs.emplace_back((round & 1) != 0);
  Together(static_cast<int>(pairs.size()), {
      [&](int round) { pairs[round].cancels.Cancel(), --pairs[round].running; },
      [&](int round) { pairs[round].child.End(), --pairs[round].running; },
      [&](int round) { while (pairs[round].running) pairs[round].seen.Look(pairs[round].token); }});
  for (const auto& pair : pairs) pair.seen.Check(pair.token, pair.calls);

  // Multi-level chain: ending an intermediate token concurrently with root cancellation keeps
  // observations on both intermediate and leaf tokens monotonic and consistent with callbacks.
  struct Chain {
    quixote::CancelSource root;
    detail::CancelSource mid{root.token()}, leaf{mid.token()};
    const CancelToken mid_token = mid.token(), leaf_token = leaf.token();
    std::atomic<int> mid_calls{0}, leaf_calls{0}, running{3};
    const CancelCallback hold_mid = mid_token.OnCancel([this] { ++mid_calls; }), hold_leaf = leaf_token.OnCancel([this] { ++leaf_calls; });
    Seen mid_seen, leaf_seen;
  };
  std::deque<Chain> chains(500);
  Together(static_cast<int>(chains.size()), {
      [&](int round) { chains[round].root.Cancel(), --chains[round].running; },
      [&](int round) { chains[round].mid.End(), --chains[round].running; },
      [&](int round) { chains[round].leaf.End(), --chains[round].running; },
      [&](int round) {
        auto& chain = chains[round];
        while (chain.running) chain.mid_seen.Look(chain.mid_token), chain.leaf_seen.Look(chain.leaf_token);
      }});
  for (const auto& chain : chains) chain.mid_seen.Check(chain.mid_token, chain.mid_calls), chain.leaf_seen.Check(chain.leaf_token, chain.leaf_calls);
}

// Keeping both direct parents ensures a child still sees an ancestor's cancellation when a
// descendant parent finishes normally first and notification is delayed.
void AncestorAndDescendantParentsStayIndependent() {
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
