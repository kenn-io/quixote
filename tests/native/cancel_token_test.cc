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
