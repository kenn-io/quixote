// SPDX-License-Identifier: MIT
// Hundreds of queries can wait for memory while a few run. Who waits must begin as soon as there is enough, whatever has freed it, and in
// the same order as always: the oldest first, and each that fits. And the steps of those that run must not pay for those that wait.
#include <algorithm>
#include <chrono>
#include <iostream>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "quixote/cancel_token.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

namespace {
constexpr uint64_t kMiB = 1 << 20, kAll = 256 * kMiB;

// The test runs the steps, so after Settle() nobody can go on.
struct World {
  World() {
    std::tie(runtime, order) = ChosenOrder::Make({2, 1, kAll});
    session.emplace(runtime, kAll);
  }
  void Settle() { order->RunAll(); }
  uint64_t Looks() const { return RuntimeAccess::LooksAtWaiting(RuntimeAccess::Bind(*session)); }
  std::shared_ptr<Runtime> runtime;
  ChosenOrder* order = nullptr;
  std::optional<Session> session;
};

// A query that takes `bytes` and does nothing until it is told to. It can leave a result, which counts as the caller's.
class Waiter {
 public:
  // A `usual` one is like those whose limit nobody has set: it could get more.
  Waiter(World& world, uint64_t bytes, bool usual = false) : bytes(bytes), world_(world), query_(RuntimeAccess::Start(RuntimeAccess::Bind(*world.session), [this](QueryState& query, size_t) {
    has_begun_ = true;
    ++steps_;
    if (result_ && !kept.size()) query.Export(kept = MutableBuffer::Allocate(query.budget(), result_).Freeze());
    return ends_ ? InvokeResult::Finished : InvokeResult::Waiting;
  }, bytes, {}, 1, {}, false, {}, SIZE_MAX, nullptr, usual ? bytes + 1 : 0, false, {}, true, source_.token())) {}
  ~Waiter() { End(); }
  Waiter(const Waiter&) = delete;
  bool HasBegun() const { return has_begun_; }
  bool HasFailed() const { return !ends_ && query_->WaitFor(0ms); }
  size_t steps() const { return steps_; }
  void Step() {
    query_->Wake();
    world_.Settle();
  }
  void End(uint64_t result = 0, bool by_token = false) {
    if (std::exchange(ends_, true)) return;
    result_ = result;
    if (by_token) source_.Cancel();
    else has_begun_ ? query_->Wake() : query_->Cancel();
    world_.Settle();
    try { query_->Wait(); } catch (const EngineError&) {}
  }
  const uint64_t bytes;
  Buffer kept;

 private:
  World& world_;
  bool has_begun_ = false, ends_ = false;
  size_t steps_ = 0;
  uint64_t result_ = 0;
  quixote::CancelSource source_;
  std::shared_ptr<QueryState> query_;
};

// After each event exactly those have begun that a simple model says. Results that are kept count as well, and a query that could not
// begin even if it were alone with them fails.
void BeginInTheOldOrder(uint32_t seed) {
  World world;
  std::mt19937 random(seed);
  struct One { std::unique_ptr<Waiter> query; bool runs = false; };
  std::vector<One> all;
  std::vector<std::pair<Buffer, uint64_t>> kept;
  for (int step = 0; step < 300; ++step) {
    const auto place = all.empty() ? 0 : random() % all.size();
    if (all.empty() || (all.size() < 40 && random() % 2)) {
      // Sizes that fill the memory exactly are the hard ones.
      const uint64_t bytes = random() % 3 ? kAll / 8 * (1 + random() % 8) : kMiB * (1 + random() % 256);
      all.push_back({std::make_unique<Waiter>(world, bytes)});
      world.Settle();
    } else if (!kept.empty() && random() % 3 == 0) {
      kept.erase(kept.begin() + static_cast<std::ptrdiff_t>(random() % kept.size()));
      world.Settle();
    } else {
      auto one = std::move(all[place]);
      all.erase(all.begin() + static_cast<std::ptrdiff_t>(place));
      const uint64_t result = one.runs && random() % 4 == 0 ? std::min(one.query->bytes, kMiB * (1 + random() % 16)) : 0;
      one.query->End(result, random() % 2 && !result);
      if (one.query->kept.size()) kept.emplace_back(std::move(one.query->kept), result);
    }
    uint64_t held = 0, reserved = 0;
    for (const auto& [buffer, bytes] : kept) held += bytes;
    std::erase_if(all, [&](const One& one) {
      const bool fails = !one.runs && one.query->bytes > kAll - held;
      if (fails && !one.query->HasFailed()) throw std::runtime_error("seed " + std::to_string(seed) + ", step " + std::to_string(step) + ": a query waits that can never begin");
      return fails;
    });
    for (const auto& one : all) reserved += one.runs ? one.query->bytes : 0;
    for (auto& one : all)
      if (!one.runs && held + reserved + one.query->bytes <= kAll) one.runs = true, reserved += one.query->bytes;
    for (const auto& one : all)
      if (one.query->HasBegun() != one.runs)
        throw std::runtime_error("seed " + std::to_string(seed) + ", step " + std::to_string(step) + ": a query of " + std::to_string(one.query->bytes / kMiB) + " MiB " + (one.runs ? "waits" : "has begun"));
  }
}

// Steps of a query that runs look at nobody. A new query costs one look at itself at most, and an end one at each that can begin then.
// Those with the usual limit do not wait for memory alone, since a quarter of it is free, but to leave some. See RuntimeState::LeavesLocked.
void StepsDoNotPayForThoseThatWait(bool usual) {
  World world;
  const size_t at_once = usual ? 3 : 4;
  std::vector<std::unique_ptr<Waiter>> all;
  for (size_t i = 0; i < at_once; ++i) all.push_back(std::make_unique<Waiter>(world, kAll / 4, usual));
  world.Settle();
  auto before = world.Looks();
  for (int i = 0; i < 200; ++i) all.push_back(std::make_unique<Waiter>(world, kAll / 4, usual));
  world.Settle();
  CHECK(!all[at_once]->HasBegun() && world.Looks() <= before + 200);
  before = world.Looks();
  for (int i = 0; i < 100; ++i) all.front()->Step();
  CHECK(all.front()->steps() > 100 && world.Looks() == before);
  for (size_t i = 0; i < 50; ++i) {
    all[i]->End();
    CHECK(all[i + at_once]->HasBegun());
  }
  CHECK(!all[50 + at_once]->HasBegun() && world.Looks() <= before + 100);
  // The last ones go first, so that none of them begins.
  while (!all.empty()) all.pop_back();
}

// The application drops a result, on its own thread and without any query. Or something beside the queries gives its memory back.
void MemoryFromOutsideCounts() {
  World world;
  Waiter large(world, kAll);
  world.Settle();
  large.End(8 * kMiB);
  CHECK(large.kept.size());
  Waiter running(world, kAll - 16 * kMiB), waits(world, 16 * kMiB);
  world.Settle();
  CHECK(running.HasBegun() && !waits.HasBegun());
  large.kept = {};
  world.Settle();
  CHECK(waits.HasBegun());
  running.End();
  waits.End();
  const auto ledger = RuntimeAccess::Ledger(RuntimeAccess::Bind(*world.session));
  auto outside = ledger->observer.lock()->TryReserve(kAll / 2);
  CHECK(outside);
  Waiter half(world, kAll / 2 + kMiB);
  world.Settle();
  CHECK(!half.HasBegun() && !ledger->observer.lock()->TryReserve(1));  // Nobody outside passes one that waits.
  outside->Close();
  outside.reset();
  ledger->NotifyRelease();
  world.Settle();
  CHECK(half.HasBegun());
}
}  // namespace

int main() {
  try {
    for (uint32_t seed = 0; seed < 60; ++seed) BeginInTheOldOrder(seed);
    RUN(StepsDoNotPayForThoseThatWait(false));
    RUN(StepsDoNotPayForThoseThatWait(true));
    RUN(MemoryFromOutsideCounts());
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
