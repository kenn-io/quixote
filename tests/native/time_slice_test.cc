// SPDX-License-Identifier: MIT
// A context whose thread others wait for goes on for a slice of time. The tests move the clock by hand. It stands
// still otherwise, so whatever ends then does not end because time goes by.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <atomic>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kSlice = 1000, kNew = 100;
const Schema kSchema{{{"x", Type::Int64, false, {}}}, {}};
std::atomic<int64_t> now{0};

// One worker, so the steps have an order.
struct Fixture {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({1, 1, 1 << 20});
  Session session{runtime, 1 << 20};
  std::string steps;  // the name of the context that ran, for each step

  using Step = std::function<InvokeResult(QueryState&, int)>;
  // Starts a query with a context for each letter of `names`. A context takes `count` steps. `step` gets the
  // number of the step, and what it returns ends the step.
  std::shared_ptr<QueryState> Start(std::string names, int count, Step step = {}) {
    const auto contexts = names.size();
    return RuntimeAccess::Start(session, [this, names = std::move(names), count, step = std::move(step), n = 0](
        QueryState& query, size_t index) mutable {
      steps += names[index];
      const auto result = step ? step(query, n) : InvokeResult::Ready;
      if (++n == count && result == InvokeResult::Ready) return InvokeResult::Finished;
      return result;
    }, 1 << 10, {}, contexts);
  }
};

void AContextGoesOnUntilItsSliceEnds() {
  Fixture test;
  // The slice begins with the first look, after the first step. The fourth look after it ends the slice.
  const auto query = test.Start("ab", 8, [](QueryState&, int) {
    now += kSlice / 4;
    return InvokeResult::Ready;
  });
  query->Wait();
  CHECK(test.steps == "aaaaabbbbbaaabbb");
}

void WithoutTimeAContextGoesOnToItsEnd() {
  Fixture test;
  test.Start("abc", 5)->Wait();
  CHECK(test.steps == "aaaaabbbbbccccc");
}

void AQueryWithoutAThreadWaitsLess() {
  for (const int64_t passed : {kNew - 1, kNew}) {
    Fixture test;
    std::shared_ptr<QueryState> late;
    const auto query = test.Start("ab", 4, [&](QueryState&, int) {
      // The first look is behind the first step. `late` comes in the second one.
      if (test.steps.size() == 2) {
        late = test.Start("x", 1);
        now += passed;
      }
      return InvokeResult::Ready;
    });
    query->Wait();
    late->Wait();
    CHECK(test.steps == (passed < kNew ? "aaaaxbbbb" : "aaxbbbbaa"));
  }
}

void AContextThatWaitsGivesItsThreadAway() {
  Fixture test;
  // `a` waits after its second step for the first step of `b`, which goes on when it has woken `a`.
  test.Start("ab", 3, [&](QueryState& query, int step) {
    if (test.steps == "aab") query.Wake();
    return test.steps == "aa" ? InvokeResult::Waiting : InvokeResult::Ready;
  })->Wait();
  CHECK(test.steps == "aabbba");
}

void ACancelledContextTakesNoFurtherStep() {
  Fixture test;
  const auto query = test.Start("ab", 5, [&](QueryState& query, int step) {
    if (step == 1) query.Cancel();
    return InvokeResult::Ready;
  });
  std::optional<ErrorCode> code;
  try { query->Wait(); }
  catch (const EngineError& error) { code = error.code(); }
  CHECK(code == ErrorCode::Cancelled && test.steps == "aa");
}

// The clock stands still, so the other query never gives the only thread away because of time.
void AStreamEndsBesideAQueryThatKeepsTheThread() {
  auto runtime = MakeTestRuntime({1, 1, 8 << 20});
  Session session(runtime, 2 << 20);
  std::vector<Batch> batches;
  for (int64_t i = 0; i < 20; ++i) batches.push_back(FixtureBatch(kSchema, {{i, i + 100}}));
  const auto other = RuntimeAccess::Start(session, [n = 0](QueryState&, size_t) mutable {
    return ++n == 1000 ? InvokeResult::Finished : InvokeResult::Ready;
  }, 1 << 10, {}, 3);
  auto stream = session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(kSchema, batches)))
                    .Select({Col("x").Add(Lit(int64_t{1})).Alias("x")}).Stream();
  int64_t rows = 0, sum = 0;
  while (const auto batch = stream.Next())
    for (const auto value : Values(Table::FromBatches(kSchema, {*batch}))) ++rows, sum += *value;
  other->Wait();
  CHECK(rows == 40 && sum == 2 * 190 + 20 * 100 + 40);
}

// The groups do not fit. A context that finds no room has to wait until the others have written theirs out.
void ContextsMakeRoomForEachOther() {
  const auto directory = MakeTestDirectory("quixote-time-slice");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory});
  Session session(runtime, 64 << 20);
  std::vector<Batch> batches;
  for (int64_t i = 0; i < 40; ++i) {
    std::vector<Cell> rows;
    for (int64_t r = 0; r < 4096; ++r) rows.push_back(i * 4096 + r);
    batches.push_back(FixtureBatch(kSchema, {rows}));
  }
  const auto result = session.FromSource(std::make_shared<BatchesSource>(Table::FromBatches(kSchema, batches)))
                          .GroupBy({Col("x")}, {CountRows()}).Collect({.memory_limit = 3 << 20, .max_contexts = 4});
  CHECK(result.num_rows() == 40 * 4096);
  CHECK(runtime->stats().total_spilled_bytes > 0);
}

// Two workers and many more queries, each of them with more contexts than workers.
void EveryQueryEnds(int64_t for_each_step) {
  auto runtime = MakeTestRuntime({2, 1, 1 << 20});
  Session session(runtime, 1 << 20);
  std::vector<std::shared_ptr<QueryState>> queries;
  std::atomic<int> steps = 0;
  for (int i = 0; i < 64; ++i)
    queries.push_back(RuntimeAccess::Start(session, [&, n = 0](QueryState& query, size_t) mutable {
      now += for_each_step;
      ++steps;
      (void)query.ShouldYield();
      return ++n == 10 ? InvokeResult::Finished : InvokeResult::Ready;
    }, 1 << 10, {}, 3));
  for (const auto& query : queries) query->Wait();
  CHECK(steps == 64 * 3 * 10);
}
}

int main() {
  auto& slices = TimeSliceSettings();
  slices.length = kSlice;
  slices.length_for_new = kNew;
  slices.now = [] { return now.load(); };
  AContextGoesOnUntilItsSliceEnds();
  WithoutTimeAContextGoesOnToItsEnd();
  AQueryWithoutAThreadWaitsLess();
  AContextThatWaitsGivesItsThreadAway();
  ACancelledContextTakesNoFurtherStep();
  AStreamEndsBesideAQueryThatKeepsTheThread();
  ContextsMakeRoomForEachOther();
  for (const int64_t step : {int64_t{0}, kNew / 2, kSlice}) EveryQueryEnds(step);
}
