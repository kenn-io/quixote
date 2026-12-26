// SPDX-License-Identifier: MIT
// After its last rows a join frees its build side, which can take long and can run host code. Other contexts
// do not wait for it, and the next stage does so only if there may not be enough memory for both.
#include "array_fixture.h"
#include "check.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <semaphore>
#include <utility>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kLimit = 64 << 20;
const Schema kLeft{{{"k", Type::Int64, false, {}}}, {}};
const Schema kRight{{{"id", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};

// What the owner of the build side sees when the join gives it back.
using Freed = std::function<void(QueryState&, const OutputState&)>;

std::shared_ptr<OutputState> Channel(std::optional<Batch> batch = {}) {
  auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  channel->finished = batch.has_value();
  channel->batch = std::move(batch);
  return channel;
}

Batch BuildSide(std::function<void()> freed) {
  const auto ledger = std::make_shared<MemoryLedger>();
  const std::shared_ptr<std::vector<int64_t>> data(new std::vector<int64_t>{1, 2, 3, 10, 20, 30},
      [freed = std::move(freed)](std::vector<int64_t>* values) { delete values; freed(); });
  const auto bytes = std::as_bytes(std::span(*data));
  const std::vector<Column> columns{{Buffer::Import(ledger, data, bytes.first(24)), {}, 0},
                                    {Buffer::Import(ledger, data, bytes.last(24)), {}, 0}};
  return MakeBatch(std::make_shared<QueryBudget>(ledger, kLimit), kRight, 3, columns);
}

// Runs a join that finds two rows, while its query uses `used` other bytes of the limit. A context for which
// the join has ended calls `ended`, and comes back until it has ended for all. Throws the error of the query.
void Join(size_t contexts, uint64_t used, const Freed& freed, const std::function<void()>& ended = [] {}) {
  auto runtime = MakeTestRuntime({contexts, 1, 4 * kLimit});
  int calls = 0;
  std::vector<Cell> values;
  std::exception_ptr error;
  {
    Session session(runtime, kLimit);
    const auto table = [&](const Schema& schema) {
      return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, std::vector<std::vector<Cell>>(schema.fields.size()))}));
    };
    const auto plan = QueryAccess::Data(table(kLeft).Join(table(kRight), {"k"}, {"id"})).input->join;
    const auto output = Channel();
    std::atomic<QueryState*> running = nullptr;
    auto join = MakeJoinPipeline(plan, Channel(FixtureBatch(kLeft, {{3, 1, 7}})), Channel(BuildSide([&] {
      ++calls;
      freed(*running, *output);
    })), output, std::make_shared<std::atomic<bool>>(false), contexts, nullptr);
    std::once_flag begun;
    std::vector<std::atomic<bool>> through(contexts);
    std::atomic<size_t> left = contexts;
    bool heard = false;  // One wake said both that a batch is there and that the join has ended.
    std::shared_ptr<BudgetState> budget;
    const auto query = RuntimeAccess::Start(session, [&, join = std::move(join)](QueryState& state, size_t index) {
      std::call_once(begun, [&] {
        running = &state;
        budget = state.budget()->state();
        budget->Reserve(used);
      });
      const auto result = join(state, index);
      {
        std::lock_guard lock(output->mutex);
        if (output->batch && output->sink_wake.exchange(false) && output->finished) heard = true;
        while (const auto batch = output->TakeBatch())
          for (const auto& value : Values(Table::FromBatches(batch->schema(), {*batch}), 2)) values.push_back(value);
      }
      if (result != InvokeResult::Finished) return result == InvokeResult::Cancelled ? result : InvokeResult::Ready;
      ended();
      if (!through[index].exchange(true)) --left;
      return left ? InvokeResult::Ready : result;
    }, kLimit, [&] { output->Fail(); }, contexts);
    try { query->Wait(); }
    catch (...) { error = std::current_exception(); }
    budget->ReleaseWorking(used);
    CHECK((values == std::vector<Cell>{30, 10}));
    CHECK(error || (output->finished && (output->sink_wake || heard)));
  }
  CHECK(calls == 1);
  CHECK(runtime->stats().working_live_bytes == 0);
  if (error) std::rethrow_exception(error);
}

void TheNextStageBeginsIfThereIsMemoryForBoth() {
  struct Case { uint64_t used; bool early; };
  for (auto [used, early] : {Case{0, true}, Case{kLimit / 20, true}, Case{kLimit / 16, false}, Case{kLimit / 2, false}})
    Join(1, used, [early](QueryState&, const OutputState& output) {
      CHECK(output.finished == early);
      CHECK(output.sink_wake == early);
    });
}

// The join ends for the other context while this one still frees.
void NobodyWaitsForTheLock() {
  for (const auto used : {uint64_t{0}, kLimit / 2}) {
    std::counting_semaphore<> others(0);
    Join(2, used, [&](QueryState&, const OutputState&) { others.acquire(); }, [&] { others.release(); });
  }
}

void AnErrorMeanwhileLeavesNothingBehind() {
  const Freed cancel = [](QueryState& query, const OutputState&) { query.Cancel(); };
  const Freed fail = [](QueryState& query, const OutputState&) {
    query.Fail(std::make_exception_ptr(EngineError(ErrorCode::ResourceLimit, "another context failed")));
  };
  for (const auto used : {uint64_t{0}, kLimit / 2})
    for (const auto& [freed, expected] : {std::pair{&cancel, ErrorCode::Cancelled}, std::pair{&fail, ErrorCode::ResourceLimit}}) {
      std::optional<ErrorCode> code;
      try { Join(2, used, *freed); }
      catch (const EngineError& error) { code = error.code(); }
      CHECK(code == expected);
    }
}

// A join runs out of memory while it builds its table. Until the runtime has the error, other contexts still come. They
// must not go on with a table that is half built. This runs the steps of two contexts by itself, one after the other. So
// it can take one for the other context in exactly that moment.
void NobodyGoesOnWithAHalfBuiltTable() {
  const auto key = Type::Decimal128(30, 0);
  const Schema left{{{"k", key, false, {}}}, {}}, right{{{"id", key, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  std::vector<Cell> keys(20'000);
  for (size_t i = 0; i < keys.size(); ++i) keys[i] = i;
  const auto rows = FixtureBatch(right, {keys, keys}), probe = FixtureBatch(left, {{7}});
  const auto runtime = MakeTestRuntime({1, 1, 4 * kLimit});
  int failed = 0;
  for (uint64_t limit = 64 << 10; limit < (8 << 20); limit += limit / 8) {
    Session session(runtime, kLimit);
    const auto table = [&](const Schema& schema) {
      return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, std::vector<std::vector<Cell>>(schema.fields.size()))}));
    };
    const auto plan = QueryAccess::Data(table(left).Join(table(right), {"k"}, {"id"})).input->join;
    const auto output = Channel();
    const auto built = std::make_shared<std::atomic<bool>>(false);
    size_t context = 0;
    const auto query = RuntimeAccess::Start(session, [&, join = MakeJoinPipeline(plan, Channel(probe), Channel(rows), output, built, 2, nullptr)](
                                                         QueryState& state, size_t) {
      context = 1 - context;
      try { join(state, context); }
      catch (const EngineError&) {
        if (!*built) {
          ++failed;
          CHECK(join(state, 1 - context) == InvokeResult::Waiting);
        }
        throw;
      }
      std::lock_guard lock(output->mutex);
      while (output->TakeBatch()) {}
      return output->finished ? InvokeResult::Finished : InvokeResult::Ready;
    }, limit, [&] { output->Fail(); }, 1);
    try { query->Wait(); }
    catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
  }
  CHECK(failed > 0);
}
}

int main() {
  NobodyGoesOnWithAHalfBuiltTable();
  TheNextStageBeginsIfThereIsMemoryForBoth();
  NobodyWaitsForTheLock();
  AnErrorMeanwhileLeavesNothingBehind();
}
