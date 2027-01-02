// SPDX-License-Identifier: MIT
// After its last rows a join frees its build side, which can take long. Other contexts do not wait for it, and the
// next stage does so only if there may not be enough memory for both. Rows of the application take no memory of the
// query, and their release function can wait for what the query does next. So these always go last.
#include "array_fixture.h"
#include "check.h"
#include "end_if_stuck.h"
#include "join.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "shared_subplan.h"
#include "test_platform.h"
#include <array>
#include <atomic>
#include <cstring>
#include <filesystem>
#include <functional>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <numeric>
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

// Whose memory the rows of the build side are in. With both, the keys are the application's.
enum class Rows { Query, Application, Both };
constexpr Rows kRows[] = {Rows::Query, Rows::Application, Rows::Both};
// What an owner of the build side sees when the join gives it back.
using Freed = std::function<void(Rows, QueryState&, const OutputState&)>;

std::shared_ptr<OutputState> Channel(std::optional<Batch> batch = {}) {
  auto channel = std::make_shared<OutputState>();
  channel->internal_sink = true;
  channel->finished = batch.has_value();
  channel->batch = std::move(batch);
  return channel;
}

// Memory that says when the query gives it back.
class WatchedMemory final : public std::pmr::memory_resource {
 public:
  explicit WatchedMemory(std::function<void()> freed) : freed_(std::move(freed)) {}

 private:
  void* do_allocate(size_t bytes, size_t alignment) override {
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* data, size_t bytes, size_t alignment) override {
    std::pmr::new_delete_resource()->deallocate(data, bytes, alignment);
    freed_();
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  const std::function<void()> freed_;
};

Batch BuildSide(Rows rows, const std::shared_ptr<QueryBudget>& budget, const std::function<void(Rows)>& freed) {
  const std::vector<int64_t> keys{1, 2, 3}, values{10, 20, 30};
  const auto ledger = std::make_shared<MemoryLedger>();
  const auto column = [&](const std::vector<int64_t>& numbers, Rows owner) {
    const auto bytes = std::as_bytes(std::span(numbers));
    const auto told = [freed, owner] { freed(owner); };
    if (owner == Rows::Query) {
      auto copy = MutableBuffer::Allocate(budget, bytes.size(), 64, std::make_shared<WatchedMemory>(told));
      std::memcpy(copy.data(), bytes.data(), bytes.size());
      return Column(std::move(copy).Freeze());
    }
    const std::shared_ptr<std::vector<int64_t>> owned(new std::vector<int64_t>(numbers),
        [told](std::vector<int64_t>* data) { delete data; told(); });
    return Column(Buffer::Import(ledger, owned, std::as_bytes(std::span(*owned))));
  };
  const std::vector<Column> columns{column(keys, rows == Rows::Query ? Rows::Query : Rows::Application),
                                    column(values, rows == Rows::Application ? Rows::Application : Rows::Query)};
  return MakeBatch(rows == Rows::Application ? std::make_shared<QueryBudget>(ledger, kLimit) : budget, kRight, 3, columns);
}

// Runs a join that finds two rows, while its query uses `used` other bytes of the limit. A context for which
// the join has ended calls `ended`, and comes back until it has ended for all. Throws the error of the query.
void Join(Rows rows, size_t contexts, uint64_t used, const Freed& freed, const std::function<void()>& ended = [] {}) {
  auto runtime = MakeTestRuntime({contexts, 1, 4 * kLimit});
  std::atomic<int> calls = 0;
  std::vector<Cell> values;
  std::exception_ptr error;
  {
    Session session(runtime, kLimit);
    const auto table = [&](const Schema& schema) {
      return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, std::vector<std::vector<Cell>>(schema.fields.size()))}));
    };
    const auto plan = QueryAccess::Data(table(kLeft).Join(table(kRight), {"k"}, {"id"})).input->join;
    const auto right = Channel(), output = Channel();
    auto join = MakeJoinPipeline(plan, Channel(FixtureBatch(kLeft, {{3, 1, 7}})), right, output,
                                 std::make_shared<std::atomic<bool>>(false), contexts, nullptr);
    std::once_flag begun;
    std::vector<std::atomic<bool>> through(contexts);
    std::atomic<size_t> left = contexts;
    bool heard = false;  // One wake said both that a batch is there and that the join has ended.
    std::shared_ptr<BudgetState> budget;
    const auto query = RuntimeAccess::Start(session, [&, join = std::move(join)](QueryState& state, size_t index) {
      std::call_once(begun, [&] {
        budget = state.budget()->state();
        budget->Reserve(used);
        std::lock_guard lock(right->mutex);
        right->batch = BuildSide(rows, state.budget(), [&](Rows owner) {
          ++calls;
          freed(owner, state, *output);
        });
        right->finished = true;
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
  CHECK(calls == 2);  // Once for each column.
  CHECK(runtime->stats().working_live_bytes == 0);
  if (error) std::rethrow_exception(error);
}

void TheNextStageBeginsIfThereIsMemoryForBoth() {
  struct Case { uint64_t used; bool early; };
  for (auto [used, early] : {Case{0, true}, Case{kLimit / 20, true}, Case{kLimit / 16, false}, Case{kLimit / 2, false}})
    for (const auto rows : kRows)
      Join(rows, 1, used, [early](Rows owner, QueryState&, const OutputState& output) {
        CHECK(output.finished == (early || owner == Rows::Application));
        CHECK(output.sink_wake == (early || owner == Rows::Application));
      });
}

// The join ends for the other context while this one still frees.
void NobodyWaitsForTheLock() {
  for (const auto rows : kRows)
    for (const auto used : {uint64_t{0}, kLimit / 2}) {
      std::counting_semaphore<> others(0);
      Join(rows, 2, used, [&](Rows, QueryState&, const OutputState&) { others.acquire(); }, [&] { others.release(); });
    }
}

void AnErrorMeanwhileLeavesNothingBehind() {
  const Freed cancel = [](Rows, QueryState& query, const OutputState&) { query.Cancel(); };
  const Freed fail = [](Rows, QueryState& query, const OutputState&) {
    query.Fail(std::make_exception_ptr(EngineError(ErrorCode::ResourceLimit, "another context failed")));
  };
  for (const auto rows : kRows)
    for (const auto used : {uint64_t{0}, kLimit / 2})
      for (const auto& [freed, expected] : {std::pair{&cancel, ErrorCode::Cancelled}, std::pair{&fail, ErrorCode::ResourceLimit}}) {
        std::optional<ErrorCode> code;
        try { Join(rows, 2, used, *freed); }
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

// The query ends right before a step of a join that is on disk, once before each step. A step that takes in rows stops
// then where it is, and nobody may go on with what it leaves behind: keys that lie outside the range that the join knows.
// With them it wrote before the beginning of its table, here so far before it that it always failed. That takes one key in
// all rows, so that the table has a slot for each key of the range, and no NULLs.
void NobodyGoesOnWithAHalfBuiltTableFromDisk() {
  const auto directory = MakeTestDirectory("quixote-join-end");
  constexpr int64_t key = int64_t{1} << 40, rows = 500, batches = 16;
  for (int last = 0;; ++last) {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory});
    Session session(runtime, 256 << 10);
    const auto table = [&](const Schema& schema) {
      return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, std::vector<std::vector<Cell>>(schema.fields.size()))}));
    };
    const auto plan = QueryAccess::Data(table(kLeft).Join(table(kRight), {"k"}, {"id"})).input->join;
    const auto right = Channel(), output = Channel();
    int64_t unread = batches;
    int step = 0;
    const auto query = RuntimeAccess::Start(session, [&, join = MakeJoinPipeline(plan, Channel(FixtureBatch(kLeft, {{key + 1}})), right, output,
                                                                                std::make_shared<std::atomic<bool>>(false), 1, nullptr)](
                                                         QueryState& state, size_t index) {
      if (std::lock_guard lock(right->mutex); !right->batch) {
        if (unread-- > 0) {
          const std::vector<int64_t> keys(rows, key);
          const Column column(Buffer::Copy(state.budget(), std::as_bytes(std::span(keys))));
          right->PushBatch(MakeBatch(state.budget(), kRight, rows, std::array{column, column}));
        } else {
          right->finished = true;
        }
      }
      const bool ends = step++ == last;
      if (ends) state.Cancel();
      join(state, index);
      if (ends) return InvokeResult::Cancelled;
      std::lock_guard lock(output->mutex);
      while (output->TakeBatch()) {}
      if (output->finished) return InvokeResult::Finished;
      // It may wait for a read or a write, which wakes this context.
      return state.HasOutstandingIO(index) ? InvokeResult::Waiting : InvokeResult::Ready;
    }, {}, [&] { output->Fail(); }, 1);
    bool cancelled = false;
    try { query->Wait(); }
    catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; CHECK(cancelled); }
    CHECK(runtime->stats().active_reserved_bytes == 0);
    if (!cancelled) {
      CHECK(runtime->stats().total_spilled_bytes > 0);
      break;
    }
  }
  std::filesystem::remove(directory);
}

// Who keeps the memory of the build rows: only the join, the join more than once, or somebody else as well.
enum class Kept { Once, Twice, Elsewhere };

// The most that a join with these rows says it holds while it has output. The next stage leaves that out of account when
// it asks whether memory is short. So the join must not say it before its build side is complete, nor when it has freed it.
constexpr size_t kHeldRows = 20'000;
uint64_t MostHeld(JoinType type, Kept kept) {
  const Schema wide{{{"a", Type::Int64, false, {}}, {"b", Type::Int64, false, {}}, {"c", Type::Int64, false, {}}}, {}};
  std::vector<int64_t> numbers(kHeldRows);
  std::iota(numbers.begin(), numbers.end(), 0);
  std::vector<Cell> probe(kHeldRows);
  for (size_t i = 0; i < kHeldRows; ++i) probe[i] = i;
  const auto runtime = MakeTestRuntime({1, 1, 4 * kLimit});
  Session session(runtime, kLimit);
  const auto table = [&](const Schema& schema) {
    return session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, std::vector<std::vector<Cell>>(schema.fields.size()))}));
  };
  // With three keys, a semi join keeps them and not the rows.
  const auto plan = QueryAccess::Data(table(kLeft).Join(table(wide), {"k", "k", "k"}, {"a", "b", "c"}, type)).input->join;
  const auto right = Channel(), output = Channel();
  const auto built = std::make_shared<std::atomic<bool>>(false);
  uint64_t most = 0, last = UINT64_MAX;
  std::optional<Batch> elsewhere;
  const auto query = RuntimeAccess::Start(session, [&, join = MakeJoinPipeline(plan, Channel(FixtureBatch(kLeft, {probe})), right, output, built, 1, nullptr)](
                                                       QueryState& state, size_t index) {
    if (!right->finished) {
      const auto copy = [&] { return Column(Buffer::Copy(state.budget(), std::as_bytes(std::span(numbers)))); };
      const auto column = copy();
      const auto batch = kept == Kept::Twice ? MakeBatch(state.budget(), wide, kHeldRows, std::array{column, column, column})
                                             : MakeBatch(state.budget(), wide, kHeldRows, std::array{copy(), copy(), copy()});
      if (kept == Kept::Elsewhere) elsewhere = batch;
      std::lock_guard lock(right->mutex);
      right->PushBatch(batch);
      right->finished = true;
      right->Notify();
      return InvokeResult::Ready;
    }
    if (!*built) CHECK(output->Held() == 0);
    join(state, index);
    std::lock_guard lock(output->mutex);
    if (output->batch) most = std::max(most, output->Held());
    while (output->TakeBatch()) {}
    if (!output->finished) return InvokeResult::Ready;
    last = output->Held();
    elsewhere.reset();
    return InvokeResult::Finished;
  }, {}, [&] { output->Fail(); }, 1);
  query->Wait();
  CHECK(last < most / 10);
  return most;
}

// If two joins read the same result of a WITH, each would say that it holds that memory. The next stage would add it up and
// not see that memory is short. So a join says only what nobody else keeps.
void SaysWhatOnlyItHolds() {
  for (const auto type : {JoinType::Inner, JoinType::LeftSemi}) {
    const auto once = MostHeld(type, Kept::Once);
    for (const auto kept : {Kept::Twice, Kept::Elsewhere})
      CHECK(once == MostHeld(type, kept) + 3 * kHeldRows * sizeof(int64_t));
  }
}

// A grouping over a join of two groupings, and a stage between them that holds nothing.
void AddsUpAllStages() {
  const auto runtime = MakeTestRuntime({1, 1, 4 * kLimit});
  Session session(runtime, kLimit);
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t) {
    const auto stage = [&](uint64_t bytes, std::shared_ptr<OutputState> left = {}, std::shared_ptr<OutputState> right = {}) {
      auto output = Channel();
      output->below = {left, right};
      if (bytes) output->Hold(std::make_shared<BudgetResource>(state.budget()), bytes);
      return output;
    };
    const auto left = stage(1), right = stage(20), join = stage(300, left, right), between = stage(0, join), last = stage(4000, between);
    CHECK(last->Held() == 4321 && between->Held() == 321 && right->Held() == 20);
    join->ReleaseBatches();
    CHECK(last->Held() == 4021);
    // A plan can have any number of stages. One that reads itself stands for a plan without an end.
    const auto endless = stage(1);
    endless->below = {endless, endless};
    CHECK(endless->Held() >= 1);
    return InvokeResult::Finished;
  }, {}, {}, 1);
  query->Wait();
}
}

int main() {
  const EndIfStuck watch(std::chrono::seconds(30));
  SaysWhatOnlyItHolds();
  AddsUpAllStages();
  NobodyGoesOnWithAHalfBuiltTable();
  NobodyGoesOnWithAHalfBuiltTableFromDisk();
  TheNextStageBeginsIfThereIsMemoryForBoth();
  NobodyWaitsForTheLock();
  AnErrorMeanwhileLeavesNothingBehind();
}
