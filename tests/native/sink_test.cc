// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "chosen_order.h"
#include "pipeline.h"
#include "query.h"
#include "sink.h"
#include "runtime_factory.h"
#include "quixote/aggregate_function.h"
#include "quixote/error.h"
#include <atomic>
#include <latch>
#include <span>
#include <thread>
#include <utility>

using namespace quixote;
using namespace quixote::detail;
using namespace std::chrono_literals;

struct Observed {
  std::latch entered{1}, release{1};
  std::atomic<int> cancelled{0};
  std::vector<Cell> values;
  bool fail = false;
  std::size_t column = 0;
};
// Controlled storage boundary: the real query/runtime must move its output to
// the I/O task, keep it charged to Q, and drain it before returning failure.
class ProbeSink : public QuerySink {
 public:
  explicit ProbeSink(Observed& result) : result_(result) {}
  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t index) override {
    CHECK(index == 0);
    InvokeResult result;
    {
      std::scoped_lock lock(mutex_, output.mutex);
      if (pending_) return InvokeResult::Waiting;
      if (output.batch) {
        pending_ = std::move(output.batch); output.batch.reset(); result = InvokeResult::Ready;
      } else if (output.finished) {
        finished_ = true; result = InvokeResult::Finished;
      } else return InvokeResult::Waiting;
    }
    query.Wake();
    return result;
  }
  InvokeResult Write(QueryState& query, std::size_t index) override {
    std::lock_guard lock(mutex_);
    if (!pending_) return finished_ ? InvokeResult::Finished : InvokeResult::Waiting;
    auto batch = std::move(*pending_); pending_.reset();
    query.StartIO(index, [this, batch = std::move(batch), &query] {
      result_.entered.count_down(); result_.release.wait();
      if (result_.fail) throw EngineError(ErrorCode::IO, "sink write failed");
      auto values = Values(Table::FromBatches(batch.schema(), {batch}), result_.column);
      result_.values.insert(result_.values.end(), values.begin(), values.end());
      query.Wake();
    });
    query.Wake();
    return InvokeResult::Waiting;
  }
  void RequestCancel() noexcept override { ++result_.cancelled; }
 private:
  Observed& result_;
  std::mutex mutex_;
  std::optional<Batch> pending_;
  bool finished_ = false;
};

struct ParallelObservation {
  std::latch entered{2}, release{1};
  std::atomic<bool> visited[2]{}, busy[2]{};
  std::thread::id workers[2];
};
class ParallelProbe : public ProbeSink {
 public:
  ParallelProbe(Observed& result, ParallelObservation& parallel) : ProbeSink(result), parallel_(parallel) {}
  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t index) override {
    CHECK(index < 2 && !parallel_.busy[index].exchange(true));
    struct Leave { std::atomic<bool>& busy; ~Leave() { busy = false; } } leave{parallel_.busy[index]};
    if (!parallel_.visited[index].exchange(true)) {
      parallel_.workers[index] = std::this_thread::get_id();
      parallel_.entered.count_down(); parallel_.release.wait();
    }
    return index ? InvokeResult::Finished : ProbeSink::Prepare(query, output, index);
  }
 private:
  ParallelObservation& parallel_;
};

void ParallelPreparation() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({2, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{5, {}, 9}})}));
  for (bool cancel : {false, true}) {
    Observed result; result.release.count_down();
    ParallelObservation parallel;
    auto operation = QueryAccess::StartSink(query,
        [&](const Schema&, std::shared_ptr<QueryBudget>, std::size_t preparations) {
          CHECK(preparations == 2);
          return std::make_shared<ParallelProbe>(result, parallel);
        }, 7, {.max_contexts=3});
    parallel.entered.wait();
    CHECK(parallel.workers[0] != parallel.workers[1]);
    CHECK(parallel.workers[0] != std::this_thread::get_id() && parallel.workers[1] != std::this_thread::get_id());
    if (cancel) { session.Cancel(); CHECK(!operation.WaitFor(0ms)); }
    parallel.release.count_down();
    bool failed = false;
    try { operation.Finish(); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Cancelled); failed = true; }
    CHECK(failed == cancel);
    if (!cancel) CHECK(result.values == (std::vector<Cell>{5, {}, 9}));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0 && runtime->stats().held_bytes == 0);
  }
}

// The last step of a query publishes its result: it renames a file, for example. Other work that began before can
// still fail or be cancelled then. With one I/O thread, a step that did not wait would run before that work.
class PublishingSink final : public QuerySink {
 public:
  enum class Other { Ends, Fails, IsCancelled };
  struct Result {
    std::latch other_began{1}, other_may_end{1};
    std::atomic<bool> other_ended{false}, published{false}, published_early{false};
  };
  PublishingSink(Other other, Result& result) : other_(other), result_(result) {}
  InvokeResult Prepare(QueryState& query, OutputState& output, std::size_t index) override {
    std::scoped_lock lock(mutex_, output.mutex);
    if (!index) {
      if (output.batch) output.batch.reset();
      else if (output.finished) input_ended_ = true;
      else return InvokeResult::Waiting;
      query.Wake();
      return input_ended_ ? InvokeResult::Finished : InvokeResult::Ready;
    }
    if (!asked_) return InvokeResult::Waiting;
    // This belongs to no context.
    query.StartHostCall([this] {
      result_.other_began.count_down();
      result_.other_may_end.wait();
      if (other_ == Other::Fails) throw EngineError(ErrorCode::IO, "other work failed");
      result_.other_ended = true;
    });
    return InvokeResult::Finished;
  }
  InvokeResult Write(QueryState& query, std::size_t index) override {
    std::lock_guard lock(mutex_);
    if (result_.published) return InvokeResult::Finished;
    if (!input_ended_) return InvokeResult::Waiting;
    CHECK(!asked_);  // not run again before the step is over
    query.StartPublish(index, [this, &query] {
      result_.published_early = !result_.other_ended;
      result_.published = true;
      query.Wake();
    });
    asked_ = true;
    query.Wake();
    return InvokeResult::Waiting;
  }
  void RequestCancel() noexcept override {}

 private:
  const Other other_;
  Result& result_;
  std::mutex mutex_;
  bool input_ended_ = false, asked_ = false;
};

void PublishesAfterAllOtherWork() {
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  using Other = PublishingSink::Other;
  for (const std::size_t workers : {2, 4}) {
    auto runtime = MakeTestRuntime({workers, 1, 4 << 20});
    Session session(runtime, 1 << 20);
    auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{5, {}, 9}})}));
    for (const auto other : {Other::Ends, Other::Fails, Other::IsCancelled}) {
      PublishingSink::Result result;
      auto operation = QueryAccess::StartSink(query, [&](const Schema&, std::shared_ptr<QueryBudget>, std::size_t) {
        return std::make_shared<PublishingSink>(other, result);
      }, 2);
      result.other_began.wait();
      if (other == Other::IsCancelled) session.Cancel();
      result.other_may_end.count_down();
      std::optional<ErrorCode> error;
      try { operation.Finish(); }
      catch (const EngineError& e) { error = e.code(); }
      CHECK(result.published == (other == Other::Ends) && !result.published_early);
      CHECK(error == (other == Other::Ends ? std::nullopt : std::optional(other == Other::Fails ? ErrorCode::IO : ErrorCode::Cancelled)));
    }
  }
}

// Gives its batch away. The last user of the batch releases the memory.
class OneBatch final : public BatchSource {
 public:
  explicit OneBatch(Batch batch) : schema_(batch.schema()), batch_(std::move(batch)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override { return std::exchange(batch_, std::nullopt); }
  void RequestCancel() noexcept override {}
 private:
  Schema schema_;
  std::optional<Batch> batch_;
};

void JoinReleasesBuildRowsOutsidePublication() {
  // A join with nothing left to compute after it hands its rows straight to the sink. At its end it
  // drops the build rows, and here their release cancels the session. The hook runs after the task,
  // so a lock held at the release would not show. This checks that the write ends as cancelled.
  const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
  for (const std::size_t workers : {1, 2}) {
    auto runtime = MakeTestRuntime({workers, 1, 4 << 20});
    Session session(runtime, 1 << 20);
    int64_t value = 5;
    std::atomic<int> releases{0};
    auto source = [&] {
      auto ledger = std::make_shared<MemoryLedger>();
      std::shared_ptr<int64_t> owner(&value, [&](int64_t*) { ++releases; session.Cancel(); });
      const Column column{Buffer::Import(ledger, owner, std::as_bytes(std::span(&value, 1)))};
      return std::make_shared<OneBatch>(
          MakeBatch(std::make_shared<QueryBudget>(ledger, 65536), schema, 1, std::span(&column, 1)));
    }();
    auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{5, 6}})}))
        .Join(session.FromSource(source), {"x"}, {"x"}, JoinType::Left);
    Observed result; result.release.count_down();
    auto operation = QueryAccess::StartSink(query, [&](const Schema&, std::shared_ptr<QueryBudget>, std::size_t) {
      return std::make_shared<ProbeSink>(result);
    }, 1);
    bool cancelled = false;
    try { operation.Finish(); }
    catch (const EngineError& e) { CHECK(e.code() == ErrorCode::Cancelled); cancelled = true; }
    CHECK(cancelled && releases == 1);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

const uint64_t kUsualRows = RowsPerContext();  // Before a test changes it.

// How many contexts a target gets to prepare rows, three for each twelve rows that the query gives at most.
void PreparationsForRows() {
  using Counts = AggregateStates<int64_t>;
  const AggregateFunction counting = Aggregate<int64_t>{
      .arguments = {Type::Int64}, .result = Type::Int64, .create = [](const AggregateRequest&) { return int64_t{0}; },
      .update = [](const Batch&, Counts states) { for (size_t i = 0; i < states.size(); ++i) ++states[i]; },
      .merge = [](Counts from, Counts into) { for (size_t i = 0; i < from.size(); ++i) into[i] += from[i]; },
      .finish = [](AggregateStates<const int64_t> states) {
        std::vector<Cell> counts;
        for (size_t i = 0; i < states.size(); ++i) counts.push_back(states[i]);
        return FixtureBatch(Schema{{{"n", Type::Int64, true, {}}}, {}}, {counts});
      }};
  const auto rows = Session(MakeTestRuntime({1, 1, 64 << 20}), 32 << 20).Sql("SELECT range AS c0 FROM range(120)").Collect();
  const auto [runtime, order] = ChosenOrder::Make({64, 1, uint64_t{4} << 30}, ChosenOrder::Calls::AreSteps);
  const auto usual = RowsPerContext().exchange(kUsualRows);
  Session session(runtime, uint64_t{2} << 30);
  session.RegisterTable("t", rows);
  session.RegisterAggregate("acme_count", counting);
  const auto preparations = [&](const std::string& sql) {
    std::size_t got = 0;
    auto operation = QueryAccess::StartSink(session.Sql(sql), [&](const Schema&, std::shared_ptr<QueryBudget>, std::size_t count) -> std::shared_ptr<QuerySink> {
      got = count;
      throw EngineError(ErrorCode::IO, "the test has seen enough");
    }, 3, {}, {.preparation_bytes = 1 << 20, .part_rows = 12, .parts = 3});
    order->RunAll();
    try { operation.Finish(); CHECK(false); } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); }
    return got;
  };
  CHECK(preparations("SELECT c0 FROM t") == 30);
  CHECK(preparations("SELECT c0 FROM t WHERE c0 < 0") == 30);
  CHECK(preparations("SELECT c0 FROM t LIMIT 20") == 6);
  CHECK(preparations("SELECT c0 FROM t LIMIT 0") == 3);
  CHECK(preparations("SELECT c0 FROM t LIMIT 120 OFFSET 100") == 6 && preparations("SELECT c0 FROM t LIMIT 120 OFFSET 500") == 3);
  const std::string twenty = "(SELECT c0 FROM t LIMIT 20)";
  CHECK(preparations("SELECT c0 FROM t UNION ALL " + twenty) == 36);
  for (const std::string all : {"", " ALL"}) {
    CHECK(preparations("SELECT c0 FROM t EXCEPT" + all + " " + twenty) == 30 && preparations(twenty + " EXCEPT" + all + " SELECT c0 FROM t") == 6);
    CHECK(preparations("SELECT c0 FROM t INTERSECT" + all + " " + twenty) == 6);
  }
  // Without keys, an aggregate gives one row also for none. So does one of the application.
  for (const std::string count : {"count", "acme_count"})
    CHECK(preparations("SELECT c0, n FROM t, (SELECT " + count + "(c0) AS n FROM t LIMIT 1) AS one") == 30 &&
          preparations("SELECT c0, n FROM t, (SELECT " + count + "(c0) AS n FROM (SELECT c0 FROM t LIMIT 0) AS none) AS one") == 30);
  const std::string unknown = "SELECT unnest([c0, c0]) AS c0 FROM t";
  CHECK(preparations(unknown) == 64 && preparations(unknown + " LIMIT 20") == 6);  // Nobody knows how many a list gives.
  // But one side is enough if no more than its rows can come.
  CHECK(preparations("SELECT c0 FROM t EXCEPT " + unknown) == 30 && preparations("SELECT c0 FROM t INTERSECT " + unknown) == 30 && preparations(unknown + " INTERSECT SELECT c0 FROM t") == 30);
  for (const std::string some : {"IN", "NOT IN"}) CHECK(preparations("SELECT c0 FROM t WHERE c0 " + some + " (" + unknown + ")") == 30);
  CHECK(preparations(unknown + " EXCEPT SELECT c0 FROM t") == 64 && preparations("SELECT c0 FROM t UNION ALL " + unknown) == 64);
  CHECK(preparations("SELECT t.c0 FROM t LEFT JOIN (" + unknown + ") AS u ON t.c0 = u.c0") == 64);
  RowsPerContext() = usual;
}

int main() {
  PreparationsForRows();
  ParallelPreparation();
  PublishesAfterAllOtherWork();
  JoinReleasesBuildRowsOutsidePublication();
  const Schema schema{{{"x", Type::Int64, true, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 1 << 20);
  auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, {}, 600, 3}})}))
      .Filter(Col("x").Less(Lit(int64_t{512}))).Select({Col("x").Add(Lit(int64_t{10})).Alias("value")});
  for (int mode = 0; mode < 3; ++mode) {
    Observed result; result.fail = mode == 2;
    auto operation = QueryAccess::StartSink(query, [&](const Schema& output, std::shared_ptr<QueryBudget>, std::size_t preparations) {
      CHECK(preparations == 1);
      CHECK(output.fields[0].name == "value");
      return std::make_shared<ProbeSink>(result);
    }, 1, {.max_contexts = 1});
    result.entered.wait();
    CHECK(runtime->stats().working_live_bytes > 0 && runtime->stats().held_bytes == 0);
    CHECK(!operation.WaitFor(0ms));
    CHECK(Values(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{9}})}))
        .Select({Col("x").Sum()}).Collect()) == (std::vector<Cell>{9}));
    if (mode == 1) { session.Cancel(); CHECK(!operation.WaitFor(0ms)); }
    result.release.count_down();
    bool failed = false;
    try { operation.Finish(); }
    catch (const EngineError& e) {
      CHECK(e.code() == (mode == 1 ? ErrorCode::Cancelled : ErrorCode::IO)); failed = true;
    }
    CHECK(failed == (mode != 0));
    CHECK(result.cancelled == (mode != 0 ? 1 : 0));
    if (mode != 2) CHECK(result.values == (std::vector<Cell>{11, 13}));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  Observed grouped; grouped.release.count_down(); grouped.column = 1;
  auto operation = QueryAccess::StartSink(query.GroupBy({Lit(true).Alias("key")}, {CountRows()}),
      [&](const Schema& schema, std::shared_ptr<QueryBudget>, std::size_t preparations) {
        CHECK(preparations == 1);
        CHECK(schema.fields.size() == 2);
        return std::make_shared<ProbeSink>(grouped);
      }, 1);
  operation.Finish();
  CHECK(grouped.values == (std::vector<Cell>{2}));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().held_bytes == 0);
}
