// SPDX-License-Identifier: MIT
#include "runtime_factory.h"
#include <atomic>
#include <iostream>
#include <future>
#include <latch>
#include <thread>
#include <utility>
#include "array_fixture.h"
#include "controlled_source.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "query.h"

using namespace quixote;
using namespace std::chrono_literals;

void WorkerCannotConsumeAnExternalCollection() {
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  Session session(runtime, 65536);
  auto batch = FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{7}});
  auto collection = detail::QueryAccess::StartCollect(
      session.FromTable(Table::FromBatches(batch.schema(), {batch})));
  CHECK(collection.WaitFor(1s));
  struct Source final : BatchSource {
    Source(detail::Collection& collection, Batch batch)
        : collection(collection), batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (std::exchange(read, true)) return {};
      try { collection.Finish(); }
      catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      return batch;
    }
    void RequestCancel() noexcept override {}
    detail::Collection& collection;
    Batch batch;
    bool read = false, rejected = false;
  };
  auto source = std::make_shared<Source>(collection, batch);
  CHECK(Values(session.FromSource(source).Collect()) == std::vector<Cell>{7});
  CHECK(source->rejected);
  CHECK(collection.WaitFor(1s));
  std::optional<Table> result;
  try { result.emplace(collection.Finish()); }
  catch (const EngineError&) {}
  CHECK(result.has_value());
  CHECK(Values(*result) == std::vector<Cell>{7});
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
}

void NestedCollectionRejectsBeforeWaiting() {
  struct Child final : BatchSource {
    explicit Child(Batch batch) : batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      ++calls;
      return std::exchange(read, true) ? std::nullopt : std::optional(batch);
    }
    void RequestCancel() noexcept override {}
    Batch batch;
    bool read = false;
    std::atomic<int> calls{0};
  };
  struct Parent final : BatchSource {
    Parent(Query child, Batch batch) : child(std::move(child)), batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (std::exchange(read, true)) return {};
      entered.count_down();
      bool invalid = false;
      try { child.Collect(); }
      catch (const EngineError& error) { invalid = error.code() == ErrorCode::Invalid; }
      returned.set_value(invalid);
      return batch;
    }
    void RequestCancel() noexcept override {}
    Query child;
    Batch batch;
    bool read = false;
    std::latch entered{1};
    std::promise<bool> returned;
  };
  std::vector<bool> prompt, untouched;
  for (std::size_t io : {1, 2}) {
    auto runtime = MakeTestRuntime({1, io, 4 << 20});
    Session session(runtime, 65536), other(runtime, 65536);
    auto batch = FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{7}});
    auto child = std::make_shared<Child>(batch);
    auto query = other.FromSource(child);
    auto parent = std::make_shared<Parent>(query, batch);
    auto rejected = parent->returned.get_future();
    std::packaged_task<Table()> collect([&] { return session.FromSource(parent).Collect(); });
    auto result = collect.get_future();
    std::jthread caller(std::move(collect));
    parent->entered.wait();
    const bool ready = rejected.wait_for(1s) == std::future_status::ready;
    // Release the old single-worker cycle before asserting or joining.
    other.Cancel();
    caller.join();
    CHECK(rejected.get());
    CHECK(Values(result.get()) == std::vector<Cell>{7});
    prompt.push_back(ready);
    untouched.push_back(child->calls == 0);
    std::cerr << "nested collection: io=" << io << " prompt=" << ready
              << " child_reads=" << child->calls << '\n';
    if (ready && child->calls == 0) {
      CHECK(Values(query.Collect()) == std::vector<Cell>{7});
      CHECK(child->calls == 2);
    }
    CHECK(runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
  CHECK(prompt == (std::vector<bool>{true, true}));
  CHECK(untouched == (std::vector<bool>{true, true}));
}

// Host code that a worker runs can start a stream and drop it. The query must end by itself.
void WorkerDropsAStreamItStarted() {
  const auto batch = FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{7}});
  struct Endless final : BatchSource {
    explicit Endless(Batch batch) : batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override { return batch; }
    void RequestCancel() noexcept override {}
    Batch batch;
  };
  struct Parent final : BatchSource {
    Parent(Query child, Batch batch) : child(std::move(child)), batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override {
      if (std::exchange(read, true)) return {};
      auto stream = child.Stream();
      return batch;
    }
    void RequestCancel() noexcept override {}
    Query child;
    Batch batch;
    bool read = false;
  };
  auto runtime = MakeTestRuntime({1, 2, 4 << 20});
  Session session(runtime, 1 << 20), all(runtime, 4 << 20);
  const auto child = session.FromSource(std::make_shared<Endless>(batch));
  CHECK(Values(session.FromSource(std::make_shared<Parent>(child, batch)).Collect()) == std::vector<Cell>{7});
  // This query needs all the memory. It waits until the dropped one has given its part back.
  const auto table = Table::FromBatches(batch.schema(), {batch});
  CHECK(Values(all.FromTable(table).Sort({{"x"}}).Collect()) == std::vector<Cell>{7});
}

// A source can own its session. When the caller has dropped everything but the stream, the worker
// that destroys the source destroys the session too.
void WorkerDestroysTheSessionOfItsSource() {
  const auto batch = FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{7}});
  struct Owner final : BatchSource {
    Owner(std::shared_ptr<Session> session, Batch batch) : session(std::move(session)), batch(std::move(batch)) {}
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override { return std::exchange(read, true) ? std::nullopt : std::optional(batch); }
    void RequestCancel() noexcept override {}
    std::shared_ptr<Session> session;
    Batch batch;
    bool read = false;
  };
  auto runtime = MakeTestRuntime({1, 1, 4 << 20});
  auto session = std::make_shared<Session>(runtime, 1 << 20);
  const std::weak_ptr<Session> alive = session;
  auto stream = session->FromSource(std::make_shared<Owner>(session, batch)).Stream();
  session.reset();
  runtime.reset();
  const auto first = stream.Next();
  CHECK(first && Values(Table::FromBatches(batch.schema(), {*first})) == std::vector<Cell>{7});
  CHECK(!stream.Next());
  CHECK(alive.expired());
}

class GatedSource : public BatchSource {
 public:
  explicit GatedSource(bool fail) : fail_(fail), batch_(FixtureBatch(
      Schema{{{"x", Type::Int64, false, {}}}, {}}, {{5, 9}})) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override {
    ++calls;
    gate();
    if (fail_) throw EngineError(ErrorCode::IO, "late producer failure");
    return batch_;
  }
  void RequestCancel() noexcept override { ++cancels; }
  ControlledCall gate;
  std::atomic<int> calls{0}, cancels{0};
 private:
  bool fail_;
  Batch batch_;
};

void CancellationReadinessWaitsForSettlement(bool late_failure) {
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536), other(runtime, 65536);
  auto source = std::make_shared<GatedSource>(late_failure);
  auto stream = session.FromSource(source).Stream();
  source->gate.entered.wait();
  session.Cancel();
  // A ready terminal pull must not hide an unbounded drain inside Next().
  const bool prematurely_ready = stream.WaitFor(0ms);
  auto input = FixtureBatch(source->schema(), {{3}});
  auto independent = other.FromTable(Table::FromBatches(source->schema(), {input})).Collect();
  source->gate.release.count_down();
  CHECK(stream.WaitFor(1s));
  bool cancelled = false;
  try { stream.Next(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && source->calls == 1 && source->cancels == 1);
  CHECK(Values(independent) == std::vector<Cell>{3});
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(!prematurely_ready);
}

class FailingSource : public BatchSource {
 public:
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    ++calls;
    throw EngineError(ErrorCode::IO, "first producer failure");
  }
  void RequestCancel() noexcept override {
    if (++cancels == 1) failed.count_down();
  }
  std::latch failed{1};
  std::atomic<int> calls{0}, cancels{0};
 private:
  const Schema schema_{{{"x", Type::Int64, false, {}}}, {}};
};

void FailureWinsBeforeLaterCancellation() {
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536);
  auto source = std::make_shared<FailingSource>();
  auto stream = session.FromSource(source).Stream();
  source->failed.wait();  // Runtime recorded failure before invoking cancellation.
  session.Cancel();
  bool original = false;
  try { stream.Next(); }
  catch (const EngineError& error) {
    original = error.code() == ErrorCode::IO && std::string(error.what()) == "first producer failure";
  }
  CHECK(original && source->calls == 1 && source->cancels == 1);
  CHECK(runtime->stats().active_reserved_bytes == 0);
}

class RepeatingSource : public BatchSource {
 public:
  RepeatingSource() : batch_(FixtureBatch(Schema{{{"x", Type::Int64, false, {}}}, {}}, {{5, 9}})) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override { ++calls; return batch_; }
  void RequestCancel() noexcept override { ++cancels; }
  std::atomic<int> calls{0}, cancels{0};
 private:
  Batch batch_;
};

void FullSinkLeavesCpuAvailableAndCloseKeepsDeliveredOutput() {
  auto runtime = MakeTestRuntime({1, 1, 1024 * 1024});
  Session session(runtime, 65536), other(runtime, 65536);
  auto source = std::make_shared<RepeatingSource>();
  auto stream = session.FromSource(source).Select({Col("x").Add(Lit(int64_t{1})).Alias("x")}).Stream();
  auto retained = stream.Next();
  CHECK(retained && stream.WaitFor(1s));  // Leave the second output slot full.
  auto input = FixtureBatch(source->schema(), {{3}});
  auto completed = other.FromTable(Table::FromBatches(source->schema(), {input})).Collect();
  CHECK(Values(completed) == std::vector<Cell>{3});
  CHECK(source->calls == 2);
  stream.Close();
  session.Cancel();  // Completion won for the already-returned independent result.
  CHECK(source->calls == 2 && source->cancels == 1);
  CHECK(runtime->stats().active_reserved_bytes == 0);
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(Values(Table::FromBatches(retained->schema(), {*retained})) == (std::vector<Cell>{6, 10}));
  retained.reset();
  // The independent result also owns descriptors; its values remain valid.
  CHECK(Values(completed) == std::vector<Cell>{3});
}

int main() {
  try {
    WorkerCannotConsumeAnExternalCollection();
    NestedCollectionRejectsBeforeWaiting();
    WorkerDropsAStreamItStarted();
    WorkerDestroysTheSessionOfItsSource();
    CancellationReadinessWaitsForSettlement(false);
    CancellationReadinessWaitsForSettlement(true);
    FailureWinsBeforeLaterCancellation();
    FullSinkLeavesCpuAvailableAndCloseKeepsDeliveredOutput();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
