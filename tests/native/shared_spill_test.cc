// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "batches_source.h"
#include "chosen_order.h"
#include "query.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "runtime.h"
#include "spill.h"
#include "stored_rows.h"
#include "test_platform.h"
#include "utf8.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <filesystem>
#include <iterator>
#include <mutex>
#include <numeric>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kRows = 40'000;
const Schema schema{{{"x", Type::Int64, false}}};

struct Directory {
  Directory() : path(MakeTestDirectory("quixote-shared")) {}
  ~Directory() { std::filesystem::remove(path); }
  const std::filesystem::path path;
};

Query Numbers(const Session& session, int64_t rows = kRows, int64_t batch_rows = 1000) {
  std::vector<Batch> batches;
  for (int64_t first = 0; first < rows; first += batch_rows) {
    std::vector<Cell> values(batch_rows);
    std::iota(values.begin(), values.end(), first);
    batches.push_back(FixtureBatch(schema, {values}));
  }
  return session.FromTable(Table::FromBatches(schema, batches));
}
// Its rows have to be the same for all readers, so it is evaluated once. They take 640 kB.
Query Part(const Query& numbers) {
  return numbers.Window({}, {{"x", true}}, {RowNumber().Alias("n")});
}
std::vector<Cell> Range(int64_t first, int64_t end) {
  std::vector<Cell> values(end - first);
  std::iota(values.begin(), values.end(), first);
  return values;
}

// One reader takes all rows and the other one a few.
Query TwoReaders(const Query& part) {
  const auto few = part.Filter(Col("n").Less(Lit(int64_t{100}))).Select({Col("n").Alias("n"), Col("x").Alias("y")});
  // The join makes a table of the few.
  return part.Select({Col("x"), Col("n").Alias("m")}).Join(few, {"m"}, {"n"}).Select({Col("x"), Col("y")}).Sort({{"x"}});
}

void RowsGoToDisk() {
  const Directory directory;
  for (const size_t workers : {1, 4}) {
    // Without a directory the rows do not fit.
    for (const bool spill : {false, true}) {
      auto runtime = MakeTestRuntime({workers, 2, 64 << 20, spill ? directory.path : std::filesystem::path{}});
      Session session(runtime, 900 << 10);
      bool failed = false;
      try {
        const auto rows = TwoReaders(Part(Numbers(session))).Collect();
        CHECK(Values(rows, 0) == Range(kRows - 99, kRows) && Values(rows, 1) == Range(kRows - 99, kRows));
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::ResourceLimit);
        failed = true;
      }
      CHECK(failed == !spill);
      const auto stats = runtime->stats();
      CHECK(!stats.working_live_bytes && !stats.spilled_bytes && (stats.total_spilled_bytes > 0) == spill);
    }
    CHECK(std::filesystem::is_empty(directory.path));
  }
}

// The same rows without a sort, which would need the disk as well. A limit has to be shared too.
Query Computed(const Session& session) {
  return Numbers(session).Select({Lit(kRows - 1).Subtract(Col("x")).Alias("x"), Col("x").Add(Lit(int64_t{1})).Alias("n")}).Limit(kRows);
}

// There is room for some of the rows, or for none. The others stay in memory, which has enough for them here.
void AFullDiskIsNoError() {
  const Directory directory;
  auto expected = Range(0, kRows);
  std::ranges::reverse(expected);
  std::ranges::copy(Range(1, kRows + 1), std::back_inserter(expected));
  bool nothing = false, everything = false;
  for (uint64_t limit = 20 << 10; limit <= 3 << 20; limit += limit / 2) {
    auto runtime = MakeTestRuntime({4, 2, 64 << 20, directory.path, limit});
    Session session(runtime, 2 << 20);
    const auto part = Computed(session);
    auto stream = part.Select({Col("x")}).UnionAll(part.Select({Col("n").Alias("x")})).Stream();
    std::vector<Cell> values;
    while (const auto batch = stream.Next())
      std::ranges::copy(Values(Table::FromBatches(batch->schema(), {*batch})), std::back_inserter(values));
    CHECK(values == expected);
    const auto stats = runtime->stats();
    CHECK(!stats.working_live_bytes && !stats.spilled_bytes);
    CHECK(stats.peak_spilled_bytes <= limit / 2);  // It leaves half of the room to others.
    nothing = nothing || !stats.total_spilled_bytes;
    everything = everything || stats.total_spilled_bytes > kRows * 16;
  }
  CHECK(nothing && everything);
}

// A write that fails leaves the frames before it, and the file goes on after them.
void AFailedWriteKeepsTheFile() {
  const Directory directory;
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->spill = std::make_shared<SpillDirectory>(directory.path);
  // With so little memory, a frame goes to the file in steps of 2 KiB.
  auto budget = std::make_shared<QueryBudget>(ledger, 64 << 10);
  const auto small = FixtureBatch(schema, {Range(0, 10)}), large = FixtureBatch(schema, {Range(0, 300)});
  {
    SpillFile file(ledger);
    ledger->max_spill_bytes = 100;
    CHECK(!SpillWriter::TryWrite(file, small, budget) && !budget->state()->on_disk);  // Nothing of the query is on disk yet.
    ledger->max_spill_bytes = UINT64_MAX;
    CHECK(SpillWriter::TryWrite(file, small, budget) && budget->state()->on_disk);
    const auto size = file.size();
    ledger->max_spill_bytes = 6 * size;  // three small frames in the half that is for such rows
    CHECK(!SpillWriter::TryWrite(file, large, budget) && budget->state()->on_disk);
    CHECK(file.size() == size && file.rows() == 10 && ledger->stats().spilled_bytes == size);
    CHECK(SpillWriter::TryWrite(file, small, budget));
    SpillReader reader;
    for (int i = 0; i < 2; ++i) {
      const auto batch = reader.Next(file, schema, budget);
      CHECK(batch && Values(Table::FromBatches(schema, {*batch})) == Range(0, 10));
    }
    CHECK(!reader.Next(file, schema, budget));
    // From the second frame on.
    SpillReader second(size);
    CHECK(second.Next(file, schema, budget) && !second.Next(file, schema, budget));
  }
  CHECK(!ledger->stats().spilled_bytes);
}

// Frames of one row are mostly headers, and these count as well.
void HalfOfTheRoomIsForOthers() {
  const Directory directory;
  auto ledger = std::make_shared<MemoryLedger>();
  ledger->spill = std::make_shared<SpillDirectory>(directory.path);
  ledger->max_spill_bytes = 10'000;
  auto budget = std::make_shared<QueryBudget>(ledger, 4 << 20);
  const auto row = FixtureBatch(schema, {Range(0, 1)});
  SpillFile first(ledger), second(ledger), other(ledger);
  while (SpillWriter::TryWrite(first, row, budget) && SpillWriter::TryWrite(second, row, budget)) {}
  CHECK(first.size() && second.size() && first.size() + second.size() <= 5000);
  CHECK(!SpillWriter::TryWrite(second, row, budget));
  // What has to go to disk can use all of it.
  while (ledger->stats().spilled_bytes < 9000) SpillWriter::Write(other, row, budget);
}

// A function of the host sees the rows of the part, so they are on disk by then. The file is gone once the stream
// has reported the cancel, not only with the stream.
void CancelledWhileTheRowsAreOnDisk() {
  struct Canceller final : FunctionEvaluator {
    Canceller(Session& s, const Runtime& r, std::atomic<uint64_t>& bytes) : session(s), runtime(r), on_disk(bytes) {}
    Batch Evaluate(const Batch& arguments) override {
      on_disk = runtime.stats().spilled_bytes;
      session.Cancel();
      return arguments;
    }
    void RequestCancel() noexcept override {}
    Session& session;
    const Runtime& runtime;
    std::atomic<uint64_t>& on_disk;
  };
  const Directory directory;
  auto runtime = MakeTestRuntime({4, 2, 64 << 20, directory.path});
  Session session(runtime, 900 << 10);
  std::atomic<uint64_t> on_disk{0};
  session.RegisterTable("t", Numbers(Session(runtime, 8 << 20)).Collect());
  session.RegisterFunction("acme_cancel", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    return std::make_shared<Canceller>(session, *runtime, on_disk);
  }});
  const auto query = session.Sql("WITH p AS (SELECT x, row_number() OVER (ORDER BY x DESC) AS n FROM t) "
                                 "SELECT (SELECT sum(acme_cancel(n)) FROM p) AS a, (SELECT max(x) FROM p) AS b");
  auto stream = query.Stream();
  bool cancelled = false;
  try {
    while (stream.Next()) {}
  } catch (const EngineError& error) {
    cancelled = error.code() == ErrorCode::Cancelled;
  }
  CHECK(cancelled && on_disk);
  CHECK(!runtime->stats().spilled_bytes);
}

// The first reader ends after a few rows. The other one still gets all of them.
void AReaderCanStopEarly() {
  const Directory directory;
  auto runtime = MakeTestRuntime({4, 2, 64 << 20, directory.path});
  Session session(runtime, 900 << 10);
  const auto part = Part(Numbers(session));
  const auto rows = part.Limit(3).Select({Col("x")}).UnionAll(part.Select({Col("n").Sum().Alias("x")})).Collect();
  CHECK(Values(rows) == (std::vector<Cell>{kRows - 1, kRows - 2, kRows - 3, kRows * (kRows + 1) / 2}));
  CHECK(runtime->stats().total_spilled_bytes);
}

// Nobody but the query holds what a function of the host returns. So the rows of a shared part take memory, and
// have to go to disk like those that the engine computes.
void RowsOfAHostFunctionCount() {
  struct Twice final : FunctionEvaluator {
    Batch Evaluate(const Batch& arguments) override {
      auto values = Values(Table::FromBatches(arguments.schema(), {arguments}));
      for (auto& value : values) value = *value * 2;
      return FixtureBatch(schema, {values});
    }
    void RequestCancel() noexcept override {}
  };
  const Directory directory;
  auto runtime = MakeTestRuntime({4, 2, 64 << 20, directory.path});
  Session session(runtime, 900 << 10);
  session.RegisterTable("t", Numbers(Session(runtime, 8 << 20)).Collect());
  session.RegisterFunction("acme_twice", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Twice>(); }});
  const auto rows = session.Sql("WITH p AS (SELECT acme_twice(x) AS y FROM t LIMIT 40000) "
                                "SELECT (SELECT max(y) FROM p) AS a, (SELECT sum(y) FROM p) AS b").Collect();
  CHECK(Values(rows, 0) == std::vector<Cell>{2 * (kRows - 1)} && Values(rows, 1) == std::vector<Cell>{kRows * (kRows - 1)});
  CHECK(runtime->stats().total_spilled_bytes > kRows * 8 / 2);
}

// A batch takes some memory for itself, however few rows it has. Here that is more than the limit, while the values
// take 4 kB, or nothing if the readers only count the rows.
void ManySmallBatches() {
  constexpr int64_t kBatches = 2'000;
  const Schema flags{{{"flag", Type::Boolean, false}}};
  std::vector<Batch> batches;
  for (int64_t i = 0; i < kBatches; ++i) batches.push_back(FixtureBatch(flags, {{i % 4 == 0}}));
  const Directory directory;
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 300 << 10);
  const auto rows = Table::FromBatches(flags, batches);
  const auto part = [&] { return session.FromSource(std::make_shared<BatchesSource>(rows)).Limit(kBatches); };
  const auto counts = [](const Query& a, const Query& b) {
    const auto both = a.Select({CountRows().Alias("a")}).Join(b.Select({CountRows().Alias("b")}), {}, {}, JoinType::Cross).Collect();
    return std::pair{Values(both, 0), Values(both, 1)};
  };
  using Counts = std::pair<std::vector<Cell>, std::vector<Cell>>;
  const auto whole = part();  // no reader needs its column
  CHECK(counts(whole, whole) == Counts({kBatches}, {kBatches}));
  const auto flag = part();
  CHECK(counts(flag.Filter(Col("flag")), flag.Filter(Col("flag").Not())) == Counts({kBatches / 4}, {kBatches - kBatches / 4}));
  CHECK(runtime->stats().total_spilled_bytes > 0);
}

// The rows take half of the limit, and what is left is enough for a thread. Disk would only cost time.
void RowsThatFitStayInMemory() {
  const Directory directory;
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 8 << 20);
  const auto rows = session.Sql("WITH p AS (SELECT x, lpad(CAST(x AS VARCHAR), 100, '-') AS t FROM n LIMIT 40000) "
                                "SELECT sum(length(t)) AS s FROM p UNION ALL SELECT sum(x) FROM p", {{"n", Numbers(session)}}).Collect();
  CHECK(Values(rows) == (std::vector<Cell>{kRows * 100, kRows * (kRows - 1) / 2}));
  CHECK(!runtime->stats().total_spilled_bytes);
}

// There is no room to copy this batch of the host as a whole, so it does not count yet. If it stayed in the channel until
// memory is short, any number of them could pile up. So there is one at most, and the store copies it at once, by parts.
void ALargeBatchDoesNotWait() {
  const Directory directory;
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session host(runtime, 48 << 20);
  const auto texts = [&](const char* length) {
    return host.Sql(std::string("SELECT lpad('', ") + length + ", 'x') AS t FROM n LIMIT 5", {{"n", Numbers(host)}}).Collect();
  };
  const Table small = texts("1000"), large = texts("1000000");
  const auto bytes = large.batches().front().num_rows() * 1'000'000;
  // Less than twice the batch, and enough beside it that the rows stay in memory.
  Session session(runtime, bytes + 2'900'000);
  const auto rows = std::make_shared<OutputState>();
  const auto part = std::make_shared<SharedResult>();
  rows->keeps_rows = true;
  rows->max_buffered = 64;
  const auto store = StoreRows(rows, part, large.schema(), 1);
  bool counted = false, full = false, waits = false, stops = false, taken = false;
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    const auto& budget = state.budget();
    BudgetResource resource(budget);
    const auto add = [&](const Table& table) {
      auto batch = OwnIfRoom(budget, &resource, table.batches().front(), *rows);
      counted = Columns(batch).front().ChargedTo(*budget);
      std::lock_guard lock(rows->mutex);
      rows->PushBatch(std::move(batch));
      full = rows->Full();
    };
    add(small);
    waits = counted && !full && store(state, index) == InvokeResult::Waiting && rows->Count() == 1;
    add(large);
    stops = !counted && full;
    while (rows->Count() && store(state, index) == InvokeResult::Ready) {}
    taken = !rows->Count() && budget->state()->Used() >= bytes;
    return InvokeResult::Finished;
  }, {}, {}, 1);
  query->Wait();
  CHECK(waits && stops && taken && !runtime->stats().total_spilled_bytes);
}

// Gives batches of the application, 128 KiB of text each, and counts how many of them are alive at the same time.
struct LargeTexts final : BatchSource {
  static constexpr size_t kBatches = 40, kEach = 4, kLength = 32 << 10;
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    if (made_ == kBatches) return {};
    const auto counted = [this](auto* value) {
      ++alive_;
      return std::shared_ptr<std::remove_pointer_t<decltype(value)>>(value, [this](auto* p) { --alive_; delete p; });
    };
    const auto texts = counted(new std::string(kEach * kLength, 'x'));
    most = std::max<int>(most, alive_);
    const auto places = std::make_shared<std::array<int32_t, kEach + 1>>();
    const auto numbers = std::make_shared<std::array<int64_t, kEach>>();
    for (size_t i = 0; i <= kEach; ++i) (*places)[i] = static_cast<int32_t>(i * kLength);
    for (size_t i = 0; i < kEach; ++i) (*numbers)[i] = static_cast<int64_t>(made_ * kEach + i);
    ++made_;
    const auto& ledger = budget_->state()->ledger;
    const std::array columns{Column(Buffer::Import(ledger, numbers, std::as_bytes(std::span(*numbers)))),
                             Column(Buffer::Import(ledger, texts, std::as_bytes(std::span(*texts))), {}, 0, 0,
                                    Buffer::Import(ledger, places, std::as_bytes(std::span(*places))))};
    return MakeBatch(budget_, schema_, kEach, columns);
  }
  void RequestCancel() noexcept override {}
  int most = 0;

 private:
  const Schema schema_{{{"x", Type::Int64, false, {}}, {"t", Type::Utf8, false, {}}}, {}};
  const std::shared_ptr<QueryBudget> budget_ = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 8 << 20);
  std::atomic<int> alive_{0};
  size_t made_ = 0;
};

// Whatever step hands the rows of the application on, they do not count against the limit until the store has copied
// them. So they must not pile up in front of it.
void RowsOfTheApplicationDoNotPileUp() {
  const Directory directory;
  constexpr int64_t kTexts = LargeTexts::kBatches * LargeTexts::kEach;
  const std::function<Query(Session&, const Query&)> steps[]{
      [](Session&, const Query& q) { return q.Limit(kTexts - 1); },
      [](Session&, const Query& q) { return q.Select({Col("x").Add(Col("t").Substr(1, 2).Upper().Length()).Alias("x"), Col("t")}).Limit(kTexts - 1); },
      [](Session& s, const Query& q) {
        return q.AsofJoin(Numbers(s, 100, 100).Select({Col("x").Alias("at"), Col("x").Alias("y")}), {}, {}, "x", "at");
      },
      [](Session&, const Query& q) { return q.Window({}, {}, {RowNumber().Alias("n")}).Select({Col("x").Add(Col("n")).Alias("x"), Col("t")}); },
      [](Session& s, const Query& q) {
        s.RegisterQuery("texts", q);
        return s.Sql("SELECT x, t, unnest([x, x + 1]) AS e FROM texts");
      },
      [](Session& s, const Query& q) { return q.Join(Numbers(s, kTexts, 100), {"x"}, {"x"}); },
      [](Session& s, const Query& q) { return q.Join(Numbers(s, kTexts, 100), {"x"}, {"x"}, JoinType::LeftSemi); }};
  for (const auto& step : steps)
    for (const size_t workers : {1, 4}) {
      auto runtime = MakeTestRuntime({workers, 2, 64 << 20, directory.path});
      Session session(runtime, 8 << 20);
      const auto source = std::make_shared<LargeTexts>();
      const auto part = QueryAccess::ReadWhole(step(session, session.FromSource(source)));  // evaluated once for both readers
      const auto rows = part.Select({Col("x")}).UnionAll(part.Select({Col("t").Length().Alias("x")})).Collect();
      // A step can hold some itself, as many as it has places for its threads. Without a bound it would be all of them.
      CHECK(rows.num_rows() >= 2 * (kTexts - 1) && source->most <= 3 * static_cast<int>(workers) + 2);
    }
}

// To copy 32,768 Booleans takes 128 KiB for the places of the rows, and much less for the values. If that is too much, the
// batch stays as it is for now, and the store copies it in smaller parts.
void ACopyThatDoesNotFitIsMadeInParts() {
  constexpr size_t kFlags = 32768;
  const Directory directory;
  const Schema flags{{{"flag", Type::Boolean, false}}};
  const auto batch = FixtureBatch(flags, {std::vector<Cell>(kFlags, 1)});
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  for (const uint64_t left : {40 << 10, 129 << 10, 200 << 10}) {
    Session session(runtime, 1 << 20);
    const auto rows = std::make_shared<OutputState>();
    const auto part = std::make_shared<SharedResult>();
    rows->keeps_rows = true;
    rows->max_buffered = 64;
    const auto store = StoreRows(rows, part, flags, 1);
    MutableBuffer others;
    bool ready = false, taken = false;
    std::string error;
    const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      const auto& budget = state.budget();
      if (!ready) {
        ready = true;
        store(state, index);  // It has all it needs for itself now.
        others = MutableBuffer::Allocate(budget, budget->state()->Available() - left);
        BudgetResource resource(budget);
        try {
          auto copy = OwnIfRoom(budget, &resource, batch, *rows);
          std::lock_guard lock(rows->mutex);
          rows->PushBatch(std::move(copy));
          rows->finished = true;
        } catch (const EngineError& e) {
          error = e.what();
          return InvokeResult::Finished;
        }
      }
      const auto result = store(state, index);
      taken = part->output->finished || result == InvokeResult::Finished;
      return taken ? InvokeResult::Finished : result;
    }, {}, {}, 1);
    query->Wait();
    others = {};
    CHECK(error.empty() && taken);
    // On disk, or in memory if there was room.
    const uint64_t kept = part->stored ? part->stored->file.rows() : part->output->table->num_rows();
    CHECK(kept == kFlags);
  }
}

// A thread adds rows and then asks the store to take them. If another one is in there, which may have looked before, the
// first one goes on. So the other one has to look again, or nobody takes these rows.
void AMissedContextIsMadeUpFor() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 1 << 20);  // too little to leave the rows in the channel
  const auto rows = std::make_shared<OutputState>();
  const auto part = std::make_shared<SharedResult>();
  const auto store = StoreRows(rows, part, schema, 2);
  std::atomic<int> returned{0};
  std::array<InvokeResult, 2> results{};
  std::unique_lock channel(rows->mutex);
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    const auto result = store(state, index);  // the first one waits for the lock of the channel in there
    results[returned.fetch_add(1)] = result;
    returned.notify_all();
    return InvokeResult::Finished;
  }, {}, {}, 2);
  returned.wait(0);
  channel.unlock();
  query->Wait();
  CHECK(returned == 2 && results[0] == InvokeResult::Waiting && results[1] == InvokeResult::Ready);
}

// While a thread keeps rows, the others can fill all places in front of that step. Whoever has one more batch then sleeps, and only that
// step knows when there are places again. In a whole query threads rarely meet like that, so here are the two alone.
void AProducerWithoutAPlaceHearsOfThem() {
  constexpr size_t kPlaces = 4, kBatches = 5;
  const Schema numbers{{{"x", Type::Int64, false}}};
  for (uint64_t seed = 0; seed < 5; ++seed) {
    auto [runtime, order] = ChosenOrder::Make({2, 1, 64 << 20});
    Session session(runtime, 32 << 20);
    order->Seed(seed);
    const auto rows = std::make_shared<OutputState>();
    const auto part = std::make_shared<SharedResult>();
    rows->keeps_rows = true;
    rows->max_buffered = kPlaces;
    const auto store = StoreRows(rows, part, numbers, 2);
    size_t made = 0;
    bool full = false, stored = false;
    const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      if (stored) return InvokeResult::Finished;
      if (index) {
        if (!full) return InvokeResult::Ready;  // Busy with other rows until then.
        const auto result = store(state, index);
        stored = result == InvokeResult::Finished;
        if (stored) state.Wake();
        return result;
      }
      {
        std::lock_guard lock(rows->mutex);
        if (rows->Full()) {
          full = true;
          return rows->BlockProducer();
        }
        if (made < kBatches) {
          // Of the query's own memory. Everybody wakes when memory of the application is given back.
          BudgetResource resource(state.budget());
          rows->PushBatch(OwnSharedBuffers(state.budget(), &resource, FixtureBatch(numbers, {{static_cast<int64_t>(made++)}}), true));
          return InvokeResult::Ready;
        }
        if (rows->finished) return InvokeResult::Waiting;
        rows->finished = true;
      }
      state.Wake();
      return InvokeResult::Waiting;
    }, {}, {}, 2);
    order->RunToEnd(*query);  // Throws if the query stands still.
    CHECK(full && made == kBatches && part->output->table && part->output->table->num_rows() == kBatches);
  }
}

// If the first thread has no memory to set the store up, the query fails. But another thread can come to the store before
// that is known, and must find it as if nobody had been there.
void AnotherContextComesAfterAFailedStart() {
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 1 << 20);
  const auto rows = std::make_shared<OutputState>();
  const auto part = std::make_shared<SharedResult>();
  rows->PushBatch(FixtureBatch(schema, {Range(0, 10)}));
  rows->finished = true;
  const auto store = StoreRows(rows, part, schema, 2);
  bool failed = false;
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (failed) return store(state, index);
    const auto others = MutableBuffer::Allocate(state.budget(), state.budget()->state()->Available());
    try {
      store(state, index);
    } catch (const EngineError& error) {
      failed = error.code() == ErrorCode::ResourceLimit;
    }
    return failed ? InvokeResult::Ready : InvokeResult::Finished;
  }, {}, {}, 1);
  query->Wait();
  CHECK(failed && part->output->table && Values(*part->output->table) == Range(0, 10));
}

// The same later on: the store has copied rows and has no memory to keep the copy, or it has all rows and no memory to hand them on.
// Whatever it has not done yet is still to be done. If these rows counted as taken, the next thread would find none left of this batch,
// and look for a smaller part of nothing for ever. And if the store said that it is done, that thread would wait for somebody who is not
// there any more.
void AnotherContextComesAfterAFailedStep() {
  constexpr int64_t kRows = 40;
  const Directory directory;
  for (const bool at_the_end : {false, true}) {
    size_t failed = 0;
    // So much is free when a row comes, or only when all are there. Somewhere in between, each request of the store is refused once. In
    // the second case the first row comes with 12 KiB, which is too little for the reserve of the store. It would help at the end.
    for (uint64_t room = 0; room < 6 << 10; room += 48) {
      auto [runtime, order] = ChosenOrder::Make({1, 1, 64 << 20, directory.path});
      Session session(runtime, 1 << 20);
      const auto rows = std::make_shared<OutputState>();
      const auto part = std::make_shared<SharedResult>();
      const auto store = StoreRows(rows, part, schema, 2);
      int64_t next = 0;
      const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
        {
          std::lock_guard lock(rows->mutex);
          if (!rows->batch && next < kRows) rows->PushBatch(FixtureBatch(schema, {Range(next, next + 1)})), ++next;
          else if (next == kRows) rows->finished = true;
        }
        // Two threads come while the memory is short, and one later. In a query the first failure would end it soon.
        for (int thread = 0; thread < 3; ++thread) {
          std::optional<MutableBuffer> others;
          const uint64_t free = state.budget()->state()->Available(), left = at_the_end && next == 1 ? 12 << 10 : room;
          if (thread < 2 && free > left && (!at_the_end || next == 1 || rows->finished)) others = MutableBuffer::Allocate(state.budget(), free - left);
          try {
            const auto result = store(state, index);
            return result == InvokeResult::Waiting && !rows->finished ? InvokeResult::Ready : result;
          } catch (const EngineError& error) {
            CHECK(error.code() == ErrorCode::ResourceLimit);
            ++failed;
          }
        }
        return InvokeResult::Cancelled;
      }, 1 << 20, {}, 1);
      order->RunToEnd(*query);  // Throws if the query stands still.
      uint64_t kept = part->stored ? part->stored->file.rows() : part->output->table->num_rows();
      if (part->stored) for (const auto& batch : part->stored->rest) kept += batch.num_rows();
      CHECK(kept == kRows);
    }
    CHECK(failed);
  }
}

// With memory left, the store leaves the rows in the channel until more of them come. But no thread makes the next large
// text before the last one has left the channel. So the store has to take that one, or both wait forever.
void LargeTextsLeaveTheChannel() {
  const Directory directory;
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 6500 << 10);
  const auto rows = session.Sql("WITH p AS (SELECT i % 4 AS g, string_agg(repeat('ab', 125000), '') AS t FROM range(16) r(i) GROUP BY i % 4) "
                                "SELECT (SELECT sum(length(t)) FROM p) AS a, (SELECT max(g) FROM p) AS b").Collect();
  CHECK(Values(rows, 0) == std::vector<Cell>{4'000'000} && Values(rows, 1) == std::vector<Cell>{3});
}

// Four threads of two readers have each read frames of 128 KiB. They must not keep the last one for the rest of the query.
// A function of the host sees their sums, so they are done by then. A thread lets go of its rows when it comes back to
// the reader, which can be a little later. So take the least memory over all of the many calls. The two joins around that
// have up to 640 KiB of scratch space, and the last rows of the readers would come on top.
void AReaderLetsGoOfItsLastRows() {
  struct Observer final : FunctionEvaluator {
    Observer(const Runtime& r, std::atomic<uint64_t>& bytes) : runtime(r), live(bytes) {}
    Batch Evaluate(const Batch& arguments) override {
      const auto now = runtime.stats().working_live_bytes;
      for (auto least = live.load(); now < least && !live.compare_exchange_weak(least, now);) {}
      return arguments;
    }
    void RequestCancel() noexcept override {}
    const Runtime& runtime;
    std::atomic<uint64_t>& live;
  };
  const Directory directory;
  auto runtime = MakeTestRuntime({4, 2, 64 << 20, directory.path});
  Session unlimited(runtime, 48 << 20);
  const auto texts = unlimited.Sql("SELECT x, lpad(CAST(x AS VARCHAR), 100, '-') AS t FROM n", {{"n", Numbers(unlimited)}}).Collect();
  Session session(runtime, 4 << 20);
  std::atomic<uint64_t> live{UINT64_MAX};
  session.RegisterFunction("acme_look", {{Type::Int64}, Type::Int64, [&](const CallRequest&) {
    return std::make_shared<Observer>(*runtime, live);
  }});
  const auto rows = session.Sql("WITH p AS (SELECT t FROM texts LIMIT 40000) "
                                "SELECT max(acme_look(n.x + a.m + b.m)) AS y FROM n, (SELECT count(t) AS m FROM p) AS a, (SELECT max(length(t)) AS m FROM p) AS b",
                                {{"n", Numbers(session, 4000, 5)}, {"texts", session.FromTable(texts)}}).Collect();
  CHECK(Values(rows) == std::vector<Cell>{3999 + kRows + 100});
  CHECK(runtime->stats().total_spilled_bytes > 0 && live < 700 << 10);
}

// The readers are done once their sums are there, while the query goes on. A sort in the rest of it may need the room.
void TheLastReaderFreesTheRows() {
  const Directory directory;
  auto runtime = MakeTestRuntime({4, 2, 64 << 20, directory.path});
  Session session(runtime, 2 << 20);
  const auto part = Part(Numbers(session));
  const auto sum = [&](const char* name) { return part.Select({Col("n").Sum().Alias(name)}); };
  auto stream = Numbers(session).Join(sum("a"), {}, {}, JoinType::Cross).Join(sum("b"), {}, {}, JoinType::Cross).Stream();
  CHECK(stream.Next());
  const auto stats = runtime->stats();
  CHECK(stats.total_spilled_bytes && !stats.spilled_bytes);
}
// A limit stops the first reader after a few rows, or before it has begun. It must not keep the file and its last rows for
// the rest of the query. A function of the host sees the sum of the other reader, which is done by then. A step that is in the middle
// of the rows when the limit is reached lets go of them at its end. So the steps come one after the other here. On threads, the system
// can hold one of them up for longer than the rest of the query takes.
void AStoppedReaderFreesTheRows() {
  struct Observer final : FunctionEvaluator {
    Observer(const Runtime& r, std::atomic<uint64_t>& bytes) : runtime(r), on_disk(bytes) {}
    Batch Evaluate(const Batch& arguments) override {
      const auto now = runtime.stats().spilled_bytes;
      for (auto least = on_disk.load(); now < least && !on_disk.compare_exchange_weak(least, now);) {}
      return arguments;
    }
    void RequestCancel() noexcept override {}
    const Runtime& runtime;
    std::atomic<uint64_t>& on_disk;
  };
  const Directory directory;
  for (const size_t workers : {1, 4}) {
    auto [runtime, order] = ChosenOrder::Make({workers, 2, 64 << 20, directory.path}, ChosenOrder::Calls::AreSteps);
    order->RunByItself(*runtime);
    Session session(runtime, 1200 << 10);
    std::atomic<uint64_t> on_disk{UINT64_MAX};
    session.RegisterFunction("acme_look", {{Type::Int64}, Type::Int64, [&, look = runtime.get()](const CallRequest&) {
      return std::make_shared<Observer>(*look, on_disk);
    }});
    for (const char* first : {"SELECT x FROM p WHERE n > 5 LIMIT 3", "SELECT x FROM (SELECT x FROM p UNION ALL SELECT n FROM p) LIMIT 3"})
      for (uint64_t seed = 0; seed < 10; ++seed) {
        order->Seed(seed);
        on_disk = UINT64_MAX;
        const auto spilled = runtime->stats().total_spilled_bytes;
        const auto rows = session.Sql(std::string("WITH p AS (SELECT x, 40000 - x AS n FROM t LIMIT 40000), f AS (") + first + ") "
                                      "SELECT max(acme_look(u.x + a.m + b.m)) AS y FROM u, (SELECT count(*) AS m FROM f) AS a, (SELECT max(n) AS m FROM p) AS b",
                                      {{"t", Numbers(session)}, {"u", Numbers(session, 4000, 5)}}).Collect();
        CHECK(Values(rows) == std::vector<Cell>{3999 + 3 + kRows});
        CHECK(runtime->stats().total_spilled_bytes > spilled);  // nothing else in here needs the disk
        CHECK(on_disk == 0);
      }
  }
}

// A reader can be in the middle of these rows when it is stopped. It keeps them until the end of its step, and no longer.
void AReaderThatIsStoppedInAStepLetsGoAtItsEnd() {
  const Directory directory;
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 1 << 20);
  std::weak_ptr<const StoredRows> rows;
  std::shared_ptr<ScanPlan> plan;
  std::unique_ptr<ScanState> scan;
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    if (!scan) {
      auto stored = std::make_shared<StoredRows>(std::make_shared<BudgetResource>(state.budget()), SpillFile(state.budget()->state()->ledger));
      CHECK(SpillWriter::TryWrite(stored->file, FixtureBatch(schema, {Range(0, 100)}), state.budget()));
      stored->pieces.push_back({0, stored->file.size(), 0, stored->file.size()});
      rows = stored;
      plan = ScanStoredRows(schema, std::move(stored));
      scan = plan->Open(state.budget(), {.outputs = {0}}, 1, {});
    }
    ScanWork work;
    if (scan->Next(state, index, 10, work).status == ScanStatus::Waiting) return InvokeResult::Waiting;
    scan->RequestCancel();
    CHECK(!rows.expired());
    scan->Leave(index);
    CHECK(rows.expired());
    scan.reset();
    return InvokeResult::Finished;
  }, 1 << 20, {}, 1);
  query->Wait();
  CHECK(plan && !scan);
}

// Several parts of a query can go through the rows at the same time. A context whose first part has to wait goes on with the next
// one, and holds a piece for each. There has to be room for all these pieces and for what the contexts make of them, which is 128 KiB
// for a grouping that begins.
void ReadersLeaveRoomForEachOther(size_t readers) {
  constexpr size_t kContexts = 4;
  const Directory directory;
  auto runtime = MakeTestRuntime({kContexts, 2, 64 << 20, directory.path});
  Session session(runtime, 32 << 20);
  const auto rows = Numbers(session, 80'000).Collect();
  const auto from = std::make_shared<OutputState>();
  const auto part = std::make_shared<SharedResult>();
  from->internal_sink = true;
  part->readers.resize(readers);
  const auto store = StoreRows(from, part, rows.schema(), kContexts);
  const ScanProjection projection{.outputs = {0}};
  std::vector<std::shared_ptr<ScanPlan>> plans;
  std::vector<std::unique_ptr<ScanState>> scans;
  std::array<size_t, kContexts> asked{};
  std::atomic<size_t> ready{0}, pieces{0};
  size_t next = 0;
  uint64_t free = 0, left = 0;
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    const auto& memory = state.budget()->state();
    if (!ready.load()) {
      if (index) return InvokeResult::Waiting;
      {
        std::lock_guard lock(from->mutex);
        if (next == rows.batches().size()) from->finished = true;
        else if (!from->batch) from->PushBatch(rows.batches()[next++]);
      }
      if (store(state, index) != InvokeResult::Finished) return state.HasOutstandingIO(index) ? InvokeResult::Waiting : InvokeResult::Ready;
      CHECK(part->stored && part->stored->pieces.size() >= readers * kContexts);
      free = memory->Available();
      for (size_t i = 0; i < readers; ++i) plans.push_back(ScanStoredRows(rows.schema(), part->stored));
      for (const auto& plan : plans) scans.push_back(plan->Open(state.budget(), projection, kContexts, {}));
      ready = 1;
      state.Wake();
    }
    while (asked[index] < readers) {
      ScanWork work;
      const auto status = scans[asked[index]]->Next(state, index, 1, work).status;
      if (status == ScanStatus::Waiting) return InvokeResult::Waiting;
      pieces += status == ScanStatus::Ready;
      ++asked[index];
    }
    if (ready.fetch_add(1) == kContexts) left = memory->Available();
    return InvokeResult::Finished;
  }, 1 << 20, {}, kContexts);
  query->Wait();
  CHECK(pieces >= readers && free - left + pieces * (128 << 10) <= free);
}

// The number of readers goes by the memory that the largest piece takes, and not by its size on disk. For small batches of
// nested values, most of it is what describes their columns.
void APieceKnowsItsSizeInMemory() {
  const Directory directory;
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 32 << 20);
  const auto rows = session.Sql("SELECT {'a': x, 'b': [x], 'c': {'d': x}} AS v FROM t", {{"t", Numbers(session, 600, 2)}}).Collect();
  const auto from = std::make_shared<OutputState>();
  const auto part = std::make_shared<SharedResult>();
  from->internal_sink = true;
  auto batches = rows.batches();
  const auto store = StoreRows(from, part, rows.schema(), 1);
  size_t next = 0, pieces = 0;
  const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
    {
      std::lock_guard lock(from->mutex);
      if (!from->batch && next < batches.size()) from->PushBatch(batches[next++]);
      else if (next == batches.size()) from->finished = true;
    }
    auto result = store(state, index);
    if (result == InvokeResult::Waiting && !from->finished) result = InvokeResult::Ready;
    if (result != InvokeResult::Finished) return result;
    CHECK(part->stored);
    for (const auto& piece : part->stored->pieces) {
      const auto before = state.budget()->state()->Available();
      std::pmr::vector<Batch> frames;
      SpillReader reader(piece.offset);
      reader.Next(part->stored->file, rows.schema(), state.budget(), piece.bytes, frames);
      const auto taken = before - state.budget()->state()->Available();
      CHECK(taken > 4 * piece.bytes);  // or this test shows nothing
      CHECK(piece.memory >= taken / 2 && piece.memory <= 2 * taken);
      ++pieces;
    }
    return result;
  }, 1 << 20, {}, 1);
  query->Wait();
  CHECK(pieces);
}

// An aggregation takes only as many long texts at once as it has room for. It keeps the place of the others in the batch,
// and goes on there in its next step without another look at the reader. A cancel between the two must leave the batch.
void ACancelLeavesTheRestOfABatch() {
  constexpr int64_t kTexts = 1000, kFrame = 250;
  const Directory directory;
  const Schema texts{{{"t", Type::Utf8, false, {}}, {"x", Type::Int64, false, {}}}, {}};
  auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
  Session session(runtime, 1 << 20);
  bool kept = false, ended = false;
  for (int cancel_after = 1; !ended; ++cancel_after) {
    const auto shared = std::make_shared<SharedResult>();
    const auto output = std::make_shared<OutputState>();
    const auto plan = std::make_shared<BoundPlan>(BindGroupBy(BindInput(texts), {Col("t")}, {Col("x").Max()}));
    const auto stage = MakePipeline(std::make_shared<Input>(texts, shared), plan, output, true, 1, 1 << 20, {}, {.spill = true});
    std::weak_ptr<const StoredRows> rows;
    int steps = 0;
    const auto query = RuntimeAccess::Start(session, [&](QueryState& state, size_t index) {
      if (!steps) {
        auto stored = std::make_shared<StoredRows>(std::make_shared<BudgetResource>(state.budget()), SpillFile(state.budget()->state()->ledger));
        for (int64_t first = 0; first < kTexts; first += kFrame) {
          const auto numbers = FixtureBatch(schema, {Range(first, first + kFrame)});
          std::string text(600, 'x');
          const std::vector<Column> columns{MakeStrings(state.budget(), kFrame, 4, [&](size_t i) {
            text.replace(0, 4, std::to_string(1000 + first + i));
            return StringValue(text);
          }), Columns(numbers)[0]};
          CHECK(SpillWriter::TryWrite(stored->file, MakeBatch(state.budget(), texts, kFrame, columns), state.budget()));
        }
        stored->pieces.push_back({0, stored->file.size(), 0, stored->file.size()});
        rows = stored;
        shared->stored = std::move(stored);
        shared->output->finished = true;
      }
      const auto result = stage.invoke(state, index);
      shared->stored.reset();
      if (++steps == cancel_after) {
        stage.cancel_sources();
        // After a step that waits for the file, a read can still be on its way.
        if (result == InvokeResult::Ready) kept |= !rows.expired();
      }
      return output->table ? InvokeResult::Finished : result;
    }, 1 << 20, [output] { output->Fail(); }, 1);
    query->Wait();
    ended = steps < cancel_after;
    CHECK(rows.expired());
    // The rows up to some place, each once.
    auto found = Values(*output->table, 1);
    std::ranges::sort(found);
    CHECK(found == Range(0, static_cast<int64_t>(found.size())));
    CHECK(!ended || found.size() == kTexts);
  }
  CHECK(kept);
}
}  // namespace

int main() {
  RUN(AFailedWriteKeepsTheFile());
  RUN(RowsGoToDisk());
  RUN(AFullDiskIsNoError());
  RUN(HalfOfTheRoomIsForOthers());
  RUN(RowsOfAHostFunctionCount());
  RUN(RowsThatFitStayInMemory());
  RUN(ALargeBatchDoesNotWait());
  RUN(RowsOfTheApplicationDoNotPileUp());
  RUN(ACopyThatDoesNotFitIsMadeInParts());
  RUN(AMissedContextIsMadeUpFor());
  RUN(AProducerWithoutAPlaceHearsOfThem());
  RUN(AnotherContextComesAfterAFailedStart());
  RUN(AnotherContextComesAfterAFailedStep());
  RUN(LargeTextsLeaveTheChannel());
  RUN(AReaderLetsGoOfItsLastRows());
  RUN(TheLastReaderFreesTheRows());
  RUN(AStoppedReaderFreesTheRows());
  RUN(AReaderThatIsStoppedInAStepLetsGoAtItsEnd());
  for (const size_t readers : {2, 4}) RUN(ReadersLeaveRoomForEachOther(readers));
  RUN(APieceKnowsItsSizeInMemory());
  RUN(ACancelLeavesTheRestOfABatch());
  RUN(ManySmallBatches());
  RUN(CancelledWhileTheRowsAreOnDisk());
  RUN(AReaderCanStopEarly());
}
