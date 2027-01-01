// SPDX-License-Identifier: MIT
// A source can own its rows. Quixote then calls its release function on the thread that lets go of them last. The
// function is code of the application: it can wait for something that the query still has to do, or cancel it. So no
// lock may be held around it that the rest of the query needs.
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#include "batch.h"
#include "check.h"
#include "chosen_order.h"
#include "end_if_stuck.h"
#include "executor.h"
#include "memory.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;

namespace {
// How much a source gives.
struct Size {
  int batches = 16;
  int64_t rows = 100, keys = 10;
  bool texts = false;  // For the keys.
  bool only_keys = false;  // Whether nobody is told when the other column goes. That can be much earlier.
  int other_schema = -1;   // The batch in which the columns have other names than the source has promised.
};
const Schema kSchema{{{"i", Type::Int64, false, {}}, {"k", Type::Int64, false, {}}}, {}};
// With texts for keys, a join replaces the keys of its build side by copies.
const Schema kTexts{{{"i", Type::Int64, false, {}}, {"k", Type::Utf8, false, {}}}, {}};

// Each column of a batch has memory of its own. `release` gets the number of its batch. `read` gets that of the next one,
// at the end the number of batches, and a larger one when the query cancels the source.
class ForeignRows final : public BatchSource {
 public:
  explicit ForeignRows(Size size = {}, std::function<void(int)> release = [](int) {}, std::function<void(int)> read = [](int) {})
      : size_(size), release_(std::move(release)), read_(std::move(read)), schema_(size.texts ? kTexts : kSchema) {}
  ~ForeignRows() override { read_(size_.batches); }
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    const int batch = next_++;
    read_(batch);
    if (batch >= size_.batches) return {};
    const auto rows = size_.rows;
    std::vector<detail::Column> columns;
    for (int c = 0; c < 2; ++c) {
      const std::shared_ptr<std::vector<int64_t>> values(new std::vector<int64_t>(rows), [release = c || !size_.only_keys ? release_ : nullptr, batch](auto* data) {
        if (release) release(batch);
        delete data;
      });
      for (int64_t row = 0; row < rows; ++row) (*values)[row] = c ? (batch * rows + row) % size_.keys : batch * rows + row;
      columns.emplace_back(detail::Buffer::Import(ledger_, values, std::as_bytes(std::span(*values))));
      if (!c || schema_ != kTexts) continue;
      // Each key is a text of eight digits, in the place of its number.
      const auto offsets = std::make_shared<std::vector<int32_t>>(rows + 1);
      for (int64_t row = 0; row <= rows; ++row) (*offsets)[row] = static_cast<int32_t>(8 * row);
      for (auto& value : *values) {
        char digits[8];
        for (int d = 7; d >= 0; --d, value /= 10) digits[d] = static_cast<char>('0' + value % 10);
        std::memcpy(&value, digits, 8);
      }
      columns.back().offsets = detail::Buffer::Import(ledger_, offsets, std::as_bytes(std::span(*offsets)));
    }
    auto schema = schema_;
    if (batch == size_.other_schema) schema.fields[0].name = "other";
    return detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger_, 1 << 20), std::move(schema), rows, columns);
  }
  void RequestCancel() noexcept override { read_(size_.batches + 1); }

 private:
  const Size size_;
  std::function<void(int)> release_, read_;
  const Schema schema_;
  std::shared_ptr<detail::MemoryLedger> ledger_ = std::make_shared<detail::MemoryLedger>();
  int next_ = 0;
};

const std::vector<std::string> kStatements{
    "SELECT i + 1 AS x FROM t",
    "SELECT i, k FROM t",
    "SELECT i FROM t WHERE k > 3",
    "SELECT i FROM t WHERE k > 30",
    "SELECT count(*) AS n, sum(k) AS s FROM t",
    "SELECT k, sum(i) AS s FROM t GROUP BY k",
    "SELECT DISTINCT k FROM t",
    "SELECT acme_same(k) AS x FROM t",
    "SELECT i, acme_same(i + 1) AS x FROM t WHERE k > 3",
    "SELECT i + 1 AS x FROM t LIMIT 1550",
    "SELECT i + 1 AS x FROM t LIMIT 10 OFFSET 1500",
    "SELECT i, k FROM t LIMIT 10 OFFSET 1500",
    "SELECT i, k FROM t ORDER BY k, i",
    "SELECT i, k FROM t ORDER BY i DESC LIMIT 3",
    "SELECT i, sum(k) OVER (ORDER BY i ROWS 2 PRECEDING) AS s FROM t",
    "SELECT i, row_number() OVER (PARTITION BY k ORDER BY i) AS n FROM t",
    "SELECT t.i, u.i AS j FROM t JOIN u USING (k) WHERE u.i < 10",
    "SELECT t.i, u.i AS j FROM u JOIN t USING (k) WHERE u.i < 10",
    "SELECT t.i, u.i AS j FROM t LEFT JOIN (SELECT i, k FROM u WHERE i < 5) AS u USING (k)",
    "SELECT t.i, u.i AS j FROM t FULL JOIN (SELECT i, k + 5 AS k FROM u WHERE i < 10) AS u USING (k)",
    "SELECT i, j FROM latest",
    "SELECT i, n FROM around",
    "SELECT i FROM t WHERE k IN (SELECT k FROM u)",
    "SELECT count(*) AS n FROM t WHERE k IN (SELECT k FROM u)",
    "SELECT i FROM t WHERE k NOT IN (SELECT k FROM u WHERE k > 5)",
    "SELECT i FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
    "SELECT i FROM t WHERE EXISTS (SELECT 1 FROM u)",
    "SELECT i FROM t UNION ALL SELECT i FROM u",
    "SELECT k FROM t UNION SELECT k FROM u",
    "SELECT k FROM t INTERSECT SELECT k FROM u",
    "SELECT i FROM t EXCEPT SELECT i FROM u",
    "SELECT i FROM t EXCEPT ALL SELECT i FROM u",
    "WITH c AS (SELECT i, k FROM t) SELECT count(*) AS n FROM c AS a JOIN c AS b USING (i)",
    "WITH c AS (SELECT i, k FROM t) SELECT i FROM c UNION ALL SELECT k FROM c",
    "WITH c AS (SELECT i, k FROM t) (SELECT i FROM c LIMIT 5) UNION ALL (SELECT k FROM c LIMIT 1550)",
};

// Calls a function of the application, which hands its rows back.
class SameRows final : public FunctionEvaluator {
 public:
  Batch Evaluate(const Batch& arguments) override { return arguments; }
  void RequestCancel() noexcept override {}
};
void RegisterSame(Session& session) {
  session.RegisterFunction("acme_same", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<SameRows>(); }});
}

// The first batches are enough for a limit in these. Nobody asks for a later one.
const std::vector<std::string> kShortStatements{
    "SELECT i FROM t LIMIT 5",
    "SELECT k FROM t GROUP BY k LIMIT 3",
    "SELECT t.i, u.i AS j FROM t JOIN (SELECT * FROM u LIMIT 3) AS u ON t.i < u.i",
    "WITH c AS (SELECT i, k FROM t) SELECT i FROM c LIMIT 5",
};

// The build side keeps its rows of the application, and can only let go of parts of them, or of all of them at the end.
const std::vector<std::string> kJoins{
    "SELECT count(*) AS n FROM u JOIN t USING (k)",
    "SELECT count(*) AS n FROM u LEFT JOIN t USING (k)",
    "SELECT count(*) AS n FROM u RIGHT JOIN t USING (k)",
    "SELECT count(*) AS n FROM u FULL JOIN t USING (k)",
    "SELECT count(*) AS n FROM u WHERE k IN (SELECT k FROM t)",
    "SELECT count(*) AS n FROM u WHERE k NOT IN (SELECT k FROM t WHERE i % 3 = 0)",
    "SELECT sum(u.i) AS n FROM u JOIN t USING (k)",
    "ASOF",
};

Query Statement(Session& session, const std::string& statement) {
  if (statement.find("acme_same") != std::string::npos) RegisterSame(session);
  if (statement != "ASOF") return session.Sql(statement);
  return session.Sql("SELECT count(*) AS n FROM joined",
                     {{"joined", session.Sql("SELECT i, k FROM u").AsofJoin(session.Sql("SELECT i AS j, k AS key FROM t"), {"k"}, {"key"}, "i", "j")}});
}

// Joins that SQL has no words for.
void RegisterSeriesJoins(Session& session) {
  const auto left = session.Sql("SELECT i, k FROM t"), right = session.Sql("SELECT i AS j, k FROM u");
  session.RegisterQuery("latest", left.AsofJoin(right, {"k"}, {"k"}, "i", "j"));
  session.RegisterQuery("around", left.WindowJoin(right, {"k"}, {"k"}, "i", "j", {Col("j").Count().Alias("n")}, {-20, 20}));
}

bool ReadsU(const std::string& statement) {
  return statement.find(" u") != std::string::npos || statement.ends_with(" latest") || statement.ends_with(" around");
}

uint64_t Rows(Session& session, const std::string& statement) {
  uint64_t rows = 0;
  auto stream = Statement(session, statement).Stream({.max_contexts = 4});
  while (auto batch = stream.Next()) rows += batch->num_rows();
  return rows;
}

// The release function of a batch waits until the source has been asked for a later one, or for none any more. This is
// so much later that all steps have to go on for it. With one of the first batches, that includes the context which
// alone can start the build of a join. It does not wait on the thread that takes the results, because the query cannot
// go on without it.
void Waits(const std::shared_ptr<Runtime>& runtime, const std::string& statement, const std::string& waiting,
           uint64_t limit = 32 << 20, Size size = {}, const std::vector<int>& batches = {0, 1, 2, 3, 4, 5}) {
  for (const int waits : batches) {
    // The session keeps the source, so it goes first.
    std::latch asked(1);
    std::atomic<bool> done = false;
    Session session(runtime, limit);
    const auto source = std::make_shared<ForeignRows>(size,
        [&, caller = std::this_thread::get_id()](int batch) { if (batch == waits && std::this_thread::get_id() != caller) asked.wait(); },
        [&](int batch) { if (batch >= size.batches * 3 / 4 && !done.exchange(true)) asked.count_down(); });
    const auto other = std::make_shared<ForeignRows>(size);
    for (const std::string name : {"t", "u"}) session.RegisterQuery(name, session.FromSource(name == waiting ? source : other));
    RegisterSeriesJoins(session);
    Rows(session, statement);
  }
}

// The release function of a batch of the build side, `t`, waits until the caller has the result. The build side goes when
// the join is over. The next stage must know that by then, or there is no result.
void WaitsForTheResult(const std::shared_ptr<Runtime>& runtime, const std::string& statement, uint64_t limit, Size size) {
  std::latch received(1);
  std::atomic<bool> done = false;
  const auto go_on = [&] { if (!done.exchange(true)) received.count_down(); };
  Session session(runtime, limit);
  // A query that fails has no result, and cancels its source. Then nobody waits, and the test ends with the error.
  session.RegisterQuery("t", session.FromSource(std::make_shared<ForeignRows>(size,
      [&, caller = std::this_thread::get_id()](int batch) { if (batch == 5 && std::this_thread::get_id() != caller) received.wait(); },
      [&](int batch) { if (batch > size.batches) go_on(); })));
  session.RegisterQuery("u", session.FromSource(std::make_shared<ForeignRows>(size)));
  auto stream = Statement(session, statement).Stream({.max_contexts = 4});
  CHECK(stream.Next()->num_rows() == 1);
  go_on();
  CHECK(!stream.Next());
}

// The same for a batch of the left side, `t`. A context lets go of it when the first join is done with it, goes on with the rows in the
// second join, and holds some of them there when its step ends. The function runs after the step, so another thread can go on with that
// context. In the middle of the step nobody could, and there would be no result.
const std::vector<std::string> kLeftSides{
    "SELECT sum(u.i + v.i) AS n FROM t JOIN u USING (k) JOIN v USING (k)",
    "SELECT sum(u.i + v.i) AS n FROM t LEFT JOIN u USING (k) LEFT JOIN v USING (k)",
};
void LeftSideWaitsForTheResult(const std::shared_ptr<Runtime>& runtime, const std::string& statement) {
  // Only one column of a batch tells when it goes. With two of them, two threads could wait for one batch.
  const Size size{.batches = 6, .rows = 200, .only_keys = true}, one{.batches = 1, .rows = 100};
  for (int waits = 0; waits < size.batches; ++waits) {
    std::latch received(1);
    std::atomic<bool> done = false;
    const auto go_on = [&] { if (!done.exchange(true)) received.count_down(); };
    Session session(runtime, 32 << 20);
    session.RegisterQuery("t", session.FromSource(std::make_shared<ForeignRows>(size,
        [&, caller = std::this_thread::get_id()](int batch) { if (batch == waits && std::this_thread::get_id() != caller) received.wait(); },
        [&](int batch) { if (batch > size.batches) go_on(); })));  // As above, if the query fails.
    for (const std::string name : {"u", "v"}) session.RegisterQuery(name, session.FromSource(std::make_shared<ForeignRows>(one)));
    auto stream = session.Sql(statement).Stream({.max_contexts = 2});
    CHECK(stream.Next()->num_rows() == 1);
    go_on();
    CHECK(!stream.Next());
  }
}

// The query fails, for example because there is not enough memory. The release function of a batch waits until the source
// has nothing more to do. If the step that fails holds this batch, the query has to know of the error before, or nobody
// tells the source. Returns whether the release function has waited.
bool Fails(const std::shared_ptr<Runtime>& runtime, const std::string& statement, uint64_t limit, Size size, int waits) {
  std::latch over(1);
  std::atomic<bool> done = false, waited = false;
  Session session(runtime, limit);
  session.RegisterQuery("t", session.FromSource(std::make_shared<ForeignRows>(size,
      [&, caller = std::this_thread::get_id()](int batch) {
        if (batch != waits || std::this_thread::get_id() == caller) return;
        waited = true;
        over.wait();
      },
      [&](int batch) { if (batch >= size.batches && !done.exchange(true)) over.count_down(); })));
  session.RegisterQuery("u", session.FromSource(std::make_shared<ForeignRows>(size)));
  RegisterSeriesJoins(session);
  try { Rows(session, statement); }
  catch (const EngineError& error) { CHECK(error.code() == (size.other_schema < 0 ? ErrorCode::ResourceLimit : ErrorCode::Type)); }
  return waited;
}

// The release function of a batch cancels the query. The query ends, with the error or because it was done anyway.
void Cancels(const std::shared_ptr<Runtime>& runtime, const std::string& statement, int at) {
  Session session(runtime, 32 << 20);
  for (const std::string name : {"t", "u"})
    session.RegisterQuery(name, session.FromSource(std::make_shared<ForeignRows>(Size{}, [&](int batch) { if (batch == at) session.Cancel(); })));
  RegisterSeriesJoins(session);
  try { Rows(session, statement); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
}

// That a step has let go of such rows is no news for the others, so nobody is woken for it. Whoever sleeps has to be awake in time all
// the same: when all sleep, there is nothing left that one of them could do.
// With little memory, steps also wait for the memory of others. That of the application is not among it: no query has to pay for it.
void NobodySleepsBesideWork(const std::string& statement, uint64_t limit, uint64_t seeds) {
  const auto directory = MakeTestDirectory("quixote-release-wakes");
  const auto with_rows = [&](const std::shared_ptr<Runtime>& runtime, const auto& run) {
    Session session(runtime, 32 << 20);
    for (const std::string name : {"t", "u"}) session.RegisterQuery(name, session.FromSource(std::make_shared<ForeignRows>()));
    RegisterSeriesJoins(session);
    return run(session);
  };
  const auto rows = with_rows(MakeTestRuntime({1, 1, 64 << 20}), [&](Session& session) { return Rows(session, statement); });
  for (uint64_t seed = 0; seed < seeds; ++seed) {
    const auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, directory}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    try {
      CHECK(with_rows(runtime, [&, order = order](Session& session) { return order->RunForASlowCaller(session, Statement(session, statement), limit); }) == rows);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    } catch (const std::exception& error) {
      throw std::runtime_error("seed " + std::to_string(seed) + " of " + statement + ": " + error.what());
    }
  }
  CHECK(std::filesystem::remove(directory));
}
}  // namespace

int main(int argc, char** argv) {
  const EndIfStuck watch(std::chrono::seconds(80));  // Four threads for twenty seconds.
  const auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  const std::string only = argc > 1 ? argv[1] : "";
  for (const auto& statement : kStatements) {
    if (!only.empty() && only != statement) continue;
    std::cerr << statement << "\n";
    for (const uint64_t limit : {32 << 20, 600 << 10, 200 << 10}) NobodySleepsBesideWork(statement, limit, 3);
    Waits(runtime, statement, "t");
    if (ReadsU(statement)) Waits(runtime, statement, "u");
  }
  // With one thread for all calls of the application. If a call held rows for longer than it has to, their release
  // function would wait on that thread for the next call.
  const auto narrow = detail::RuntimeAccess::Make({4, 1, 64 << 20}, MakeTestExecutor,
                                                  [] { return detail::MakeWaitingThreads(std::chrono::hours(1), 1); });
  for (const auto& statement : kStatements) {
    if (!only.empty() && only != statement) continue;
    // A call has to keep its rows until it is over.
    if (statement.find("acme_same") != std::string::npos) continue;
    std::cerr << "one thread: " << statement << "\n";
    Waits(narrow, statement, "t");
    if (ReadsU(statement)) Waits(narrow, statement, "u");
  }
  for (const auto* statements : {&kStatements, &kShortStatements})
    for (const auto& statement : *statements)
      if (only.empty() || only == statement)
        for (const int at : {0, 3, Size{}.batches - 1}) Cancels(runtime, statement, at);
  for (const auto& statement : kLeftSides) {
    if (!only.empty() && only != statement) continue;
    std::cerr << "left side: " << statement << "\n";
    LeftSideWaitsForTheResult(runtime, statement);
  }
  // The I/O threads read both sides, write what does not fit, and can wait in a release function.
  const auto directory = MakeTestDirectory("quixote-release");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  const auto spilling = MakeTestRuntime({4, 4, 64 << 20, directory, 64 << 20});
  const auto joins = [&](const std::shared_ptr<Runtime>& on, const std::string& statement, bool texts, uint64_t limit) {
    if (!only.empty() && only != statement) return;
    std::cerr << statement << (on == spilling ? ", can spill" : "") << (texts ? ", texts" : "") << ", " << (limit >> 20) << " MiB\n";
    const Size size{.batches = 48, .rows = 330, .keys = 5000, .texts = texts, .only_keys = true};
    // Each query on disk makes 33 files, and there are machines on which a file takes several milliseconds.
    const std::vector<int> batches = on == spilling ? std::vector{0, 5} : std::vector{0, 1, 2, 3, 4, 5};
    for (const std::string side : {"t", "u"}) Waits(on, statement, side, limit, size, batches);
    WaitsForTheResult(on, statement, limit, size);
  };
  // With 1 MiB, a join copies text keys as they come, and writes to disk if it can. With 32 MiB, tasks copy them. That is
  // the same for keys that are numbers, except in the as-of join, which keeps all rows in memory.
  for (const auto& statement : kJoins) for (const bool texts : {false, true}) {
    if (statement != "ASOF") joins(runtime, statement, texts, 1 << 20);
    if (statement == "ASOF" || texts) joins(runtime, statement, texts, 32 << 20);
  }
  // On disk, all kinds of joins do the same with the rows of the application, so two are enough.
  joins(spilling, "SELECT count(*) AS n FROM u JOIN t USING (k)", false, 1 << 20);
  joins(spilling, "SELECT count(*) AS n FROM u FULL JOIN t USING (k)", true, 1 << 20);
  CHECK(!only.empty() || spilling->stats().total_spilled_bytes > 0);
  int waited = 0;
  // The short statements are not among these: with enough memory, nobody would ask for the batch that a release function waits for.
  for (const auto* statements : {&kStatements, &kJoins})
    for (const auto& statement : *statements) {
      if (!only.empty() && only != statement) continue;
      std::cerr << "with too little memory: " << statement << "\n";
      const bool texts = statements == &kJoins;
      // Joins, groups and set operations fail with rows of the application at nearly every limit up to 300 KB. Filters,
      // sorts, windows and calls do so only at some up to 30 KB, and these were found by trying.
      for (const uint64_t limit : {11'000, 13'500, 17'400, 24'600, 118'000, 230'000})
        for (const int waits : {0, 3})
          waited += Fails(runtime, statement, limit, {.batches = 48, .rows = 330, .keys = 5000, .texts = texts, .only_keys = true}, waits);
    }
  // The threads that read a source are no workers. When such a read fails, it holds a batch.
  for (const std::string statement : {"SELECT i FROM t", "WITH c AS (SELECT i, k FROM t) SELECT i FROM c UNION ALL SELECT k FROM c"}) {
    if (!only.empty() && only != statement) continue;
    std::cerr << "with another schema: " << statement << "\n";
    for (int i = 0; i < 20; ++i) CHECK(Fails(runtime, statement, 32 << 20, {.other_schema = i % 5}, i % 5));
  }
  std::cerr << waited << " waited\n";
  CHECK(!only.empty() || waited > 0);
  for (const auto& on : {runtime, spilling}) {
    const auto stats = on->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
  }
}
