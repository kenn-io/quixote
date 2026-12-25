// SPDX-License-Identifier: MIT
// A source can own its rows. Quixote then calls its release function on the thread that lets go of them last. The
// function is code of the application: it can wait for something that the query still has to do, or cancel it. So no
// lock may be held around it that the rest of the query needs.
#include <atomic>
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
#include "memory.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;

namespace {
constexpr int kBatches = 16;
const Schema kSchema{{{"i", Type::Int64, false, {}}, {"k", Type::Int64, false, {}}}, {}};
// With texts for keys, a join replaces the keys of its build side by copies.
const Schema kTexts{{{"i", Type::Int64, false, {}}, {"k", Type::Utf8, false, {}}}, {}};

// Each column of a batch has memory of its own. `release` gets the number of its batch.
class ForeignRows final : public BatchSource {
 public:
  explicit ForeignRows(std::function<void(int)> release = [](int) {}, std::function<void(int)> read = [](int) {}, bool texts = false,
                       int64_t rows = 100, int64_t keys = 10)
      : release_(std::move(release)), read_(std::move(read)), schema_(texts ? kTexts : kSchema), rows_(rows), keys_(keys) {}
  ~ForeignRows() override { read_(kBatches); }
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    const int batch = next_++;
    read_(batch);
    if (batch >= kBatches) return {};
    std::vector<detail::Column> columns;
    for (int c = 0; c < 2; ++c) {
      const std::shared_ptr<std::vector<int64_t>> values(new std::vector<int64_t>(rows_), [release = release_, batch](auto* data) {
        release(batch);
        delete data;
      });
      for (int64_t row = 0; row < rows_; ++row) (*values)[row] = c ? (batch * rows_ + row) % keys_ : batch * rows_ + row;
      columns.emplace_back(detail::Buffer::Import(ledger_, values, std::as_bytes(std::span(*values))));
      if (!c || schema_ != kTexts) continue;
      // Each key is a text of eight digits, in the place of its number.
      const auto offsets = std::make_shared<std::vector<int32_t>>(rows_ + 1);
      for (int64_t row = 0; row <= rows_; ++row) (*offsets)[row] = static_cast<int32_t>(8 * row);
      for (auto& value : *values) {
        char digits[8];
        for (int d = 7; d >= 0; --d, value /= 10) digits[d] = static_cast<char>('0' + value % 10);
        std::memcpy(&value, digits, 8);
      }
      columns.back().offsets = detail::Buffer::Import(ledger_, offsets, std::as_bytes(std::span(*offsets)));
    }
    return detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger_, 1 << 20), schema_, rows_, columns);
  }
  void RequestCancel() noexcept override { read_(kBatches); }

 private:
  std::function<void(int)> release_, read_;
  const Schema schema_;
  const int64_t rows_, keys_;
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
  if (statement != "ASOF") return session.Sql(statement);
  return session.Sql("SELECT count(*) AS n FROM joined",
                     {{"joined", session.Sql("SELECT i, k FROM u").AsofJoin(session.Sql("SELECT i AS j, k AS key FROM t"), {"k"}, {"key"}, "i", "j")}});
}

uint64_t Rows(Session& session, const std::string& statement) {
  uint64_t rows = 0;
  auto stream = Statement(session, statement).Stream({.max_contexts = 4});
  while (auto batch = stream.Next()) rows += batch->num_rows();
  return rows;
}

// The release function of a batch waits until the source has been asked for a later one, or for none any more. This is
// so much later that all steps have to go on for it. The batch is not one of the first: only one context can start the
// build of a join, and it could be the one that waits. It does not wait on the thread that takes the results either,
// because the query cannot go on without it.
void Waits(const std::shared_ptr<Runtime>& runtime, const std::string& statement, const std::string& waiting,
           uint64_t limit = 32 << 20, bool texts = false, int64_t rows = 100, int64_t keys = 10) {
  // The session keeps the source, so it goes first.
  std::latch asked(1);
  std::atomic<bool> done = false;
  Session session(runtime, limit);
  const auto source = std::make_shared<ForeignRows>(
      [&, caller = std::this_thread::get_id()](int batch) { if (batch == 5 && std::this_thread::get_id() != caller) asked.wait(); },
      [&](int batch) { if (batch >= 12 && !done.exchange(true)) asked.count_down(); }, texts, rows, keys);
  const auto other = std::make_shared<ForeignRows>([](int) {}, [](int) {}, texts, rows, keys);
  for (const std::string name : {"t", "u"}) session.RegisterQuery(name, session.FromSource(name == waiting ? source : other));
  Rows(session, statement);
}

// The release function of a batch of the build side, `t`, waits until the caller has the result. The build side goes when
// the join is over. The next stage must know that by then, or there is no result.
void WaitsForTheResult(const std::shared_ptr<Runtime>& runtime, const std::string& statement, uint64_t limit, bool texts,
                       int64_t rows, int64_t keys) {
  std::latch received(1);
  Session session(runtime, limit);
  session.RegisterQuery("t", session.FromSource(std::make_shared<ForeignRows>(
      [&, caller = std::this_thread::get_id()](int batch) { if (batch == 5 && std::this_thread::get_id() != caller) received.wait(); },
      [](int) {}, texts, rows, keys)));
  session.RegisterQuery("u", session.FromSource(std::make_shared<ForeignRows>([](int) {}, [](int) {}, texts, rows, keys)));
  auto stream = Statement(session, statement).Stream({.max_contexts = 4});
  CHECK(stream.Next()->num_rows() == 1);
  received.count_down();
  CHECK(!stream.Next());
}

// The release function of a batch cancels the query. The query ends, with the error or because it was done anyway.
void Cancels(const std::shared_ptr<Runtime>& runtime, const std::string& statement, int at) {
  Session session(runtime, 32 << 20);
  for (const std::string name : {"t", "u"})
    session.RegisterQuery(name, session.FromSource(std::make_shared<ForeignRows>([&](int batch) { if (batch == at) session.Cancel(); })));
  try { Rows(session, statement); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
}
}  // namespace

int main(int argc, char** argv) {
  const auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  const std::string only = argc > 1 ? argv[1] : "";
  for (const auto& statement : kStatements) {
    if (!only.empty() && only != statement) continue;
    if (argc > 2) std::cerr << statement << "\n";
    Waits(runtime, statement, "t");
    if (statement.find(" u") != std::string::npos) Waits(runtime, statement, "u");
  }
  for (const auto* statements : {&kStatements, &kShortStatements})
    for (const auto& statement : *statements)
      if (only.empty() || only == statement)
        for (const int at : {0, 3, kBatches - 1}) Cancels(runtime, statement, at);
  // The I/O threads read both sides, write what does not fit, and can wait in a release function.
  const auto directory = MakeTestDirectory("quixote-release");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{directory};
  const auto spilling = MakeTestRuntime({4, 4, 64 << 20, directory, 64 << 20});
  // With 1 MiB, a join copies text keys as they come, and writes to disk if it can. With 32 MiB, tasks copy them.
  for (const auto& statement : kJoins) {
    if (!only.empty() && only != statement) continue;
    for (const auto& on : {runtime, spilling}) for (const bool texts : {false, true}) for (const uint64_t limit : {1 << 20, 32 << 20}) {
      if (argc > 2) std::cerr << statement << (on == spilling ? ", can spill" : "") << (texts ? ", texts" : "") << ", " << (limit >> 20) << " MiB\n";
      for (const std::string side : {"t", "u"}) Waits(on, statement, side, limit, texts, 1000, 5000);
      WaitsForTheResult(on, statement, limit, texts, 1000, 5000);
    }
  }
  CHECK(spilling->stats().total_spilled_bytes > 0);
  for (const auto& on : {runtime, spilling}) {
    const auto stats = on->stats();
    CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
  }
}
