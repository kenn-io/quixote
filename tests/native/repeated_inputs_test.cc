// SPDX-License-Identifier: MIT
// What a query does with an input that it reads several times, that never ends, that is cancelled or that is too large, and
// which memory the columns of its result share. Which plan it has is in join_plans_test.
#include <atomic>
#include <filesystem>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "batch.h"
#include "batches_source.h"
#include "check.h"
#include "controlled_source.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;

Table IntTable(std::vector<std::string> names, const std::vector<Cells>& columns) {
  Schema schema;
  for (auto& name : names) schema.fields.push_back({std::move(name), Type::Int64, true, {}});
  return Table::FromBatches(schema, {FixtureBatch(schema, columns)});
}

// Gives the same rows again and again.
class Endless final : public BatchSource {
 public:
  explicit Endless(const Table& table) : batch_(FirstBatch(table)) {}
  const Schema& schema() const override { return batch_.schema(); }
  std::optional<Batch> Next() override { return batch_; }
  void RequestCancel() noexcept override {}

 private:
  Batch batch_;
};

bool Has(std::string_view text, std::string_view part) { return text.find(part) != text.npos; }

void NothingIsLeft(const std::shared_ptr<Runtime>& runtime) {
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

template <class F>
void Fails(ErrorCode code, const std::string& part, F call) {
  try { call(); }
  catch (const EngineError& error) {
    if (error.code() != code || !Has(error.what(), part)) std::cerr << error.what() << '\n';
    CHECK(error.code() == code && Has(error.what(), part));
    return;
  }
  CHECK(false);
}

void WhatNeverEndsGivesItsFirstRows() {
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime);
  session.RegisterTable("t", IntTable({"x", "y"}, {{1, 3}, {2, 4}}));
  const auto rows = IntTable({"x", "y"}, {{1, 1}, {2, 2}});
  const std::string all = "SELECT * FROM endless";
  // Each level reads the one before it twice.
  for (const auto& [first, before, after] : std::vector<std::array<std::string, 3>>{
           {all, "", ""}, {all, "SELECT c.* FROM (", ") c JOIN t USING (x) WHERE c.y > 0"}, {"SELECT e.* FROM endless e JOIN ends USING (x)", "", ""},
           {"SELECT e.* FROM (" + all + ") e JOIN (" + all + " LIMIT 1) one USING (x)", "", ""}}) {
    auto sql = "WITH c0 AS (" + first + ")";
    for (int i = 0; i < 9; ++i) {
      const auto below = "SELECT * FROM c" + std::to_string(i);
      sql += ", c" + std::to_string(i + 1) + " AS (" + before + below + " UNION ALL " + below + after + ")";
    }
    const auto found = session.Sql(sql + " SELECT * FROM c9 LIMIT 1", {{"endless", session.FromSource(std::make_shared<Endless>(rows))},
                                                                      {"ends", session.FromSource(std::make_shared<BatchesSource>(rows))}}).Collect();
    CHECK(Values(found, 0) == Cells{1} && Values(found, 1) == Cells{2});
  }
}

void AStreamCanBeTheLargeSide() {
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime);
  session.RegisterTable("some", IntTable({"x"}, {{3, 3, {}, 50'000}}));
  const auto large = InBatchesOf(1000, session.Sql("SELECT nullif(range, 7000) AS x FROM range(20000)").Collect());
  for (const auto& [operation, rows] : std::vector<std::pair<std::string, Cells>>{{"INTERSECT", {3, {}}}, {"EXCEPT", {50'000}}})
    CHECK(Values(session.Sql("SELECT x FROM some " + operation + " SELECT x FROM s ORDER BY x NULLS LAST",
                             {{"s", session.FromSource(std::make_shared<BatchesSource>(large))}}).Collect()) == rows);
}

// Without keys every row of one side meets every row of the other.
void JoinsWithoutKeys(const std::filesystem::path& folder) {
  const auto runtime = MakeTestRuntime({4, 1, 256 << 20, folder});
  Session session(runtime);
  const auto left = IntTable({"i"}, {{1, 2, 3, 3, {}}});
  Fails(ErrorCode::Invalid, "needs a filter", [&] { (void)session.FromTable(left).Join(session.FromTable(left), {}, {}, JoinType::Left); });
  Fails(ErrorCode::Invalid, "key counts", [&] { (void)session.FromTable(left).Join(session.FromTable(left), {"i"}, {}, JoinType::Left, Col("i").Less(Col("i_right"))); });
  for (const auto type : {JoinType::Left, JoinType::Right, JoinType::Full, JoinType::LeftAnti}) {
    // The left side never ends, so only the cancel can stop the query.
    auto stream = session.FromSource(std::make_shared<Endless>(left)).Join(session.Sql("SELECT range AS j FROM range(64)"), {}, {}, type, Lit(type != JoinType::LeftAnti)).Stream();
    CHECK(stream.Next()->num_rows() > 0);
    session.Cancel();
    Fails(ErrorCode::Cancelled, "", [&] { while (stream.Next()) {} });
    stream.Close();
    NothingIsLeft(runtime);
    // The rows that stay in memory are computed, so they count.
    const auto large = session.Sql("SELECT range + 1 AS j FROM range(200000)");
    Fails(ErrorCode::ResourceLimit, "", [&] { (void)session.FromTable(left).Join(large, {}, {}, type, Col("i").Greater(Col("j"))).Collect({.memory_limit = 1 << 20}); });
    NothingIsLeft(runtime);
  }
}

// A source that a join reads for both of its sides.
void ACancelDuringAPull() {
  struct Waiting final : BatchSource {
    Waiting(ControlledCall& call, std::atomic<bool>& released) : call(call), released(released), batch(FirstBatch(IntTable({"k"}, {{1}}))) {}
    ~Waiting() override { released = true; }
    const Schema& schema() const override { return batch.schema(); }
    std::optional<Batch> Next() override { call(); return batch; }
    void RequestCancel() noexcept override {}
    ControlledCall& call;
    std::atomic<bool>& released;
    Batch batch;
  };
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  ControlledCall call;
  std::atomic<bool> released = false;
  {
    Session session(runtime);
    const auto shared = session.FromSource(std::make_shared<Waiting>(call, released));
    std::thread cancel([&] { call.entered.wait(); session.Cancel(); call.release.count_down(); });
    Fails(ErrorCode::Cancelled, "", [&] { (void)shared.Join(shared, {"k"}, {"k"}).Collect(); });
    cancel.join();
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
  CHECK(released);
}

void KeysShareTheirValues() {
  const auto runtime = MakeTestRuntime({4, 1, 256 << 20});
  Session session(runtime);
  session.RegisterTable("sales", IntTable({"fk", "qty"}, {{1, 2, {}, 2, 7, 2}, {1, 3, 8, 4, 3, 8}}));
  session.RegisterTable("rates", IntTable({"id", "cost"}, {{2, 1, 2}, {4, 7, 1}}));
  const auto rows = session.Sql("SELECT fk, id, qty, cost FROM sales JOIN rates ON fk = id AND qty > cost").Collect();
  CHECK(Values(rows, 0) == Cells(4, 2) && Values(rows, 1) == Cells(4, 2) && Values(rows, 2) == (Cells{3, 4, 8, 8}) && Values(rows, 3) == (Cells{1, 1, 4, 1}));
  for (const auto& batch : rows.batches()) CHECK(detail::Columns(batch)[0].values.data() == detail::Columns(batch)[1].values.data());
  // Two readers of one join know its key under different names, of which one has metadata.
  const Schema named{{{"b", Type::Int64, false, {{"source", "rates"}}}, {"rate", Type::Int64, true, {}}}, {}};
  const auto joined = session.FromTable(IntTable({"a", "units"}, {{24, {}, 24, 25}, {3, 9, 2, 1}}))
                          .Join(session.FromTable(Table::FromBatches(named, {FixtureBatch(named, {{24, 25}, {4, 7}})})), {"a"}, {"b"});
  const auto totals = joined.GroupBy({Col("a")}, {Col("units").Multiply(Col("rate")).Sum().Alias("total")});
  const auto both = joined.Select({Col("b")}).Join(totals, {"b"}, {"a"}).Select({Col("b"), Col("total")}).Collect();
  CHECK(both.schema().fields[0] == named.fields[0]);
  CHECK(Values(both, 0) == (Cells{24, 24, 25}) && Values(both, 1) == (Cells{20, 20, 7}));
  NothingIsLeft(runtime);
}

// A filter on the key of the right side also holds for the key of the left side, so it can leave out parts of its file.
void AKeyUnderAnotherNamePrunes(const std::filesystem::path& folder) {
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime);
  const auto path = (folder / "items.parquet").string();
  WriteParquet(session.FromTable(IntTable({"item", "qty"}, {{1, 2, 3, 3, 5, 6}, {1, 2, 3, 4, 5, 6}})), path, {.row_group_rows = 2, .page_rows = 2});
  // Nobody knows how many rows these have, so the file stays on the left.
  const auto prices = session.FromSource(std::make_shared<BatchesSource>(IntTable({"id", "price"}, {{1, 2, 3, 3, 5, 6}, {4, 3, 2, 5, 8, 10}})));
  const auto chosen = session.FromSource(std::make_shared<BatchesSource>(IntTable({"pick"}, {{3}})));
  const auto found = ScanParquet(session, path).Join(prices, {"item"}, {"id"}).Select({Col("id").Alias("code"), Col("qty"), Col("price")})
                         .Join(chosen, {"code"}, {"pick"}).GroupBy({Col("code")}, {Col("price").Multiply(Col("qty")).Sum().Alias("value")}).Collect({.profile = true});
  CHECK(Values(found, 0) == Cells{3} && Values(found, 1) == Cells{49});
  const auto profile = *found.profile();
  uint64_t pruned = 0;
  for (const auto& op : profile.operators) if (op.name == "ParquetScan") pruned += op.row_groups_pruned;
  CHECK(pruned == 2);
}

// The rows of an INTERSECT can come from the right side, but its columns are those of the left one.
void ColumnsOfSetOperations(const std::filesystem::path& folder) {
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20, folder});
  for (const std::string operation : {"INTERSECT", "EXCEPT"}) {
    for (const auto [left, right] : {std::pair{false, false}, {true, false}, {false, true}, {true, true}}) {
      std::vector<Schema> schemas;
      for (const auto& [few, many] : {std::pair{20'000, 100}, {100, 20'000}, {100, 90}}) {  // The last ones are too small for a join.
        Session session(runtime);
        const auto side = [&](const std::string& name, int rows, bool nullable) {
          const Schema schema{{{name + "x", Type::Int64, nullable, {{"side", name}}}}, {{"table", name}}};
          std::vector<Cells> numbers(1);
          for (int i = 0; i < rows; ++i) numbers[0].push_back(i);
          session.RegisterTable(name, Table::FromBatches(schema, {FixtureBatch(schema, numbers)}));
        };
        side("l", few, left), side("r", many, right);
        const auto query = session.Sql("SELECT lx FROM l " + operation + " SELECT rx FROM r");
        CHECK(Has(query.Explain(), "join") == (std::max(few, many) > 10'000));
        schemas.push_back(query.Collect().schema());
      }
      CHECK(schemas[0] == schemas[2] && schemas[1] == schemas[2]);
      CHECK(schemas[0].fields[0].name == "lx" && schemas[0].fields[0].nullable == (left || right));
    }
    // Both columns can be null. The distinct rows of the left side take several times the limit.
    Session source(runtime), session(runtime, 2 << 20);
    session.RegisterTable("a", source.Sql("SELECT nullif(range, -1) AS x FROM range(300000)").Collect());
    session.RegisterTable("b", source.Sql("SELECT nullif(2 * range, -1) AS x FROM range(450000)").Collect());
    const auto before = runtime->stats().total_spilled_bytes;
    const auto query = session.Sql("SELECT count(*) AS n FROM (SELECT x FROM a " + operation + " SELECT x FROM b) AS t");
    CHECK(Has(query.Explain(), "join"));
    CHECK(Values(query.Collect()) == Cells{150'000});
    CHECK(runtime->stats().total_spilled_bytes > before);
  }
}

// Rows of constants take memory, but a query that reads them one after the other needs less than all of them take.
void ConstantsOverTheLimit() {
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 100'000);
  session.Execute("CREATE TABLE t (a VARCHAR)");
  std::string texts, lists;
  for (int i = 0; i < 300; ++i) {
    const auto text = "'" + std::to_string(100 + i) + std::string(1000, 'x') + "'";
    texts += (i ? ", (" : "(") + text + ")", lists += (i ? ", ([" : "([") + text + "])";
  }
  Fails(ErrorCode::ResourceLimit, "INSERT into t", [&] { session.Execute("INSERT INTO t VALUES " + texts); });
  for (const auto& [rows, value] : {std::pair{texts, "a"}, {lists, "a[1]"}}) {
    const auto found = session.Sql("SELECT count(*) AS c, max(length(" + std::string(value) + ")) AS m FROM (VALUES " + rows + ") v(a)").Collect();
    CHECK(Values(found, 0) == Cells{300} && Values(found, 1) == Cells{1003});
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-repeated-inputs");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  RUN(WhatNeverEndsGivesItsFirstRows());
  RUN(AStreamCanBeTheLargeSide());
  RUN(JoinsWithoutKeys(dir));
  RUN(ACancelDuringAPull());
  RUN(KeysShareTheirValues());
  RUN(AKeyUnderAnotherNamePrunes(dir));
  RUN(ColumnsOfSetOperations(dir));
  RUN(ConstantsOverTheLimit());
}
