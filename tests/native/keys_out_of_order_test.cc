// SPDX-License-Identifier: MIT
// Contexts that meet all keys in order keep their own groups, which then need no merge. That pays only if the whole input is in
// order. Several files that are each sorted by the same key are not.
#include "array_fixture.h"
#include "check.h"
#include "chosen_order.h"
#include "query.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "radix_group.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <optional>
#include <string>
#include <vector>
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace quixote::detail;
namespace {
// Each thread gets a batch, which is as large as a thread takes at once, so that the keys of every batch can be in order.
constexpr int64_t kBatchRows = 16'000, kRows = 4 * kBatchRows;
using Keys = std::function<Cell(int64_t row)>;

Table Rows(const Keys& key, Type type, int64_t first = 0, int64_t rows = kRows, bool nullable = false) {
  const Schema schema{{{"k", type, nullable, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
  std::vector<Batch> batches;
  for (int64_t row = first; row < first + rows;) {
    std::vector<Cell> keys, values;
    for (const auto end = std::min(row + kBatchRows, first + rows); row < end; ++row) keys.push_back(key(row)), values.push_back(row);
    const auto batch = FixtureBatch(schema, {std::move(keys), std::move(values)});
    std::vector<Column> columns(Columns(batch).begin(), Columns(batch).end());
    if (!nullable) columns[0].validity = {};  // As from an application. Only such keys are kept without a lookup.
    batches.push_back(MakeBatch(budget, schema, batch.num_rows(), columns));
  }
  return Table::FromBatches(schema, std::move(batches));
}

bool MadePartitions(const std::optional<QueryProfile>& profile) {
  return std::ranges::any_of(profile->spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; });
}

// Four contexts take their steps in an order that the seed chooses. With threads that run at the same time, one could still look at the order
// of the keys while the others read the last rows, and then partitions are no use any more.
struct Steps {
  Steps() : made(ChosenOrder::Make({4, 1, 512 << 20}, ChosenOrder::Calls::AreSteps)), session(made.first, 384 << 20) {}
  Table Run(const std::string& sql) {
    made.second->Seed(seed++);
    auto query = QueryAccess::StartCollect(session.Sql(sql), {.max_contexts = 4, .profile = true});
    made.second->RunAll();
    auto result = query.Finish();
    made.second->RunAll();
    return result;
  }
  const std::pair<std::shared_ptr<Runtime>, ChosenOrder*> made;
  Session session;
  uint64_t seed = 0;
};

// Groups the first rows, checks each group, and returns whether the grouping made partitions.
bool Partitions(Steps& steps, const std::string& from, const Keys& key, int64_t rows = kRows) {
  std::map<Cell, std::pair<int64_t, int64_t>> expected;
  for (int64_t row = 0; row < rows; ++row) {
    auto& [n, sum] = expected[key(row)];
    ++n, sum += row;
  }
  const auto result = steps.Run("SELECT k, count(*) AS n, sum(v) AS s FROM " + from + " GROUP BY k");
  const auto keys = Values(result, 0), counts = Values(result, 1), sums = Values(result, 2);
  CHECK(keys.size() == expected.size());
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto group = expected.extract(keys[i]);  // Each comes once.
    CHECK(group && group.mapped() == std::pair(*counts[i], *sums[i]));
  }
  return MadePartitions(result.profile());
}

struct FewGroups {
  FewGroups() { PartitionedGroupingActivationGroups() = 50; }
  ~FewGroups() { PartitionedGroupingActivationGroups() = 0; }
};

struct Case {
  const char* name;
  Keys key;
  bool partitions;
};
const std::vector<Case> kCases{
    {"in order", [](int64_t r) { return Cell(r * 3); }, false},
    {"in order, three rows each", [](int64_t r) { return Cell(r / 3 * 7 - 100'000); }, false},
    {"in order, 150 rows each", [](int64_t r) { return Cell(r / 150); }, false},
    {"two times", [](int64_t r) { return Cell(r % (kRows / 2)); }, true},
    {"four times", [](int64_t r) { return Cell(r % kBatchRows * 1'003 - 5'000'000); }, true},
    {"a few come again", [](int64_t r) { return Cell(r - r / kBatchRows * 150); }, false},
    {"many come again", [](int64_t r) { return Cell(r - r / kBatchRows * 5'000); }, true},
    {"none comes again, but the halves are swapped", [](int64_t r) { return Cell((r + kRows / 2) % kRows); }, true}};

void ATableShowsItsOrder() {
  const FewGroups few;
  Steps steps;
  auto& session = steps.session;
  for (const auto& [name, key, partitions] : kCases)
    for (const auto type : {Type::Int64, Type::Int32}) {
      session.RegisterTable("t", Rows(key, type));
      if (Partitions(steps, "t", key) != partitions) throw std::runtime_error(std::string("a table, ") + name);
    }
  // Of parts that each have all keys, a condition can leave one.
  const auto& each = kCases[4].key;
  session.RegisterTable("t", Rows(each, Type::Int64));
  for (const int64_t left : {1, 3})
    CHECK(Partitions(steps, "t WHERE v < " + std::to_string(left * kBatchRows), each, left * kBatchRows) == (left > 1));
  // Without a key in a row nobody can tell anything from it, and the others still show it.
  const Keys with_null = [](int64_t r) { return r % 97 == 0 ? Cell() : Cell(r % (kRows / 2)); };
  session.RegisterTable("t", Rows(with_null, Type::Int64, 0, kRows, true));
  Partitions(steps, "t", with_null);
  // An expression over the key is not looked at, and has the right groups.
  const Keys again = [](int64_t r) { return Cell(r % (kRows / 2)); };
  session.RegisterTable("t", Rows([&](int64_t r) { return Cell(*again(r) - 1); }, Type::Int64));
  Partitions(steps, "(SELECT k + 1 AS k, v FROM t) AS q", again);
}

// 60,000 groups are enough here, so nobody gets to the last rows, on which the condition fails. A look at some rows must not get there either.
void ALookDoesNotFail() {
  const FewGroups few;
  constexpr int64_t rows = 12 * kBatchRows;
  const auto table = Rows([](int64_t r) { return Cell(r); }, Type::Int64, 0, rows);
  for (uint64_t seed = 0; seed < 4; ++seed) {
    const auto [runtime, order] = ChosenOrder::Make({3, 1, 512 << 20}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session session(runtime, 256 << 20);
    session.RegisterTable("t", table);
    auto stream = session.Sql("SELECT k FROM t WHERE v + " + std::to_string(INT64_MAX - rows + kBatchRows) + " > 0 GROUP BY k LIMIT 60000").Stream();
    CHECK(order->TakeAll(stream) == 60000);
  }
}

// The threads also count the groups of all of them together, and make partitions before one has as many as it may keep. Here each
// gets about 80,000 of the 131,072. Keys fall for the first time near the end, where the threads would keep what they have.
void TheCountOfAllGroupsGoesByItToo() {
  constexpr int64_t rows = 4 * GroupCensus::kFewestContextRows;
  Steps steps;
  for (const int64_t groups : {rows, rows / 10 * 9}) {
    Session maker(MakeTestRuntime({2, 1, 512 << 20}), 384 << 20);
    steps.session.RegisterTable("many", InBatchesOf(kBatchRows, maker.Sql("SELECT range % " + std::to_string(groups) + " * 1000003 AS k FROM range(" + std::to_string(rows) + ")").Collect()));
    const auto result = steps.Run("SELECT k, count(*) AS n FROM many GROUP BY k");
    CHECK(result.num_rows() == uint64_t(groups));
    const auto keys = Values(result, 0), counts = Values(result, 1);
    for (size_t i = 0; i < keys.size(); ++i) CHECK(*counts[i] == (*keys[i] / 1'000'003 < rows - groups ? 2 : 1));
    CHECK(MadePartitions(result.profile()) == (groups < rows));
  }
}

#ifdef QUIXOTE_TEST_PARQUET
// The same rows in one file or several, whose row groups have the smallest and the largest key.
void FilesShowTheirOrder() {
  const FewGroups few;
  const auto directory = MakeTestDirectory("quixote-keys-out-of-order");
  Steps steps;
  auto& session = steps.session;
  EnableParquetSql(session);
  Session writer(MakeTestRuntime({2, 1, 512 << 20}), 256 << 20);
  for (const auto& [name, key, partitions] : kCases)
    for (const int64_t files : {1, 2, 4}) {
      for (int64_t file = 0; file < files; ++file)
        WriteParquet(writer.FromTable(Rows(key, Type::Int64, file * kRows / files, kRows / files)), (directory / (std::to_string(file) + ".parquet")).string(), {.row_group_rows = 8'000, .page_rows = 8'000});
      if (Partitions(steps, "'" + (directory / "*.parquet").string() + "'", key) != partitions) throw std::runtime_error(std::to_string(files) + " files, " + name);
      for (int64_t file = 0; file < files; ++file) CHECK(std::filesystem::remove(directory / (std::to_string(file) + ".parquet")));
    }
  // Of files that each have all keys, a condition can leave one.
  const auto& each = kCases[4].key;
  for (int64_t file = 0; file < 4; ++file)
    WriteParquet(writer.FromTable(Rows(each, Type::Int64, file * kBatchRows, kBatchRows)), (directory / (std::to_string(file) + ".parquet")).string(), {.row_group_rows = 8'000, .page_rows = 8'000});
  const auto files = "'" + (directory / "*.parquet").string() + "' ";
  for (const int64_t left : {1, 3})
    CHECK(Partitions(steps, files + "WHERE v < " + std::to_string(left * kBatchRows), each, left * kBatchRows) == (left > 1));
  for (int64_t file = 0; file < 4; ++file) CHECK(std::filesystem::remove(directory / (std::to_string(file) + ".parquet")));
  CHECK(std::filesystem::remove(directory));
}
#endif
}  // namespace

int main() try {
  RUN(ATableShowsItsOrder());
  RUN(ALookDoesNotFail());
  RUN(TheCountOfAllGroupsGoesByItToo());
#ifdef QUIXOTE_TEST_PARQUET
  RUN(FilesShowTheirOrder());
#endif
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
