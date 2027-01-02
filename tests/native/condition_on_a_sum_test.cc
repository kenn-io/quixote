// SPDX-License-Identifier: MIT
// A grouping whose next step keeps only some sums leaves out the other groups early if its keys come in order. If they do not, it
// has to be like any other grouping.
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
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <random>
#include <stdexcept>
#include <string>
#include <vector>
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif

using namespace quixote;
using namespace quixote::detail;
namespace {
struct Row {
  Cell key, cents;
};
using Rows = std::vector<Row>;

Table MakeTable(std::span<const Row> rows, Type type, size_t batch_rows) {
  const bool null_keys = std::ranges::any_of(rows, [](const Row& r) { return !r.key; }), null_sums = std::ranges::any_of(rows, [](const Row& r) { return !r.cents; });
  const Schema schema{{{"k", type, null_keys, {}}, {"v", Type::Decimal128(15, 2), null_sums, {}}}, {}};
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 16 << 20);
  std::vector<Batch> batches;
  for (size_t at = 0; at < rows.size(); at += batch_rows) {
    std::vector<Cell> keys, cents;
    for (const auto& row : rows.subspan(at, std::min(batch_rows, rows.size() - at))) keys.push_back(row.key), cents.push_back(row.cents);
    const auto batch = FixtureBatch(schema, {std::move(keys), std::move(cents)});
    std::vector<Column> columns(Columns(batch).begin(), Columns(batch).end());
    if (!null_keys) columns[0].validity = {};
    if (!null_sums) columns[1].validity = {};
    batches.push_back(MakeBatch(budget, schema, batch.num_rows(), columns));
  }
  return Table::FromBatches(schema, std::move(batches));
}

struct Condition {
  const char* sql;
  std::function<bool(int64_t cents)> keeps;
};
const std::vector<Condition> kConditions{{"sum(v) > 2", [](int64_t s) { return s > 200; }}, {"sum(v) >= 2", [](int64_t s) { return s >= 200; }},
                                         {"sum(v) < 0.5", [](int64_t s) { return s < 50; }}, {"0.5 >= sum(v)", [](int64_t s) { return s <= 50; }},
                                         {"sum(v) = 1.1", [](int64_t s) { return s == 110; }}, {"sum(v) <> 1.1", [](int64_t s) { return s != 110; }},
                                         {"sum(v) > 1000000", [](int64_t) { return false; }}};

bool MadePartitions(const Table& result) {
  return std::ranges::any_of(result.profile()->spans, [](const TraceSpan& span) { return span.name == "GroupBy.RadixBuild"; });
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

std::string Sums(const std::string& from, const Condition& condition) {
  return "SELECT k, sum(v) AS s FROM " + from + " GROUP BY k HAVING " + condition.sql;
}

// Compares the groups with those of the model.
void CheckSums(const Table& result, std::span<const Row> rows, const Condition& condition) {
  std::map<Cell, Cell> expected;
  for (const auto& [key, cents] : rows) {
    auto& sum = expected[key];
    if (cents) sum = sum.value_or(0) + *cents;
  }
  std::erase_if(expected, [&](const auto& group) { return !group.second || !condition.keeps(*group.second); });
  const auto keys = Values(result, 0), sums = Values(result, 1);
  if (keys.size() != expected.size()) throw std::runtime_error(std::to_string(keys.size()) + " groups and not " + std::to_string(expected.size()));
  for (size_t i = 0; i < keys.size(); ++i) {
    const auto group = expected.extract(keys[i]);  // Each comes once.
    CHECK(group && group.mapped() == sums[i]);
  }
}

// Whether the grouping made partitions.
bool Partitions(Steps& steps, const std::string& from, std::span<const Row> rows, const Condition& condition) {
  const auto result = steps.Run(Sums(from, condition));
  CheckSums(result, rows, condition);
  CHECK((result.num_rows() > 0) == (&condition != &kConditions.back()));
  return MadePartitions(result);
}

struct FewGroups {
  explicit FewGroups(size_t groups = 50) { PartitionedGroupingActivationGroups() = groups; }
  ~FewGroups() { PartitionedGroupingActivationGroups() = 0; }
};

// Each thread gets a batch, which is as large as a thread takes at once, so that the keys of every batch can be in order.
constexpr int64_t kBatchRows = 2'000, kRows = 4 * kBatchRows;
struct ShortSteps {
  ~ShortSteps() { ReadAheadSettings().step_rows = rows; }
  const uint64_t rows = ReadAheadSettings().step_rows.exchange(kBatchRows);
};
struct Order {
  const char* name;
  std::function<int64_t(int64_t row)> key;
  bool partitions;
};
const std::vector<Order> kOrders{{"in order", [](int64_t r) { return r / 4; }, false},
                                 {"no order", [](int64_t r) { return r * 7'919 % (kRows / 4); }, true},
                                 {"two times in order", [](int64_t r) { return r / 2 % (kRows / 4); }, true},
                                 {"four times in order", [](int64_t r) { return r % kBatchRows - 700; }, true},
                                 {"row groups in order, but not their rows", [](int64_t r) { return (r / 1'000 * 1'000 + r % 1'000 * 301 % 1'000) / 4; }, true},
                                 {"two rows swapped", [](int64_t r) { return (r == 1'100 ? 7'000 : r == 7'000 ? 1'100 : r) / 4; }, true}};

Rows InOrder(const Order& order) {
  Rows rows;
  for (int64_t r = 0; r < kRows; ++r) rows.push_back({order.key(r), r * 31 % 101});
  return rows;
}

void OnlyKeysInOrderGoWithoutPartitions() {
  const FewGroups few;
  const ShortSteps rows_of_a_batch;
  Steps steps;
  for (const auto& order : kOrders) {
    // A look at some rows of a table misses it if only two are at another place, and then it is no matter which way it goes.
    const bool seen = std::string_view(order.name) != "two rows swapped";
    for (const auto& type : {Type::Int64, Type::Int32}) {
      const auto rows = InOrder(order);
      steps.session.RegisterTable("t", MakeTable(rows, type, kBatchRows));
      for (const auto* condition : {&kConditions.front(), &kConditions.back()})
        if (Partitions(steps, "t", rows, *condition) != order.partitions && seen) throw std::runtime_error(std::string("a table, ") + order.name);
    }
  }
}

#ifdef QUIXOTE_TEST_PARQUET
void Write(Session& session, std::span<const Row> rows, Type type, const std::filesystem::path& file, uint32_t group_rows) {
  WriteParquet(session.FromTable(MakeTable(rows, type, kBatchRows)), file.string(), {.row_group_rows = group_rows, .page_rows = group_rows});
}

// Only from files the sums come in eight bytes, and then each thread keeps the keys that it meets in order without a table.
void FilesToo() {
  const FewGroups few;
  const ShortSteps rows_of_a_batch;
  const auto directory = MakeTestDirectory("quixote-condition-on-a-sum");
  Steps steps;
  EnableParquetSql(steps.session);
  Session writer(MakeTestRuntime({2, 1, 512 << 20}), 256 << 20);
  for (const auto& order : kOrders)
    for (const int64_t files : {1, 4}) {
      const auto rows = InOrder(order);
      for (int64_t f = 0; f < files; ++f)
        Write(writer, std::span(rows).subspan(f * kRows / files, kRows / files), Type::Int64, directory / (std::to_string(f) + ".parquet"), 1'000);
      // Whether a context meets its keys in order depends on which row groups it gets.
      for (int run = 0; run < 6; ++run) {
        const auto& condition = run ? kConditions.front() : kConditions.back();
        if (Partitions(steps, "'" + (directory / "*.parquet").string() + "'", rows, condition) != order.partitions)
          throw std::runtime_error(std::to_string(files) + " files, " + order.name);
      }
      for (int64_t f = 0; f < files; ++f) CHECK(std::filesystem::remove(directory / (std::to_string(f) + ".parquet")));
    }
  CHECK(std::filesystem::remove(directory));
}

// The threads also count the groups of all of them together, and make partitions before one has as many as it may keep.
void TheCountOfAllGroupsGoesByTheOrderToo() {
  constexpr int64_t rows = 4 * GroupCensus::kFewestContextRows;
  const auto file = (MakeTestDirectory("quixote-condition-on-a-sum") / "many.parquet").string();
  Steps steps;
  EnableParquetSql(steps.session);
  Session writer(MakeTestRuntime({2, 1, 512 << 20}), 384 << 20);
  for (const int64_t groups : {rows, rows / 10 * 9}) {
    WriteParquet(writer.Sql("SELECT range % " + std::to_string(groups) + " AS k, CAST(range % 50 AS DECIMAL(15, 2)) AS v FROM range(" + std::to_string(rows) + ")"), file, {.row_group_rows = 16'384});
    const auto result = steps.Run("SELECT k, sum(v) AS s FROM '" + file + "' GROUP BY k HAVING sum(v) < 1");
    std::vector<Cell> expected;  // Keys without another row, or with one that has a zero as well.
    for (int64_t k = 0; k < groups; k += 50)
      if (k + groups >= rows || (k + groups) % 50 == 0) expected.push_back(k);
    auto keys = Values(result, 0);
    std::ranges::sort(keys);
    CHECK(keys == expected);
    CHECK(MadePartitions(result) == (groups < rows));
    CHECK(std::filesystem::remove(file));
  }
  CHECK(std::filesystem::remove(std::filesystem::path(file).parent_path()));
}
#endif

// Keys mostly in order: ranges that overlap or touch, rows that are only in order between the row groups, one key in many places, and NULLs.
Rows RandomRows(std::mt19937_64& random, size_t group_rows) {
  const auto upto = [&](int64_t n) { return static_cast<int64_t>(random() % static_cast<uint64_t>(n + 1)); };
  Rows rows(1 + upto(6'000));
  const auto each = 1 + upto(5), step = 1 + upto(9);
  for (size_t r = 0; r < rows.size(); ++r) rows[r] = {static_cast<int64_t>(r) / each * step - 3'000, upto(250) - 50};
  const auto any = [&] { return static_cast<size_t>(upto(static_cast<int64_t>(rows.size()) - 1)); };
  switch (random() % 7) {
    case 0: break;
    case 1: for (auto n = 1 + upto(2); n--;) std::swap(rows[any()], rows[any()]); break;
    case 2: for (auto n = rows.size() / 50 + 1; n--;) std::swap(rows[any()], rows[any()]); break;
    case 3: std::shuffle(rows.begin(), rows.end(), random); break;
    case 4:
      for (size_t at = 0, n; at < rows.size(); at += n) {
        n = std::min<size_t>(group_rows, rows.size() - at);
        std::shuffle(rows.begin() + static_cast<ptrdiff_t>(at), rows.begin() + static_cast<ptrdiff_t>(at + n), random);
      }
      break;
    case 5: std::rotate(rows.begin(), rows.begin() + static_cast<ptrdiff_t>(any()), rows.end()); break;
    default: for (const auto key = rows[any()].key; auto& row : rows) if (upto(40) == 0) row.key = key;
  }
  if (upto(3) == 0) for (auto n = 1 + upto(5); n--;) rows[any()].key = {};
  if (upto(3) == 0) for (auto& row : rows) if (upto(30) == 0) row.cents = {};
  return rows;
}

void RandomRowsHaveTheirSums() {
#ifdef QUIXOTE_TEST_PARQUET
  const auto directory = MakeTestDirectory("quixote-condition-on-a-sum");
#endif
  for (uint64_t seed = 0; seed < 120; ++seed) try {
    std::mt19937_64 random(seed);
    const size_t files = random() % 4;
    const auto group_rows = static_cast<uint32_t>(200 + random() % 1'500);
    const auto rows = RandomRows(random, group_rows);
    const FewGroups few(random() % 3 ? 1 + random() % 200 : 0);
    const size_t contexts = 1 + random() % 6;
    const auto type = random() % 2 ? Type::Int64 : Type::Int32;
    Session session(MakeTestRuntime({contexts, 1, 256 << 20}), 128 << 20);
    std::string from = "t";
    session.RegisterTable("t", MakeTable(rows, type, 1 + random() % 2'000));
#ifdef QUIXOTE_TEST_PARQUET
    if (files) {
      EnableParquetSql(session);
      for (size_t f = 0; f < files; ++f) {
        const auto begin = f * rows.size() / files, end = (f + 1) * rows.size() / files;
        Write(session, std::span(rows).subspan(begin, end - begin), type, directory / (std::to_string(f) + ".parquet"), group_rows);
      }
      from = "'" + (directory / "*.parquet").string() + "'";
    }
#endif
    auto left = rows;
    if (random() % 3 == 0) {
      from += " WHERE k % 5 <> 0";
      std::erase_if(left, [](const Row& row) { return !row.key || *row.key % 5 == 0; });
    }
    for (const auto& condition : kConditions) CheckSums(session.Sql(Sums(from, condition)).Collect({.max_contexts = contexts}), left, condition);
#ifdef QUIXOTE_TEST_PARQUET
    for (size_t f = 0; f < files; ++f) CHECK(std::filesystem::remove(directory / (std::to_string(f) + ".parquet")));
#endif
  } catch (const std::exception& e) {
    throw std::runtime_error("seed " + std::to_string(seed) + ": " + e.what());
  }
#ifdef QUIXOTE_TEST_PARQUET
  CHECK(std::filesystem::remove(directory));
#endif
}
}  // namespace

int main() try {
  RUN(OnlyKeysInOrderGoWithoutPartitions());
#ifdef QUIXOTE_TEST_PARQUET
  RUN(FilesToo());
  RUN(TheCountOfAllGroupsGoesByTheOrderToo());
#endif
  RUN(RandomRowsHaveTheirSums());
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
