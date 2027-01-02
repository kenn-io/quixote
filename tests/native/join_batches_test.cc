// SPDX-License-Identifier: MIT
// How a join cuts its rows into batches, and what it does with little memory. A case names both sides, and what has to hold.
// The right rows are those of the same join with much memory, which join_rows_test compares with a model.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <stdexcept>
#include <string>
#include <vector>

#include "batch.h"
#include "join.h"
#include "nested.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-join-batches");
};
constexpr auto Inner = JoinType::Inner, Left = JoinType::Left, Right = JoinType::Right, Full = JoinType::Full, Semi = JoinType::LeftSemi,
               Anti = JoinType::LeftAnti, RightSemi = JoinType::RightSemi, RightAnti = JoinType::RightAnti;

struct Case {
  std::string name, left, right;  // both sides in SQL
  std::vector<JoinType> types;
  size_t most;                       // batches of the result
  std::vector<std::string> columns;  // that the next step wants, if the join has them
  std::optional<Expr> filter = {}, after = {};
  uint64_t limit = 8 << 20;
  std::vector<std::string> keys = {"k"};
  std::vector<size_t> workers = {4};
  bool disk = true;
  bool shares = false;   // Each batch has one row, or not more bytes than its share of the limit.
  bool kept = false;     // The next step keeps all batches. The join must not read its files much more often then.
  bool ordered = false;  // The rows come in the same order from any number of threads, if a join on disk does one partition after the other.
  uint64_t peak = 0;     // of the memory
  std::vector<std::string> rows = {};  // The right rows in SQL for each type, if the same join with much memory would copy them in the same way.
};

// The tables that a case can name, and the rows in each of their batches.
const std::map<std::string, std::pair<std::string, uint64_t>> kTables{
    {"numbers", {"SELECT i AS k FROM generate_series(0, 79999) AS g(i)", 2000}},
    {"scattered", {"SELECT i * 7919 % 32768 AS k, 'row-' || i AS u FROM generate_series(0, 32767) AS g(i)", 8192}},
    {"stretches", {"SELECT i AS k, 'row-' || i AS u FROM generate_series(0, 32767) AS g(i)", 8192}},
    {"repeated", {"SELECT i % 130 AS k FROM generate_series(0, 79999) AS g(i)", 2000}},
    {"wide", {"SELECT i AS k, repeat('x', 76800) AS s FROM generate_series(0, 129) AS g(i)", 1}},
    {"rest", {"SELECT i AS k, 'z' AS s FROM generate_series(130, 79999) AS g(i)", 2000}},
    {"mixed", {"SELECT i AS k, CASE WHEN i % 800 = 0 THEN repeat('x', 76800) ELSE 'z' END AS s FROM generate_series(0, 79999) AS g(i)", 800}},
    {"padded", {"SELECT i AS k, repeat('y', 100) AS t FROM generate_series(0, 79999) AS g(i)", 1000}},
    {"some_long", {"SELECT i AS k, CASE WHEN i % 15000 = 5 THEN repeat('x', 262144) ELSE 'text-' || i END AS s FROM generate_series(0, 79999) AS g(i)", 4096}},
    // Four long values lie together.
    {"four_long", {"SELECT i AS k, i * 2 AS twice, CASE WHEN i % 8001 < 4 THEN repeat('x', 102400) ELSE 'text-' || i END AS s FROM generate_series(0, 159999) AS g(i)", 4096}},
    {"texts", {"SELECT i AS k, 'build-' || i AS s FROM generate_series(0, 79999) AS g(i)", 4096}},
    // Each of the first five keys has 40 rows.
    {"hot", {"SELECT CASE WHEN i < 200 THEN i % 5 ELSE i END AS k, CASE WHEN i < 200 THEN i // 5 ELSE 0 END AS w, CASE WHEN i < 200 THEN repeat('x', 76800) ELSE 'y' END AS s "
             "FROM generate_series(0, 79999) AS g(i)", 4096}},
    {"huge", {"SELECT CASE WHEN i % 20000 = 6 THEN 3 ELSE i END AS k, CASE WHEN i % 20000 = 6 THEN repeat('x', 1024000) ELSE 'text-' || i END AS s FROM generate_series(0, 79999) AS g(i)", 500}},
    // One row of 130 KB beside 480 others of its key.
    {"between", {"SELECT i // 481 % 4 AS k, CAST(i % 481 < 480 AS BIGINT) AS m, CASE WHEN i % 481 < 480 THEN repeat('m', 750) ELSE repeat('x', 133120) END AS s "
                 "FROM generate_series(0, 19239) AS g(i)", 481}},
    {"frequent", {"SELECT CASE WHEN i % 2 = 1 THEN 7 ELSE i END AS k, repeat('X', 1000) || i AS s FROM generate_series(0, 3999) AS g(i)", 100}},
    {"rows", {"SELECT i AS k, 'row-' || i AS s FROM generate_series(0, 19999) AS g(i)", 100}},
    {"million", {"SELECT CAST(i AS INTEGER) AS k, i AS v, CASE WHEN i % 3 <> 1 THEN i * 5 END AS w, CASE WHEN i % 5 <> 1 THEN CAST(i * 0.25 AS FLOAT) END AS x, i % 7 = 0 AS y, CAST(i AS DECIMAL(26, 2)) AS z FROM generate_series(0, 1048575) AS g(i)", 4096}},
    {"runs", {"SELECT i // 4 AS a, i % 4 AS b, i AS v FROM generate_series(0, 262143) AS g(i)", 4096}},
    {"many", {"SELECT CASE WHEN i % 509 <> 0 THEN CASE WHEN i % 11 = 0 THEN 7 ELSE i END END AS k, CASE WHEN i % 13 <> 0 THEN 'build-' || i END AS v FROM generate_series(0, 99999) AS g(i)", 4096}},
    {"others", {"SELECT CASE WHEN i % 211 <> 0 THEN i * 3 END AS k, 'probe-' || i AS u FROM generate_series(0, 99999) AS g(i)", 4096}},
    {"once", {"SELECT i * 7919 % 30000 AS k, i AS a FROM generate_series(0, 29999) AS g(i)", 4096}},
    {"again", {"SELECT i * 7907 % 30000 AS k, i AS b FROM generate_series(0, 29999) AS g(i)", 4096}},
    // Most keys match once or not at all. Key 5 has more partners than a batch has rows.
    {"dense", {"SELECT CASE WHEN i % 40 = 0 THEN 5 ELSE i END AS k, i AS v FROM generate_series(0, 99999) AS g(i)", 4096}},
    {"sparse", {"SELECT CASE WHEN i % 9973 = 0 THEN 5 ELSE i * 7 END AS k, i AS u FROM generate_series(0, 24999) AS g(i)", 4096}},
};

const Table& Named(const std::string& name) {
  static std::map<std::string, Table> made;
  static const auto runtime = Runtime::Make({4, 1, 2ull << 30});
  static const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30);
  if (const auto at = made.find(name); at != made.end()) return at->second;
  const auto& [sql, rows] = kTables.at(name);
  const auto whole = Session(runtime, 1 << 30).Sql(sql).Collect();
  std::vector<Batch> batches;
  for (const auto& batch : whole.batches())
    for (uint64_t first = 0; first < batch.num_rows(); first += rows) {
      std::vector<detail::Column> columns(detail::Columns(batch).begin(), detail::Columns(batch).end());
      for (auto& column : columns) column.offset += first;
      batches.push_back(detail::MakeBatch(budget, batch.schema(), std::min(rows, batch.num_rows() - first), columns));
    }
  return made.emplace(name, Table::FromBatches(whole.schema(), std::move(batches))).first->second;
}

void AddTables(Session& session, const std::string& sql) {
  for (const auto& [name, made] : kTables)
    if (sql.find(" " + name + " ") != std::string::npos) session.RegisterTable(name, Named(name));
}

uint64_t Bytes(const Batch& batch) {
  uint64_t bytes = 0;
  for (size_t c = 0; c < detail::Columns(batch).size(); ++c)
    bytes += detail::ColumnRangeBytes(batch.schema().fields[c].type, detail::Columns(batch)[c], 0, batch.num_rows());
  return bytes;
}

struct Result {
  detail::RowSums rows;
  size_t batches = 0;
  uint64_t bytes = 0;  // of the largest batch with several rows
  uint64_t read = 0;   // from the disk by all steps
  MemoryStats stats;
};

Result Run(const Case& test, JoinType type, RuntimeOptions options, uint64_t limit) {
  const auto runtime = Runtime::Make(options);
  Result result;
  {
    Session session(runtime, limit);
    AddTables(session, test.left + " " + test.right + " ");
    auto query = session.Sql(test.left).Join(session.Sql(test.right), test.keys, test.keys, type, test.filter);
    if (test.after) query = query.Filter(*test.after);
    std::vector<Expr> columns;
    for (const auto& name : test.columns)
      if (std::ranges::any_of(query.schema().fields, [&](const Field& field) { return field.name == name; })) columns.push_back(Col(name));
    if (!columns.empty()) query = query.Select(columns);
    const auto take = [&](const Batch& batch) {
      result.rows.Add(batch);
      ++result.batches;
      if (batch.num_rows() > 1) result.bytes = std::max(result.bytes, Bytes(batch));
    };
    const ExecutionOptions profiled{.profile = true};
    std::optional<QueryProfile> profile;
    if (test.kept) {
      const auto table = query.Collect(profiled);
      for (const auto& batch : table.batches()) take(batch);
      profile = table.profile();
    } else {
      auto stream = query.Stream(profiled);
      while (const auto batch = stream.Next()) take(*batch);
      profile = stream.profile();
    }
    for (const auto& step : profile->operators) result.read += step.spill_bytes_read;
  }
  result.stats = runtime->stats();
  return result;
}

void Check(const Case& test) {
  static const Directory directory;
  for (size_t t = 0; t < test.types.size(); ++t) {
    const auto type = test.types[t];
    detail::RowSums expected;
    if (test.rows.empty()) {
      expected = Run(test, type, {8, 1, 4ull << 30}, 2ull << 30).rows;
    } else {
      Session session(Runtime::Make({1, 1, 1ull << 30}), 1 << 30);
      AddTables(session, test.rows.at(t));
      const auto rows = session.Sql(test.rows.at(t)).Collect();
      for (const auto& batch : rows.batches()) expected.Add(batch);
    }
    std::optional<uint64_t> order;
    if (!test.rows.empty()) order = expected.ordered;
    for (const auto workers : test.workers) for (const bool side_by_side : {false, true}) {
      if (side_by_side && (!test.disk || workers < 3)) continue;
      const auto name = test.name + ", join " + std::to_string(static_cast<int>(type)) + ", " + std::to_string(workers) + " workers" + (side_by_side ? ", partitions side by side: " : ": ");
      const auto check = [&](bool good, const std::string& what) { if (!good) throw std::runtime_error(name + what); };
      RuntimeOptions options{workers, 4, 1ull << 30};
      if (test.disk) options.spill_directory = directory.path;
      Result result;
      const detail::JoinsGoToDisk always(test.disk);
      detail::join_replay_steps.side_by_side = side_by_side;
      try { result = Run(test, type, options, test.limit); }
      catch (const EngineError& error) { check(false, error.what()); }
      const auto& stats = result.stats;
      check(result.rows.SameRows(expected), "other rows");
      if (!order) order = result.rows.ordered;
      check(!test.ordered || side_by_side || result.rows.ordered == *order, "another order");
      check((stats.total_spilled_bytes > 0) == test.disk, test.disk ? "nothing went to disk" : "something went to disk");
      check(!stats.working_live_bytes && !stats.spilled_bytes && std::filesystem::is_empty(directory.path), "something stays");
      check(!test.peak || stats.peak_working_bytes < test.peak, "it took " + std::to_string(stats.peak_working_bytes) + " bytes");
      check(result.batches <= test.most, std::to_string(result.batches) + " batches");
      if (test.kept) {
        auto stream = test;
        stream.kept = false;
        const auto read = Run(stream, type, options, test.limit).read;
        check(result.read < 2 * read, "it read " + std::to_string(result.read) + " bytes and not " + std::to_string(read));
      }
      check(!test.shares || result.bytes <= test.limit / 16 / workers, "a batch of " + std::to_string(result.bytes) + " bytes");
    }
  }
}

std::vector<Case> Cases() {
  const std::string all = "SELECT * FROM ";
  const auto text = Col("s").NotEqual(LitUtf8("y"));
  // Computed texts count toward the limit.
  const std::string longer = "SELECT k, s || 'x' AS s FROM wide ", sorted = longer + "ORDER BY s ", none = "SELECT k FROM numbers WHERE k < 0";
  std::string integers, letters;
  for (int c = 0; c < 240; ++c) integers += ", i AS c" + std::to_string(c);
  for (int c = 0; c < 480; ++c) letters += ", 'a' AS c" + std::to_string(c);
  const std::string few_long = "SELECT k, repeat('name', CASE WHEN k < 3000 THEN 200 ELSE 1 END) || k AS s FROM numbers WHERE ";
  // What an inner join of a table gives, without a join. Each row has one partner, or none.
  const auto joined = [](const std::string& table, const std::string& key, const std::string& s, const std::string& partner) {
    return "SELECT u, " + s + " AS s FROM (SELECT " + key + " AS k, u FROM " + table + " ) AS t WHERE " + partner;
  };
  const auto of_million = [](const std::string& more) {
    return "SELECT CAST(v AS BIGINT) AS v, CAST(v AS INTEGER) AS k, CAST(w AS BIGINT) AS w, CAST(x AS FLOAT) AS x, y, CAST(v AS DECIMAL(26, 2)) AS z "
           "FROM (VALUES (0, 0, 0, true), (524287, NULL, 131071.75, false), (1048574, 5242870, 262143.5, false)" + more + ") AS t(v, w, x, y)";
  };
  const auto two = [](const std::string& more) { return "SELECT i * 10000 + 5 AS k" + more + " FROM generate_series(0, 1) AS g(i)"; };
  return {
      // A batch goes from one thread to another, so it has to be full.
      {.name = "a row for each row", .left = "SELECT 79999 - k AS k FROM numbers ", .right = all + "texts ", .types = {Inner}, .most = 300, .columns = {"s"}},
      {.name = "few and many partners", .left = all + "sparse ", .right = all + "dense ", .types = {Inner, Full, Semi, RightAnti}, .most = 250, .columns = {"u", "v"}, .workers = {1, 4}, .ordered = true},
      {.name = "many parts, with NULLs", .left = all + "others ", .right = all + "many ", .types = {Full, RightSemi}, .most = 900, .columns = {"k", "u", "v"}, .workers = {1, 4}, .ordered = true},
      {.name = "many NULL integers beside narrow rows", .left = two(integers), .right = "SELECT k, k AS id FROM numbers WHERE k < 10000", .types = {Full}, .most = 600, .limit = 1 << 20, .workers = {1}},
      {.name = "many NULL texts beside narrow rows", .left = two(letters), .right = "SELECT k, k AS id FROM numbers WHERE k < 10000", .types = {Right}, .most = 600, .limit = 1 << 20, .workers = {1}},
      // From 64 MiB on, several threads write to the disk at once, and several index a part of the right side that came back.
      {.name = "large parts", .left = "SELECT k * 7 AS k FROM numbers ", .right = "SELECT CAST(k AS BIGINT) * 3 AS k, v FROM million ", .types = {Inner}, .most = 200, .columns = {"k", "v"}, .limit = 64 << 20, .workers = {1, 8}, .ordered = true},
      // Some long texts must not make a batch of each short row near them. A batch that comes back from disk has 1/64 of the limit. Two
      // long texts can only be in one if that is more than what a worker may put into a batch.
      {.name = "short rows beside long ones", .left = "SELECT k * 7 AS k FROM numbers WHERE k * 7 < 80000", .right = all + "some_long ", .types = {RightAnti}, .most = 120},
      {.name = "pairs with long left rows", .left = "SELECT k, s FROM four_long ", .right = "SELECT twice AS k, k AS id FROM four_long ", .types = {Left, Anti}, .most = 1500, .columns = {"k", "s", "id"}, .limit = 16 << 20, .workers = {1, 8}, .shares = true},
      {.name = "pairs with long right rows", .left = "SELECT k FROM four_long ", .right = "SELECT twice AS k, s FROM four_long ", .types = {Left}, .most = 600, .columns = {"k", "s"}, .limit = 16 << 20, .workers = {1, 8}, .shares = true},
      // The size of a column that nobody copies does not count.
      {.name = "a text that a semi join does not copy", .left = "SELECT twice AS k FROM four_long ", .right = "SELECT DISTINCT k, 'build-' || k AS s FROM four_long ", .types = {Semi, Anti}, .most = 200, .limit = 16 << 20, .workers = {8}},
      {.name = "long texts without a partner", .left = all + "numbers ", .right = longer, .types = {Left, Full}, .most = 300, .columns = {"k"}, .after = Col("s").IsNull()},
      {.name = "a condition on long texts, anti", .left = all + "numbers ", .right = longer, .types = {Anti}, .most = 300, .filter = text},
      {.name = "a condition on some long texts, semi", .left = all + "numbers ", .right = "SELECT * FROM wide UNION ALL SELECT * FROM rest ", .types = {Semi}, .most = 300, .filter = text},
      {.name = "sorted long texts", .left = all + "repeated ", .right = sorted, .types = {RightSemi}, .most = 60, .columns = {"k"}},
      {.name = "sorted long texts, inner", .left = all + "repeated ", .right = sorted, .types = {Inner}, .most = 300, .columns = {"k"}},
      {.name = "sorted long texts, no left rows", .left = none, .right = sorted, .types = {RightAnti}, .most = 60, .columns = {"k"}},
      {.name = "a condition on long texts, no left rows", .left = none, .right = longer, .types = {Right}, .most = 60, .columns = {"k", "k_right"}, .filter = text},
      {.name = "a condition on texts of both sides", .left = all + "mixed ", .right = "SELECT k, t || 'x' AS t FROM padded ", .types = {Semi}, .most = 2000, .columns = {"k"}, .filter = text.And(Col("t").NotEqual(LitUtf8("y")))},
      {.name = "a condition on pairs that do not fit into a batch", .left = "SELECT k, k % 41 AS v FROM numbers ", .right = all + "hot ", .types = {Semi, Inner}, .most = 1000, .columns = {"k", "w"}, .filter = Col("w").GreaterEqual(Col("v")).And(Col("s").NotEqual(LitUtf8("z")))},
      // Copies of the four rows of 1 MB do not fit beside them.
      {.name = "huge rows", .left = "SELECT k * 7 AS k FROM numbers WHERE k * 7 < 80000", .right = all + "huge ", .types = {Full, RightAnti}, .most = 300, .peak = 5 * 1024000},
      // The result must not hold the short rows, too, which take 14 MB.
      {.name = "a long row between short ones", .left = "SELECT CAST(k AS BIGINT) AS k, 1 AS one FROM million WHERE k < 160000", .right = "SELECT k, m, s FROM between UNION ALL SELECT CAST(k AS BIGINT) AS k, 1 AS m, 'f' AS s FROM million WHERE k > 3 AND k < 160000", .types = {RightAnti}, .most = 60, .filter = Col("m").Equal(Col("one")), .limit = 16 << 20, .workers = {8}, .kept = true},
      // No split makes the part with the frequent key smaller, and its texts take far more than its index.
      {.name = "a frequent key with long texts", .left = "SELECT k FROM numbers WHERE k < 4000", .right = "SELECT k, lower(s) AS s FROM frequent ", .types = {Right}, .most = 80, .limit = 4900 << 10, .workers = {1}, .kept = true},
      {.name = "a result as large as half of the limit", .left = all + "once ", .right = all + "again ", .types = {Left, Right}, .most = 800, .limit = 1550 << 10, .workers = {4}, .kept = true},
      // In memory. The first ones join a batch of 8,192 rows as a whole, whether few or most of its rows have a partner.
      {.name = "one in 64 without a partner", .left = all + "scattered ", .right = "SELECT k, 'name-' || k AS s FROM numbers WHERE k < 32768 AND k % 64 > 0", .types = {Inner, Left}, .most = 4, .columns = {"u", "s"}, .limit = 64 << 20, .workers = {1, 4}, .disk = false, .ordered = true,
       .rows = {joined("scattered", "k", "'name-' || k", "k % 64 > 0"), joined("scattered", "k", "CASE WHEN k % 64 > 0 THEN 'name-' || k END", "true")}},
      {.name = "one in 64 with a partner", .left = all + "scattered ", .right = "SELECT k, 'name-' || k AS s FROM numbers WHERE k < 32768 AND k % 64 = 0", .types = {Inner}, .most = 4, .columns = {"u", "s"}, .limit = 64 << 20, .workers = {1, 4}, .disk = false, .ordered = true,
       .rows = {joined("scattered", "k", "'name-' || k", "k % 64 = 0")}},
      // Thousands of rows in a row have a partner, and the thousands after them have none.
      {.name = "stretches with a partner", .left = all + "stretches ", .right = "SELECT k, 'name-' || k AS s FROM numbers WHERE k < 32768 AND k % 9000 < 5000", .types = {Inner, Right}, .most = 5, .columns = {"u", "s"}, .limit = 64 << 20, .workers = {1, 4}, .disk = false, .ordered = true,
       .rows = {joined("stretches", "k", "'name-' || k", "k % 9000 < 5000"), joined("stretches", "k", "'name-' || k", "k % 9000 < 5000")}},
      // Few texts are long, but each batch has thousands of them. They have no room, so it comes in pieces after all.
      {.name = "one in 64 without a partner, long texts", .left = "SELECT k % 640 AS k, u FROM scattered ", .right = few_long + "k % 64 > 0", .types = {Inner}, .most = 120, .columns = {"u", "s"}, .limit = 16 << 20, .workers = {1, 4}, .disk = false, .ordered = true,
       .rows = {joined("scattered", "k % 640", "repeat('name', 200) || k", "k % 64 > 0")}},
      {.name = "stretches with a partner, long texts", .left = "SELECT k % 4500 AS k, u FROM stretches ", .right = few_long + "k % 4500 < 3000", .types = {Inner}, .most = 120, .columns = {"u", "s"}, .limit = 16 << 20, .workers = {1, 4}, .disk = false, .ordered = true,
       .rows = {joined("stretches", "k % 4500", "repeat('name', 200) || k", "k < 3000")}},
      {.name = "small batches", .left = "SELECT k * 7 - 1 AS k FROM numbers WHERE k < 2857", .right = all + "rows ", .types = {Right, Full, RightSemi, RightAnti}, .most = 10, .columns = {}, .workers = {1, 4}, .disk = false},
      {.name = "a wide text that nobody wants", .left = "SELECT k, repeat('x', 4096 * CAST(k AS INTEGER)) AS wide FROM numbers WHERE k < 2", .right = "SELECT k // 2048 AS k, k AS id FROM numbers WHERE k <= 2048", .types = {Right, Full}, .most = 10, .columns = {"id"}, .limit = 2 << 20, .workers = {1}, .disk = false},
      {.name = "a million integers in a row", .left = "SELECT CAST(k * 524287 AS INTEGER) AS k FROM numbers WHERE k < 4", .right = all + "million ", .types = {Inner, Left}, .most = 1, .columns = {"v", "k_right", "w", "x", "y", "z"}, .limit = 8 << 20, .workers = {4}, .disk = false, .rows = {of_million(""), of_million(", (NULL, NULL, NULL, NULL)")}},
      {.name = "two integers in runs", .left = "SELECT k * 65535 AS a, k + 2 AS b FROM numbers WHERE k < 4", .right = all + "runs ", .types = {Left}, .most = 1, .columns = {"v"}, .limit = 7 << 20, .keys = {"a", "b"}, .workers = {1}, .disk = false},
      {.name = "two integers in a row", .left = "SELECT k * 3000 AS a, k % 5 AS b FROM numbers WHERE k < 40", .right = "SELECT k AS a, k % 5 AS b FROM numbers WHERE k < 32000", .types = {Semi}, .most = 1, .limit = 1 << 20, .keys = {"a", "b"}, .workers = {1}, .disk = false},
  };
}
}  // namespace

int main() {
  try {
    for (const auto& test : Cases())
      RunTest(test.name.c_str(), [&] { Check(test); });
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
