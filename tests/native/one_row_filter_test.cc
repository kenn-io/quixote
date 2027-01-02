// SPDX-License-Identifier: MIT
// A comparison with a value that the query has to find first, such as that of a subquery. The scan that waits for the value
// reads only the row groups that can have a row for it, as if the value stood in the statement.
#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "query.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using namespace quixote;

namespace {
struct Read { int64_t answer; uint64_t groups; };  // The only value, and how many row groups were read for it.
Read Run(const Query& query) {
  const auto table = query.Collect({.profile = true});
  Read read{*Values(table).at(0), 0};
  const auto profile = *table.profile();
  for (const auto& op : profile.operators) if (op.name == "ParquetScan") read.groups += op.row_groups_total - op.row_groups_pruned;
  return read;
}

struct Case { std::string sql; int64_t answer; uint64_t groups; };
// `f` has the numbers 0 to 999 in ten row groups, and `half` twice that in halves. `one` has a row with 950, `three` has the
// numbers 0 to 2, and `none` has no row.
const std::vector<Case> kCases = {
    {"SELECT count(*) FROM f WHERE id >= (SELECT v FROM one)", 50, 1},
    {"SELECT count(*) FROM f WHERE id = (SELECT v FROM one)", 1, 1},
    {"SELECT count(*) FROM f WHERE id < (SELECT v FROM one) - 900", 50, 1},
    {"SELECT count(*) FROM f WHERE (SELECT v FROM one) <= id", 50, 1},
    {"SELECT count(*) FROM f WHERE id > (SELECT max(v) FROM three)", 997, 10},
    {"SELECT count(*) FROM f WHERE id <> (SELECT v FROM one)", 999, 10},
    {"SELECT count(*) FROM f WHERE id BETWEEN (SELECT max(v) FROM three) AND (SELECT v - 900 FROM one)", 49, 1},
    {"SELECT count(*) FROM f WHERE id > (SELECT v FROM one) AND half < (SELECT v FROM one) / 2 + 5", 9, 1},
    {"SELECT count(*) FROM f WHERE id = (SELECT v FROM one) OR id = (SELECT min(v) FROM three)", 2, 2},
    {"SELECT count(*) FROM f WHERE ts >= (SELECT max(at) FROM moment) - INTERVAL 5 SECOND", 56, 1},
    {"SELECT count(*) FROM f WHERE day = (SELECT max(at)::DATE FROM moment)", 1000, 10},
    // On a conversion of the column, as if the value stood in the query. Through a view the conversion is a step below the join.
    {"SELECT count(*) FROM f WHERE date_trunc('minute', ts) = (SELECT date_trunc('minute', max(at)) FROM moment)", 60, 1},
    {"SELECT count(*) FROM f WHERE ts::DATE = (SELECT max(at)::DATE FROM moment)", 1000, 10},
    {"SELECT count(*) FROM f WHERE ts::DATE > (SELECT max(at)::DATE FROM moment)", 0, 0},
    {"SELECT count(*) FROM (SELECT id, date_trunc('minute', ts) AS minute FROM f) WHERE minute >= (SELECT max(at) FROM moment)", 40, 1},
    {"SELECT count(*) FROM (SELECT date_trunc('minute', ts) AS minute FROM f UNION ALL SELECT ts FROM f) WHERE minute >= (SELECT max(at) FROM moment)", 91, 2},
    // The statistics do not decide a NOT of two conditions, with a constant either.
    {"SELECT count(*) FROM f WHERE NOT (date_trunc('minute', ts) < (SELECT max(at) FROM moment) OR id = (SELECT v FROM one))", 40, 10},
    {"SELECT count(*) FROM f WHERE NOT (ts < TIMESTAMP '2024-01-01 00:16:00' OR id = 950)", 40, 10},
    {"SELECT count(*) FROM f WHERE date_trunc('minute', ts) = (SELECT NULL::TIMESTAMP)", 0, 0},
    // Too far away to turn the condition around, and a condition behind it that has to wait then.
    {"SELECT count(*) FROM f WHERE year(ts) < (SELECT v + 30000 FROM one) AND id >= (SELECT v FROM one)", 50, 10},
    {"SELECT count(*) FROM f WHERE id >= (SELECT v FROM one) AND year(ts) < (SELECT v + 30000 FROM one)", 50, 1},
    {"SELECT count(*) FROM f WHERE name >= (SELECT 'n950')", 50, 1},
    {"SELECT count(*) FROM f WHERE price >= (SELECT 95.0::DECIMAL(9, 2))", 50, 1},
    // The value is NULL, so there is nothing to read. If only a part of the condition is, the statistics do not help.
    {"SELECT count(*) FROM f WHERE id >= (SELECT v FROM none)", 0, 0},
    {"SELECT count(*) FROM f WHERE id BETWEEN (SELECT v FROM none) AND 7", 0, 0},
    {"SELECT count(*) FROM f WHERE id = (SELECT NULL::BIGINT) OR id = (SELECT v FROM one)", 1, 10},
    // A small table that has one row, without any subquery.
    {"SELECT count(*) FROM f, one WHERE id >= v", 50, 1},
    {"SELECT count(*) FROM f JOIN one ON id >= v", 50, 1},
    // Of several rows the scan gets the range that their values leave.
    {"SELECT count(*) FROM f, three WHERE id < v", 3, 1},
    // Through the steps between the scan and the comparison.
    {"SELECT count(*) FROM (SELECT id AS n, half FROM f) WHERE n >= (SELECT v FROM one)", 50, 1},
    {"SELECT count(*) FROM (SELECT id, count(*) FROM f GROUP BY id) WHERE id >= (SELECT v FROM one)", 50, 1},
    {"SELECT count(*) FROM (SELECT * FROM f UNION ALL SELECT * FROM f) WHERE id >= (SELECT v FROM one)", 100, 2},
    {"SELECT count(*) FROM f JOIN three ON f.id % 3 = three.v WHERE id >= (SELECT v FROM one)", 50, 1},
    {"SELECT count(*) FROM f LEFT JOIN three ON f.id = three.v WHERE id >= (SELECT v FROM one)", 50, 1},
    {"SELECT count(*) FROM f WHERE id NOT IN (SELECT v FROM three) AND id < (SELECT v FROM one) - 900", 47, 1},
    {"SELECT sum(id) FROM (SELECT id FROM f WHERE id >= (SELECT v FROM one) LIMIT 3)", 2853, 1},
    // `f` on the right side of a join, which it is as the smaller table. `big` has each number up to 1999 three times.
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE id >= (SELECT v FROM one)", 150, 1},
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE id > (SELECT v FROM one) AND half < (SELECT v FROM one) / 2 + 5", 27, 1},
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE date_trunc('minute', ts) = (SELECT date_trunc('minute', max(at)) FROM moment)", 180, 1},
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE id >= (SELECT v FROM none)", 0, 0},
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE id + n >= (SELECT v FROM one)", 1575, 10},
    {"SELECT count(*) FROM big JOIN f ON n = id JOIN three ON f.id % 3 = three.v WHERE id >= (SELECT v FROM one)", 150, 1},
    {"SELECT count(*) FROM big JOIN (SELECT id AS i FROM f UNION ALL SELECT id + 0 FROM f) ON n = i WHERE i >= (SELECT v FROM one)", 300, 2},
    {"SELECT count(*) FROM big JOIN (SELECT id, max(half) AS most FROM f GROUP BY id) ON n = id WHERE id >= (SELECT v FROM one)", 150, 1},
    {"SELECT count(*) FROM big JOIN (SELECT * FROM f LIMIT 960) ON n = id WHERE id >= (SELECT v FROM one)", 30, 10},
    // A left row without a right one has NULL there. The condition has to drop it, or the row of `f` has to stay.
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE id >= (SELECT v FROM one)", 150, 1},
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE date_trunc('minute', ts) >= (SELECT max(at) FROM moment)", 120, 1},
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE id >= (SELECT v FROM one) OR id IS NULL", 3150, 10},
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE (id >= (SELECT v FROM one)) IS NULL", 3000, 10},
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE coalesce(id, 5000) >= (SELECT v FROM one)", 3150, 10},
    {"SELECT count(*) FROM big RIGHT JOIN f ON n = id + 1990 WHERE id >= (SELECT v FROM one) - 945", 1005, 10},
    {"SELECT count(*) FROM big RIGHT JOIN f ON n = id + 1990 WHERE id >= (SELECT v FROM one)", 50, 1},
    {"SELECT count(*) FROM big FULL JOIN f ON n = id WHERE id >= (SELECT v FROM one)", 150, 1},
    {"SELECT count(*) FROM big FULL JOIN f ON n = id WHERE id >= (SELECT v FROM one) OR n > (SELECT v FROM one) + 1000", 297, 10},
    // The key of the left row says the same about the right one. But a row of `f` that has no left row comes out with a NULL there.
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE n BETWEEN (SELECT v FROM one) AND 1009", 180, 1},
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id AND n % 7 <> 3 WHERE n BETWEEN (SELECT v FROM one) AND 1009", 180, 1},  // Some rows have no key there.
    {"SELECT count(*) FROM big RIGHT JOIN f ON n = id WHERE n >= (SELECT v FROM one)", 150, 1},
    {"SELECT count(*) FROM (SELECT n FROM big WHERE n >= 500) RIGHT JOIN f ON n = id WHERE n >= (SELECT v FROM one) OR n IS NULL", 650, 10},
    {"SELECT count(*) FROM big LEFT JOIN f ON n = id WHERE n >= (SELECT v FROM one) AND n + coalesce(id, 5000) >= (SELECT v FROM one) + 4000", 3000, 1},
    // Of a grouping, only what is the same for the whole group can be known before.
    {"SELECT count(*) FROM (SELECT id // 100 AS g, max(id) AS most FROM f GROUP BY 1) WHERE most >= (SELECT v FROM one)", 1, 10},
    // The rows that a LIMIT takes do not depend on what comes later.
    {"SELECT count(*) FROM (SELECT * FROM f LIMIT 960) WHERE id >= (SELECT v FROM one)", 10, 10},
};

struct Failure { std::string sql, message; };
const std::vector<Failure> kFailures = {
    {"SELECT count(*) FROM f WHERE id >= (SELECT v FROM three)", "more than one row"},
    {"SELECT count(*) FROM f WHERE id >= (SELECT 1 // (v - v) FROM one)", "division"},
    // The same if no row asks for the value.
    {"SELECT count(*) FROM f WHERE id < 0 AND half >= (SELECT 1 // (v - v) FROM one)", "division"},
    // The first row fails the division, and so it does if the other condition would drop it.
    {"SELECT count(*) FROM f WHERE 100 // id = (SELECT v FROM one)", "division"},
    // What is computed of the value belongs to the comparison, which a row has to reach.
    {"SELECT count(*) FROM f WHERE id >= (SELECT v FROM one) + 9223372036854775807", "overflow"},
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE id >= (SELECT v FROM one) + 9223372036854775807", "overflow"},
    {"SELECT count(*) FROM big JOIN f ON n = id WHERE id >= (SELECT v FROM three)", "more than one row"},
};
const std::vector<Case> kNoFailures = {
    {"SELECT count(*) FROM none WHERE v >= (SELECT v FROM one) + 9223372036854775807", 0, 0},
};

void Tables(Session& session, const std::string& path) {
  WriteParquet(session.Sql("SELECT range AS id, range / 2 AS half, TIMESTAMP '2024-01-01' + range * INTERVAL 1 SECOND AS ts, DATE '2024-01-01' AS day,"
                           " 'n' || lpad(range::VARCHAR, 3, '0') AS name, (range / 10)::DECIMAL(9, 2) AS price FROM range(1000)"),
               path, {.row_group_rows = 100, .page_rows = 100});
  session.RegisterQuery("f", ScanParquet(session, path));
  session.Execute("CREATE TABLE big AS SELECT range % 2000 AS n FROM range(6000)");
  session.Execute("CREATE TABLE one AS SELECT 950::BIGINT AS v");
  session.Execute("CREATE TABLE three AS SELECT range AS v FROM range(3)");
  session.Execute("CREATE TABLE none AS SELECT v FROM one WHERE v < 0");
  session.Execute("CREATE TABLE moment AS SELECT TIMESTAMP '2024-01-01 00:15:49' AS at");
}

int Answers(Session& session) {
  int wrong = 0;
  const auto check = [&](const Case& expected) {
    const auto read = Run(session.Sql(expected.sql));
    if (read.answer == expected.answer && read.groups == expected.groups) return;
    std::cerr << expected.sql << "\n  " << read.answer << " from " << read.groups << " row groups, not " << expected.answer << " from " << expected.groups << '\n';
    ++wrong;
  };
  for (const auto& expected : kCases) check(expected);
  for (const auto& expected : kNoFailures) check(expected);
  for (const auto& [sql, message] : kFailures) {
    std::string got = "no error";
    try { (void)session.Sql(sql).Collect(); }
    catch (const EngineError& error) { got = error.what(); }
    if (got.find(message) != std::string::npos) continue;
    std::cerr << sql << "\n  " << got << '\n';
    ++wrong;
  }
  return wrong;
}

// A row fails a condition that comes before the cutoff, which no row passes. The scan must not leave out the row for the cutoff,
// also if it cannot test the condition: because the side has several rows, or because it reads a value that a step above computes.
int FailsBeforeTheCutoff(Session& session) {
  const auto table = [&](const std::string& sql) { return session.Sql(sql); };
  const auto f = table("SELECT id, half FROM f"), cutoff = table("SELECT 5000::BIGINT AS w"), none = table("SELECT v FROM none");
  const auto zero = table("SELECT 0::BIGINT AS v"), several = table("SELECT range - 1 AS v FROM range(3)");
  const auto hundredth = Lit(int64_t{100}).IntDivide(Col("v")), late = Col("id").GreaterEqual(Col("w"));
  const auto twice = f.Select({Col("id"), Col("id").Multiply(Lit(int64_t{2})).Alias("twice")});
  const auto beside = [](const Query& left, const Query& right, const Expr& filter) { return left.Join(right, {}, {}, JoinType::Inner, filter); };
  struct Order { std::string name; Query fails_first, cutoff_first; };
  const std::vector<Order> orders = {
      {"a row beside the only value", beside(beside(f, zero, Col("id").Less(hundredth)), cutoff, late), beside(beside(f, cutoff, late), zero, Col("id").Less(hundredth))},
      {"a row beside several values", beside(beside(f, several, Col("id").Less(hundredth)), cutoff, late), beside(beside(f, cutoff, late), several, Col("id").Less(hundredth))},
      {"the only value alone", beside(beside(f, zero, hundredth.Greater(Lit(int64_t{5}))), cutoff, late), beside(beside(f, cutoff, late), zero, hundredth.Greater(Lit(int64_t{5})))},
      {"several values alone", beside(beside(f, several, hundredth.Greater(Lit(int64_t{5}))), cutoff, late), beside(beside(f, cutoff, late), several, hundredth.Greater(Lit(int64_t{5})))},
      {"a computed value beside the only value", beside(beside(twice, zero, Col("twice").Less(hundredth)), cutoff, late), beside(beside(twice, cutoff, late), zero, Col("twice").Less(hundredth))},
      {"a part of a condition", beside(beside(twice, zero, Col("id").Less(Lit(int64_t{0})).Or(Col("twice").Less(hundredth).And(Col("id").GreaterEqual(Col("v"))))), cutoff, late),
       beside(beside(twice, cutoff, late), zero, Col("twice").Less(hundredth).And(Col("id").GreaterEqual(Col("v"))))},
      {"the row alone", beside(beside(f, zero, Lit(int64_t{100}).IntDivide(Col("id")).Greater(Col("v"))), cutoff, late), beside(beside(f, cutoff, late), zero, Lit(int64_t{100}).IntDivide(Col("id")).Greater(Col("v")))},
      {"above the join", beside(f.Join(zero, {}, {}, JoinType::Cross).Filter(Col("id").Less(hundredth)), cutoff, late), beside(f, cutoff, late).Join(zero, {}, {}, JoinType::Cross).Filter(Col("id").Less(hundredth))},
  };
  int wrong = 0;
  const auto got = [](const Query& query) -> std::string {
    try { return std::to_string(query.Collect().num_rows()); }
    catch (const EngineError& error) { return error.what(); }
  };
  for (const auto& [name, fails_first, cutoff_first] : orders) {
    if (const auto first = got(fails_first); first.find("division") == std::string::npos) std::cerr << name << ", then the cutoff: " << first << " rows and no error\n", ++wrong;
    if (const auto last = got(cutoff_first); last != "0") std::cerr << name << ", behind the cutoff: " << last << '\n', ++wrong;
  }
  // Without a row beside it nothing is computed.
  CHECK(got(beside(beside(f, none, Col("id").Less(hundredth)), cutoff, late)) == "0");
  return wrong;
}

// A key that two right rows have is an error in such a join, also if a condition above it would leave only one of them. So nobody may
// take a right row away. The same join without that rule reads one row group.
void ASecondPartnerIsSeen(Session& session, const std::string& path) {
  WriteParquet(session.Sql("SELECT range AS id, range AS price FROM range(1000) UNION ALL SELECT 7, 990"), path, {.row_group_rows = 100, .page_rows = 100});
  const auto twice = ScanParquet(session, path), big = session.Sql("SELECT n FROM big"), one = session.Sql("SELECT v FROM one");
  for (const auto type : {JoinType::Left, JoinType::Inner}) {
    const auto above = [&](const Query& join) {
      return join.Join(one, {}, {}, JoinType::Inner, Col("price").GreaterEqual(Col("v"))).GroupBy({}, {CountRows().Alias("rows")});
    };
    const auto rows = big.Join(twice, {"n"}, {"id"}, type);
    const auto read = Run(above(rows));
    CHECK(read.answer == 153 && read.groups < 5);
    std::string got = "no error";
    try { (void)above(detail::QueryAccess::OnePartner(rows, "two partners")).Collect(); }
    catch (const EngineError& error) { got = error.what(); }
    CHECK(got.find("two partners") != std::string::npos);
  }
  // A subquery for each row is such a join.
  session.RegisterQuery("twice", twice);
  const auto priced = [&](const std::string& rows) { return session.Sql("SELECT count(*) FROM " + rows + " WHERE (SELECT price FROM twice WHERE id = n) >= (SELECT v FROM one)"); };
  std::string got = "no error";
  try { (void)priced("big").Collect(); }
  catch (const EngineError& error) { got = error.what(); }
  CHECK(got.find("more than one row") != std::string::npos);
  CHECK(Run(priced("(SELECT n FROM big WHERE n <> 7)")).answer == 150);
}

// A table of the application that has one row.
class OneRow final : public BatchSource {
 public:
  explicit OneRow(int64_t value) : value_(value) {}
  static Schema Of() { return {{{"v", Type::Int64, false, {}}}}; }
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    if (std::exchange(done_, true)) return {};
    return FixtureBatch(schema_, {{value_}});
  }
  void RequestCancel() noexcept override {}

 private:
  const Schema schema_ = Of();
  const int64_t value_;
  bool done_ = false;
};

// The value belongs to the run. A query that runs again reads its tables again, and runs at the same time do not see the
// values of each other.
void EachRunHasItsValue(Session& session) {
  // Each run needs rows that the one before it could do without.
  std::atomic<int64_t> next{900};
  session.RegisterQuery("next", session.FromSource(OneRow::Of(), [&](const ScanRequest&) { return std::make_shared<OneRow>(next.fetch_sub(100)); }));
  const auto query = session.Sql("SELECT min(id) AS least FROM f WHERE id >= (SELECT v FROM next)");
  for (const int64_t expected : {900, 800, 700}) CHECK(Run(query).answer == expected);
  std::vector<int64_t> answers(4);
  {
    std::vector<std::jthread> threads;
    for (auto& answer : answers) threads.emplace_back([&] { answer = Run(query).answer; });
  }
  std::ranges::sort(answers);
  CHECK(answers == std::vector<int64_t>({300, 400, 500, 600}));  // 600 to 300, in any order.
  // A table that has changed. Each statement sees the rows of its time.
  session.Execute("CREATE TABLE change AS SELECT 950::BIGINT AS v");
  const std::string since = "SELECT count(*) FROM f WHERE id >= (SELECT v FROM change)";
  CHECK(Run(session.Sql(since)).answer == 50);
  session.Execute("UPDATE change SET v = 990");
  CHECK(Run(session.Sql(since)).answer == 10);
}

// The subquery does not end before the query is over, so the scan never starts.
class NoEnd final : public BatchSource {
 public:
  explicit NoEnd(std::atomic<int>& waiting) : waiting_(waiting) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    ++waiting_;
    waiting_.notify_all();
    over_.wait(false);
    return {};
  }
  void RequestCancel() noexcept override {
    over_ = true;
    over_.notify_all();
  }

 private:
  const Schema schema_ = OneRow::Of();
  std::atomic<int>& waiting_;
  std::atomic<bool> over_{false};
};

void EndsWhileTheScanWaits(Session& session) {
  std::atomic<int> waiting{0};
  session.RegisterQuery("no_end", session.FromSource(OneRow::Of(), [&](const ScanRequest&) { return std::make_shared<NoEnd>(waiting); }));
  const std::string sql = "SELECT id FROM f WHERE id >= (SELECT max(v) FROM no_end)";
  {
    auto stream = session.Sql(sql).Stream();
    const std::jthread cancel([&] {
      waiting.wait(0);
      session.Cancel();
    });
    auto code = ErrorCode::Internal;
    try { (void)stream.Next(); }
    catch (const EngineError& error) { code = error.code(); }
    CHECK(code == ErrorCode::Cancelled);
  }
  // Closed with rows left, after the value was there.
  auto stream = session.Sql("SELECT id FROM f WHERE id >= (SELECT min(v) FROM three)").Stream();
  CHECK(stream.Next());
  stream.Close();
  CHECK(Run(session.Sql("SELECT count(*) FROM f WHERE id >= (SELECT v FROM one)")).answer == 50);
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-one-row-filter");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  int wrong = 0;
  for (const size_t threads : {1, 3}) {
    Session session(MakeTestRuntime({threads, 1, 64 << 20}), 32 << 20);
    Tables(session, (dir / ("f" + std::to_string(threads) + ".parquet")).string());
    wrong += Answers(session);
    wrong += FailsBeforeTheCutoff(session);
    ASecondPartnerIsSeen(session, (dir / ("twice" + std::to_string(threads) + ".parquet")).string());
    EachRunHasItsValue(session);
    EndsWhileTheScanWaits(session);
  }
  return wrong != 0;
}
