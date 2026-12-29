// SPDX-License-Identifier: MIT
// What the planner learns from a few rows of tables in memory: how many rows a condition leaves, and which numbers the keys of a
// join are. Seen in how many rows the joins keep and give. The answers of joins are in tests/sql.
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "plans.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "run_test.h"
#include "sql/cardinality.h"
#include "test_platform.h"

using namespace quixote;
using namespace plans;

namespace {
using Strings = std::vector<std::string>;

// 20,000 sales in 500 days, or in five years, of a calendar of 200 years.
void MakeTables(Session& session) {
  Run(session, {
      "CREATE TABLE sales AS SELECT 36900 + range % 500 AS day, range * 7 % 1000 AS item, range % 1500 AS buyer, range * 13 % 20000 AS receipt, range % 100 AS price FROM range(20000)",
      "CREATE TABLE five_years AS SELECT 36500 + range % 1825 AS day, range * 7 % 1000 AS item FROM range(20000)",
      "CREATE TABLE days AS SELECT range AS day, range // 365 AS year FROM range(73000)",
      "CREATE TABLE items AS SELECT range AS item, 'kind ' || (range % 150)::VARCHAR AS kind, range % 10 AS size FROM range(1000)",
      "CREATE TABLE buyers AS SELECT range AS buyer, 20 + range % 50 AS age, 'buyer ' || range::VARCHAR AS name FROM range(4000)",
      "CREATE TABLE receipts AS SELECT range AS receipt, range % 3 AS till FROM range(20000)",
      "CREATE TABLE far_receipts AS SELECT range * 100003 AS receipt, range % 3 AS till FROM range(20000)"});
}

void ConditionsOnTables(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  // One kind of 150, but all of the buyers. By the conditions alone, it looks the other way round.
  Check(session, {{.sql = "SELECT count(*) AS n FROM sales, buyers, items WHERE sales.buyer = buyers.buyer AND sales.item = items.item"
                          " AND kind = 'kind 7' AND name LIKE 'buyer%' AND name LIKE '%r%'", .rows = Strings{"140"}, .joins = 2, .most_joined = 140}});
  // A year is one half of a percent of the calendar, but a fifth of the sales. One size is a tenth of them.
  Check(session, {{.sql = "SELECT count(*) AS n FROM five_years AS s, days, items WHERE s.day = days.day AND s.item = items.item AND year = 101 AND size = 3",
                   .rows = Strings{"402"}, .joins = 2, .most_joined = 2000}});
  // The planner looks at 16 days from 37,071 on, and all of them are among these 30. The next days that it looks at are three years
  // away, so that says little.
  Check(session, {{.sql = "SELECT count(*) AS n FROM sales, days, items WHERE sales.day = days.day AND sales.item = items.item"
                          " AND days.day BETWEEN 37060 AND 37089 AND size < 9", .rows = Strings{"1080"}, .joins = 2, .most_joined = 1200}});
  // All the rows of both tables that sales can meet are left, so either order costs the same. The condition may still drop some that
  // the planner did not look at. Without one, the tables stay in the order of the query.
  for (const std::string condition : {"", " AND name LIKE 'buyer%'"}) {
    const auto text = session.Sql("SELECT sum(size) AS n FROM sales, items, buyers WHERE sales.item = items.item AND sales.buyer = buyers.buyer" + condition).Explain();
    CHECK(Count(text, "inner join (inner join (table -> select [") == 1);
    const auto items = text.find("[__c5, __c6, __c7]"), buyers = text.find("[__c8, __c9, __c10]");
    CHECK(items != text.npos && buyers != text.npos && (buyers < items) == !condition.empty());
  }
}

// A query over the same table has the same plan each time, so the planner has to look at the same rows.
void TheSameRowsEachTime(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  for (const std::string sql : {"SELECT * FROM sales WHERE receipt % 1000 < 777", "SELECT * FROM sales WHERE receipt % 97 IN (3, 14, 15, 92)",
                                "SELECT * FROM buyers WHERE name LIKE '%7%'"}) {
    const auto query = session.Sql(sql);
    const auto rows = sql::EstimateQueryStats(query, {}, true).rows;
    CHECK(rows != sql::EstimateQueryStats(query).rows);  // It comes from the rows.
    for (int i = 0; i < 20; ++i) CHECK(sql::EstimateQueryStats(session.Sql(sql), {}, true).rows == rows);
  }
}

// The least and the greatest value that the planner has seen are not those of the whole table. A few rows can be outside.
void ValuesThatNobodySaw(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  for (const std::string condition : {"price = 1000", "price IN (1000, 1001)", "price > 1000", "10 // price > 1 AND price = 1000"}) {
    const auto stats = sql::EstimateQueryStats(session.Sql("SELECT * FROM sales WHERE " + condition), {}, true);
    CHECK(stats.rows >= 1.0 && stats.rows < 100.0 && stats.base_rows == 20000.0);
  }
}

// A join of consecutive numbers has an array with a place for each, which is quick to make. So it keeps that side even if the other
// one has fewer rows.
void ConsecutiveKeys(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  Check(session, {{.sql = "SELECT sum(till) AS n FROM sales, receipts WHERE sales.receipt = receipts.receipt AND price < 38", .built = std::vector<uint64_t>{20000}},
                  {.sql = "SELECT sum(till) AS n FROM sales, receipts WHERE sales.receipt = receipts.receipt AND price < 5", .built = std::vector<uint64_t>{1000}},
                  // Each item is in 20 sales, which have to form a list for it.
                  {.sql = "SELECT sum(size) AS n FROM sales, items WHERE sales.item = items.item AND receipt < 700", .built = std::vector<uint64_t>{1000}},
                  {.sql = "SELECT sum(till) AS n FROM sales, far_receipts AS r WHERE sales.receipt * 100003 = r.receipt AND price < 38", .built = std::vector<uint64_t>{7600}}});
}

// Planning reads values that the query may never compute, and rows that it may never need.
void NothingFailsWhilePlanning(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  Run(session, {"CREATE TABLE odd AS SELECT CASE WHEN range % 3 > 0 THEN range END AS item, range % 7 AS zero, repeat('x', 100000) AS text FROM range(40)",
                "CREATE TABLE none AS SELECT * FROM items WHERE item < 0", "CREATE TABLE nulls AS SELECT NULL::BIGINT AS item, NULL::VARCHAR AS kind FROM range(30)"});
  const std::string joined = " FROM sales, items, {} AS t WHERE sales.item = items.item AND items.item = t.item";
  const auto from = [&](const std::string& table) { auto text = joined; return text.replace(text.find("{}"), 2, table); };
  CHECK(Count(session.Sql("SELECT count(*) AS n" + from("odd") + " AND 10 // zero > 1").Explain(), "inner join (") == 2);
  Check(session, {{.sql = "SELECT count(*) AS n" + from("odd") + " AND t.text LIKE '%xxx'", .rows = Strings{"520"}},
                  {.sql = "SELECT count(*) AS n" + from("none") + " AND t.kind = 'kind 1'", .rows = Strings{"0"}},
                  {.sql = "SELECT count(*) AS n" + from("nulls") + " AND t.kind = 'kind 1'", .rows = Strings{"0"}},
                  {.sql = "SELECT count(*) AS n" + from("(SELECT item FROM odd LIMIT 5)"), .rows = Strings{"60"}}});
}

// Files say themselves what is in them, and nobody reads more of them for a plan.
void FilesAsBefore(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  Session session(runtime, 128 << 20);
  EnableParquetSql(session);
  MakeTables(session);
  for (const std::string table : {"sales", "days", "items", "buyers"}) {
    Run(session, {"COPY " + table + " TO '" + folder + "/" + table + ".parquet' (FORMAT PARQUET)", "DROP TABLE " + table,
                  "CREATE VIEW " + table + " AS SELECT * FROM read_parquet('" + folder + "/" + table + ".parquet')"});
  }
  for (const std::string sql : {"SELECT count(*) AS n FROM sales, buyers, items WHERE sales.buyer = buyers.buyer AND sales.item = items.item AND kind = 'kind 7' AND name LIKE 'buyer%' AND name LIKE '%r%'",
                                "SELECT count(*) AS n FROM sales, days, items WHERE sales.day = days.day AND sales.item = items.item AND year = 101 AND size = 3"}) {
    const auto looked = Explain(session, sql);
    sql::RowsWorthALook() = std::numeric_limits<uint64_t>::max();
    const auto before = Explain(session, sql);
    sql::RowsWorthALook() = 1;
    CHECK(looked == before && Count(looked, "scan -> ") == 3);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-table-look");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  sql::RowsWorthALook() = 1;
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  RUN(ConditionsOnTables(runtime));
  RUN(TheSameRowsEachTime(runtime));
  RUN(ValuesThatNobodySaw(runtime));
  RUN(ConsecutiveKeys(runtime));
  RUN(NothingFailsWhilePlanning(runtime));
  RUN(FilesAsBefore(runtime, dir.generic_string()));
  CHECK(wrong == 0);
}
