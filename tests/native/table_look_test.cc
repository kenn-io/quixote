// SPDX-License-Identifier: MIT
// What the planner learns from a few rows of tables in memory: how many rows a condition leaves, and which numbers the keys of a
// join are. Seen in how many rows the joins keep and give. The answers of joins are in tests/sql.
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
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

// A fifth of the sales are in one of their five years. That year is only one of the 200 years of the calendar.
void AYearOfTheCalendar(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  session.Execute("CREATE TABLE holidays AS SELECT range * 73 AS day FROM range(1000)");
  const auto near_to = [](double rows, double actual) { return rows > 0.75 * actual && rows < 1.25 * actual; };
  const auto estimate = [&](const std::string& from) { return sql::EstimateQueryStats(session.Sql("SELECT * FROM five_years AS s JOIN " + from), {}, true); };
  const auto year = estimate("days ON s.day = days.day WHERE year = 101"), all = estimate("days ON s.day = days.day");
  CHECK(near_to(year.rows, 4015) && near_to(year.base_rows, 20000) && near_to(all.rows, 20000) && near_to(all.base_rows, 20000));
  // Two keys can grow together. Then their ranges say nothing about how many rows have both, and it goes by the number of rows alone.
  Run(session, {"CREATE TABLE lines AS SELECT range AS receipt, range * 3 AS line FROM range(20000)", "CREATE TABLE first_lines AS SELECT * FROM lines WHERE receipt < 1000",
                "CREATE TABLE early_again AS SELECT range % 1000 AS receipt, range % 1000 * 3 AS line FROM range(20000)"});
  for (const auto& [early, rows] : std::vector<std::pair<std::string, double>>{{"first_lines", 1000}, {"early_again", 20000}})
    for (const auto& from : {"lines AS a JOIN " + early + " AS b", early + " AS a JOIN lines AS b"}) {
      const auto lines = session.Sql("SELECT * FROM " + from + " ON a.receipt = b.receipt AND a.line = b.line");
      CHECK(near_to(sql::EstimateQueryStats(lines, {}, true).rows, rows));
    }
  // 25 of the holidays are in these years, with 274 sales. If all 1,000 counted, it would be a hundred times as many.
  const auto some = estimate("holidays ON s.day = holidays.day").rows;
  CHECK(some > 100.0 && some < 1000.0);
}

// Whoever stores days as numbers makes dates of them in a view. A condition on such a date says as much about the column as one on
// the column itself. A series tells its first and last number, so the number of rows is exact here.
void ColumnsWithAConstantAdded(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  for (const auto& [condition, rows] : std::vector<std::pair<std::string, double>>{
           {"DATE '1970-01-01' + n BETWEEN DATE '1970-01-11' AND DATE '1970-01-20'", 10}, {"DATE '1970-01-01' + n >= DATE '1970-01-11'", 90},
           {"DATE '1970-01-11' > DATE '1970-01-01' + n", 10}, {"DATE '2000-01-01' + n = DATE '2000-01-11'", 1}, {"DATE '2000-01-01' + n < DATE '1999-01-01'", 0},
           {"n + 5 < 25", 20}, {"94 < 5 + n", 10}, {"n - 5 BETWEEN 0 AND 9", 10}, {"n + 5 >= 20 AND n < 30", 15}, {"n BETWEEN 10 AND 19", 10},
           // A bound that is no number of 64 bits, a sum that falls when the column grows, and a date in milliseconds: the usual guess.
           {"n - 9223372036854775807 < 9223372036854775807", 33}, {"5 - n < 0", 33}, {"'1970-01-01'::DATE64 + n >= '1970-01-11'::DATE64", 33},
           {"'1970-01-01'::DATE64 + n BETWEEN '1970-01-11'::DATE64 AND '1970-01-20'::DATE64", 25}, {"'1970-01-01'::DATE64 + n = '1970-01-11'::DATE64", 10}})
    if (const auto guess = sql::EstimateQueryStats(session.Sql("SELECT * FROM range(100) AS r(n) WHERE " + condition)).rows; std::abs(guess - rows) > 1e-6)
      throw std::runtime_error(condition + ": " + std::to_string(guess) + " rows");
  // So a join stores the 8 rows, and not the 20 that are all in the range.
  const std::string days = "(SELECT DATE '1970-01-01' + range AS day FROM range(";
  Check(session, {{.sql = "SELECT count(*) AS n FROM " + days + "20)) AS a WHERE day BETWEEN DATE '1970-01-01' AND DATE '2030-01-01'"
                          " AND EXISTS (SELECT 1 FROM " + days + "8)) AS b WHERE a.day = b.day)", .built = std::vector<uint64_t>{8}, .rows = Strings{"8"}}});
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

// As in TPC-H, each order has four lines, and three of four order numbers are left out. So there are as many lines as numbers from the first to
// the last order. That looks like a key with a row for each number, which the join could look up in an array that is quick to fill. But it is
// not, and the lines would only fill the memory. So the join keeps the small side, whatever the order of the tables. Of a table with such a key
// it keeps the large one.
void ManyLinesOfAnOrder(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE lines AS SELECT range // 32 * 32 + range % 32 // 4 AS id, range % 7 AS amount FROM range(40000)", "CREATE TABLE tickets AS SELECT range AS id, range % 7 AS amount FROM range(40000)",
                "CREATE TABLE orders AS SELECT range * 7919 % 40000 AS id, range % 2 AS year FROM range(30000)"});
  for (const auto& [large, kept] : std::vector<std::pair<std::string, uint64_t>>{{"lines", 15000}, {"tickets", 40000}})
    for (const auto& from : {large + " AS l JOIN orders AS o", "orders AS o JOIN " + large + " AS l"})
      Check(session, {{.sql = "SELECT sum(amount) AS n FROM " + from + " ON l.id = o.id WHERE year = 1", .built = std::vector<uint64_t>{kept}}});
}

// The bounds of a key with gaps would allow a value of its own for each sale. Then hardly a sale would seem to have one of the 150 buyers, and
// the join that drops nothing would come before the one with two fifths of the items. But a key with a value for each row has as many as that, and a few of them are worth to begin with.
void KeysWithGaps(const std::shared_ptr<Runtime>& runtime, const std::string& folder) {
  for (const std::string key : {"{}", "{} * 1000", "{} * 7919 % 1000003 * 9007199254", "'key ' || {} * 1000"})
    for (const bool files : {false, true}) {
      Session session(runtime, 128 << 20);
      const auto of = [&](const std::string& column) { auto text = key; return text.replace(text.find("{}"), 2, "(" + column + ")"); };
      for (const auto& [table, rows] : std::vector<std::pair<std::string, std::string>>{
               {"sales", "SELECT " + of("range * 13 % 20000") + " AS id, " + of("range * 7 % 1000") + " AS item, " + of("range % 150") + " AS buyer FROM range(20000)"},
               {"items", "SELECT " + of("range") + " AS item, range % 5 AS size FROM range(1000)"}, {"buyers", "SELECT " + of("range") + " AS buyer, range % 50 AS age FROM range(150)"},
               {"returned", "SELECT " + of("range * 199") + " AS id FROM range(100)"}}) {
        Run(session, {"CREATE TABLE " + table + " AS " + rows});
        if (!files) continue;
        EnableParquetSql(session);
        const auto file = "'" + folder + "/gaps-" + table + ".parquet'";
        std::filesystem::remove(folder + "/gaps-" + table + ".parquet");
        Run(session, {"COPY " + table + " TO " + file, "DROP TABLE " + table, "CREATE VIEW " + table + " AS SELECT * FROM " + file});
      }
      Check(session, {{.sql = "SELECT sum(age) AS n FROM sales, buyers, items WHERE sales.buyer = buyers.buyer AND sales.item = items.item AND size < 2", .joins = 2, .most_joined = 8000},
                      {.sql = "SELECT sum(age) AS n FROM sales, buyers, returned WHERE sales.buyer = buyers.buyer AND sales.id = returned.id", .joins = 2, .most_joined = 100}});
    }
}

void CountsOfValues(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  MakeTables(session);
  Run(session, {"CREATE TABLE lines AS SELECT range // 4 * 1000 AS id, CASE WHEN range % 2 = 0 THEN 0 ELSE range END AS many_zeros, NULL::BIGINT AS nothing FROM range(20000)"});
  const auto count = [&](const std::string& sql, const std::string& column) {
    sql::FileLooks looks;
    return sql::CountValues(session.Sql(sql), column, looks);
  };
  for (const auto& [sql, column, values] : std::vector<std::tuple<std::string, std::string, double>>{
           {"SELECT * FROM sales", "item", 1000}, {"SELECT price, buyer AS b FROM sales WHERE item = 3 ORDER BY price", "b", 1500}, {"SELECT * FROM sales", "day", 500},
           {"SELECT * FROM buyers", "name", 4000}, {"SELECT * FROM sales", "receipt", 20000},
           // Each one has the four rows that stand together.
           {"SELECT * FROM lines", "id", 5000}}) {
    const auto got = count(sql, column);
    if (!got || *got < 0.75 * values || *got > 1.25 * values) throw std::runtime_error(column + ": " + std::to_string(got.value_or(-1)) + " values");
  }
  CHECK(count("SELECT * FROM lines", "many_zeros").value_or(0) > 5000);
  CHECK(!count("SELECT * FROM lines", "nothing") && !count("SELECT item + 1 AS item FROM sales", "item") && !count("SELECT * FROM sales LIMIT 10", "item") &&
        !count("SELECT item, count(*) AS n FROM sales GROUP BY item", "item") && !count("SELECT * FROM sales WHERE item IN (SELECT item FROM items LIMIT 3)", "none"));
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
  RUN(AYearOfTheCalendar(runtime));
  RUN(ColumnsWithAConstantAdded(runtime));
  RUN(ConsecutiveKeys(runtime));
  RUN(ManyLinesOfAnOrder(runtime));
  RUN(KeysWithGaps(runtime, dir.generic_string()));
  RUN(CountsOfValues(runtime));
  RUN(NothingFailsWhilePlanning(runtime));
  RUN(FilesAsBefore(runtime, dir.generic_string()));
  CHECK(wrong == 0);
}
