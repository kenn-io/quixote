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
      "CREATE TABLE receipts AS SELECT range * 7 % 20000 AS receipt, range % 3 AS till FROM range(20000)",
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

// A join of numbers that stand in order without gaps, such as those of customers, has nothing to make: where a number stands follows from the
// number. So it keeps them even if the other side has very few rows. The planner takes that for granted if it is so wherever it looks. It is
// not for numbers in any other order, with gaps, without a few, or if a condition drops some or the join computes them. With more rows on the other side,
// what the query reads beside the numbers comes from too many places.
void NumbersInOrder(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE sales AS SELECT range * 7919 % 40000 AS customer, range % 2 AS year FROM range(400)", "CREATE TABLE many_sales AS SELECT range * 7919 % 40000 AS customer, range % 2 AS year FROM range(12000)",
                "CREATE TABLE numbers AS SELECT range AS i, range % 7 AS country FROM range(40000)"});
  for (const auto& [id, in_order] : std::vector<std::pair<std::string, bool>>{
           {"i", true}, {"i - 12345", true}, {"i::INTEGER", true}, {"DATE '1990-01-01' + i::INTEGER", true},
           // The planner does not look at these two rows.
           {"CASE i WHEN 39970 THEN 39971 WHEN 39971 THEN 39970 ELSE i END", true},
           // But at these, among the first ones.
           {"CASE i WHEN 5 THEN 6 WHEN 6 THEN 5 ELSE i END", false}, {"CASE i WHEN 5 THEN 4 ELSE i END", false}, {"CASE WHEN i <> 5 THEN i END", false},
           // The column has bits for NULLs. All of them say that there is a value, but a join looks for the order only without them.
           {"CASE WHEN i >= 0 THEN i END", false},
           {"i * 7 % 40000", false}, {"39999 - i", false}, {"i + i // 50", false}, {"i // 2", false}, {"CASE WHEN i > 0 THEN i END", false}, {"CASE WHEN i < 39999 THEN i END", false}}) {
    Run(session, {"CREATE OR REPLACE TABLE customers AS SELECT " + id + " AS id, i % 7 AS country FROM range(40000) AS r(i)",
                  "CREATE OR REPLACE TABLE some AS SELECT " + id + " AS customer, year FROM numbers JOIN sales ON i = customer"});
    for (const std::string from : {"customers AS c JOIN some AS s", "some AS s JOIN customers AS c"})
      Check(session, {{.sql = "SELECT sum(country) AS n FROM " + from + " ON c.id = s.customer WHERE year = 1", .built = std::vector<uint64_t>{in_order ? 40000u : 200u}}});
  }
  Check(session, {{.sql = "SELECT sum(country) AS n FROM many_sales, numbers WHERE year = 1 AND i = customer", .built = std::vector<uint64_t>{6000}},
                  // Two tables are looked at without a condition too, if one has far more rows.
                  {.sql = "SELECT sum(country) AS n FROM sales, numbers WHERE i = customer", .built = std::vector<uint64_t>{40000}},
                  {.sql = "SELECT sum(country) AS n FROM sales, (SELECT i * 7 % 40000 AS i, country FROM numbers) AS n WHERE i = customer", .built = std::vector<uint64_t>{400}},
                  {.sql = "SELECT sum(country) AS n FROM many_sales, numbers WHERE i = customer", .built = std::vector<uint64_t>{12000}}});
  // A join has such a short way only for numbers of 32 and 64 bits.
  Run(session, {"CREATE TABLE small_numbers AS SELECT i::SMALLINT AS i, country FROM numbers WHERE i < 30000", "CREATE TABLE small_sales AS SELECT (range * 7919 % 30000)::SMALLINT AS customer FROM range(400)"});
  Check(session, {{.sql = "SELECT sum(country) AS n FROM small_sales, small_numbers WHERE i = customer", .built = std::vector<uint64_t>{400}}});
  // Nor for numbers that became decimals.
  Run(session, {"CREATE TABLE sales_of_decimals AS SELECT customer::DECIMAL(20, 0) AS customer FROM sales"});
  Check(session, {{.sql = "SELECT sum(country) AS n FROM sales_of_decimals, (SELECT i::DECIMAL(20, 0) AS i, country FROM numbers) AS n WHERE i = customer", .built = std::vector<uint64_t>{400}}});
  // Nor if the join would have to make the rows that it keeps, because something is computed or dropped. The planner cannot know that this condition drops none.
  for (const std::string made : {"SELECT i::BIGINT + 0 AS i, country FROM numbers", "SELECT i, country + 1 AS country FROM numbers", "SELECT i, country FROM numbers WHERE country >= 0"})
    Check(session, {{.sql = "SELECT sum(country) AS n FROM sales, (" + made + ") AS n WHERE i = customer", .built = std::vector<uint64_t>{400}},
                    {.sql = "SELECT sum(country) AS n FROM sales, (" + made + ") AS n WHERE i = customer AND year = 1", .built = std::vector<uint64_t>{200}}});
  Check(session, {{.sql = "SELECT sum(country) AS n FROM sales, (SELECT country, i AS number FROM (SELECT i, country FROM numbers)) AS n WHERE number = customer", .built = std::vector<uint64_t>{40000}}});
  // The planner looks at 16 rows at a time, which are in several batches here, and at some of them twice.
  Run(session, {"CREATE TABLE two_sales AS SELECT 77 + range AS customer, range AS year FROM range(2)"});
  std::vector<Batch> parts;
  for (int i = 0; i < 90; i += 3) {
    const auto three = session.Sql("SELECT i AS id, country FROM numbers WHERE i BETWEEN " + std::to_string(i) + " AND " + std::to_string(i + 2)).Collect();
    parts.insert(parts.end(), three.batches().begin(), three.batches().end());
  }
  CHECK(parts.size() == 30);
  session.RegisterTable("in_parts", Table::FromBatches(parts.front().schema(), parts));
  Check(session, {{.sql = "SELECT sum(country) AS n FROM in_parts, two_sales WHERE year = 1 AND id = customer", .built = std::vector<uint64_t>{90}}});
  for (const std::string condition : {"i = customer AND country < 6", "i + 1 = customer + 1", "i::INTEGER = customer"})
    Check(session, {{.sql = "SELECT sum(country) AS n FROM sales, numbers WHERE year = 1 AND " + condition, .built = std::vector<uint64_t>{200}}});
}

// As in TPC-H, each order has four lines, and three of four order numbers are left out. So there are as many lines as numbers from the first to
// the last order. That looks like a key with a row for each number, which the join could look up in an array that is quick to fill. But it is
// not, and the lines would only fill the memory. So the join keeps the small side, whatever the order of the tables. Of a table with such a key
// it keeps the large one.
// With a directory for temporary files, a join sets memory aside for the rows that it keeps before it looks for their order. Then it may write all of them to disk.
void NumbersInOrderAndADirectory(const std::string& dir) {
  Session session(MakeTestRuntime({.cpu_threads = 2, .io_threads = 1, .memory_limit = 256 << 20, .spill_directory = dir}), 128 << 20);
  Run(session, {"CREATE TABLE sales AS SELECT range * 7919 % 40000 AS customer, range % 2 AS year FROM range(400)", "CREATE TABLE numbers AS SELECT range AS i, range % 7 AS country FROM range(40000)"});
  Check(session, {{.sql = "SELECT sum(country) AS n FROM sales, numbers WHERE i = customer", .built = std::vector<uint64_t>{400}},
                  {.sql = "SELECT sum(country) AS n FROM sales, numbers WHERE i = customer AND year = 1", .built = std::vector<uint64_t>{200}}});
}

void ManyLinesOfAnOrder(const std::shared_ptr<Runtime>& runtime) {
  Session session(runtime, 128 << 20);
  Run(session, {"CREATE TABLE lines AS SELECT range // 32 * 32 + range % 32 // 4 AS id, range % 7 AS amount FROM range(40000)", "CREATE TABLE tickets AS SELECT range AS id, range % 7 AS amount FROM range(40000)",
                "CREATE TABLE orders AS SELECT range * 7919 % 40000 AS id, range % 2 AS year FROM range(30000)"});
  for (const auto& [large, kept] : std::vector<std::pair<std::string, uint64_t>>{{"lines", 15000}, {"tickets", 40000}})
    for (const auto& from : {large + " AS l JOIN orders AS o", "orders AS o JOIN " + large + " AS l"})
      Check(session, {{.sql = "SELECT sum(amount) AS n FROM " + from + " ON l.id = o.id WHERE year = 1", .built = std::vector<uint64_t>{kept}}});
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
  RUN(NumbersInOrder(runtime));
  RUN(ManyLinesOfAnOrder(runtime));
  RUN(NothingFailsWhilePlanning(runtime));
  RUN(FilesAsBefore(runtime, dir.generic_string()));
  RUN(NumbersInOrderAndADirectory(dir.string()));
  CHECK(wrong == 0);
}
