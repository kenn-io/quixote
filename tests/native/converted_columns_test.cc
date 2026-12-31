// SPDX-License-Identifier: MIT
// A condition on a conversion of a column, such as a view makes, is tested as one on the column itself. It passes the same rows as
// one on a table that stores the converted values, and the scan reads only the row groups that can have such rows.
#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "utf8.h"
#include "test_platform.h"
#include <filesystem>
#include <iostream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

using namespace quixote;

namespace {
struct Read { int64_t rows; std::optional<int64_t> ids; uint64_t groups; };
Read Run(Session& session, const std::string& table, const std::string& condition) {
  const auto result = session.Sql("SELECT count(*), sum(id) FROM " + table + " WHERE " + condition).Collect({.profile = true});
  Read read{*Values(result, 0).at(0), Values(result, 1).at(0), 0};
  const auto profile = *result.profile();
  for (const auto& op : profile.operators) if (op.name == "ParquetScan") read.groups += op.row_groups_total - op.row_groups_pruned;
  return read;
}

// A column, what a view makes of it, and constants on, beside and between the values that this has.
struct Conversion { std::string column, value; std::vector<std::string> constants; };
const std::vector<std::string> kDays = {"DATE '1969-12-31'", "DATE '1970-01-01'", "DATE '2024-02-29'", "DATE '2024-03-01'", "DATE '0001-01-01'", "DATE '9999-12-31'"};
const std::vector<std::string> kTimes = {"TIMESTAMP '1969-12-31 23:59:59.999999'", "TIMESTAMP '1970-01-01'", "TIMESTAMP '2024-02-29 12:00:00'", "TIMESTAMP '2024-03-01'", "DATE '2024-02-01'"};
const std::vector<std::string> kSmall = {"0", "1", "7", "-1", "100", "-100", "2147483647", "-2147483648", "3000000000", "9223372036854775807", "7::UTINYINT", "18446744073709551615"};
const std::vector<Conversion> kConversions = {
    {"ts", "ts::DATE", kDays},
    {"ts", "ts::DATE", kTimes},
    {"ns", "ns::DATE", kDays},
    {"sec", "sec::DATE", kDays},
    {"ts", "date_trunc('month', ts)", kTimes},
    {"ts", "date_trunc('week', ts)", {"TIMESTAMP '1969-12-29'", "TIMESTAMP '2024-02-26'", "TIMESTAMP '2024-02-27'"}},
    {"ts", "date_trunc('hour', ts)::DATE", kDays},
    {"ts", "date_trunc('year', ts::DATE)", kDays},
    {"d", "date_trunc('quarter', d)", kDays},
    {"d", "year(d)", {"1969", "1970", "2024", "-1", "0", "100000", "9223372036854775807"}},
    {"ts", "year(ts) - 2000", {"24", "-30", "-31", "0"}},
    {"ts", "10 * year(ts) + 3", {"20243", "20240", "19693", "0"}},
    {"ts", "ts::DATE + 1", kDays},
    {"ts", "ts::TIMESTAMP_S", kTimes},
    {"d", "d::TIMESTAMP_S", kTimes},
    {"small", "DATE '1970-01-01' + small::INTEGER", {"DATE '1970-01-01'", "DATE '1970-01-08'", "DATE '2149-06-06'", "DATE '2149-06-07'", "DATE '1969-12-31'"}},
    {"small", "small::INTEGER", kSmall},
    {"i", "i + 1::BIGINT", kSmall},
    {"i", "5 - i", kSmall},
    {"i", "i * 10", kSmall},
    {"i", "i * -3 + 1", kSmall},
    {"i", "-(i::BIGINT)", kSmall},
    {"i", "epoch_ms(i)", kTimes},
    {"tiny", "2 * (tiny + 1) - 7", kSmall},
    // Close to the largest number of 64 bits.
    {"small", "small::UBIGINT + 18446744073709486000", {"18446744073709486000", "18446744073709486007", "18446744073709551535", "18446744073709551615", "0", "-1"}},
    {"small", "18446744073709551615 - small::UBIGINT", {"18446744073709551615", "18446744073709551608", "18446744073709486080", "18446744073709486079", "7"}},
};
const std::vector<std::string> kOperators = {"=", "<>", "<", "<=", ">", ">="};

int SameRows(Session& session) {
  int wrong = 0;
  const auto check = [&](const Conversion& conversion, const std::string& condition) {
    const auto got = Run(session, "seen", condition), expected = Run(session, "stored", condition);
    if (got.rows == expected.rows && got.ids == expected.ids) return;
    std::cerr << conversion.value << " AS c WHERE " << condition << "\n  " << got.rows << " rows, not " << expected.rows << '\n';
    ++wrong;
  };
  for (const auto& conversion : kConversions) {
    session.Execute("CREATE OR REPLACE TEMP VIEW seen AS SELECT id, " + conversion.value + " AS c FROM t");
    session.Execute("CREATE OR REPLACE TABLE stored AS SELECT id, " + conversion.value + " AS c FROM t");
    for (const auto& a : conversion.constants) {
      for (const auto& op : kOperators) {
        check(conversion, "c " + op + " " + a);
        check(conversion, a + " " + op + " c");
        check(conversion, "NOT (c " + op + " " + a + ")");
      }
      check(conversion, "(c < " + a + ") IS NULL");
      for (const auto& b : conversion.constants) {
        check(conversion, "c BETWEEN " + a + " AND " + b);
        check(conversion, "c NOT BETWEEN " + a + " AND " + b);
        check(conversion, "c IN (" + a + ", " + b + ")");
        check(conversion, "c NOT IN (" + a + ", " + b + ")");
        check(conversion, "c IN (" + a + ", " + b + ", NULL) IS NULL");
      }
    }
  }
  return wrong;
}

// The first and the last times of a type. Some conversions of these are errors, or NULL with TRY_CAST.
int EndsOfTheTypes(Session& session) {
  session.Execute("CREATE TABLE ends AS SELECT id, ns, ns::TIMESTAMP AS us FROM (VALUES (1, TIMESTAMP_NS '1677-09-21 00:12:43.145224193'), "
                  "(2, TIMESTAMP_NS '1677-09-21 00:12:44'), (3, TIMESTAMP_NS '2262-04-11 23:47:16.854775807'), (4, NULL)) v(id, ns)");
  const auto answer = [&](const std::string& value, const std::string& condition) -> std::string {
    try {
      const auto table = session.Sql("SELECT string_agg(id || CASE WHEN " + condition + " THEN 't' WHEN NOT (" + condition + ") THEN 'f' ELSE '-' END, ' ' ORDER BY id) AS v FROM (SELECT id, " +
                                     value + " AS c FROM ends)").Collect();
      return std::string(*detail::StringAt(detail::Columns(FirstBatch(table))[0], 0));
    } catch (const EngineError& error) { return std::string(error.what()).find("overflow") == std::string::npos ? error.what() : "overflow"; }
  };
  struct End { std::string value, condition, answer; };
  const std::vector<End> ends = {
      // The second in which the type begins starts before its first value.
      {"TRY_CAST(ns::TIMESTAMP_S AS TIMESTAMP_NS)", "c < TIMESTAMP_NS '1970-01-01'", "1- 2t 3f 4-"},
      {"TRY_CAST(ns::TIMESTAMP AS TIMESTAMP_NS)", "c < TIMESTAMP_NS '1970-01-01'", "1- 2t 3f 4-"},
      {"ns::TIMESTAMP_S::TIMESTAMP_NS", "c < TIMESTAMP_NS '1970-01-01'", "overflow"},
      {"ns::TIMESTAMP::TIMESTAMP_NS", "c <> TIMESTAMP_NS '1970-01-01'", "overflow"},
      {"TRY_CAST(ns::DATE AS TIMESTAMP_NS)", "c >= TIMESTAMP_NS '1677-09-22'", "1- 2- 3t 4-"},
      {"ns::DATE::TIMESTAMP_NS", "c >= TIMESTAMP_NS '1677-09-22'", "overflow"},
      {"us::TIMESTAMP_S::TIMESTAMP", "c < TIMESTAMP '1970-01-01'", "1t 2t 3f 4-"},
      {"ns::DATE", "c = DATE '1677-09-21'", "1t 2t 3f 4-"},
  };
  int wrong = 0;
  for (const auto& [value, condition, expected] : ends)
    if (const auto got = answer(value, condition); got != expected) std::cerr << value << " AS c, " << condition << "\n  " << got << ", not " << expected << '\n', ++wrong;
  // The last day that a DATE has, the first one, and times beyond both, which no DATE has. A comparison takes them like all others.
  constexpr int64_t kDay = 86400, kLast = 2147483647, kFirst = -2147483648;
  const Schema seconds{{{"s", Type::Timestamp(TimeUnit::Second), true, {}}}}, nanos{{{"n", Type::Timestamp(TimeUnit::Nano), true, {}}}},
               micros{{{"u", Type::Timestamp(TimeUnit::Micro), true, {}}}};
  session.RegisterTable("far", Table::FromBatches(seconds, {FixtureBatch(seconds, {{(kLast + 1) * kDay, kLast * kDay + 5, kLast * kDay, kLast * kDay - 1, 0, (kFirst + 1) * kDay - 1, kFirst * kDay, kFirst * kDay - 1, {}}})}));
  session.RegisterTable("first", Table::FromBatches(nanos, {FixtureBatch(nanos, {{INT64_MIN, INT64_MIN + 1, INT64_MIN + 86'400'000'000'000, 0, INT64_MAX, {}}})}));
  session.RegisterTable("first_micros", Table::FromBatches(micros, {FixtureBatch(micros, {{INT64_MIN, INT64_MIN + 1, 0, {}}})}));
  const std::string last = "(DATE '1970-01-01' + 2147483647)", first = "(DATE '1970-01-01' - 2147483648)";
  const std::string least = "TIMESTAMP_NS '1677-09-21 00:12:43.145224192'";
  const std::string days = "(SELECT date_trunc('day', n) AS d FROM first)", years = "(SELECT date_trunc('year', u) AS y FROM first_micros)";
  struct Count { std::string table, condition; int64_t rows; };
  const std::vector<Count> counts = {
      {"far", "s::DATE = " + last, 2}, {"far", "s::DATE <= " + last, 7}, {"far", "s::DATE > " + last, 1}, {"far", "s::DATE >= " + last, 3}, {"far", "s::DATE < " + last, 5},
      {"far", "s::DATE = " + first, 2}, {"far", "s::DATE >= " + first, 7}, {"far", "s::DATE < " + first, 1}, {"far", "s::DATE <> " + first, 6},
      {"far", "s::DATE BETWEEN " + first + " AND " + last, 6}, {"far", "s::DATE IN (" + first + ", " + last + ")", 4},
      // The first value is no start of a day, so no day is equal to it.
      {"first", "date_trunc('day', n) <= " + least, 2}, {"first", "date_trunc('day', n) > " + least, 3}, {"first", "date_trunc('year', n) <= " + least, 3},
      // The year 1677 begins before the first nanosecond, and a DATE has that day, and earlier ones.
      {"first", "date_trunc('year', n) = DATE '1677-01-01'", 3}, {"first", "date_trunc('year', n) <> DATE '1677-01-01'", 2}, {"first", "date_trunc('year', n) < DATE '1677-06-01'", 3},
      {"first", "date_trunc('year', n) >= DATE '1677-06-01'", 2}, {"first", "date_trunc('year', n) = DATE '1600-01-01'", 0}, {"first", "date_trunc('year', n) > DATE '1600-01-01'", 5},
      {"first", "date_trunc('year', n) <= DATE '9999-12-31'", 5}, {"first", "date_trunc('day', n) BETWEEN DATE '0001-01-01' AND DATE '1677-09-21'", 2},
      {"first", "date_trunc('year', n) NOT BETWEEN DATE '1600-01-01' AND DATE '9999-12-31'", 0}, {"first", "date_trunc('year', n) IN (DATE '1677-01-01', DATE '2262-01-01')", 4},
      {"first", "date_trunc('year', n)::DATE < DATE '1677-06-01'", 3}, {"first", "year(date_trunc('month', n)) = 1677", 3},
      // No value is equal to these, not even one before the first of its type.
      {"first_micros", "date_trunc('year', u) = TIMESTAMP_NS '1970-01-01 00:00:00.000000001'", 0}, {"first_micros", "date_trunc('year', u) <> TIMESTAMP_NS '1970-01-01 00:00:00.000000001'", 3},
      {"far", "s::DATE = TIMESTAMP '1970-01-01 12:00:00'", 0}, {"far", "s::DATE <> TIMESTAMP '1970-01-01 12:00:00'", 8}, {"far", "s::DATE > TIMESTAMP '1970-01-01 12:00:00'", 4},
      {"far", "s::DATE BETWEEN DATE '1970-01-02' AND TIMESTAMP '1970-01-01'", 0}, {"far", "s::DATE IN (TIMESTAMP '1970-01-01 12:00:00', " + last + ")", 2},
      {years, "y = TIMESTAMP_NS '1970-01-01 00:00:00.000000001'", 0}, {years, "y <> TIMESTAMP_NS '1970-01-01 00:00:00.000000001'", 3},
      {days, "d <= DATE '9999-12-31'", 5}, {days, "d IN (DATE '1677-09-22', DATE '9999-12-31')", 1}, {days, "d > DATE '1677-09-21' + 1", 2},
      // Microseconds have a time just before the first nanosecond.
      {"first", "n > TIMESTAMP '1677-09-21 00:12:43.145224'", 5}, {"first", "n = TIMESTAMP '1677-09-21 00:12:43.145224'", 0},
      {"first", "n BETWEEN DATE '0001-01-01' AND TIMESTAMP '1677-09-21 00:12:43.145224'", 0},
  };
  for (const auto& [table, condition, expected] : counts)
    if (const auto got = *Values(session.Sql("SELECT count(*) FROM " + table + " WHERE " + condition).Collect()).at(0); got != expected)
      std::cerr << table << ": " << condition << "\n  " << got << " rows, not " << expected << '\n', ++wrong;
  // Here the function decides, and it is an error for such times: the day after the last DATE, the first value of a type, and a constant
  // before it if a subquery made the start of the step.
  const std::string after = "(" + std::to_string((kLast + 1) * kDay) + ")::TIMESTAMP_S";
  struct Refused { std::string table, condition, error; };
  const std::vector<Refused> refused = {
      {"far", "s::DATE = " + after, "does not fit date32"}, {"far", "s::DATE < " + after, "does not fit date32"}, {"far", after + " <= s::DATE", "does not fit date32"},
      {"far", "s::DATE BETWEEN DATE '1970-01-01' AND " + after, "does not fit date32"}, {"far", "s::DATE IN (DATE '1970-01-01', " + after + ")", "does not fit date32"},
      {"first", "date_trunc('day', n) = " + least, "overflow"}, {"first", "date_trunc('day', n) < " + least, "overflow"}, {"first", "date_trunc('day', n) >= " + least, "overflow"},
      {days, "d = DATE '0001-01-01'", "overflow"}, {days, "d > DATE '0001-01-01'", "overflow"}, {days, "d <= DATE '1677-09-21'", "overflow"}, {days, "d <> DATE '1677-09-21'", "overflow"},
      {days, "d BETWEEN DATE '0001-01-01' AND DATE '1677-09-21'", "overflow"}, {days, "d BETWEEN DATE '1677-09-21' AND DATE '2000-01-01'", "overflow"}, {days, "d IN (DATE '1677-09-21', DATE '1970-01-01')", "overflow"},
  };
  for (const auto& [table, condition, expected] : refused) {
    try {
      const auto got = *Values(session.Sql("SELECT count(*) FROM " + table + " WHERE " + condition).Collect()).at(0);
      std::cerr << table << ": " << condition << "\n  " << got << " rows and no error\n", ++wrong;
    } catch (const EngineError& error) {
      if (std::string(error.what()).find(expected) == std::string::npos) std::cerr << table << ": " << condition << "\n  " << error.what() << '\n', ++wrong;
    }
  }
  return wrong;
}

struct Case { std::string value, condition; uint64_t groups; };
// The file has the numbers 0 to 999 in ten row groups, and as many days from the first of 1970 on.
const std::vector<Case> kReads = {
    {"ts::DATE", "c = DATE '1970-01-05'", 1},
    {"ts::DATE", "c <= DATE '1970-04-10'", 1},
    {"date_trunc('month', ts)", "c = DATE '1970-02-01'", 1},
    {"year(ts)", "c = 1971", 5},
    {"year(ts::DATE) - 1970", "c >= 2", 3},
    {"DATE '2000-01-01' + small::INTEGER", "c = DATE '2000-01-31'", 1},
    {"i + 1", "c = 1", 1},
    {"1000 - i", "c BETWEEN 1 AND 100", 1},
    {"i * 10", "c > 9000", 1},
    {"i * 10", "c = 9005", 0},
    {"epoch_ms(i)", "c < TIMESTAMP '1970-01-01 00:00:00.05'", 1},
    {"i * 10", "c IN (5000, 9000)", 2},
    // More than a few constants are looked up in a list, and the computed value with them.
    {"i * 10", "c IN (0, 10, 20, 30, 40)", 10},
    // A BIGINT could leave the type, and a year could begin before the first nanosecond, but the bounds of the file say that these do not.
    {"id + 1", "c = 1", 1},
    {"epoch_ms(id * 1000)", "c < TIMESTAMP '1970-01-01 00:00:50'", 1},
    {"id * 9000000000000000", "c = 0 OR c = 900000000000000000", 2},
    {"ts + INTERVAL 1 DAY", "c < TIMESTAMP '1970-01-02' + INTERVAL 5 DAY", 1},
    {"date_trunc('day', ts::TIMESTAMP_NS)", "c < DATE '0001-01-01'", 0},
    {"ts::TIMESTAMP_S::DATE", "c = (86400 * 4)::TIMESTAMP_S", 1},
    // These stay as they are: two columns are in it, or it is no longer a whole number.
    {"id + i", "c = 0", 10},
    {"i::DOUBLE", "c = 0", 10},
    {"timezone('Europe/Paris', ts)::DATE", "c = DATE '1970-01-05'", 10},
};

// One value of the file is too large for the conversion. That is an error, also if the condition leaves out its row group.
int ErrorsOfAFileStay(Session& session, const std::string& path) {
  WriteParquet(session.Sql("SELECT CASE WHEN range = 950 THEN 9223372036854775807 ELSE range END AS n FROM range(1000)"), path, {.row_group_rows = 100, .page_rows = 100});
  session.RegisterQuery("largest", ScanParquet(session, path));
  int wrong = 0;
  for (const std::string condition : {"n + 1 = 5", "n * 1000 < 5000", "epoch_ms(n) < TIMESTAMP '1970-01-01 00:00:00.05'", "n < 100 OR n + 1 = 0"}) {
    std::string got = "no error";
    try { (void)session.Sql("SELECT count(*) FROM largest WHERE " + condition).Collect(); }
    catch (const EngineError& error) { got = error.what(); }
    if (got.find("overflow") == std::string::npos) std::cerr << "largest: " << condition << "\n  " << got << '\n', ++wrong;
  }
  // A row that another condition leaves out first never gets there.
  CHECK(*Values(session.Sql("SELECT count(*) FROM largest WHERE n < 500 AND n + 1 = 5").Collect()).at(0) == 1);
  return wrong;
}

int RowGroupsRead(Session& session, const std::string& path) {
  WriteParquet(session.Sql("SELECT range AS id, range::INTEGER AS i, range::USMALLINT AS small, TIMESTAMP '1970-01-01' + range * INTERVAL 1 DAY AS ts FROM range(1000)"),
               path, {.row_group_rows = 100, .page_rows = 100});
  session.RegisterQuery("f", ScanParquet(session, path));
  int wrong = 0;
  for (const auto& [value, condition, groups] : kReads) {
    session.Execute("CREATE OR REPLACE TEMP VIEW seen AS SELECT id, " + value + " AS c FROM f");
    session.Execute("CREATE OR REPLACE TABLE stored AS SELECT id, " + value + " AS c FROM f");
    const auto got = Run(session, "seen", condition), expected = Run(session, "stored", condition);
    if (got.groups == groups && got.rows == expected.rows && got.ids == expected.ids) continue;
    std::cerr << value << " AS c WHERE " << condition << "\n  " << got.rows << " rows from " << got.groups << " row groups, not " << expected.rows << " from " << groups << '\n';
    ++wrong;
  }
  // The same for days beside times: four of them are ranges, and five are looked up in one list.
  const std::string days = "ts::DATE IN (TIMESTAMP '1970-01-01', TIMESTAMP '1970-01-02', TIMESTAMP '1970-01-03', TIMESTAMP '1970-01-04'";
  const auto four = Run(session, "f", days + ")"), five = Run(session, "f", days + ", TIMESTAMP '1970-01-05')");
  if (four.rows != 4 || four.groups != 1 || five.rows != 5 || five.groups != 10) std::cerr << "days beside times: " << four.groups << " and " << five.groups << " row groups\n", ++wrong;
  return wrong;
}

// A value that leaves its type is an error if the query needs it, whatever the condition says of it.
void ErrorsStay(Session& session) {
  session.Execute("CREATE TABLE large AS SELECT range AS id, CASE WHEN range = 7 THEN 9223372036854775807 ELSE range END AS n FROM range(20)");
  for (const std::string sql : {"SELECT id FROM (SELECT id, n + 1 AS c FROM large) WHERE c < 5", "SELECT id FROM (SELECT id, n * 1000 AS c FROM large) WHERE c = 0",
                                "SELECT id FROM (SELECT id, epoch_ms(n) AS c FROM large) WHERE c < TIMESTAMP '1970-01-01 00:00:00.002'"}) {
    std::string got = "no error";
    try { (void)session.Sql(sql).Collect(); }
    catch (const EngineError& error) { got = error.what(); }
    if (got.find("overflow") == std::string::npos) throw std::runtime_error(sql + ": " + got);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-converted-columns");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  Session session(MakeTestRuntime({2, 1, 64 << 20}), 32 << 20);
  // Values around the edges of days, months and years, around zero, and at the ends of each type. The last row has none.
  session.Execute("CREATE TABLE t AS SELECT id, ts, ts::TIMESTAMP_NS AS ns, ts::TIMESTAMP_S AS sec, ts::DATE AS d, i, small, tiny FROM (VALUES "
                  "(1, TIMESTAMP '1969-12-28 23:59:59.999999', -2147483648, 0::USMALLINT, (-128)::TINYINT), (2, TIMESTAMP '1969-12-31 23:59:59.999999', -1, 1, -1), "
                  "(3, TIMESTAMP '1970-01-01', 0, 7, 0), (4, TIMESTAMP '1970-01-01 00:00:00.000001', 1, 8, 1), (5, TIMESTAMP '2024-02-29', 7, 100, 3), "
                  "(6, TIMESTAMP '2024-02-29 23:59:59.999999', 6, 65535, 7), (7, TIMESTAMP '2024-03-01', 2147483647, 65534, 127), (8, TIMESTAMP '2023-12-31 23:59:59', -100, 9, 100), "
                  "(9, TIMESTAMP '2024-01-01', 100, 10, -100), (10, NULL, NULL, NULL, NULL)) v(id, ts, i, small, tiny)");
  const int wrong = SameRows(session) + EndsOfTheTypes(session) + RowGroupsRead(session, (dir / "f.parquet").string()) + ErrorsOfAFileStay(session, (dir / "largest.parquet").string());
  ErrorsStay(session);
  return wrong != 0;
}
