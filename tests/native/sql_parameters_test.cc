// SPDX-License-Identifier: MIT
// Session::Sql() and Execute() with values for the parameters of a statement.
#include <bit>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <map>
#include <string>
#include <string_view>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
template <class F>
std::string Error(ErrorCode code, F call) {
  try { (void)call(); }
  catch (const EngineError& error) {
    CHECK(error.code() == code);
    return error.what();
  }
  CHECK(false);
  return {};
}

void EachTypeComesBackAsItIs(Session& session) {
  const std::vector<Value> values{
      Value::Boolean(true), Value::Integer(Type::Int8, -8), Value::Integer(Type::Int16, -16), Value::Integer(Type::Int32, -32),
      Value::Int64(INT64_MIN), Value::Integer(Type::UInt8, 255), Value::Integer(Type::UInt16, 65535), Value::Integer(Type::UInt32, UINT32_MAX),
      Value::UInt64(UINT64_MAX), Value::Float32(0.1f), Value::Float64(0.1), Value::Utf8("it's ? $1 -- a text"), Value::LargeUtf8("large"),
      Value::Binary(std::string_view("a\0b", 3)), Value::LargeBinary("c"), Value::Temporal(Type::Date32, -1),
      Value::Temporal(Type::Timestamp(TimeUnit::Nano), 1), Value::Temporal(Type::TimestampUtc(), -1),
      Value::Temporal(Type::Time(TimeUnit::Second), 86399), Value::Temporal(Type::Duration(TimeUnit::Nano), INT64_MIN), Value::Decimal(Type::Decimal128(38, 2), -1, uint64_t(-123)),
      Value::Null(Type::Utf8), Value::Null(Type::Decimal128(9, 2))};
  for (const auto& value : values) {
    const auto result = session.Sql("SELECT ? AS x, ? IS NULL AS missing", {value, value}).Collect();
    CHECK(result.schema().fields[0].type == value.type());
    CHECK(Values(result, 1) == std::vector<Cell>{value.is_null()});
    // The value as the text of a CAST is that of the same value in a table.
    if (value.type().is_binary()) continue;
    const auto same = session.Sql("SELECT CAST(? AS VARCHAR) IS NOT DISTINCT FROM ? AS same",
                                  {value, value.is_null() ? Value::Null(Type::Utf8) : Value::Utf8(value.ToString())}).Collect();
    if (value.type().id() != TypeId::Float32) CHECK(Values(same) == std::vector<Cell>{true});
  }
}

// A length of time in any unit and at both ends of its range, as a literal of C++, as a parameter and as a text.
void LengthsAreExact(Session& session) {
  const Schema schema{{{"k", Type::Int64, false, {}}}, {}};
  const auto row = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1}})}));
  const auto one = Value::Decimal(Type::Decimal128(38, 20), 5, 7766279631452241920);  // 10^20
  for (const auto unit : {TimeUnit::Second, TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
    for (const auto ticks : {INT64_MIN, -INT64_MAX, int64_t{-1}, int64_t{0}, (int64_t{1} << 53) + 1, INT64_MAX}) {
      const auto length = Value::Temporal(Type::Duration(unit), ticks);
      const auto table = row.Select({LitTicks(ticks, Type::Duration(unit)).Alias("x")});
      const auto text = Value::Utf8(length.ToString());
      const auto result = session.Sql("SELECT x = ?, x IN (?, NULL), x BETWEEN ? AND ?, nullif(x, ?) IS NULL, x * ? = x, x / ? = x, x * ? = x, CAST(x AS VARCHAR) = ?, x = '" +
                                      length.ToString() + "' FROM t",
                                      {length, length, length, length, length, Value::UInt64(1), Value::UInt64(1), one, text}, {{"t", table}}).Collect();
      for (size_t c = 0; c < result.schema().fields.size(); ++c) CHECK(Values(result, c) == std::vector<Cell>{true});
    }
  }
}

void ValuesStandForTheirParameters(Session& session) {
  const Schema schema{{{"k", Type::Int64, false, {}}, {"v", Type::Int64, false, {}}}, {}};
  const auto table = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{1, 2, 3, 4}, {10, 20, 30, 40}})}));
  // In braces, from a vector, with and without tables.
  CHECK(Values(session.Sql("SELECT v FROM t WHERE k > ? AND v < ? ORDER BY k", {Value::Int64(1), Value::Int64(40)}, {{"t", table}}).Collect()) ==
        (std::vector<Cell>{20, 30}));
  std::vector<Value> values{Value::Int64(3)};
  CHECK(Values(session.Sql("SELECT v FROM t WHERE k = $1 OR v = $1 * 10", values, {{"t", table}}).Collect()) == std::vector<Cell>{30});
  values.push_back(Value::Int64(4));
  CHECK(Values(session.Sql("SELECT $2 - $1 AS x", values).Collect()) == std::vector<Cell>{1});
  // The query keeps its values.
  auto query = session.Sql("SELECT v FROM t WHERE k = ?", values = {Value::Int64(2)}, {{"t", table}});
  values.clear();
  CHECK(Values(query.Collect()) == std::vector<Cell>{20} && Values(query.Collect()) == std::vector<Cell>{20});
  // Without parameters, as before. Empty braces can mean either.
  CHECK(Values(session.Sql("SELECT 1 AS x", {}).Collect()) == std::vector<Cell>{1});
  CHECK(session.Execute("SELECT count(*) AS n FROM t", {{"t", table}}).table->num_rows() == 1);

  session.Execute("CREATE TABLE numbers (k BIGINT, name VARCHAR)");
  CHECK(session.Execute("INSERT INTO numbers VALUES (?, ?), (?, 'b')", {Value::Int64(1), Value::Utf8("a'); DROP TABLE numbers; --"), Value::Int64(2)}).rows_affected == 2);
  CHECK(session.Execute("INSERT INTO numbers SELECT k, 'c' FROM t WHERE k > ?", values = {Value::Int64(2)}, {{"t", table}}).rows_affected == 2);
  CHECK(session.Execute("UPDATE numbers SET name = ? WHERE k = ?", {Value::Null(Type::Utf8), Value::Int64(2)}).rows_affected == 1);
  CHECK(session.Execute("DELETE FROM numbers WHERE k = $1", {Value::Int64(4)}, {}, {.memory_limit = 8 << 20}).rows_affected == 1);
  CHECK(Values(session.Sql("SELECT k FROM numbers WHERE name = ? OR name IS NULL ORDER BY k", {Value::Utf8("a'); DROP TABLE numbers; --")}).Collect()) ==
        (std::vector<Cell>{1, 2}));
}

// A parameter after LIMIT, OFFSET and FETCH gives the rows of the statement with the number in its place.
void LimitsStandForTheirNumbers(Session& session) {
  const std::string numbers = "(SELECT range AS x FROM range(10))";
  const std::vector<std::string> statements{
      "SELECT x FROM " + numbers + " ORDER BY x LIMIT ?", "SELECT x FROM " + numbers + " ORDER BY x DESC LIMIT 5 OFFSET ?",
      "SELECT x FROM " + numbers + " ORDER BY x OFFSET ?", "SELECT x FROM " + numbers + " ORDER BY x FETCH FIRST ? ROWS ONLY",
      "SELECT x FROM (SELECT x FROM " + numbers + " ORDER BY x LIMIT ?) WHERE x > 0 ORDER BY x",
      "WITH w AS (SELECT x FROM " + numbers + " ORDER BY x LIMIT ?) SELECT a.x + b.x AS x FROM w a, w b ORDER BY 1",
      "(SELECT x FROM " + numbers + " ORDER BY x LIMIT ?) UNION ALL SELECT 100 ORDER BY 1",
      "SELECT x FROM " + numbers + " UNION ALL SELECT x FROM " + numbers + " ORDER BY 1 LIMIT ?",
      "SELECT * FROM (VALUES (1), (2), (3), (4)) AS v(x) ORDER BY x LIMIT ?", "VALUES (4), (5), (6), (7) LIMIT ?",
      "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r LIMIT ?) SELECT n FROM r ORDER BY n",
      "SELECT t.x FROM " + numbers + " t WHERE t.x IN (SELECT u.x FROM " + numbers + " u ORDER BY u.x LIMIT ?) ORDER BY 1",
      "SELECT sum(x) AS s FROM " + numbers + " GROUP BY (x % 5) + 1 ORDER BY 1 LIMIT ?"};
  for (const auto& statement : statements)
    for (const uint64_t rows : {0, 1, 3, 100}) {
      auto written = statement;
      written.replace(written.find('?'), 1, std::to_string(rows));
      const auto want = Values(session.Sql(written).Collect());
      for (const auto& value : {Value::UInt64(rows), Value::Int64(rows), Value::Integer(Type::Int8, rows)})
        CHECK(Values(session.Sql(statement, {value}).Collect()) == want);
      CHECK(Values(*session.Execute(statement, {Value::UInt64(rows)}).table) == want);
    }
  const auto read = [&](const std::string& statement, std::vector<Value> values) { return Values(session.Sql(statement, values).Collect()); };
  const auto sorted = "SELECT x FROM " + numbers + " ORDER BY x ";
  CHECK(read(sorted + "LIMIT ? OFFSET ?", {Value::Int64(2), Value::Int64(3)}) == (std::vector<Cell>{3, 4}));
  CHECK(read(sorted + "OFFSET ? LIMIT ?", {Value::Int64(3), Value::Int64(2)}) == (std::vector<Cell>{3, 4}));
  CHECK(read("SELECT x FROM " + numbers + " WHERE x > $2 ORDER BY x LIMIT $1 OFFSET $1", {Value::Int64(2), Value::Int64(4)}) == (std::vector<Cell>{7, 8}));
  CHECK(read("SELECT ? + x AS y FROM " + numbers + " WHERE x < ? ORDER BY x LIMIT ?", {Value::Int64(10), Value::Int64(5), Value::Int64(2)}) ==
        (std::vector<Cell>{10, 11}));
  // NULL of any type: no limit, and no row is left out.
  for (const Type& type : {Type(Type::Int64), Type(Type::Utf8)})
    CHECK(read(sorted + "LIMIT ? OFFSET ?", {Value::Null(type), Value::Null(type)}).size() == 10);
  session.Execute("CREATE TABLE few (x BIGINT)");
  CHECK(session.Execute("INSERT INTO few SELECT x FROM " + numbers + " ORDER BY x LIMIT ?", {Value::Int64(3)}).rows_affected == 3);
  CHECK(session.Execute("INSERT INTO few VALUES (?), (8) LIMIT ?", {Value::Int64(7), Value::Int64(1)}).rows_affected == 1);
  CHECK(session.Execute("EXPLAIN SELECT x FROM few LIMIT ?", {Value::Int64(3)}).table->num_rows() == 1);

  const auto fails = [&](ErrorCode code, const std::string& statement, std::vector<Value> values) {
    const auto error = Error(code, [&] { return session.Sql(statement, values); });
    return error.substr(0, error.find('\n'));  // without the line that follows
  };
  CHECK(fails(ErrorCode::Invalid, "SELECT 1\n  LIMIT ?", {Value::Int64(-1)}) ==
        "SQL error at line 2, column 9: parameter $1 after LIMIT must be a whole number from 0 on, not -1");
  CHECK(fails(ErrorCode::Type, "SELECT ? OFFSET ?", {Value::Int64(1), Value::Float64(2.5)}) ==
        "SQL error at line 1, column 17: parameter $2 after OFFSET must be a whole number from 0 on, not a value of type float64");
  CHECK(fails(ErrorCode::Type, "SELECT 1 FETCH FIRST $1 ROWS ONLY", {Value::Utf8("1")}).ends_with("after FETCH must be a whole number from 0 on, not a value of type utf8"));
  CHECK(fails(ErrorCode::Invalid, "SELECT 1 LIMIT ?", {}) == "SQL error at line 1, column 16: unbound SQL parameter $1");
  // The place of another mistake is still that in the whole text.
  CHECK(fails(ErrorCode::Invalid, "\n\n   SELECT nothing FROM few LIMIT ?", {Value::Int64(1)}).starts_with("SQL error at line 3, column 11: "));
}

// A column without a name has that of its expression in the text, short or long, also if a limit has its number later.
void ColumnsWithoutANameKeepTheirText(Session& session) {
  const auto names = [](const Schema& schema) {
    std::vector<std::string> out;
    for (const auto& field : schema.fields) out.push_back(field.name);
    return out;
  };
  const std::vector<std::string> want{"x + 1000 * x", "upper('some text that is longer than a short one')"};
  const std::string statement = "SELECT " + want[0] + ", " + want[1] + " FROM (SELECT 1 AS x) LIMIT ?";
  const auto query = session.Sql(statement, {Value::Int64(2)});
  CHECK(names(query.schema()) == want && names(query.Collect().schema()) == want);
  CHECK(names(session.Execute(statement, {Value::Int64(2)}).table->schema()) == want);
  CHECK(names(session.Sql("SELECT * FROM (" + statement + ")", {Value::Int64(2)}).schema()) == want);
  CHECK(names(session.Sql("SELECT 1+2 LIMIT ?", {Value::Int64(1)}).schema()) == std::vector<std::string>{"1+2"});
}

void MistakesAreErrors(Session& session) {
  const auto count = [&](std::string_view statement, std::vector<Value> values) {
    return Error(ErrorCode::Invalid, [&] { return session.Sql(statement, values); });
  };
  CHECK(count("SELECT ? + ?", {Value::Int64(1)}) == "the number of parameters in the statement is 2, but the number of values for them is 1");
  CHECK(count("SELECT 1", {Value::Int64(1)}) == "the number of parameters in the statement is 0, but the number of values for them is 1");
  CHECK(count("SELECT $2", {Value::Int64(1)}).starts_with("the number of parameters in the statement is 2"));
  CHECK(count("SELECT ?", {}).find("unbound SQL parameter $1") != std::string::npos);
  CHECK(count("SELECT ? + $1", {Value::Int64(1)}).find("cannot mix") != std::string::npos);
  // A script with parameters is refused before its first statement runs.
  const auto script = Error(ErrorCode::Invalid, [&] { return session.Execute("CREATE TABLE early (x INTEGER); SELECT ?", {Value::Int64(1)}); });
  CHECK(script == "a script of 2 statements cannot have parameters; run them one by one");
  Error(ErrorCode::Invalid, [&] { return session.Sql("SELECT * FROM early"); });
  // A value has its type, like a column.
  Error(ErrorCode::Type, [&] { return session.Sql("SELECT length(?)", {Value::Int64(1)}); });
}
}  // namespace

int main() {
  try {
    const auto runtime = MakeTestRuntime({2, 1, 64 << 20});
    Session session(runtime, 16 << 20);
    EachTypeComesBackAsItIs(session);
    LengthsAreExact(session);
    ValuesStandForTheirParameters(session);
    LimitsStandForTheirNumbers(session);
    ColumnsWithoutANameKeepTheirText(session);
    MistakesAreErrors(session);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
