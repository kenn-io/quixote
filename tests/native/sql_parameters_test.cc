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
      Value::Temporal(Type::Time(TimeUnit::Second), 86399), Value::Decimal(Type::Decimal128(38, 2), -1, uint64_t(-123)),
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
    ValuesStandForTheirParameters(session);
    MistakesAreErrors(session);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
