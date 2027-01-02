// SPDX-License-Identifier: MIT
// Session::RegisterTableFunction: SQL calls functions of the host in FROM.
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <iostream>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#if defined(__GLIBC__)
#include <pthread.h>
#endif
#include "array_fixture.h"
#include "batch.h"
#include "failing_new.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "runtime_factory.h"
#include "sql/ast.h"
#ifdef QUIXOTE_TEST_ADBC
#include "adbc/internal.h"
#endif

using namespace quixote;

namespace {
using Cells = std::vector<Cell>;
using Texts = std::vector<std::string>;
using Call = TableFunctionCall;

const Schema kSequence{{{"n", Type::Int64, false, {}}, {"twice", Type::Int64, false, {}}}, {}};

// The rows 0 to stop - 1, without those that the request rules out.
class Sequence : public BatchSource {
 public:
  Sequence(int64_t stop, const ScanRequest& request) {
    int64_t begin = 0;
    for (const auto& filter : request.filters) {
      if (filter.column != 0) continue;
      if (filter.min) begin = std::max(begin, filter.min->value.as_int64());
      if (filter.max) stop = std::min(stop, filter.max->value.as_int64() + 1);
    }
    std::vector<Cells> columns;
    for (const auto c : request.columns) {
      schema_.fields.push_back(kSequence.fields[c]);
      auto& column = columns.emplace_back();
      for (auto i = begin; i < stop; ++i) column.push_back(c == 0 ? i : 2 * i);
    }
    if (!columns.empty()) {
      batch_ = FixtureBatch(schema_, columns);
      return;
    }
    // A query that counts rows asks for no column, and gets the rows without one.
    const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 20);
    batch_ = detail::MakeBatch(budget, schema_, static_cast<uint64_t>(std::max<int64_t>(stop - begin, 0)), {});
  }
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override { return std::exchange(batch_, std::nullopt); }
  void RequestCancel() noexcept override {}

 private:
  Schema schema_;
  std::optional<Batch> batch_;
};

// A host with acme_sequence(stop). It records each bind and each open, and serves any session.
struct Host {
  std::mutex mutex;
  Texts binds;
  std::vector<ScanRequest> opens;
  TableFunction Sequence() {
    return {{{"stop", Type::Int64}}, [this](const BindContext& context, const Call& call) {
              Add(call);
              return context.session().FromSource(kSequence, [this, call](const ScanRequest& request) {
                {
                  std::lock_guard lock(mutex);
                  opens.push_back(request);
                }
                return std::make_shared<class Sequence>(call["stop"].as_int64(), request);
              });
            }};
  }
  void Add(const Call& call) {
    std::string text;
    for (const auto& value : call.arguments()) text += (text.empty() ? "" : ", ") + value.ToString();
    std::lock_guard lock(mutex);
    binds.push_back(text);
  }
  Texts TakeBinds() { return std::exchange(binds, {}); }
  size_t TakeOpens() { return std::exchange(opens, {}).size(); }
};

struct Fixture {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({2, 2, 64 << 20});
  Session session{runtime, 16 << 20};
  Host host;
  Fixture() { session.RegisterTableFunction("acme_sequence", host.Sequence()); }
  Table Collect(const std::string& sql) { return session.Sql(sql).Collect(); }
  Cells Run(const std::string& sql, size_t column = 0) { return Values(Collect(sql), column); }
};

struct ProviderError : std::runtime_error { using std::runtime_error::runtime_error; };

template <class F>
void Fails(int line, ErrorCode code, const std::string& text, F run) {
  std::string got = "no error";
  try {
    run();
  } catch (const EngineError& error) {
    if (error.code() == code && std::string(error.what()).find(text) != std::string::npos) return;
    got = error.what();
  }
  throw std::runtime_error(std::to_string(line) + ": expected: " + text + "; got: " + got);
}
#define FAILS_AS(code, text, ...) Fails(__LINE__, ErrorCode::code, text, [&] { (void)(__VA_ARGS__); })
#define FAILS_WITH(text, ...) FAILS_AS(Invalid, text, __VA_ARGS__)

void ACallStandsForATable() {
  Fixture f;
  CHECK(f.Run("SELECT sum(n) FROM acme_sequence(100) AS t WHERE n >= 95") == Cells{485});
  CHECK(f.host.TakeBinds() == Texts{"100"});
  // The source gets the column that the query reads and the range of its filter.
  CHECK(f.host.opens.size() == 1 && f.host.opens[0].columns == std::vector<size_t>{0});
  CHECK(f.host.opens[0].filters.size() == 1 && f.host.opens[0].filters[0].min->value.as_int64() == 95);

  CHECK(f.Run("SELECT twice FROM acme_sequence(3)") == (Cells{0, 2, 4}));
  CHECK(f.Run("SELECT acme_sequence.n FROM acme_sequence(1)") == Cells{0});
  CHECK(f.Run("SELECT t.b FROM Acme_Sequence(3) AS t(a, b) WHERE a = 2") == Cells{4});
  CHECK(f.Run("SELECT q.n FROM \"ACME_SEQUENCE\"(2) q ORDER BY q.n DESC") == (Cells{1, 0}));
  // An alias alone does not rename a column, also if there is one column.
  f.session.RegisterTableFunction("acme_one", {{}, [&](const BindContext&, const Call& call) {
    CHECK(call.arguments().empty());
    return f.session.Sql("SELECT 7 AS n");
  }});
  CHECK(f.Collect("SELECT * FROM acme_one() AS t").schema().fields[0].name == "n");

  CHECK(f.Run("SELECT a.n FROM acme_sequence(9) a JOIN acme_sequence(30) b ON a.n = b.twice WHERE b.n > 2 ORDER BY 1") ==
        (Cells{6, 8}));
  CHECK(f.Run("SELECT count(*) FROM acme_sequence(4) a LEFT JOIN acme_sequence(2) b USING (n) WHERE b.n IS NULL") == Cells{2});
  CHECK(f.Run("SELECT count(*) FROM range(3), acme_sequence(2)") == Cells{6});
  CHECK(f.Run("WITH c AS (SELECT * FROM acme_sequence(5)) SELECT max(x.n) FROM c x JOIN c y ON x.n = y.n") == Cells{4});
  CHECK(f.Run("SELECT (SELECT max(n) FROM acme_sequence(4))") == Cells{3});
  CHECK(f.Run("SELECT n FROM acme_sequence(9) a WHERE n IN (SELECT twice FROM acme_sequence(3)) ORDER BY n") == (Cells{0, 2, 4}));
  CHECK(f.Run("SELECT count(*) FROM acme_sequence(5) a WHERE EXISTS (SELECT 1 FROM acme_sequence(3) b WHERE b.twice = a.n)") ==
        Cells{3});
  CHECK(f.Run("SELECT t.n FROM range(1, 3) r(k), LATERAL (SELECT n FROM acme_sequence(5) WHERE n = r.k) t ORDER BY 1") ==
        (Cells{1, 2}));
}

void PlanningOpensNothing() {
  Fixture f;
  const auto query = f.session.Sql("SELECT n FROM acme_sequence(3)");
  (void)query.Explain();
  CHECK(f.session.Execute("EXPLAIN SELECT * FROM acme_sequence(3)").table->num_rows() == 1);
  CHECK(f.Run("SELECT n FROM acme_sequence(3) LIMIT 0").empty());
  CHECK(f.Collect("DESCRIBE SELECT * FROM acme_sequence(3)").num_rows() == 2);
  CHECK(f.host.TakeBinds().size() == 4 && f.host.TakeOpens() == 0);
  // Each run opens a new source, and does not ask for the query again. That holds when the name is gone.
  CHECK(f.session.UnregisterTableFunction("ACME_sequence") && !f.session.UnregisterTableFunction("acme_sequence"));
  for (int run = 1; run <= 2; ++run) {
    CHECK(Values(query.Collect()) == (Cells{0, 1, 2}));
    CHECK(f.host.TakeOpens() == 1);
  }
  CHECK(f.host.TakeBinds().empty());
  FAILS_AS(NotImplemented, "unknown table function: acme_sequence", f.session.Sql("SELECT 1 FROM acme_sequence(3)"));
}

// The rows differ from one bind to the next, so two binds would show.
void EqualCallsAreOneQuery() {
  Fixture f;
  int64_t binds = 0;
  f.session.RegisterTableFunction("acme_next", {{{"a", Type::Int32}, {"b", Type::Utf8}}, [&](const BindContext&, const Call& call) {
    f.host.Add(call);
    const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
    return f.session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {{++binds}})}));
  }});
  const auto bound = [&](const std::string& sql) {
    (void)f.session.Execute(sql);
    return f.host.TakeBinds();
  };
  CHECK(f.Run("SELECT count(*) FROM acme_next(1, 'x') a JOIN ACME_NEXT(2 - 1, 'X' || '') b ON a.v = b.v") == Cells{0});
  CHECK(f.host.TakeBinds() == (Texts{"1, x", "1, X"}));
  CHECK(f.Run("SELECT count(*) FROM acme_next(1, 'x') a JOIN acme_next(2 - 1, 'x') b ON a.v = b.v") == Cells{1});
  CHECK(f.host.TakeBinds() == Texts{"1, x"});
  CHECK(bound("SELECT * FROM acme_next(1, NULL) UNION ALL SELECT * FROM acme_next(1, '') UNION ALL SELECT * FROM acme_next(NULL, '') "
              "UNION ALL SELECT * FROM acme_next(1, NULL)") == (Texts{"1, NULL", "1, ", "NULL, "}));
  // The arguments of one call cannot look like those of another.
  CHECK(bound("SELECT * FROM acme_next(1, 'x') a, acme_next(1, 'x' || chr(0)) b").size() == 2);
  // The values are compared exactly, however SQL writes them.
  f.session.RegisterTableFunction("acme_real", {{{"a", Type::Float32}, {"b", Type::Float64}}, [&](const BindContext& context, const Call& call) {
    f.host.Add(call);
    return context.session().Sql("SELECT 1::BIGINT AS v");
  }});
  CHECK(bound("SELECT * FROM acme_real(CAST(-1.5 AS FLOAT), 0.1) a, acme_real(CAST('-1.5' AS FLOAT), 1e-1) b, "
              "acme_real(NULL, CAST('nan' AS DOUBLE)) c, acme_real(CAST(NULL AS FLOAT), CAST('nan' AS DOUBLE)) d") ==
        (Texts{"-1.5, 0.1", "NULL, nan"}));
  CHECK(bound("SELECT * FROM acme_real(NULL, 0.0) a, acme_real(NULL, CAST('-0.0' AS DOUBLE)) b") == (Texts{"NULL, 0.0", "NULL, -0.0"}));
  // Any NaN, however it came to be.
  CHECK(bound("SELECT * FROM acme_real(CAST('nan' AS FLOAT), CAST('nan' AS DOUBLE)) a, acme_real(CAST(0.0 / 0.0 AS FLOAT), 0.0 / 0.0) b, "
              "acme_real(CAST('-nan' AS FLOAT), sqrt(-1)) c") == Texts{"nan, nan"});
  // A part that is planned more than once.
  f.session.Execute("CREATE TABLE kept (v BIGINT)");
  CHECK(bound("INSERT INTO kept SELECT * FROM acme_next(1, CAST(now() AS VARCHAR))").size() == 1);
  CHECK(bound("DELETE FROM kept WHERE v IN (SELECT v FROM acme_next(3, 'x'))") == Texts{"3, x"});
  CHECK(bound("UPDATE kept SET v = 1 WHERE v IN (SELECT v FROM acme_next(3, 'y'))") == Texts{"3, y"});
  CHECK(bound("SELECT * FROM (SELECT * FROM acme_next(1, 'x')) a LEFT JOIN acme_next(1, 'x') b ON a.v = b.v "
              "WHERE a.v NOT IN (SELECT v FROM acme_next(1, 'x') WHERE v > 9)") == Texts{"1, x"});
  // Another statement asks again, also in one script.
  CHECK(bound("SELECT * FROM acme_next(1, 'x'); SELECT * FROM acme_next(1, 'x')").size() == 2);

  // One opening serves all readers.
  CHECK(f.Run("SELECT count(*) FROM acme_sequence(5) a JOIN acme_sequence(5) b ON a.n = b.n") == Cells{5});
  CHECK(f.host.TakeBinds().size() == 1 && f.host.TakeOpens() == 1);
}

void TheColumnsCanDependOnTheArguments() {
  Fixture f;
  f.session.RegisterTableFunction("acme_wide", {{{"width", Type::Int64}, {"prefix", Type::Utf8}}, [&](const BindContext&, const Call& call) {
    std::string items;
    for (int64_t i = 0; i < call["WIDTH"].as_int64(); ++i)
      items += (i ? ", " : "") + std::to_string(i) + " AS " + std::string(call["prefix"].as_string()) + std::to_string(i);
    return f.session.Sql("SELECT " + items);
  }});
  const auto table = f.Collect("SELECT * FROM acme_wide(1, 'a') x, acme_wide(2, 'b') y");
  Texts names;
  for (const auto& field : table.schema().fields) names.push_back(field.name);
  CHECK(names == (Texts{"a0", "b0", "b1"}));
  FAILS_WITH("unknown column: a1", f.session.Sql("SELECT a1 FROM acme_wide(1, 'a')"));
}

void ArgumentsBecomeValues() {
  Fixture f;
  std::optional<Call> last;
  const std::pair<const char*, Type> types[]{
      {"i8", Type::Int8}, {"i32", Type::Int32}, {"i64", Type::Int64}, {"u8", Type::UInt8}, {"u64", Type::UInt64}, {"f32", Type::Float32},
      {"f64", Type::Float64}, {"bool", Type::Boolean}, {"text", Type::Utf8}, {"large", Type::LargeUtf8()}, {"bin", Type::Binary()},
      {"date", Type::Date32}, {"ts", Type::TimestampUs()}, {"tz", Type::TimestampUtc()}, {"time", Type::Time(TimeUnit::Micro)},
      {"dec", Type::Decimal128(5, 2)}, {"wide", Type::Decimal128(38, 10)},
      {"digits", Type::Decimal128(19, 0)}};
  for (const auto& [name, type] : types)
    f.session.RegisterTableFunction(std::string("acme_") + name, {{{"v", type}}, [&](const BindContext&, const Call& call) {
      last = call;
      return f.session.Sql("SELECT 1 AS one");
    }});
  const auto value = [&](const std::string& type, const std::string& arg) {
    last.reset();
    CHECK(f.Run("SELECT one FROM acme_" + type + "(" + arg + ")").size() == 1);
    CHECK(last->arguments().size() == 1 && (*last)["v"].type() == last->arguments()[0].type());
    return last->arguments()[0].ToString();
  };
  const std::vector<std::vector<std::string>> cases{
      {"i64", "10 * 10", "100"}, {"i64", "-9223372036854775808", "-9223372036854775808"}, {"i32", "10 * 10", "100"},
      {"i32", "-(2147483647 + 1)", "-2147483648"}, {"i8", "CAST(127 AS BIGINT)", "127"}, {"u8", "255", "255"},
      {"u64", "CAST('18446744073709551615' AS UBIGINT)", "18446744073709551615"}, {"i64", "7::UBIGINT", "7"}, {"i64", "length('four')", "4"},
      {"f64", "1", "1.0"}, {"f64", "1.5", "1.5"}, {"f64", "1.5::FLOAT", "1.5"}, {"f32", "CAST(0.1 AS FLOAT)", "0.1"}, {"f32", "1.5", "1.5"}, {"f32", "0.1", "0.1"}, {"f32", "16777216", "16777216.0"}, {"f32", "CAST(0.5 AS DOUBLE)", "0.5"},
      {"i64", "5.0", "5"}, {"i32", "CAST(5 AS DOUBLE)", "5"}, {"i64", "1e3", "1000"},
      // A number with a decimal point becomes the nearest DOUBLE or REAL.
      {"f64", "0.12345678901234567890", "0.12345678901234568"}, {"f64", "1.00000000000000000000000", "1.0"},
      {"f64", "0.9999999999999999", "0.9999999999999999"}, {"f64", "9007199254740993.0", "9007199254740992.0"}, {"f64", "CAST(9007199254740993 AS DECIMAL(16, 0))", "9007199254740992.0"},
      {"f32", "16777217.", "16777216.0"}, {"f32", "CAST(16777217 AS DOUBLE)", "16777216.0"}, {"bool", "CURRENT_TIMESTAMP = now()", "true"}, {"bool", "current_date = DATE '2024-02-29'", "false"},
      {"f32", "0.123456789", "0.12345679"}, {"f32", "CAST(0.1 AS DOUBLE)", "0.1"}, {"f32", "1e-1", "0.1"}, {"f32", "16777217.0", "16777216.0"},
      {"bool", "1 < 2", "true"}, {"bool", "NOT TRUE", "false"}, {"text", "'it''s'", "it's"}, {"text", "upper('a') || 'b'", "Ab"},
      {"large", "'x'", "x"}, {"dec", "100", "100.00"}, {"dec", "1.5", "1.50"}, {"dec", "0.25 * 2", "0.50"}, {"dec", "-999.99", "-999.99"},
      {"dec", "'0.12'", "0.12"}, {"dec", "' +012.500e1 '", "125.00"}, {"dec", "'-1e-2'", "-0.01"}, {"dec", "'0.000'", "0.00"}, {"f64", "0.1", "0.1"},
      {"f64", "9007199254740992", "9007199254740992.0"}, {"f64", "-123456.789012345", "-123456.789012345"}, {"f64", "CAST('9223372036854775808' AS UBIGINT)", "9.223372036854776e+18"},
      {"ts", "'2024-02-29 01:02:03.123456000'", "2024-02-29 01:02:03.123456"}, {"time", "'01:02:03.5'", "01:02:03.5"}, {"tz", "'2024-02-29 01:00:00+01'", "2024-02-29 00:00:00+00"},
      {"tz", "TIMESTAMP '2024-02-29 00:00:00'", "2024-02-29 00:00:00+00"}, {"bool", "'yes'", "true"}, {"bin", R"('a\x42')", "6142"},
      {"wide", "1.5", "1.5000000000"}, {"wide", "CAST('18446744073709551615' AS UBIGINT)", "18446744073709551615.0000000000"},
      {"digits", "CAST('9223372036854775808' AS UBIGINT)", "9223372036854775808"}, {"date", "'2024-02-29'", "2024-02-29"}, {"date", "' 2024-2-29 '", "2024-02-29"}, {"time", "' 1:02 '", "01:02:00"}, {"date", "DATE '2024-03-01' - 1", "2024-02-29"},
      {"ts", "DATE '2024-02-29'", "2024-02-29 00:00:00"}, {"ts", "'2024-02-29 01:02:03.4'", "2024-02-29 01:02:03.4"},
      {"tz", "TIMESTAMPTZ '2024-02-29 01:00:00+01'", "2024-02-29 00:00:00+00"}, {"time", "TIME '01:02:03'", "01:02:03"}};
  for (const auto& c : cases)
    if (const auto got = value(c[0], c[1]); got != c[2]) throw std::runtime_error(c[0] + "(" + c[1] + "): " + got);
  CHECK(f.Run("SELECT one FROM acme_date(CURRENT_DATE)").size() == 1 && last->arguments()[0].as_int64() > 19000);
  for (const auto& [name, type] : types) {
    // A NULL of an integer type is a NULL of every type for numbers.
    const bool number = type.integer_bits() || type.is_floating() || type.id() == TypeId::Decimal128;
    for (const std::string arg : {"NULL", "nullif(1, 1)", "CAST(NULL AS BIGINT)"}) {
      if (arg != "NULL" && !number) continue;
      CHECK(value(name, arg) == "NULL" && last->arguments()[0].is_null() && last->arguments()[0].type() == type);
    }
  }

  // Another kind of value needs a CAST. The error shows the value.
  FAILS_AS(Type, "table function 'acme_i64' takes int64 for 'v', got utf8 1; use CAST", f.session.Sql("SELECT 1 FROM acme_i64('1')"));
  for (const std::string call : {"i64(TRUE)", "bool(1)", "text(1)", "f32('1.5')", "i64(DATE '2024-02-29')", "date(1)", "date('2024-02-' || '29')", "date(TIMESTAMP '2024-02-29 00:00:00')", "bin(lower('a'))",
                                 "i64(struct_pack(a := 1))",
                                 "dec(CAST(0.25 AS DOUBLE))", "dec(CAST(5 AS FLOAT))", "dec(1e2)", "wide(CAST('inf' AS DOUBLE))"})
    FAILS_AS(Type, "table function 'acme_", f.session.Sql("SELECT 1 FROM acme_" + call));
  // SQL would convert these on its own, but the number would be another one, or a part of the text would be lost.
  FAILS_AS(Type, "table function 'acme_f64' takes float64 for 'v', which cannot hold int64 9007199254740993 exactly; use CAST",
           f.session.Sql("SELECT 1 FROM acme_f64(9007199254740993)"));
  for (const std::string call : {"f64(-9007199254740993)", "f64(9223372036854775807)", "f64(CAST('18446744073709551615' AS UBIGINT))",
                                 "dec('0.125')", "dec('0.001')", "dec('1234567e-5')", "ts('2024-02-29 01:02:03.1234567')", "ts('2024-02-29 01:00:00+01')", "ts('2024-02-29 01:00:00Z')",
                                 "i64(1.5)", "i64(CAST(1.5 AS DOUBLE))", "dec(0.125)",
                                 "f32(16777217)", "date('2024-02-29 12:34:56')", "date('2024-02-29 00:00:00')", "date('2024-02-29T01:00:00+05')",
                                 "time('2024-02-29 01:02:03')", "time('2024-02-29 01:02:03+05:00')",
                                 "tz('2024-02-29 01:02:03.000000001')", "time('01:02:03.0000001')"})
    FAILS_AS(Type, " exactly; use CAST", f.session.Sql("SELECT 1 FROM acme_" + call));
  // A CAST to the type of the parameter would not help here.
  FAILS_AS(Invalid, "table function 'acme_i32' takes int32 for 'v', and int64 3000000000 is out of its range", f.session.Sql("SELECT 1 FROM acme_i32(3000000000)"));
  for (const std::string call : {"i8(128)", "u8(-1)", "i64(CAST('18446744073709551615' AS UBIGINT))", "i64(CAST('nan' AS DOUBLE))", "dec(1000)", "f32(1e300)"})
    FAILS_AS(Invalid, " is out of its range", f.session.Sql("SELECT 1 FROM acme_" + call));
  // An error of a quoted value names its place once.
  for (const std::string call : {"date('2024-02-30')", "dec('x')", "ts('noon')", "bool('maybe')", "bin('é')"}) {
    try {
      (void)f.session.Sql("SELECT 1 FROM acme_" + call);
      CHECK(false);
    } catch (const EngineError& error) {
      const std::string text = error.what();
      CHECK(text.starts_with("SQL error at line 1, column ") && text.find("SQL error", 1) == text.npos);
    }
  }
  CHECK(value("f64", "CAST(9007199254740993 AS DOUBLE)") == "9007199254740992.0" && value("dec", "CAST('0.125' AS DECIMAL(5, 2))") == "0.13");
  // An argument that cannot be computed.
  FAILS_WITH("line 1, column 26: invalid integer division", f.session.Sql("SELECT 1 FROM acme_i64(1 // 0)"));
  FAILS_WITH("line 1, column 24", f.session.Sql("SELECT 1 FROM acme_i64(CAST('a' AS BIGINT))"));
  // Or that takes much memory, which the runtime does not see while a statement is planned.
  Session large(f.runtime, 64 << 20);
  large.RegisterTableFunction("acme_text", {{{"v", Type::Utf8}}, [&](const BindContext& context, const Call& call) {
    last = call;
    return context.session().Sql("SELECT 1 AS one");
  }});
  CHECK(large.Sql("SELECT * FROM acme_text(repeat('x', 1000000))").schema().fields.size() == 1 && last->arguments()[0].as_string().size() == 1000000);
  FAILS_AS(ResourceLimit, "", large.Sql("SELECT * FROM acme_text(repeat('x', 30000000))"));
}

void OtherArgumentsAreRefused() {
  Fixture f;
  f.session.Execute("CREATE TABLE t AS SELECT 3 AS a");
  f.session.RegisterFunction("acme_score", {{Type::Int64}, Type::Int64, [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; }});
  for (const std::string sql : {"t, acme_sequence(a)", "t, acme_sequence(t.a + 1)", "t JOIN acme_sequence(t.a) s ON TRUE", "acme_sequence(sum(1))",
                                "acme_sequence(row_number() OVER ())", "acme_sequence(missing)"})
    FAILS_AS(NotImplemented, "table function 'acme_sequence' requires constant arguments", f.session.Sql("SELECT 1 FROM " + sql));
  for (const std::string arg : {"(SELECT 3)", "(SELECT a FROM t)", "1 + (SELECT 3)", "CASE WHEN 1 IN (SELECT a FROM t) THEN 1 END"})
    FAILS_AS(NotImplemented, "cannot take a subquery as an argument", f.session.Sql("SELECT 1 FROM acme_sequence(" + arg + ")"));
  FAILS_AS(NotImplemented, "host function 'acme_score' is not supported in a table function", f.session.Sql("SELECT 1 FROM acme_sequence(acme_score(1))"));
  FAILS_WITH("table function 'acme_sequence' requires a value for 'stop'", f.session.Sql("SELECT 1 FROM acme_sequence()"));
  FAILS_WITH("table function 'acme_sequence' takes 1 argument, got 2", f.session.Sql("SELECT 1 FROM acme_sequence(1, 2)"));
  FAILS_WITH("'acme_sequence' is a table function; call it in FROM", f.session.Sql("SELECT acme_sequence(3)"));
  CHECK(f.host.TakeBinds().empty());
}

// A host with acme_page(count, size, label), of which a call can leave out the last two. It records what each
// bind was given, with "-" for an argument that was left out and "null" for NULL.
void AddPage(Fixture& f) {
  f.session.RegisterTableFunction("acme_page", {{{"count", Type::Int64}, {"size", Type::Int64, true}, {"label", Type::Utf8, true}},
                                                [&f](const BindContext& context, const Call& call) {
    CHECK(call.arguments().size() == 3 && call.given("COUNT"));
    std::string text = call["count"].ToString();
    for (const std::string name : {"size", "label"}) {
      CHECK(call.given(name) || (call[name].is_null() && call[name].type() == (name == "size" ? Type::Int64 : Type::Utf8)));
      text += "|" + (!call.given(name) ? "-" : call[name].is_null() ? "null" : call[name].ToString());
    }
    f.host.binds.push_back(text);
    FAILS_WITH("the table function has no parameter 'who', only: count, size, label", call.given("who"));
    return context.session().Sql("SELECT 1::BIGINT AS v");
  }});
}

void ArgumentsByName() {
  Fixture f;
  AddPage(f);
  const auto bound = [&](const std::string& from) {
    (void)f.session.Execute("SELECT count(*) FROM " + from);
    return f.host.TakeBinds();
  };
  CHECK(f.Run("SELECT n FROM acme_sequence(stop => 2)") == (Cells{0, 1}) && f.host.TakeBinds() == Texts{"2"});
  CHECK(bound("acme_page(4)") == Texts{"4|-|-"});
  CHECK(bound("acme_page(4, 3)") == Texts{"4|3|-"});
  CHECK(bound("acme_page(4, label => 'x')") == Texts{"4|-|x"});
  CHECK(bound("main.acme_page(label => 'x', count => 4) AS t(a)") == Texts{"4|-|x"});
  CHECK(bound("acme_page(4, \"SIZE\" := 1 + 2, Label=>upper('x'))") == Texts{"4|3|X"});
  CHECK(bound("acme_page(count=>-4)") == Texts{"-4|-|-"});
  // The function can tell an argument that was left out from one that is NULL.
  CHECK(bound("acme_page(4, size => NULL)") == Texts{"4|null|-"});
  CHECK(bound("acme_page(4, label => 'NULL')") == Texts{"4|-|NULL"});

  // All spellings with the same values are one call.
  CHECK(bound("acme_page(4, 3) a, acme_page(4, size => 3) b, acme_page(size => 3, count => 4) c, ACME_PAGE(2 + 2, SIZE := 3) d") ==
        Texts{"4|3|-"});
  CHECK(bound("acme_page(4) a, acme_page(4, NULL) b, acme_page(4, label => NULL) c, acme_page(count => 4) d, acme_page(4, size => NULL) e") ==
        (Texts{"4|-|-", "4|null|-", "4|-|null"}));
  f.session.Execute("CREATE TABLE kept (v BIGINT)");
  f.session.Execute("INSERT INTO kept SELECT * FROM acme_page(label => CAST(now() AS VARCHAR), count => 1)");
  const auto binds = f.host.TakeBinds();
  CHECK(binds.size() == 1 && binds[0].starts_with("1|-|20") && f.Run("SELECT v FROM kept") == Cells{1});
}

// None of these asks the host.
void NamesThatDoNotFit() {
  Fixture f;
  AddPage(f);
  f.session.Execute("CREATE TABLE t AS SELECT 3::BIGINT AS a");
  const auto fails = [&](ErrorCode code, const std::string& text, const std::string& from) {
    Fails(__LINE__, code, text, [&] { (void)f.session.Sql("SELECT 1 FROM " + from); });
  };
  const std::string what = "table function 'acme_page' ";
  fails(ErrorCode::Invalid, what + "has no parameter 'pages', only: count, size, label", "acme_page(4, pages => 3)");
  fails(ErrorCode::Invalid, what + "gets 'size' twice", "acme_page(4, size => 3, SIZE => 3)");
  fails(ErrorCode::Invalid, what + "gets 'count' twice", "acme_page(4, count => 4)");
  fails(ErrorCode::Invalid, what + "requires a value for 'count'", "acme_page(size => 3)");
  fails(ErrorCode::Invalid, what + "requires a value for 'count'", "acme_page()");
  fails(ErrorCode::Invalid, what + "takes at most 3 arguments, got 4", "acme_page(1, 2, 'x', 4)");
  fails(ErrorCode::Invalid, "an argument without a name cannot follow one with a name", "acme_page(count => 4, 3)");
  // This could mean a condition.
  fails(ErrorCode::Invalid, "write size => ... to give an argument by name", "acme_page(4, size = 3)");
  // The error is about the parameter with that name.
  fails(ErrorCode::Type, what + "takes int64 for 'size', got utf8 a; use CAST", "acme_page(label => 'b', count => 1, size => lower('A'))");
  fails(ErrorCode::NotImplemented, "requires constant arguments", "t, acme_page(4, size => a)");
  fails(ErrorCode::NotImplemented, "requires constant arguments", "t, acme_page(4, size => a = 3)");
  // A wrong name comes before a wrong value.
  fails(ErrorCode::Invalid, what + "has no parameter 'pages'", "t, acme_page(a, pages => 3)");
  fails(ErrorCode::NotImplemented, "cannot take a subquery as an argument", "acme_page(4, size => (SELECT 3))");
  CHECK(f.host.TakeBinds().empty());

  // A name must never be read as a position.
  for (const std::string from : {"range(stop => 3)", "range(1, stop => 3)", "generate_series(stop => 1, start => 3)",
                                 "read_vortex(path => 'none.vortex')"})
    fails(ErrorCode::NotImplemented, "takes its arguments by position only", from);
  fails(ErrorCode::Invalid, "read_parquet has no option 'path', only: binary_as_string, filename, hive_partitioning, union_by_name", "read_parquet(path => 'none.parquet')");
  fails(ErrorCode::NotImplemented, "unknown table function: acme_none", "acme_none(a => 3)");
  FAILS_WITH("only a table function takes arguments by name", f.session.Sql("SELECT abs(x => 3)"));
  FAILS_WITH("only a table function takes arguments by name", f.session.Sql("SELECT abs(\"x\" := 3)"));
  CHECK(f.session.Sql("SELECT struct_pack(a => 1, b := 2)").schema().fields[0].type ==
        f.session.Sql("SELECT struct_pack(a := 1, b := 2)").schema().fields[0].type);
}

void ErrorsOfTheHostStayAsTheyAre() {
  Fixture f;
  Session other(f.runtime, 16 << 20);
  f.session.Execute("CREATE TABLE local AS SELECT 1::BIGINT AS n");
  f.session.RegisterTableFunction("acme_fail", {{{"how", Type::Utf8}}, [&](const BindContext&, const Call& call) -> Query {
    if (call["how"].as_string() == "engine") throw EngineError(ErrorCode::IO, "no route to host");
    if (call["how"].as_string() == "own") throw ProviderError("token expired");
    if (call["how"].as_string() == "name") return f.session.FromTable(f.Collect("SELECT " + call["who"].ToString()));
    return other.Sql("SELECT 1::BIGINT AS n");
  }});
  for (const std::string sql : {"SELECT 1 FROM acme_fail('$')", "SELECT (SELECT max(n) FROM acme_fail('$'))",
                                "SELECT 1 FROM local WHERE n IN (SELECT n FROM acme_fail('$'))", "INSERT INTO local SELECT * FROM acme_fail('$')",
                                "SELECT 1 FROM local, LATERAL (SELECT n FROM acme_fail('$') WHERE n = local.n) x",
                                "CREATE TEMP VIEW v AS SELECT * FROM acme_fail('$')", "DESCRIBE SELECT * FROM acme_fail('$')"}) {
    const auto with = [&](const std::string& how) {
      auto text = sql;
      return text.replace(text.find('$'), 1, how);
    };
    FAILS_AS(IO, "no route to host", f.session.Execute(with("engine")));
    std::string message;
    try { (void)f.session.Execute(with("own")); } catch (const ProviderError& error) { message = error.what(); }
    CHECK(message == "token expired");
    FAILS_WITH("the query from table function 'acme_fail' does not belong to this session", f.session.Execute(with("foreign")));
  }
  FAILS_WITH("the table function has no parameter 'who', only: how", f.session.Sql("SELECT 1 FROM acme_fail('name')"));
}

void ViewsCallWhenRead() {
  Fixture f;
  f.session.Execute("CREATE TEMP VIEW total AS SELECT sum(n) AS s FROM acme_sequence(4)");
  CHECK(f.host.TakeBinds().size() == 1);
  CHECK(f.Run("SELECT s FROM total") == Cells{6});
  CHECK(f.Run("SELECT s FROM total") == Cells{6} && f.host.TakeBinds().size() == 2);
  f.session.Execute("CREATE TABLE copied AS SELECT * FROM acme_sequence(4)");
  CHECK(f.Run("SELECT count(*) FROM copied") == Cells{4});

  f.host.TakeBinds();
  for (const std::string from : {"acme_sequence(4)", "(SELECT * FROM acme_sequence(4)) x", "range(2) WHERE EXISTS (SELECT 1 FROM acme_sequence(1))"})
    FAILS_WITH("persistent view cannot use table function 'acme_sequence'", f.session.Execute("CREATE VIEW kept AS SELECT * FROM " + from));
  // Listing does not call the host. It reports the columns from the creation of the view.
  const auto listed = f.session.ListTables();
  const auto view = std::ranges::find(listed, "total", &CatalogEntry::name);
  CHECK(view != listed.end() && view->table_schema.fields.size() == 1 && view->table_schema.fields[0].name == "s");
  CHECK(f.host.TakeBinds().empty());
#ifdef QUIXOTE_TEST_ADBC
  ArrowArrayStream objects{};
  adbc::GetObjects(f.session, {}, &objects);
  ArrowSchema schema{};
  ArrowArray batch{};
  CHECK(objects.get_schema(&objects, &schema) == 0 && objects.get_next(&objects, &batch) == 0 && batch.length == 1);
  batch.release(&batch);
  schema.release(&schema);
  objects.release(&objects);
  CHECK(f.host.TakeBinds().empty());
#endif
  CHECK(f.session.GetTableSchema("total").fields.size() == 1 && f.host.TakeBinds().size() == 1);
  CHECK(f.session.UnregisterTableFunction("acme_sequence"));
  FAILS_AS(NotImplemented, "unknown table function: acme_sequence", f.session.Sql("SELECT * FROM total"));
}

void RegistrationRules() {
  Fixture f;
  const auto one = [&](const BindContext&, const Call&) { return f.session.Sql("SELECT 1 AS one"); };
  const auto add = [&](const std::string& name, std::vector<TableFunctionParameter> parameters = {}) {
    f.session.RegisterTableFunction(name, {std::move(parameters), one});
  };
  for (const std::string name : {"range", "Generate_Series", "read_parquet", "abs", "sum", "coalesce", "row_number"})
    FAILS_WITH("this version of Quixote has a built-in function with that name", add(name));
  for (const std::string name : {"", "1a", "a b", "a.b", "__a", "gr\xc3\xb6\xc3\x9f" "e"}) FAILS_WITH("cannot register function", add(name));
  FAILS_WITH("its bind function is missing", f.session.RegisterTableFunction("acme_x", {}));
  for (const std::string name : {"", "1a", "a-b"}) FAILS_WITH("the name of a parameter", add("acme_x", {{name, Type::Int64}}));
  FAILS_WITH("two parameters have the name 'A'", add("acme_x", {{"a", Type::Int64}, {"b", Type::Int64}, {"A", Type::Utf8}}));
  FAILS_WITH("parameter 'a' cannot have the type", add("acme_x", {{"a", Type::List(Type::Int64)}}));
  // Else acme_x(1) could mean a, although b is missing.
  FAILS_WITH("parameter 'b' is required, so it cannot follow the optional 'a'", add("acme_x", {{"a", Type::Int64, true}, {"b", Type::Int64}}));
  FAILS_AS(NotImplemented, "unknown table function: acme_x", f.session.Sql("SELECT 1 FROM acme_x(1)"));

  // The new function replaces the old one, and a table or a column can have the name too.
  add("ACME_Sequence");
  CHECK(f.Run("SELECT one FROM acme_sequence()") == f.Run("SELECT 1"));
  f.session.Execute("CREATE TABLE acme_sequence AS SELECT 5::BIGINT AS acme_sequence");
  CHECK(f.Run("SELECT acme_sequence FROM acme_sequence") == Cells{5});
  // One name can stand for a function of each kind.
  f.session.RegisterFunction("acme_sequence", {{Type::Int64}, Type::Int64, [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; }});
  CHECK(f.session.Sql("SELECT acme_sequence(a.one) FROM acme_sequence() a").schema().fields.size() == 1);
  CHECK(f.session.UnregisterFunction("acme_sequence") && f.session.UnregisterTableFunction("acme_sequence"));
}

// A function whose destruction calls back into the session. Destroying it while the session holds a
// lock would deadlock.
struct Reentrant {
  explicit Reentrant(Session& s) : session(&s) {}
  ~Reentrant() {
    FailNewAfter(-1);
    try { (void)session->UnregisterTableFunction("anything"); } catch (const EngineError&) {}
    ++destroyed;
  }
  Session* session;
  static inline int destroyed = 0;
};
TableFunction Holding(Session& session, int64_t value) {
  return {{}, [value, held = std::make_shared<Reentrant>(session)](const BindContext& context, const Call&) {
            return context.session().Sql("SELECT " + std::to_string(value) + "::BIGINT AS v");
          }};
}

void FunctionsLiveInTheSessionAlone() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 16 << 20);
  Reentrant::destroyed = 0;
  session.RegisterTableFunction("acme_f", Holding(session, 1));
  const auto query = session.Sql("SELECT v FROM acme_f()");
  auto stream = query.Stream();
  session.RegisterTableFunction("acme_f", Holding(session, 2));
  CHECK(Reentrant::destroyed == 1);
  CHECK(stream.Next()->num_rows() == 1 && Values(query.Collect()) == Cells{1});

  // A registration that fails at any allocation changes nothing.
  for (int n = 0;; ++n) {
    auto next = Holding(session, 3);
    const int before = Reentrant::destroyed;
    bool failed = false;
    FailNewAfter(n);
    try { session.RegisterTableFunction("acme_f", std::move(next)); } catch (const std::bad_alloc&) { failed = true; }
    FailNewAfter(-1);
    CHECK(Values(session.Sql("SELECT v FROM acme_f()").Collect()) == Cells{failed ? 2 : 3});
    if (!failed) break;
    next = {};
    CHECK(Reentrant::destroyed == before + 1);
  }
  // Planning a call can fail at any allocation, and works again after that.
  for (int n = 0;; ++n) {
    bool failed = false;
    std::optional<Query> planned;
    FailNewAfter(n);
    try {
      planned = session.Sql("SELECT a.v FROM acme_f() a JOIN acme_f() b ON a.v = b.v");
    } catch (const std::bad_alloc&) {
      failed = true;
    } catch (const EngineError& error) {
      failed = error.code() == ErrorCode::ResourceLimit;
      if (!failed) throw;
    }
    FailNewAfter(-1);
    if (failed) continue;
    CHECK(Values(planned->Collect()) == Cells{3});
    break;
  }
  int before = Reentrant::destroyed;
  session.Close();
  CHECK(Reentrant::destroyed == before + 1);
  before = Reentrant::destroyed;
  FAILS_WITH("closed", session.RegisterTableFunction("acme_f", Holding(session, 4)));
  CHECK(Reentrant::destroyed == before + 1);
}

void CallsHoldNoLock() {
  Fixture f;
  const auto add = [&](std::function<void()> run) {
    f.session.RegisterTableFunction("acme_slow", {{}, [&f, run = std::move(run)](const BindContext&, const Call&) {
      run();
      return f.session.Sql("SELECT 1::BIGINT AS v");
    }});
  };
  // Neither call returns until both threads are inside the function.
  std::latch together{2};
  add([&] { together.arrive_and_wait(); });
  std::optional<Query> first, second;
  std::thread other([&] { first = f.session.Sql("SELECT v FROM acme_slow()"); });
  second = f.session.Sql("SELECT v FROM acme_slow()");
  other.join();
  CHECK(Values(first->Collect()) == Cells{1} && Values(second->Collect()) == Cells{1});

  // Neither unregistering nor closing waits for a call that runs.
  std::latch entered{1}, release{1};
  add([&] { entered.count_down(); release.wait(); });
  std::thread planning([&] { first = f.session.Sql("SELECT v FROM acme_slow()"); });
  entered.wait();
  CHECK(f.session.UnregisterTableFunction("acme_slow"));
  release.count_down();
  planning.join();
  CHECK(Values(first->Collect()) == Cells{1});
  // A function may remove itself.
  add([&] { CHECK(f.session.UnregisterTableFunction("acme_slow")); });
  CHECK(f.Run("SELECT v FROM acme_slow()") == Cells{1});
}

// The rules are those of host catalogs, and catalog_function_test has more cases.
void CancelReachesACall() {
  Fixture f;
  bool throws = false;
  std::atomic<int> waiting = 0;
  f.session.RegisterTableFunction("acme_wait", {{}, [&](const BindContext& context, const Call&) {
    std::latch cancelled{1};
    const auto callback = context.cancel().OnCancel([&] { cancelled.count_down(); });
    ++waiting;
    waiting.notify_all();
    cancelled.wait();
    CHECK(context.cancel().cancelled());
    if (throws) throw ProviderError("gave up");
    return context.session().Sql("SELECT 1 AS one");
  }});
  int calls = 0;
  for (const std::string sql : {"SELECT * FROM acme_wait()", "CREATE TABLE never AS SELECT * FROM acme_wait()",
                                "SELECT * FROM (SELECT * FROM acme_wait()) x, acme_sequence(3)"}) {
    for (const bool then_throws : {false, true}) {
      throws = then_throws;
      std::optional<ErrorCode> code;
      std::thread planning([&] {
        try { (void)f.session.Execute(sql); } catch (const EngineError& error) { code = error.code(); } catch (const std::exception&) {}
      });
      ++calls;
      for (int n; (n = waiting) < calls;) waiting.wait(n);
      f.session.Cancel();
      planning.join();
      // Neither the answer nor the error of the host counts any more, and the host is asked for nothing else.
      CHECK(code == ErrorCode::Cancelled);
      CHECK(f.host.TakeBinds().empty());
    }
  }
  // What comes later is not affected.
  CHECK(f.Run("SELECT count(*) FROM acme_sequence(3)") == Cells{3});
  FAILS_WITH("unknown table or view: never", f.session.Sql("SELECT * FROM never"));
}

// glibc ends a thread by unwinding its stack. That is no exception, and C++ ends the process if a handler keeps it.
// Python before 3.14 ends its threads this way when it shuts down.
void ACallCanEndItsThread() {
#if defined(__GLIBC__)
  Fixture f;
  f.session.RegisterTableFunction("acme_ends", {{}, [](const BindContext&, const Call&) -> Query { pthread_exit(nullptr); }});
  struct Statement {
    Session& session;
    std::string sql;
  };
  for (const std::string sql : {"SELECT * FROM acme_ends()", "WITH a AS (SELECT * FROM acme_ends()) SELECT * FROM a",
                                "SELECT t.* FROM range(3) r(k), LATERAL (SELECT * FROM acme_ends()) t", "CREATE TABLE never AS SELECT * FROM acme_ends()"}) {
    Statement statement{f.session, sql};
    pthread_t thread;
    void* result = &f;
    CHECK(pthread_create(&thread, nullptr, [](void* argument) -> void* {
      auto& [session, text] = *static_cast<Statement*>(argument);
      (void)session.Execute(text);
      return argument;
    }, &statement) == 0 && pthread_join(thread, &result) == 0);
    CHECK(result == nullptr);  // It never came back from the call.
  }
  f.session.Cancel();  // finds no statement of the ended threads
  CHECK(f.Run("SELECT count(*) FROM acme_sequence(3)") == Cells{3});
  FAILS_WITH("unknown table or view: never", f.session.Sql("SELECT * FROM never"));
#endif
}

void CyclesAreReported() {
  Fixture f;
  const auto calls = [&](const std::string& name, std::function<std::string(int64_t)> sql) {
    f.session.RegisterTableFunction(name, {{{"n", Type::Int64}}, [&f, sql = std::move(sql)](const BindContext&, const Call& call) {
      return f.session.Sql(sql(call["n"].as_int64()));
    }});
  };
  calls("acme_self", [](int64_t n) { return "SELECT * FROM ACME_self(" + std::to_string(n) + ")"; });
  FAILS_WITH("cyclic call of table function: acme_self", f.session.Sql("SELECT * FROM acme_self(1)"));
  calls("acme_a", [](int64_t) { return "SELECT * FROM acme_b(2)"; });
  calls("acme_b", [](int64_t) { return "SELECT * FROM acme_a(1)"; });
  FAILS_WITH("cyclic call of table function: acme_a", f.session.Sql("SELECT * FROM acme_a(1)"));
  // One without the optional argument is not the call with a NULL. With it, it is, however that is written.
  f.session.RegisterTableFunction("acme_fill", {{{"n", Type::Int64}, {"size", Type::Int64, true}}, [&](const BindContext&, const Call& call) {
    const auto again = !call.given("size") ? "SELECT * FROM acme_fill(4, size => NULL)" : call["n"].as_int64() == 4 ?
                       "SELECT 5::BIGINT AS n" : "SELECT * FROM acme_fill(size => NULL, n => 6)";
    return f.session.Sql(again);
  }});
  CHECK(f.Run("SELECT n FROM acme_fill(4)") == Cells{5});
  FAILS_WITH("cyclic call of table function: acme_fill", f.session.Sql("SELECT * FROM acme_fill(6, NULL)"));
  // Another function by the same name is not the one that runs. One that always finds another does not end either.
  f.session.RegisterTableFunction("acme_first", {{}, [&](const BindContext& context, const Call&) {
    f.session.RegisterTableFunction("acme_first", {{}, [](const BindContext& inner, const Call&) { return inner.session().Sql("SELECT 7::BIGINT AS n"); }});
    return context.session().Sql("SELECT n + 1 AS n FROM acme_first()");
  }});
  CHECK(f.Run("SELECT n FROM acme_first()") == Cells{8} && f.Run("SELECT n FROM acme_first()") == Cells{7});
  std::function<TableFunction()> renewed = [&] {
    return TableFunction{{}, [&](const BindContext& context, const Call&) {
      f.session.RegisterTableFunction("acme_renewed", renewed());
      return context.session().Sql("SELECT * FROM acme_renewed()");
    }};
  };
  f.session.RegisterTableFunction("acme_renewed", renewed());
  bool stopped = false;
  try { (void)f.session.Sql("SELECT * FROM acme_renewed()"); } catch (const EngineError&) { stopped = true; }
  CHECK(stopped);
  // A recursion that ends is no cycle.
  calls("acme_down", [](int64_t n) {
    return n == 0 ? std::string("SELECT 0::BIGINT AS n") : "SELECT n + 1 AS n FROM acme_down(" + std::to_string(n - 1) + ")";
  });
  CHECK(f.Run("SELECT n FROM acme_down(20)") == Cells{20});
  // One that does not end reports that, and does not overflow the stack, neither on its way in nor when the error
  // passes through all the levels.
  calls("acme_up", [](int64_t n) { return "SELECT * FROM acme_up(" + std::to_string(n + 1) + ")"; });
  calls("acme_with", [](int64_t n) { return "WITH q AS (SELECT * FROM acme_with(" + std::to_string(n + 1) + ")) SELECT * FROM q"; });
  f.session.RegisterTableFunction("acme_run", {{{"n", Type::Int64}}, [&](const BindContext&, const Call& call) {
    (void)f.session.Execute("SELECT * FROM acme_run(" + std::to_string(call["n"].as_int64() + 1) + ")");
    return f.session.Sql("SELECT 1::BIGINT AS n");
  }});
  // The parser or the planner notices it, and both speak of nesting.
  for (const std::string name : {"acme_up", "acme_with", "acme_run"})
    FAILS_WITH("nest", f.session.Sql("SELECT * FROM " + name + "(0)"));
  CHECK(f.Run("SELECT count(*) FROM acme_sequence(3)") == Cells{3});
}

// Only ADBC statements have parameters, and an ADBC connection has no way to register a function
// yet. The planner is ready for the two to meet.
void ParametersTakeTheDeclaredTypes() {
  Fixture f;
  f.session.RegisterTableFunction("acme_both", {{{"day", Type::Date32}, {"small", Type::Int32}}, [&](const BindContext&, const Call& call) {
    f.host.Add(call);
    return f.session.Sql("SELECT 1::BIGINT AS a");
  }});
  using Known = std::vector<std::optional<Type>>;
  const auto infer = [&](const std::string& sql) { return sql::InferParameterTypes(f.session, sql::ParseStatement(sql)); };
  CHECK(infer("SELECT * FROM acme_both(?, ?)") == (Known{Type::Date32, Type::Int32}));
  CHECK(infer("SELECT * FROM acme_both(coalesce(?, ?), 1)") == (Known{Type::Date32, Type::Date32}));
  CHECK(infer("SELECT * FROM acme_both(small => ?, day => ?)") == (Known{Type::Int32, Type::Date32}));
  CHECK(infer("SELECT * FROM acme_both(small => $2, day => $1)") == (Known{Type::Date32, Type::Int32}));
  FAILS_WITH("table function 'acme_both' requires a value for 'day', 'small'", f.session.Sql("SELECT * FROM acme_both()"));
  FAILS_WITH("table function 'acme_both' requires a value for 'day'", infer("SELECT * FROM acme_both(small => ?)"));
  // The second one looks for types only, because the first has no value.
  FAILS_AS(NotImplemented, "takes its arguments by position only", infer("SELECT * FROM range(stop => ?)"));
  FAILS_AS(NotImplemented, "takes its arguments by position only", infer("SELECT 1 FROM acme_both(?, 1) a, range(stop => ?) b"));
  // One value for two parameters has the type of the first one that the function declares.
  f.session.RegisterTableFunction("acme_event", {{{"day", Type::Date32}, {"stamp", Type::TimestampUs()}}, [&](const BindContext&, const Call&) {
    return f.session.Sql("SELECT 1::BIGINT AS a");
  }});
  for (const std::string call : {"$1, $1", "day => $1, stamp => $1", "stamp => $1, day => $1"})
    CHECK(infer("SELECT * FROM acme_event(" + call + ")") == Known{Type::Date32});
  CHECK(infer("SELECT * FROM acme_both(DATE '2024-01-01', ? + 1)") == Known{Type::Int64});
  CHECK(infer("SELECT * FROM acme_both(?, 1) x JOIN acme_both(NULL, ?) y ON x.a = y.a") == (Known{Type::Date32, Type::Int32}));
  // The host never sees a value that is not known.
  CHECK(f.host.TakeBinds().empty());
  FAILS_AS(Invalid, "takes int32 for 'small', and int64 3000000000 is out of its range", infer("SELECT * FROM acme_both(?, 3000000000)"));
  // An expression around a parameter has a type before the parameter has a value.
  for (const std::string arg : {"? || 'a'", "CAST(? AS VARCHAR)", "CAST(? AS DATE)", "struct_pack(a := ?::INTEGER)", "? > 1"})
    FAILS_AS(Type, "takes int32 for 'small', got ", infer("SELECT * FROM acme_both(NULL, " + arg + ")"));
  CHECK(infer("SELECT * FROM acme_both(NULL, CAST(? AS DOUBLE) + 1)") == Known{Type::Float64});

  const auto statement = sql::ParseStatement("SELECT * FROM acme_both(?, ?)");
  sql::BoundParam day{Type::Date32, false, 19782}, small{Type::Int64, false, 7};
  CHECK(Values(sql::PlanStatement(f.session, statement, {}, {day, small}).Collect()) == Cells{1});
  CHECK(f.host.TakeBinds() == Texts{"2024-02-29, 7"});
  const auto named = sql::ParseStatement("SELECT x.a FROM acme_both(small => $1, day => $2) x, acme_both($2, small => $1) y");
  CHECK(Values(sql::PlanStatement(f.session, named, {}, {small, day}).Collect()) == Cells{1});
  CHECK(f.host.TakeBinds() == Texts{"2024-02-29, 7"});
  // A value that nobody has given yet is not NULL, also where the planner puts a NULL in its place.
  sql::ValidateStatement(f.session, sql::ParseStatement("CREATE TABLE made AS SELECT * FROM acme_both(?, 1)"));
  f.session.Execute("CREATE TABLE kept (a BIGINT)");
  sql::ValidateStatement(f.session, sql::ParseStatement("INSERT INTO kept SELECT * FROM acme_both(?, ? + 1)"));
  day.unknown = day.is_null = true;
  FAILS_WITH("table function 'acme_both' needs a value for each parameter", sql::PlanStatement(f.session, statement, {}, {day, small}));
  CHECK(f.host.TakeBinds().empty());
  day.unknown = false;
  CHECK(Values(sql::PlanStatement(f.session, statement, {}, {day, small}).Collect()) == Cells{1});
  CHECK(f.host.TakeBinds() == Texts{"NULL, 7"});
  small.int_val = int64_t{1} << 40;
  FAILS_AS(Invalid, "takes int32 for 'small', and int64 1099511627776 is out of its range", sql::PlanStatement(f.session, statement, {}, {day, small}));

  // Preparing a statement can plan it more than once. The host is asked once, with one time.
  f.host.TakeBinds();
  f.session.RegisterTableFunction("acme_at", {{{"at", Type::TimestampUtc()}}, [&](const BindContext& context, const Call& call) {
    f.host.Add(call);
    return context.session().Sql("SELECT 1::INTEGER AS a");
  }});
  for (const std::string sql : {"SELECT ?::INTEGER FROM acme_at(now())", "SELECT * FROM acme_at(now()) WHERE a = ?", "SELECT coalesce(?, ?) FROM acme_at(now())",
                                "INSERT INTO kept SELECT a + ? FROM acme_at(now()) WHERE a = ?", "INSERT INTO kept SELECT * FROM acme_at(now()) WHERE a = ?",
                                "DELETE FROM kept WHERE a IN (SELECT a + ? FROM acme_at(now()))"}) {
    (void)infer(sql);
    CHECK(f.host.TakeBinds().size() == 1);
    sql::ValidateStatement(f.session, sql::ParseStatement(sql));
    CHECK(f.host.TakeBinds().size() == 1);
  }
  // The C++ API has no parameters.
  FAILS_WITH("unbound SQL parameter", f.session.Sql("SELECT ? FROM acme_both(NULL, 1)"));
}

// A statement that runs reads only its plan. What the session has dropped meanwhile is gone.
void ARunKeepsOnlyItsPlan() {
  Fixture f;
  std::weak_ptr<int> dropped;
  int gone = 0;
  f.session.RegisterTableFunction("acme_drops", {{}, [&](const BindContext& context, const Call&) {
    return context.session().FromSource(kSequence, [&](const ScanRequest& request) {
      CHECK(f.session.Unregister("old"));
      gone += dropped.expired();
      return std::make_shared<Sequence>(3, request);
    });
  }});
  f.session.Execute("CREATE TABLE kept AS SELECT n FROM acme_sequence(5)");
  for (const std::string sql : {"SELECT n FROM acme_drops()", "CREATE TABLE made AS SELECT n FROM acme_drops()", "INSERT INTO kept SELECT n FROM acme_drops()",
                                "UPDATE kept SET n = 7 WHERE n IN (SELECT n FROM acme_drops())", "DELETE FROM kept WHERE n IN (SELECT n + 4 FROM acme_drops())"}) {
    auto held = std::make_shared<int>();
    dropped = held;
    f.session.RegisterQuery("old", f.session.FromSource(kSequence, [held](const ScanRequest& request) {
      return std::make_shared<Sequence>(*held, request);
    }));
    held.reset();
    CHECK(!dropped.expired());
    (void)f.session.Execute(sql);
    if (gone != 1) throw std::runtime_error("held: " + sql);
    gone = 0;
  }
  CHECK(f.Run("SELECT count(*) FROM kept WHERE n = 7") == Cells{6});
}
}  // namespace

int main() {
  const std::pair<const char*, void (*)()> tests[]{
      {"table", ACallStandsForATable},           {"planning", PlanningOpensNothing},
      {"equal calls", EqualCallsAreOneQuery},    {"columns", TheColumnsCanDependOnTheArguments},
      {"values", ArgumentsBecomeValues},         {"refusals", OtherArgumentsAreRefused},
      {"names", ArgumentsByName},                {"wrong names", NamesThatDoNotFit},
      {"errors", ErrorsOfTheHostStayAsTheyAre},  {"views", ViewsCallWhenRead},
      {"registration", RegistrationRules},       {"lifetime", FunctionsLiveInTheSessionAlone},
      {"no lock", CallsHoldNoLock},              {"cycles", CyclesAreReported},
      {"cancel", CancelReachesACall},            {"end of the thread", ACallCanEndItsThread},
      {"parameters", ParametersTakeTheDeclaredTypes},
      {"run", ARunKeepsOnlyItsPlan},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    std::cerr << name << std::endl;  // A crash says no more than this.
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed;
}
