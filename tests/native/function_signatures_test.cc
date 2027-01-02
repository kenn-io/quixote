// SPDX-License-Identifier: MIT
// Session::ListFunctions() and SQL quixote_functions() table function:
// built-in bidirectional drift checks, host function metadata, snapshot stability,
// closed-session handling, and Database::Connect() isolation.
#include <algorithm>
#include <cctype>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "active_statement.h"
#include "batch.h"
#include "utf8.h"
#include "quixote/aggregate_function.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "quixote/table_function.h"
#include "runtime_factory.h"
#include "sql/catalog.h"
#include "sql/planner_internal.h"

using namespace quixote;

namespace {

int g_failures = 0;

void Check(bool ok, const char* expr, int line, const std::string& detail = {}) {
  if (ok) return;
  ++g_failures;
  std::cerr << "FAIL line " << line << ": " << expr;
  if (!detail.empty()) std::cerr << " (" << detail << ")";
  std::cerr << "\n";
}

#define CHECK(expr) Check(static_cast<bool>(expr), #expr, __LINE__)
#define CHECK_MSG(expr, msg) Check(static_cast<bool>(expr), #expr, __LINE__, (msg))

std::vector<std::string> Utf8Rows(const Table& table) {
  std::vector<std::string> out;
  for (const auto& batch : table.batches()) {
    const auto cols = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      std::string line;
      for (size_t c = 0; c < cols.size(); ++c) {
        if (c > 0) line.push_back('|');
        const auto s = detail::StringAt(cols[c], r);
        line += s ? std::string(*s) : "null";
      }
      out.push_back(std::move(line));
    }
  }
  return out;
}

struct ProbeOutcome {
  bool parsed = false;
  bool unknown_function = false;
  std::string error;
};

ProbeOutcome ProbeSql(const Session& session, const std::string& sql) {
  ProbeOutcome out;
  const std::map<std::string, Query> tables;
  const std::vector<sql::BoundParam> params;
  const detail::ActiveStatement active(session);
  sql::StatementState statement(active, nullptr);
  sql::PlannerState st{session, statement, tables, params};
  st.catalog.functions = nullptr;
  st.catalog.aggregates = nullptr;
  st.catalog.table_functions = nullptr;
  try {
    const auto parsed = sql::ParseStatement(sql);
    out.parsed = true;
    (void)sql::PlanQuery(st, std::get<sql::QueryAst>(parsed.body));
  } catch (const EngineError& e) {
    out.error = e.what();
  }
  out.unknown_function = st.unknown_function;
  return out;
}

bool PlannerKnowsWindowOnly(const Session& session, const std::string& name) {
  const auto r = ProbeSql(session, "SELECT " + name + "()");
  return r.parsed && !r.unknown_function && r.error.find("requires an OVER clause") != std::string::npos;
}

bool PlannerKnowsTableFunc(const Session& session, const std::string& name) {
  for (const std::string& sql : {"SELECT * FROM " + name + "()", "SELECT * FROM " + name + "(NULL)"}) {
    const auto r = ProbeSql(session, sql);
    if (r.parsed && !r.unknown_function) return true;
  }
  return false;
}

bool PlannerKnowsScalar(const Session& session, const std::string& name) {
  if (sql::IsAggregateName(name) || PlannerKnowsWindowOnly(session, name)) return false;
  // Prefixing with "1 + " rejects SQL modifier keywords like ALL/DISTINCT/NOT that parse as
  // SELECT ALL (NULL) or SELECT NOT (NULL) without being function calls.
  if (name == "not") return false;
  const std::string calls[] = {
      "SELECT 1 + " + name + "()",
      "SELECT 1 + " + name + "(NULL)",
      "SELECT 1 + " + name + "(NULL, NULL)",
      "SELECT 1 + " + name + "(NULL, NULL, NULL)",
      "SELECT " + name + "([1], lambda x: x > 0)",
      "SELECT 1 + " + name + "('a' IN 'abc')",
      "SELECT 1 + " + name + "(year FROM current_date)",
  };
  for (const auto& sql : calls) {
    const auto r = ProbeSql(session, sql);
    if (r.parsed && !r.unknown_function && r.error.find("is a table function") == std::string::npos) return true;
  }
  return false;
}

std::set<std::string> CollectSqlSourceCandidates(const std::filesystem::path& sql_dir) {
  std::set<std::string> raw;
  for (const auto& entry : std::filesystem::directory_iterator(sql_dir)) {
    if (!entry.is_regular_file()) continue;
    if (entry.path().extension() != ".cc") continue;
    // Never scan the catalog itself so it cannot validate itself.
    if (entry.path().filename() == "functions_catalog.cc") continue;
    std::ifstream in(entry.path());
    std::string line;
    while (std::getline(in, line)) {
      if (line.find("#include") != std::string::npos) continue;
      for (size_t i = 0; i < line.size(); ++i) {
        if (line[i] != '"') continue;
        ++i;
        std::string lit;
        while (i < line.size() && line[i] != '"') {
          if (line[i] == '\\' && i + 1 < line.size()) ++i;
          lit.push_back(line[i++]);
        }
        if (lit.empty()) continue;
        auto is_ident = [](char c) { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'; };
        if (lit[0] >= 'a' && lit[0] <= 'z' && std::ranges::all_of(lit, is_ident)) raw.insert(lit);
      }
    }
  }
  std::set<std::string> candidates = raw;
  // Also expand prefix-dispatched families (read_<format>, to_<unit>, list_<agg>, array_<op>).
  for (const auto& tok : raw) {
    candidates.insert("read_" + tok);
    candidates.insert("to_" + tok);
    candidates.insert("list_" + tok);
    candidates.insert("array_" + tok);
    if (tok.starts_with("list_")) candidates.insert("array_" + tok.substr(5));
  }
  return candidates;
}

const std::set<std::string>& AllowedBuiltinTypes() {
  static const std::set<std::string> kAllowed = {
      // Fixed generic contract names documented in include/quixote/sql.h
      "any", "numeric", "integer", "float", "text", "binary",
      "temporal", "interval", "list", "struct", "map", "lambda",
      // Concrete Quixote Type::ToString() names
      Type::Boolean.ToString(),
      Type::Int8.ToString(), Type::Int16.ToString(), Type::Int32.ToString(), Type::Int64.ToString(),
      Type::UInt8.ToString(), Type::UInt16.ToString(), Type::UInt32.ToString(), Type::UInt64.ToString(),
      Type::Float32.ToString(), Type::Float64.ToString(),
      Type::Utf8.ToString(), Type::LargeUtf8().ToString(),
      Type::Binary().ToString(), Type::LargeBinary().ToString(),
      Type::Date32.ToString(), Type::Date64().ToString(),
      Type::Time(TimeUnit::Second).ToString(), Type::Time(TimeUnit::Milli).ToString(),
      Type::Time(TimeUnit::Micro).ToString(), Type::Time(TimeUnit::Nano).ToString(),
      Type::TimestampUs().ToString(), Type::Timestamp(TimeUnit::Nano).ToString(), Type::TimestampUtc().ToString(),
  };
  return kAllowed;
}

void TestBuiltinDriftAndContract(const std::filesystem::path& sql_dir) {
  auto rt = MakeTestRuntime({1, 1, 64 * 1024 * 1024});
  Session session(rt, 16 * 1024 * 1024);

  auto has_table_func = [](const std::vector<FunctionInfo>& list, std::string_view name) {
    return std::ranges::any_of(list, [&](const FunctionInfo& f) {
      return f.kind == FunctionKind::Table && f.name == name;
    });
  };
  // Disabled file readers must not appear before their format hooks are enabled.
  const auto plain = session.ListFunctions();
  CHECK(!has_table_func(plain, "read_parquet"));
  CHECK(!has_table_func(plain, "read_vortex"));
  CHECK(session.Sql("SELECT * FROM quixote_functions() WHERE function_name IN ('read_parquet', 'read_vortex')")
            .Collect().num_rows() == 0);

  detail::FileFormatSqlHooks dummy_hooks;
  dummy_hooks.scan = [](const Session&, const std::vector<std::string>&, const detail::FileScanOptions&) -> Query {
    throw std::runtime_error("dummy scan must not be called");
  };
  detail::CatalogAccess::SetFormatHooks(session, "parquet", dummy_hooks);
  const auto with_parquet = session.ListFunctions();
  CHECK(has_table_func(with_parquet, "read_parquet"));
  CHECK(!has_table_func(with_parquet, "read_vortex"));
  CHECK(session.Sql("SELECT DISTINCT function_name FROM quixote_functions() WHERE function_name LIKE 'read_%'")
            .Collect().num_rows() == 1);

  detail::CatalogAccess::SetFormatHooks(session, "vortex", dummy_hooks);
  const auto funcs = session.ListFunctions();
  CHECK(has_table_func(funcs, "read_parquet"));
  CHECK(has_table_func(funcs, "read_vortex"));
  CHECK(!funcs.empty());

  const auto& allowed_types = AllowedBuiltinTypes();
  std::set<std::pair<FunctionKind, std::string>> listed;
  std::string prev_folded;
  FunctionKind prev_kind = FunctionKind::Scalar;

  for (size_t i = 0; i < funcs.size(); ++i) {
    const auto& f = funcs[i];
    CHECK(f.origin == FunctionOrigin::Builtin);
    const std::string folded = detail::FoldAscii(f.name);
    if (i > 0) {
      const bool sorted = prev_folded < folded ||
                          (prev_folded == folded && static_cast<uint8_t>(prev_kind) <= static_cast<uint8_t>(f.kind));
      CHECK_MSG(sorted, "unsorted entry: " + prev_folded + " -> " + folded);
    }
    prev_folded = folded;
    prev_kind = f.kind;
    listed.insert({f.kind, folded});

    for (const auto& p : f.parameters) {
      CHECK_MSG(!p.name.empty(), f.name);
      CHECK_MSG(allowed_types.contains(p.type), f.name + " param " + p.name + " type=" + p.type);
    }
    if (f.varargs) CHECK_MSG(allowed_types.contains(*f.varargs), f.name + " varargs=" + *f.varargs);
    if (f.kind == FunctionKind::Table) {
      CHECK_MSG(!f.return_type.has_value(), f.name + " table function must have empty return_type");
    } else {
      CHECK_MSG(f.return_type.has_value(), f.name + " missing return_type");
      if (f.return_type) CHECK_MSG(allowed_types.contains(*f.return_type), f.name + " return_type=" + *f.return_type);
    }
  }

  // Direction 1: Table -> Planner. Every built-in in ListFunctions() must be accepted by the real planner.
  for (const auto& [kind, name] : listed) {
    switch (kind) {
      case FunctionKind::Aggregate:
        CHECK_MSG(sql::IsAggregateName(name), "table lists aggregate not known to planner: " + name);
        break;
      case FunctionKind::Window:
        CHECK_MSG(PlannerKnowsWindowOnly(session, name), "table lists window function not known to planner: " + name);
        break;
      case FunctionKind::Table:
        CHECK_MSG(PlannerKnowsTableFunc(session, name), "table lists table function not known to planner: " + name);
        break;
      case FunctionKind::Scalar:
        CHECK_MSG(PlannerKnowsScalar(session, name), "table lists scalar function not known to planner: " + name);
        break;
    }
  }

  // Direction 2: Planner -> Table. Every built-in name recognized by the real parser/planner must be in ListFunctions().
  const auto candidates = CollectSqlSourceCandidates(sql_dir);
  CHECK_MSG(candidates.size() > 200, "failed to scan src/sql/*.cc in " + sql_dir.string());
  for (const auto& cand : candidates) {
    if (cand.starts_with("__")) continue;
    if (sql::IsAggregateName(cand)) {
      CHECK_MSG(listed.contains({FunctionKind::Aggregate, cand}),
                "planner knows aggregate missing from functions_catalog.cc: " + cand);
    } else if (PlannerKnowsWindowOnly(session, cand)) {
      CHECK_MSG(listed.contains({FunctionKind::Window, cand}),
                "planner knows window function missing from functions_catalog.cc: " + cand);
    } else if (PlannerKnowsScalar(session, cand)) {
      CHECK_MSG(listed.contains({FunctionKind::Scalar, cand}),
                "planner knows scalar function missing from functions_catalog.cc: " + cand);
    }
    if (PlannerKnowsTableFunc(session, cand)) {
      CHECK_MSG(listed.contains({FunctionKind::Table, cand}),
                "planner knows table function missing from functions_catalog.cc: " + cand);
    }
  }
}

void TestSignatureAccuracy() {
  auto rt = MakeTestRuntime({1, 1, 64 * 1024 * 1024});
  Session session(rt, 16 * 1024 * 1024);
  const auto funcs = session.ListFunctions();

  auto find_all = [&](std::string_view name, FunctionKind kind) {
    std::vector<const FunctionInfo*> out;
    for (const auto& f : funcs) {
      if (f.name == name && f.kind == kind) out.push_back(&f);
    }
    return out;
  };
  auto expect_fail = [&](const std::string& sql) {
    bool failed = false;
    try {
      (void)session.Sql(sql).Collect();
    } catch (const EngineError&) {
      failed = true;
    }
    CHECK_MSG(failed, "expected SQL failure: " + sql);
  };
  auto expect_type = [&](const std::string& sql, const Type& expected) {
    const auto tbl = session.Sql(sql).Collect();
    CHECK_MSG(tbl.schema().fields.size() == 1 && tbl.schema().fields[0].type == expected,
              sql + " returned " + (tbl.schema().fields.empty() ? "<none>" : tbl.schema().fields[0].type.ToString()) +
                  ", expected " + expected.ToString());
  };

  // count: 1 required argument (count() fails).
  expect_fail("SELECT count()");
  expect_type("SELECT count(1)", Type::Int64);
  expect_type("SELECT count(*)", Type::Int64);
  const auto count_sigs = find_all("count", FunctionKind::Aggregate);
  CHECK(count_sigs.size() == 1 && count_sigs[0]->parameters.size() == 1 && !count_sigs[0]->parameters[0].optional);

  // unnest (Table): 1 required list argument, not variadic.
  expect_fail("SELECT * FROM unnest([1], [2])");
  CHECK(session.Sql("SELECT * FROM unnest([1, 2])").Collect().num_rows() == 2);
  const auto unnest_sigs = find_all("unnest", FunctionKind::Table);
  CHECK(unnest_sigs.size() == 1 && unnest_sigs[0]->parameters.size() == 1 && !unnest_sigs[0]->varargs.has_value());

  // grouping: 0+ arguments.
  expect_type("SELECT grouping() FROM (SELECT 1 AS x) GROUP BY x", Type::Int64);
  const auto grouping_sigs = find_all("grouping", FunctionKind::Scalar);
  CHECK(grouping_sigs.size() == 1 && grouping_sigs[0]->parameters.empty() && grouping_sigs[0]->varargs == "any");

  // list_zip / array_zip: 1, 2, or 3+ lists with an optional trailing boolean flag.
  for (std::string_view fn : {"list_zip", "array_zip"}) {
    CHECK(session.Sql("SELECT " + std::string(fn) + "([1, 2])").Collect().num_rows() == 1);
    CHECK(session.Sql("SELECT " + std::string(fn) + "([1, 2], true)").Collect().num_rows() == 1);
    CHECK(session.Sql("SELECT " + std::string(fn) + "([1, 2], [3], true)").Collect().num_rows() == 1);
    CHECK(session.Sql("SELECT " + std::string(fn) + "([1, 2], [3], [4, 5], true)").Collect().num_rows() == 1);
    const auto sigs = find_all(fn, FunctionKind::Scalar);
    CHECK(std::ranges::any_of(sigs, [](const FunctionInfo* f) {
      return f->parameters.size() == 1 && f->parameters[0].type == "list" && f->varargs == "list" &&
             f->return_type == "list";
    }));
    CHECK(std::ranges::any_of(sigs, [](const FunctionInfo* f) {
      return f->parameters.size() == 2 && f->parameters[0].type == "list" &&
             f->parameters[1].type == "boolean" && f->varargs == "list" && f->return_type == "list";
    }));
    CHECK(session.Sql("SELECT 1 FROM quixote_functions() WHERE function_name = '" + std::string(fn) +
                      "' AND function_type = 'scalar' AND parameter_types = ['list', 'boolean'] "
                      "AND varargs = 'list' AND return_type = 'list'")
              .Collect().num_rows() == 1);
  }

  // sum(boolean) -> int64.
  expect_type("SELECT sum(true)", Type::Int64);
  const auto sum_sigs = find_all("sum", FunctionKind::Aggregate);
  CHECK(std::ranges::any_of(sum_sigs, [](const FunctionInfo* f) {
    return f->parameters.size() == 1 && f->parameters[0].type == "boolean" && f->return_type == "int64";
  }));
  CHECK(session.Sql("SELECT 1 FROM quixote_functions() WHERE function_name = 'sum' AND function_type = 'aggregate' "
                    "AND parameter_types = ['boolean'] AND return_type = 'int64'")
            .Collect().num_rows() == 1);

  // Duration overloads: abs, mod, day, hour, minute, second, epoch, date_part, datepart, extract, quantile_cont, percentile_cont.
  const auto dur_us = Type::Duration(TimeUnit::Micro);
  expect_type("SELECT abs(INTERVAL '5 seconds')", dur_us);
  expect_type("SELECT mod(INTERVAL '5 seconds', INTERVAL '2 seconds')", dur_us);
  expect_type("SELECT day(INTERVAL '3 days')", Type::Int64);
  expect_type("SELECT hour(INTERVAL '25 hours')", Type::Int64);
  expect_type("SELECT minute(INTERVAL '90 minutes')", Type::Int64);
  expect_type("SELECT second(INTERVAL '90 seconds')", Type::Int64);
  expect_type("SELECT epoch(INTERVAL '90 seconds')", Type::Float64);
  expect_type("SELECT date_part('hour', INTERVAL '25 hours')", Type::Int64);
  expect_type("SELECT datepart('epoch', INTERVAL '90 seconds')", Type::Float64);
  expect_type("SELECT extract(second FROM INTERVAL '90 seconds')", Type::Int64);
  expect_type("SELECT quantile_cont(INTERVAL '10 seconds', 0.5)", dur_us);
  expect_type("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY INTERVAL '10 seconds')", dur_us);
  auto has_sig = [&](std::string_view name, FunctionKind kind, std::initializer_list<std::string_view> ptypes,
                     std::optional<std::string_view> ret) {
    const auto matches = find_all(name, kind);
    const bool in_cpp = std::ranges::any_of(matches, [&](const FunctionInfo* f) {
      const bool ret_ok = ret ? (f->return_type == *ret) : !f->return_type.has_value();
      if (!ret_ok || f->parameters.size() != ptypes.size()) return false;
      size_t i = 0;
      for (std::string_view pt : ptypes) {
        if (f->parameters[i++].type != pt) return false;
      }
      return true;
    });
    std::string ptypes_sql = "[";
    size_t i = 0;
    for (std::string_view pt : ptypes) {
      if (i++ > 0) ptypes_sql += ", ";
      ptypes_sql += "'" + std::string(pt) + "'";
    }
    ptypes_sql += "]";
    const char* kind_sql = kind == FunctionKind::Aggregate ? "aggregate"
                         : kind == FunctionKind::Table     ? "table"
                                                           : "scalar";
    const std::string ret_pred = ret ? ("return_type = '" + std::string(*ret) + "'") : "return_type IS NULL";
    const bool in_sql =
        session.Sql("SELECT 1 FROM quixote_functions() WHERE function_name = '" + std::string(name) +
                    "' AND function_type = '" + kind_sql + "' AND parameter_types = " + ptypes_sql +
                    " AND " + ret_pred)
            .Collect().num_rows() == 1;
    CHECK_MSG(in_cpp && in_sql, std::string(name) + " missing expected overload");
  };
  has_sig("abs", FunctionKind::Scalar, {"interval"}, "interval");
  has_sig("mod", FunctionKind::Scalar, {"interval", "interval"}, "interval");
  for (std::string_view part : {"day", "hour", "minute", "second"}) {
    has_sig(part, FunctionKind::Scalar, {"interval"}, "int64");
  }
  has_sig("epoch", FunctionKind::Scalar, {"interval"}, "float64");
  for (std::string_view dp : {"date_part", "datepart", "extract"}) {
    has_sig(dp, FunctionKind::Scalar, {"text", "interval"}, "numeric");
  }
  has_sig("quantile_cont", FunctionKind::Aggregate, {"interval", "numeric"}, "interval");
  has_sig("percentile_cont", FunctionKind::Aggregate, {"numeric"}, "interval");

  // date_add lowers to addition: temporal +/- interval/integer (both orders), duration addition, and numeric addition.
  expect_type("SELECT date_add(DATE '2026-01-01', 3)", Type::Date32);
  expect_type("SELECT date_add(3, DATE '2026-01-01')", Type::Date32);
  expect_type("SELECT date_add(DATE '2026-01-01', INTERVAL '1 day')", Type::Date32);
  expect_type("SELECT date_add(INTERVAL '1 day', DATE '2026-01-01')", Type::Date32);
  expect_type("SELECT date_add(INTERVAL '2 seconds', INTERVAL '3 seconds')", dur_us);
  expect_type("SELECT date_add(1, 2.5)", Type::Decimal128(3, 1));
  expect_type("SELECT date_add(1, CAST(2.5 AS DOUBLE))", Type::Float64);
  has_sig("date_add", FunctionKind::Scalar, {"temporal", "integer"}, "temporal");
  has_sig("date_add", FunctionKind::Scalar, {"integer", "temporal"}, "temporal");
  has_sig("date_add", FunctionKind::Scalar, {"temporal", "interval"}, "temporal");
  has_sig("date_add", FunctionKind::Scalar, {"interval", "temporal"}, "temporal");
  has_sig("date_add", FunctionKind::Scalar, {"interval", "interval"}, "interval");
  has_sig("date_add", FunctionKind::Scalar, {"numeric", "numeric"}, "numeric");

  // Standalone fixed-duration constructors accept fractional numbers; calendar constructors require integers.
  expect_type("SELECT to_seconds(1.5)", dur_us);
  expect_type("SELECT to_days(1.5)", dur_us);
  expect_type("SELECT to_weeks(1.5)", dur_us);
  expect_type("SELECT DATE '2026-01-01' + to_months(2)", Type::Date32);
  expect_fail("SELECT to_months(1.5)");
  expect_fail("SELECT DATE '2026-01-01' + to_months(1.5)");
  for (std::string_view fn : {"to_weeks", "to_days", "to_hours", "to_minutes", "to_seconds", "to_milliseconds",
                              "to_microseconds"}) {
    has_sig(fn, FunctionKind::Scalar, {"numeric"}, "interval");
  }
  for (std::string_view fn : {"to_years", "to_quarters", "to_months"}) {
    has_sig(fn, FunctionKind::Scalar, {"integer"}, "interval");
  }

  // time_bucket accepts text interval widths as well as INTERVAL values (including origin, offset, and timezone).
  expect_type("SELECT time_bucket('1 day', TIMESTAMP '2026-01-02 15:30:00')", Type::TimestampUs());
  expect_type("SELECT time_bucket('1 day', TIMESTAMP '2026-01-02 15:30:00', TIMESTAMP '2026-01-01 00:00:00')",
              Type::TimestampUs());
  expect_type("SELECT time_bucket('1 day', TIMESTAMP '2026-01-02 15:30:00', INTERVAL '2 hours')", Type::TimestampUs());
  expect_type("SELECT time_bucket('1 day', TIMESTAMPTZ '2026-01-02 15:30:00+00', 'UTC')", Type::TimestampUtc());
  has_sig("time_bucket", FunctionKind::Scalar, {"text", "temporal", "temporal"}, "temporal");
  has_sig("time_bucket", FunctionKind::Scalar, {"text", "temporal", "interval"}, "temporal");
  has_sig("time_bucket", FunctionKind::Scalar, {"text", "temporal", "text"}, "temporal");

  // Temporal range / generate_series accept text interval strings as well as INTERVAL values.
  expect_type("SELECT range(DATE '2026-01-01', DATE '2026-01-04', '1 day')", Type::List(Type::TimestampUs()));
  CHECK(session.Sql("SELECT * FROM generate_series(DATE '2026-01-01', DATE '2026-01-03', '1 day')")
            .Collect().num_rows() == 3);
  for (std::string_view fn : {"range", "generate_series"}) {
    has_sig(fn, FunctionKind::Scalar, {"temporal", "temporal", "text"}, "list");
    has_sig(fn, FunctionKind::Table, {"temporal", "temporal", "text"}, std::nullopt);
  }

  // Date/time functions from #1754: clocks, ISO calendar parts, epoch ticks, and timestamp constructors.
  expect_type("SELECT current_localtimestamp()", Type::TimestampUs());
  expect_type("SELECT get_current_timestamp()", Type::TimestampUtc());
  expect_type("SELECT transaction_timestamp()", Type::TimestampUtc());
  expect_type("SELECT isoyear(DATE '2021-01-01')", Type::Int64);
  expect_type("SELECT yearweek(DATE '2021-01-01')", Type::Int64);
  expect_type("SELECT epoch_ms(INTERVAL '2 seconds')", Type::Int64);
  expect_type("SELECT epoch_us(TIMESTAMP '2026-01-01 00:00:00')", Type::Int64);
  expect_type("SELECT epoch_us(INTERVAL '2 seconds')", Type::Int64);
  expect_type("SELECT epoch_ns(TIMESTAMP '2026-01-01 00:00:00')", Type::Int64);
  expect_type("SELECT epoch_ns(INTERVAL '2 seconds')", Type::Int64);
  expect_type("SELECT make_timestamp_ms(1000)", Type::TimestampUs());
  expect_type("SELECT make_timestamp_ns(1000)", Type::Timestamp(TimeUnit::Nano));
  has_sig("current_localtimestamp", FunctionKind::Scalar, {}, "timestamp(us)");
  has_sig("get_current_timestamp", FunctionKind::Scalar, {}, "timestamp(us, UTC)");
  has_sig("transaction_timestamp", FunctionKind::Scalar, {}, "timestamp(us, UTC)");
  has_sig("isoyear", FunctionKind::Scalar, {"temporal"}, "int64");
  has_sig("yearweek", FunctionKind::Scalar, {"temporal"}, "int64");
  for (std::string_view fn : {"epoch_ms", "epoch_us", "epoch_ns"}) {
    has_sig(fn, FunctionKind::Scalar, {"temporal"}, "int64");
    has_sig(fn, FunctionKind::Scalar, {"interval"}, "int64");
  }
  has_sig("make_timestamp_ms", FunctionKind::Scalar, {"integer"}, "timestamp(us)");
  has_sig("make_timestamp_ns", FunctionKind::Scalar, {"integer"}, "timestamp(ns)");

  // struct_field / struct_extract on map with text keys.
  expect_type("SELECT struct_extract(map(['a'], [1]), 'a')", Type::Int64);
  expect_type("SELECT struct_field(map(['a'], [1]), 'a')", Type::Int64);
  has_sig("struct_extract", FunctionKind::Scalar, {"map", "text"}, "any");
  has_sig("struct_field", FunctionKind::Scalar, {"map", "text"}, "any");

  // list_string_agg preserves binary as well as text.
  expect_type("SELECT list_string_agg(['a', 'b'])", Type::Utf8);
  expect_type("SELECT list_string_agg([CAST('a' AS BLOB), CAST('b' AS BLOB)])", Type::Binary());
  has_sig("list_string_agg", FunctionKind::Scalar, {"list"}, "text");
  has_sig("list_string_agg", FunctionKind::Scalar, {"list"}, "binary");

  // quantile, median, string_agg, strptime, percentile_*, position, extract.
  expect_type("SELECT quantile(CAST(42 AS SMALLINT), 0.5)", Type::Int16);
  const auto quantile_sigs = find_all("quantile", FunctionKind::Aggregate);
  CHECK(quantile_sigs.size() == 1 && quantile_sigs[0]->return_type == "any");

  expect_type("SELECT median('hello')", Type::Utf8);
  const auto median_sigs = find_all("median", FunctionKind::Aggregate);
  CHECK(median_sigs.size() == 1 && median_sigs[0]->return_type == "any");

  expect_type("SELECT string_agg(CAST('abc' AS BLOB))", Type::Binary());
  const auto stragg_sigs = find_all("string_agg", FunctionKind::Aggregate);
  CHECK(std::ranges::any_of(stragg_sigs, [](const FunctionInfo* f) { return f->return_type == "binary"; }));

  expect_type("SELECT strptime('2026-01-01 00:00:00+00', '%Y-%m-%d %H:%M:%S%z')", Type::TimestampUtc());
  const auto strptime_sigs = find_all("strptime", FunctionKind::Scalar);
  CHECK(strptime_sigs.size() == 1 && strptime_sigs[0]->return_type == "temporal");

  expect_type("SELECT position('a' IN 'abc')", Type::Int64);
  CHECK(find_all("position", FunctionKind::Scalar).size() == 1);

  expect_type("SELECT extract(year FROM current_date)", Type::Int64);
  CHECK(find_all("extract", FunctionKind::Scalar).size() == 2);

  expect_type("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY 1)", Type::Float64);
  expect_type("SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY 'a')", Type::Utf8);
  const auto pdisc_sigs = find_all("percentile_disc", FunctionKind::Aggregate);
  CHECK(pdisc_sigs.size() == 1 && pdisc_sigs[0]->parameters.size() == 1 && pdisc_sigs[0]->return_type == "any");
}

void TestMemoryAccountingAndUtf8Validation() {
  // Materializing quixote_functions() must respect the runtime/session memory limit and avoid imported memory.
  {
    auto tight_rt = MakeTestRuntime({1, 1, 8 * 1024});
    Session tight(tight_rt, 8 * 1024);
    bool resource_limited = false;
    try {
      (void)tight.Sql("SELECT * FROM quixote_functions()").Collect();
    } catch (const EngineError& e) {
      resource_limited = e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(resource_limited);
  }
  {
    // Many short/empty examples must stay bounded by the query memory limit without untracked temporary vectors.
    auto tight_rt = MakeTestRuntime({1, 1, 64 * 1024});
    Session tight(tight_rt, 64 * 1024);
    ScalarFunction many_ex;
    many_ex.arguments = {Type::Int64};
    many_ex.result = Type::Int64;
    many_ex.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; };
    many_ex.metadata.examples.assign(50'000, "");
    tight.RegisterFunction("many_short_examples", many_ex);
    bool resource_limited = false;
    try {
      (void)tight.Sql("SELECT examples FROM quixote_functions() WHERE function_name = 'many_short_examples'").Collect();
    } catch (const EngineError& e) {
      resource_limited = e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(resource_limited);
    CHECK(tight_rt->stats().held_bytes == 0);
  }
  {
    // Filtered multi-batch scan and zero-column count under a small memory limit must stay within budget.
    auto small_rt = MakeTestRuntime({1, 1, 256 * 1024});
    Session small(small_rt, 256 * 1024);
    const size_t builtin_count = small.ListFunctions().size();
    ScalarFunction fn;
    fn.arguments = {Type::Int64};
    fn.result = Type::Int64;
    fn.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; };
    for (int i = 0; i < 2500; ++i) {
      char name[32];
      std::snprintf(name, sizeof(name), "batch_fn_%04d", i);
      fn.metadata.description = std::string("desc_") + name;
      small.RegisterFunction(name, fn);
    }
    {
      const auto cnt = Utf8Rows(small.Sql("SELECT CAST(count(*) AS VARCHAR) FROM quixote_functions()").Collect());
      CHECK(cnt.size() == 1 && cnt[0] == std::to_string(builtin_count + 2500));
    }
    CHECK(small_rt->stats().held_bytes == 0);
    {
      const auto filtered = small.Sql(
          "SELECT function_name, description FROM quixote_functions() "
          "WHERE function_name LIKE 'batch_fn_%00' ORDER BY function_name").Collect();
      const auto rows = Utf8Rows(filtered);
      CHECK(rows.size() == 25);
      CHECK(!rows.empty() && rows[0] == "batch_fn_0000|desc_batch_fn_0000");
      CHECK(rows.size() == 25 && rows[24] == "batch_fn_2400|desc_batch_fn_2400");
      CHECK(small_rt->stats().imported_logical_bytes == 0);
    }
    CHECK(small_rt->stats().held_bytes == 0);
  }
  {
    // Planning quixote_functions() must not copy unprojected registered documentation; projecting
    // description/examples must still enforce QueryBudget.
    auto tight_rt = MakeTestRuntime({1, 1, 128 * 1024});
    Session tight(tight_rt, 128 * 1024);
    ScalarFunction huge_doc;
    huge_doc.arguments = {Type::Int64};
    huge_doc.result = Type::Int64;
    huge_doc.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; };
    huge_doc.metadata.description = std::string(1024 * 1024, 'd');
    huge_doc.metadata.examples = {std::string(1024 * 1024, 'e')};
    tight.RegisterFunction("huge_doc_fn", huge_doc);

    const auto planned_name = tight.Sql(
        "SELECT function_name FROM quixote_functions() WHERE function_name = 'huge_doc_fn'");
    // Unregistering after Sql() must leave the planned snapshot valid without copying metadata.
    CHECK(tight.UnregisterFunction("huge_doc_fn"));
    const auto name_rows = Utf8Rows(planned_name.Collect());
    CHECK(name_rows.size() == 1 && name_rows[0] == "huge_doc_fn");
    CHECK(tight_rt->stats().held_bytes == 0);

    tight.RegisterFunction("huge_doc_fn", huge_doc);
    CHECK(tight.Sql("SELECT count(*) FROM quixote_functions()").Collect().num_rows() == 1);
    CHECK(tight_rt->stats().held_bytes == 0);

    bool desc_limited = false;
    try {
      (void)tight.Sql("SELECT description FROM quixote_functions() WHERE function_name = 'huge_doc_fn'").Collect();
    } catch (const EngineError& e) {
      desc_limited = e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(desc_limited);
    CHECK(tight_rt->stats().held_bytes == 0);

    bool ex_limited = false;
    try {
      (void)tight.Sql("SELECT examples FROM quixote_functions() WHERE function_name = 'huge_doc_fn'").Collect();
    } catch (const EngineError& e) {
      ex_limited = e.code() == ErrorCode::ResourceLimit;
    }
    CHECK(ex_limited);
    CHECK(tight_rt->stats().held_bytes == 0);

    // Large pre-formatted registered type names must also respect QueryBudget when projected
    // while leaving unprojected queries (e.g. function_name only) within the tight limit.
    const auto wide_struct = Type::Struct({{std::string(200 * 1024, 'x'), Type::Int64, true, {}}});
    ScalarFunction huge_type;
    huge_type.arguments = {wide_struct};
    huge_type.result = wide_struct;
    huge_type.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; };
    tight.RegisterFunction("huge_type_fn", huge_type);
    const auto type_name_rows = Utf8Rows(tight.Sql(
        "SELECT function_name FROM quixote_functions() WHERE function_name = 'huge_type_fn'").Collect());
    CHECK(type_name_rows.size() == 1 && type_name_rows[0] == "huge_type_fn");
    for (const char* col : {"parameter_types", "return_type"}) {
      bool type_limited = false;
      try {
        (void)tight.Sql(std::string("SELECT ") + col +
                        " FROM quixote_functions() WHERE function_name = 'huge_type_fn'").Collect();
      } catch (const EngineError& e) {
        type_limited = e.code() == ErrorCode::ResourceLimit;
      }
      CHECK(type_limited);
      CHECK(tight_rt->stats().held_bytes == 0);
    }
  }
  {
    auto rt = MakeTestRuntime({1, 1, 64 * 1024 * 1024});
    Session session(rt, 16 * 1024 * 1024);
    {
      const auto tbl = session.Sql("SELECT * FROM quixote_functions()").Collect();
      CHECK(tbl.num_rows() > 0);
      const auto st = rt->stats();
      CHECK(st.imported_logical_bytes == 0);
      CHECK(st.held_bytes > 0);
    }
    CHECK(rt->stats().held_bytes == 0);
  }

  // Malformed UTF-8 in FunctionMetadata must be rejected at registration time.
  auto rt = MakeTestRuntime({1, 1, 64 * 1024 * 1024});
  Session session(rt, 16 * 1024 * 1024);
  const std::string bad_utf8("\xFF\xFE", 2);

  auto expect_invalid = [](auto fn) {
    bool rejected = false;
    try {
      fn();
    } catch (const EngineError& e) {
      rejected = e.code() == ErrorCode::Invalid;
    }
    return rejected;
  };

  ScalarFunction sfn;
  sfn.arguments = {Type::Int64};
  sfn.result = Type::Int64;
  sfn.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> { return {}; };
  sfn.metadata.description = bad_utf8;
  CHECK(expect_invalid([&] { session.RegisterFunction("bad_scalar_desc", sfn); }));
  sfn.metadata.description = "valid";
  sfn.metadata.examples = {bad_utf8};
  CHECK(expect_invalid([&] { session.RegisterFunction("bad_scalar_ex", sfn); }));

  struct EmptyState {};
  Aggregate<EmptyState> afn;
  afn.arguments = {Type::Int64};
  afn.result = Type::Int64;
  afn.create = [](const AggregateRequest&) { return EmptyState{}; };
  afn.update = [](const Batch&, AggregateStates<EmptyState>) {};
  afn.merge = [](AggregateStates<EmptyState>, AggregateStates<EmptyState>) {};
  afn.finish = [](AggregateStates<const EmptyState>) -> Batch { throw std::runtime_error("unreachable"); };
  afn.metadata.description = bad_utf8;
  CHECK(expect_invalid([&] { session.RegisterAggregate("bad_agg_desc", afn); }));

  TableFunction tfn;
  tfn.bind = [](const BindContext&, const TableFunctionCall&) -> Query { throw std::runtime_error("unreachable"); };
  tfn.metadata.examples = {bad_utf8};
  CHECK(expect_invalid([&] { session.RegisterTableFunction("bad_tf_ex", tfn); }));

  // Malformed UTF-8 in displayed parameter or return types (struct field names or timezones)
  // must also be rejected at registration time, while valid Unicode type names are preserved.
  const auto bad_struct = Type::Struct({{bad_utf8, Type::Int64, true, {}}});
  const auto bad_tz = Type::Timestamp(TimeUnit::Micro, bad_utf8);
  sfn.metadata = {};
  sfn.arguments = {bad_struct};
  sfn.result = Type::Int64;
  CHECK(expect_invalid([&] { session.RegisterFunction("bad_scalar_param_struct", sfn); }));
  sfn.arguments = {Type::Int64};
  sfn.result = bad_struct;
  CHECK(expect_invalid([&] { session.RegisterFunction("bad_scalar_ret_struct", sfn); }));
  sfn.arguments = {bad_tz};
  sfn.result = Type::Int64;
  CHECK(expect_invalid([&] { session.RegisterFunction("bad_scalar_param_tz", sfn); }));

  afn.metadata = {};
  afn.arguments = {bad_struct};
  afn.result = Type::Int64;
  CHECK(expect_invalid([&] { session.RegisterAggregate("bad_agg_param_struct", afn); }));
  afn.arguments = {Type::Int64};
  afn.result = bad_tz;
  CHECK(expect_invalid([&] { session.RegisterAggregate("bad_agg_ret_tz", afn); }));

  tfn.metadata = {};
  tfn.parameters = {{"ts", bad_tz, false}};
  CHECK(expect_invalid([&] { session.RegisterTableFunction("bad_tf_param_tz", tfn); }));

  const auto unicode_struct = Type::Struct({{"caf\xC3\xA9", Type::Int64, true, {}}});
  sfn.arguments = {unicode_struct};
  sfn.result = unicode_struct;
  session.RegisterFunction("unicode_type_fn", sfn);
  const auto uni_rows = Utf8Rows(session.Sql(
      "SELECT return_type FROM quixote_functions() WHERE function_name = 'unicode_type_fn'").Collect());
  CHECK(uni_rows.size() == 1 && uni_rows[0] == unicode_struct.ToString());
}

void TestRegisteredFunctionsAndMetadata() {
  auto rt = MakeTestRuntime({1, 1, 64 * 1024 * 1024});
  Session session(rt, 16 * 1024 * 1024);

  // Every host callback throws unconditionally to prove ListFunctions() and quixote_functions() never invoke them.
  ScalarFunction scalar;
  scalar.arguments = {Type::Int64, Type::Utf8};
  scalar.result = Type::Float64;
  scalar.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> {
    throw std::runtime_error("scalar open must not be called");
  };
  scalar.metadata.description = "Scores an id with a label";
  scalar.metadata.examples = {"SELECT acme_score(1, 'hi')"};
  session.RegisterFunction("Acme_Score", scalar);

  struct DummyState {
    int64_t n = 0;
  };
  Aggregate<DummyState> agg;
  agg.arguments = {Type::Float64};
  agg.result = Type::Int64;
  agg.create = [](const AggregateRequest&) -> DummyState {
    throw std::runtime_error("aggregate create must not be called");
  };
  agg.update = [](const Batch&, AggregateStates<DummyState>) {
    throw std::runtime_error("aggregate update must not be called");
  };
  agg.merge = [](AggregateStates<DummyState>, AggregateStates<DummyState>) {
    throw std::runtime_error("aggregate merge must not be called");
  };
  agg.finish = [](AggregateStates<const DummyState>) -> Batch {
    throw std::runtime_error("aggregate finish must not be called");
  };
  agg.metadata.description = "Counts sketches";
  agg.metadata.examples = {"SELECT acme_sketch(v) FROM t", "SELECT acme_sketch(v) FILTER (WHERE v > 0) FROM t"};
  session.RegisterAggregate("acme_sketch", agg);

  TableFunction tf;
  tf.parameters = {{"source", Type::Utf8, false}, {"limit_rows", Type::Int64, true}};
  tf.bind = [](const BindContext&, const TableFunctionCall&) -> Query {
    throw std::runtime_error("table function bind must not be called");
  };
  tf.metadata.description = "Reads rows from a custom source";
  tf.metadata.examples = {"SELECT * FROM acme_read('feed')"};
  session.RegisterTableFunction("acme_read", tf);

  // Same name as scalar and table function is allowed; both must appear, Scalar before Table.
  session.RegisterTableFunction("Acme_Score", tf);

  const auto funcs = session.ListFunctions();
  std::vector<FunctionInfo> registered;
  for (const auto& f : funcs) {
    if (f.origin == FunctionOrigin::Registered) registered.push_back(f);
  }
  CHECK(registered.size() == 4);
  if (registered.size() == 4) {
    // Sorted by folded name, then kind (Scalar before Table).
    CHECK(registered[0].name == "acme_read" && registered[0].kind == FunctionKind::Table);
    CHECK(registered[0].parameters.size() == 2);
    CHECK(registered[0].parameters[0].name == "source" && registered[0].parameters[0].type == "utf8" && !registered[0].parameters[0].optional);
    CHECK(registered[0].parameters[1].name == "limit_rows" && registered[0].parameters[1].type == "int64" && registered[0].parameters[1].optional);
    CHECK(!registered[0].return_type.has_value());
    CHECK(registered[0].description == "Reads rows from a custom source");
    CHECK(registered[0].examples.size() == 1);

    CHECK(registered[1].name == "Acme_Score" && registered[1].kind == FunctionKind::Scalar);
    CHECK(registered[1].parameters.size() == 2);
    CHECK(registered[1].parameters[0].name == "arg1" && registered[1].parameters[0].type == "int64");
    CHECK(registered[1].parameters[1].name == "arg2" && registered[1].parameters[1].type == "utf8");
    CHECK(registered[1].return_type == "float64");
    CHECK(registered[1].description == "Scores an id with a label");

    CHECK(registered[2].name == "Acme_Score" && registered[2].kind == FunctionKind::Table);
    CHECK(!registered[2].return_type.has_value());

    CHECK(registered[3].name == "acme_sketch" && registered[3].kind == FunctionKind::Aggregate);
    CHECK(registered[3].parameters.size() == 1 && registered[3].parameters[0].type == "float64");
    CHECK(registered[3].return_type == "int64");
    CHECK(registered[3].examples.size() == 2);
  }

  // Verify quixote_functions() returns identical registered rows and metadata without calling any host callback.
  const auto q = session.Sql(
      "SELECT function_name, function_type, origin, "
      "array_to_string(parameters, ',') AS params, "
      "array_to_string(parameter_types, ',') AS types, "
      "array_to_string(list_transform(optional_parameters, lambda b: CASE WHEN b THEN 'true' ELSE 'false' END), ',') AS opts, "
      "varargs, return_type, description, "
      "array_to_string(examples, ' ; ') AS exs "
      "FROM quixote_functions() WHERE origin = 'registered' ORDER BY lower(function_name), function_type");
  // Planning-time snapshot: registering a new function between Sql() and Collect() does not change the planned query.
  session.RegisterFunction("acme_later", scalar);
  const auto tbl = q.Collect();
  const auto rows = Utf8Rows(tbl);
  const std::vector<std::string> expected = {
      "acme_read|table|registered|source,limit_rows|utf8,int64|false,true|null|null|Reads rows from a custom source|SELECT * FROM acme_read('feed')",
      "Acme_Score|scalar|registered|arg1,arg2|int64,utf8|false,false|null|float64|Scores an id with a label|SELECT acme_score(1, 'hi')",
      "Acme_Score|table|registered|source,limit_rows|utf8,int64|false,true|null|null|Reads rows from a custom source|SELECT * FROM acme_read('feed')",
      "acme_sketch|aggregate|registered|arg1|float64|false|null|int64|Counts sketches|SELECT acme_sketch(v) FROM t ; SELECT acme_sketch(v) FILTER (WHERE v > 0) FROM t",
  };
  CHECK_MSG(rows == expected, rows.empty() ? "empty" : rows[0]);
  CHECK(q.Collect().num_rows() == 4);
  CHECK(session.Sql("SELECT * FROM quixote_functions() WHERE origin = 'registered'").Collect().num_rows() == 5);

  // Unregistering removes entries from both ListFunctions() and quixote_functions().
  CHECK(session.UnregisterFunction("acme_score"));
  CHECK(session.UnregisterFunction("acme_later"));
  CHECK(session.UnregisterAggregate("acme_sketch"));
  CHECK(session.UnregisterTableFunction("acme_read"));
  CHECK(session.UnregisterTableFunction("acme_score"));
  const auto after_unreg = session.ListFunctions();
  CHECK(std::ranges::none_of(after_unreg, [](const FunctionInfo& f) { return f.origin == FunctionOrigin::Registered; }));
  CHECK(session.Sql("SELECT * FROM quixote_functions() WHERE origin = 'registered'").Collect().num_rows() == 0);

  // Registering a host function named quixote_functions must be rejected as a built-in.
  bool rejected = false;
  try {
    session.RegisterTableFunction("quixote_functions", tf);
  } catch (const EngineError& e) {
    rejected = e.code() == ErrorCode::Invalid;
  }
  CHECK(rejected);
}

void TestDatabaseSessionsAndClosedSession() {
  auto rt = MakeTestRuntime({1, 1, 64 * 1024 * 1024});
  auto db = Database::Make(rt);
  auto s1 = db->Connect(16 * 1024 * 1024);
  auto s2 = db->Connect(16 * 1024 * 1024);

  // Both connected sessions expose the same built-in catalog.
  const auto b1 = s1->ListFunctions();
  const auto b2 = s2->ListFunctions();
  CHECK(b1.size() == b2.size() && !b1.empty());

  // Host functions are session-scoped on Database::Connect(): visible on s1, absent on s2.
  ScalarFunction fn;
  fn.arguments = {Type::Int64};
  fn.result = Type::Int64;
  fn.open = [](const CallRequest&) -> std::shared_ptr<FunctionEvaluator> {
    throw std::runtime_error("must not be called");
  };
  s1->RegisterFunction("acme_only_s1", fn);
  CHECK(s1->ListFunctions().size() == b1.size() + 1);
  CHECK(s2->ListFunctions().size() == b2.size());
  CHECK(s1->Sql("SELECT * FROM quixote_functions() WHERE function_name = 'acme_only_s1'").Collect().num_rows() == 1);
  CHECK(s2->Sql("SELECT * FROM quixote_functions() WHERE function_name = 'acme_only_s1'").Collect().num_rows() == 0);

  // Closed session rejects both ListFunctions() and SQL quixote_functions().
  s1->Close();
  bool closed_cpp = false;
  try {
    (void)s1->ListFunctions();
  } catch (const EngineError& e) {
    closed_cpp = e.code() == ErrorCode::Invalid;
  }
  CHECK(closed_cpp);
  bool closed_sql = false;
  try {
    (void)s1->Sql("SELECT * FROM quixote_functions()").Collect();
  } catch (const EngineError& e) {
    closed_sql = e.code() == ErrorCode::Invalid;
  }
  CHECK(closed_sql);
}

}  // namespace

int main(int argc, char** argv) {
  std::filesystem::path sql_dir = argc > 1
      ? std::filesystem::path(argv[1])
      : std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() / "src" / "sql";
  TestBuiltinDriftAndContract(sql_dir);
  TestSignatureAccuracy();
  TestMemoryAccountingAndUtf8Validation();
  TestRegisteredFunctionsAndMetadata();
  TestDatabaseSessionsAndClosedSession();
  if (g_failures) {
    std::cerr << g_failures << " failure(s)\n";
    return 1;
  }
  std::cout << "function_signatures_test: all checks passed\n";
  return 0;
}
