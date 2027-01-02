// SPDX-License-Identifier: MIT
// What IsNonThrowingScanExpr calls safe is evaluated on other rows than the query says, or on none. So it must
// not fail on any value. Each expression here runs on the ends of its types.
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "runtime_factory.h"
#include "scan_predicate.h"
#include "shared_subplan.h"
#include <algorithm>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Ends { std::string name, type, least, most; };
const std::vector<Ends> kColumns = {
    {"b", "TINYINT", "-128", "127"}, {"h", "SMALLINT", "-32768", "32767"},
    {"i", "INTEGER", "-2147483648", "2147483647"}, {"l", "BIGINT", "-9223372036854775808", "9223372036854775807"},
    {"ub", "UTINYINT", "0", "255"}, {"uh", "USMALLINT", "0", "65535"}, {"ui", "UINTEGER", "0", "4294967295"},
    {"ul", "UBIGINT", "0", "18446744073709551615"}, {"r", "REAL", "-3e38", "3e38"}, {"d", "DOUBLE", "-1.7e308", "1.7e308"},
    {"p", "DECIMAL(12, 2)", "-9999999999.99", "9999999999.99"}, {"k", "DECIMAL(18, 0)", "-999999999999999999", "999999999999999999"},
    {"m", "DECIMAL(38, 0)", "-99999999999999999999999999999999999999", "99999999999999999999999999999999999999"},
    {"n", "DECIMAL(38, 10)", "-9999999999999999999999999999.9999999999", "9999999999999999999999999999.9999999999"}};

enum class Outcome { NotPlanned, Works, Fails };
// `but` tells whether nothing goes wrong apart from an integer that overflows.
struct Result { Outcome outcome; bool safe, but; std::string error = {}; };

Result Try(Session& session, const std::string& expression) {
  std::optional<Query> query;
  try {
    query = session.Sql("SELECT " + expression + " AS x FROM t");
  } catch (const EngineError&) { return {Outcome::NotPlanned, false, false}; }
  const auto& plan = *QueryAccess::Data(*query).Plan();
  const auto all = [&](Overflow overflow) {
    return !plan.upstream && plan.predicates.empty() &&
           std::ranges::all_of(plan.values, [&](const auto& e) { return IsNonThrowingScanExpr(*e, overflow); });
  };
  const bool safe = all(Overflow::Fails), but = all(Overflow::MayHide);
  try {
    query->Collect();
  } catch (const EngineError& error) { return {Outcome::Fails, safe, but, error.what()}; }
  return {Outcome::Works, safe, but};
}

// A column that cannot be read counts as safe, because nothing goes wrong until somebody computes it. Then the query
// must fail with its message, in whatever step that is.
void UnreadableColumns() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  const auto rows = session.Sql("SELECT range AS l, range % 7 AS k FROM range(0, 5000)");
  const std::string message = "cannot read the column 'x'";
  for (const auto& type : {Type::Boolean, Type::Struct({{"a", Type::Boolean, true, {}}})}) {
    const auto x = ExprAccess::Unreadable(type, message);
    const auto with = rows.Select({x.Alias("x"), Col("l"), Col("k")});
    const auto works = [&](const Query& query, uint64_t count) { CHECK(query.Collect().num_rows() == count); };
    works(with.Select({Col("l")}), 5000);
    works(with.Filter(Col("l").Less(Lit(int64_t{9}))).Select({Col("k")}), 9);
    works(with.Sort({{"l", true}}).Limit(3).Select({Col("l")}), 3);
    works(with.GroupBy({Col("k")}, {CountRows().Alias("n")}), 7);
    works(with.Join(rows.Select({Col("l").Alias("r")}), {"l"}, {"r"}).Select({Col("k")}), 5000);
    std::vector<Query> fails{
        rows.Select({x.Alias("x")}), with, with.Limit(1), with.Sort({{"l"}}).Limit(3), with.Filter(Col("x").IsNull()),
        with.Select({Col("x").IsNotNull().Alias("y")}), with.Select({Col("l"), Col("x")}).Filter(Col("l").Less(Lit(int64_t{9}))),
        with.GroupBy({Col("k")}, {Col("x").Count().Alias("n")}), with.GroupBy({Col("k")}, {Col("x").AnyValue().Alias("n")}),
        with.Select({Col("x").Count().Alias("n")}), with.GroupBy({Col("x")}, {CountRows().Alias("n")}),
        with.Select({IfElse(Col("l").Less(Lit(int64_t{9})), Col("x"), Col("x")).Alias("y")}),
        with.Join(rows.Select({Col("l").Alias("r")}), {"l"}, {"r"})};
    if (type == Type::Boolean) {
      fails.push_back(with.Filter(Col("x")));
      fails.push_back(with.Filter(Col("x").Not().And(Col("l").Less(Lit(int64_t{9})))));
      fails.push_back(with.Select({Col("x").Equal(Lit(true)).Alias("y")}));
      fails.push_back(with.Sort({{"x"}, {"l"}}));
      fails.push_back(with.Join(with.Select({Col("x").Alias("r")}), {"x"}, {"r"}));
    } else {
      fails.push_back(with.Select({Col("x").StructField("a").Alias("y")}));
    }
    for (size_t i = 0; i < fails.size(); ++i) {
      std::string got = "no error";
      auto code = ErrorCode::Internal;
      try { fails[i].Collect(); }
      catch (const EngineError& error) { got = error.what(); code = error.code(); }
      if (got != message || code != ErrorCode::NotImplemented) std::cerr << type.ToString() << ", query " << i << ": " << got << '\n';
      CHECK(got == message && code == ErrorCode::NotImplemented);
    }
  }
}
}  // namespace

int main() {
  UnreadableColumns();
  auto runtime = MakeTestRuntime({1, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  // Every pair of the ends, small numbers and null of all types, as the columns a_* and b_*.
  std::string rows, names;
  const auto row = [&](const auto& value, const char* text) {
    rows += rows.empty() ? "(" : ", (";
    for (const auto& c : kColumns) rows += "CAST(" + value(c) + " AS " + c.type + "), ";
    rows += std::string(text) + ")";
  };
  row([](const Ends& c) { return "'" + c.least + "'"; }, "''");
  row([](const Ends& c) { return "'" + c.most + "'"; }, "'a longer text with ß and é'");
  row([](const Ends& c) { return std::string(c.type[0] == 'U' ? "3" : "-1"); }, "'x'");
  row([](const Ends&) { return std::string("0"); }, "'\xC3\xA9'");
  row([](const Ends&) { return std::string("NULL"); }, "NULL");
  std::string pairs;
  for (const auto& c : kColumns) names += c.name + ", ";
  names += "s";
  for (const char* side : {"a", "b"}) {
    for (const auto& c : kColumns) pairs += std::string(side) + "." + c.name + " AS " + side + "_" + c.name + ", ";
    pairs += std::string(side) + ".s AS " + side + "_s" + (*side == 'a' ? ", " : "");
  }
  session.Execute("CREATE TABLE ends AS SELECT * FROM (VALUES " + rows + ") AS v(" + names + ")");
  session.Execute("CREATE TABLE t AS SELECT " + pairs + " FROM ends a CROSS JOIN ends b");

  std::vector<std::string> expressions;
  std::vector<std::string> operands = {"0", "1", "-1", "7", "0.5", "1.25"};
  for (const auto& c : kColumns) operands.push_back("b_" + c.name);
  for (const auto& c : kColumns) {
    const auto a = "a_" + c.name;
    for (const auto& operand : operands) {
      for (const char* op : {"+", "-", "*", "/", "//", "%"}) {
        expressions.push_back(a + " " + op + " " + operand);
        expressions.push_back(operand + " " + op + " " + a);
      }
      for (const char* choice : {"coalesce", "greatest", "least", "nullif"}) {
        expressions.push_back(std::string(choice) + "(" + a + ", " + operand + ")");
        expressions.push_back(std::string(choice) + "(" + operand + ", " + a + ")");
      }
      expressions.push_back("(" + a + " + " + operand + ") * " + operand);
      expressions.push_back(a + " * 2 <= " + operand);
    }
    for (const char* f : {"-", "abs"}) expressions.push_back(std::string(f) + "(" + a + ")");
    for (const auto& to : kColumns) expressions.push_back("CAST(" + a + " AS " + to.type + ")");
    for (const char* f : {"substring(a_s, 1, ", "substring(a_s, ", "left(a_s, ", "right(a_s, "})
      expressions.push_back(std::string(f) + a + ")");
  }
  size_t safe = 0, fail = 0, overflow = 0;
  for (const auto& expression : expressions) {
    const auto [outcome, is_safe, but, error] = Try(session, expression);
    const bool overflows = error.find("integer overflow: ") != error.npos;
    const bool wrong = outcome == Outcome::Fails && (is_safe || (but && !overflows));
    if (wrong) std::cerr << "called safe, but fails: " << expression << ": " << error << '\n';
    CHECK(!wrong && (but || !is_safe));
    safe += is_safe;
    fail += outcome == Outcome::Fails;
    overflow += but && overflows;
  }
  CHECK(safe > 500 && fail > 200 && overflow > 200);  // The loop has seen all kinds.

  for (const char* expression : {"a_l + b_l", "a_l * 2", "-a_i", "a_i + b_i", "a_i * b_i", "(a_l + 1) % 7", "a_ul - b_ul", "a_l + 1 > b_l"}) {
    const auto result = Try(session, expression);
    if (!result.but || result.safe) std::cerr << expression << '\n';
    CHECK(result.but && !result.safe);
  }
  // The types leave no room for an overflow.
  for (const char* expression : {"CAST(a_i AS BIGINT) + b_i", "CAST(a_i AS BIGINT) * b_i", "-CAST(a_i AS BIGINT)", "a_i + 1", "a_h * CAST(b_h AS INTEGER) - 7",
                                 "a_d / b_d", "a_d * 0.1", "a_l % 7", "a_l // 7", "a_p + b_p", "a_p * b_p",
                                 "a_p <= 0.1 * b_d", "CAST(a_m AS DOUBLE)", "CAST(a_l AS DOUBLE)", "CAST(a_i AS BIGINT)", "CAST(a_l AS DECIMAL(19, 0))",
                                 "substring(a_s, 1, 5)", "substring(a_s, 2)", "substring(a_s, a_l, b_l)", "left(a_s, 3) <> right(b_s, 3)",
                                 "trim(a_s)", "substring(trim(a_s), 1, 2) = 'a'",
                                 // They give one of their operands.
                                 "coalesce(a_i, 0)", "coalesce(a_i, b_l, 7)", "coalesce(a_d, b_i)", "coalesce(a_s, b_s, '')", "coalesce(a_p, b_p)", "greatest(a_l, b_l)", "greatest(a_i, 0)",
                                 "least(a_d, b_d, 1.5)", "least(a_s, 'text')", "nullif(a_i, 7)", "nullif(a_l, b_d)", "nullif(a_s, '')", "nullif(a_p, 0)", "nullif(coalesce(a_i, 1), 2) > 3"})
    if (!Try(session, expression).safe) throw std::runtime_error(std::string("not called safe: ") + expression);
  // Other letters of UPPER and LOWER can take more bytes, a literal can have a part for each row, and the rest
  // fails for some values.
  for (const char* expression : {"upper(a_s)", "lower(a_s)", "a_s || b_s", "substring('text', a_i)", "trim(CASE WHEN a_i > 0 THEN 'text' ELSE a_s END)", "left(nullif(a_s, 'x'), 2)",
                                 "a_l // b_l", "a_l % b_l", "a_l // 0", "abs(a_l)",
                                 "a_m + b_m", "a_m * b_m", "CAST(a_l AS INTEGER)", "CAST(a_ul AS BIGINT)", "CAST(a_l AS DECIMAL(18, 0))",
                                 "CAST(a_m AS DECIMAL(12, 2))", "CAST(a_d AS BIGINT)", "CAST(a_s AS INTEGER)", "1 + CAST(a_s AS INTEGER)",
                                 "left(a_s, a_l // b_l)",
                                 // An operand can fail.
                                 "coalesce(a_i, a_l // b_l)", "coalesce(a_l // b_l, 0)", "greatest(a_l, abs(b_l))", "least(CAST(a_s AS INTEGER), 1)", "nullif(a_l, 7 // b_l)", "nullif(a_l % b_l, 0)"})
    if (Try(session, expression).safe) throw std::runtime_error(std::string("called safe: ") + expression);

  // A grouping by a list computes its keys and what it adds up in a stage of their own, for all rows. But not the length
  // of two texts that could be too long together, since the CASE may leave out just the row where they are.
  const auto staged = [&](const std::string& value) {
    const auto query = session.Sql("SELECT k, sum(CASE WHEN fits THEN x END) FROM (SELECT [a_i] AS k, a_i > 0 AS fits, " + value + " AS x FROM t) GROUP BY k");
    size_t stages = 0;
    for (auto plan = QueryAccess::Data(query).Plan(); plan; plan = plan->upstream)
      stages += std::ranges::count(plan->values, Op::ByteLength, [](const auto& e) { return e->op; });
    return stages > 0;
  };
  for (const char* text : {"a_s || b_s", "',' || a_s", "upper(a_s || a_s)", "replace(a_s, 'a', 'bc')", "CAST(a_i AS VARCHAR) || a_s"})
    CHECK(!staged("byte_length(" + std::string(text) + ")"));
  for (const char* text : {"upper(a_s)", "replace(a_s, 'ab', 'c')", "replace(a_s, 'a', '')", "CAST(a_i AS VARCHAR) || '-' || CAST(a_p AS VARCHAR)"})
    CHECK(staged("byte_length(" + std::string(text) + ")"));
}
