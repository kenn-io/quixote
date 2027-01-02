// SPDX-License-Identifier: MIT
// The program that runs tests/sql has tests of its own, above all files that must fail: a test that passes without a check is
// worse than none.
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "check.h"
#include "list_apply.h"
#include "program.h"
#include "run.h"
#include "running.h"
#include "runtime_factory.h"
#include "sort.h"
#include "sql/cardinality.h"
#ifndef _WIN32
#include <csignal>
#include <cstdlib>
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {
namespace fs = std::filesystem;
using Words = std::vector<std::string>;

// With a space. Another run on the same machine has another one.
const fs::path kFolder = fs::temp_directory_path() / ("quixote sqltest " + std::to_string(std::random_device{}()));

struct Outcome {
  int code;
  std::string out, errors;
};
Outcome Call(const Words& arguments, bool terminal = false) {
  std::ostringstream out, errors;
  const int code = sqltest::Program("sqltest", arguments, out, errors, terminal);
  return {code, out.str(), errors.str()};
}

std::string Write(const std::string& name, const std::string& text) {
  const auto path = kFolder / name;
  fs::create_directories(path.parent_path());
  std::ofstream(path, std::ios::binary) << text;
  return path.generic_string();
}
std::string Read(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), {}};
}

int problems = 0;
void Expect(bool right, const std::string& what, const Outcome& outcome) {
  if (right) return;
  ++problems;
  std::cout << "NOT AS EXPECTED: " << what << "\nexit code " << outcome.code << "\n" << outcome.out << outcome.errors << "\n";
}
bool Contains(const std::string& text, const std::string& part) { return text.find(part) != text.npos; }

void Passes(const std::string& text) {
  const auto path = Write("passes.test", text);
  for (const Words& more : {Words{}, {"--stress"}, {"--threads", "1"}}) {
    auto arguments = more;
    arguments.push_back(path);
    const auto outcome = Call(arguments);
    Expect(outcome.code == 0 && Contains(outcome.out, "passed"), "this passes:\n" + text, outcome);
  }
}
// The failure has to be on this line of the file and to say this.
void Fails(const std::string& text, std::size_t line, const std::string& message) {
  const auto path = Write("fails.test", text);
  const auto outcome = Call({path});
  Expect(outcome.code == 1 && Contains(outcome.out, path + ":" + std::to_string(line) + "  ") && Contains(outcome.out, message) && !Contains(outcome.out, "passed"),
         "this fails on line " + std::to_string(line) + " with: " + message + "\n" + text, outcome);
}

void TestAnswers() {
  Passes("query\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n");
  Fails("query\nSELECT 1::BIGINT AS x\n----\nx int64\n2\n", 1, "the rows differ");
  // Never as numbers that are nearly the same.
  Fails("query\nSELECT 1000000001::BIGINT AS x\n----\nx int64\n1000000000\n", 1, "the rows differ");
  Fails("query\nSELECT 1.0::DOUBLE AS x\n----\nx float64\ninf\n", 1, "the rows differ");
  Fails("query\nSELECT -0.0::DOUBLE AS x\n----\nx float64\n0.0\n", 1, "the rows differ");
  Fails("query\nSELECT 0.1::DOUBLE + 0.2::DOUBLE AS x\n----\nx float64\n0.3\n", 1, "the rows differ");
  Fails("query\nSELECT NULL::VARCHAR AS x\n----\nx utf8\n\"NULL\"\n", 1, "the rows differ");
  // The value is the same, but not its type or the name of its column.
  Fails("query\nSELECT 1::INTEGER AS x\n----\nx int64\n1\n", 1, "the names or types of the columns differ");
  Fails("query\nSELECT 1::BIGINT AS y\n----\nx int64\n1\n", 1, "the names or types of the columns differ");
  Fails("query\nSELECT 1::BIGINT AS x, 2::BIGINT AS y\n----\nx int64\n1\n", 1, "the names or types of the columns differ");
  Fails("query\nSELECT 1::BIGINT AS x WHERE false\n----\nx int64\n1\n", 1, "the rows differ");
  Fails("query\nSELECT 1::BIGINT AS x\n----\nx int64\n", 1, "the rows differ");
  Fails("query\nSELECT 1::BIGINT AS x, 2::BIGINT AS y\n----\nx int64  y int64\n1\n", 5, "a row with 1 value under 2 columns");
}

void TestOrder() {
  const std::string three = "FROM (VALUES (2, 'b'), (1, 'a'), (2, 'b')) AS v(i, s)";
  Passes("query\nSELECT i, s " + three + " ORDER BY i\n----\ni int64  s utf8\n1  a\n2  b\n2  b\n");
  Passes("query rowsort\nSELECT i, s " + three + "\n----\ni int64  s utf8\n2  b\n2  b\n1  a\n");
  Passes("query nosort\nSELECT i, s " + three + "\n----\ni int64  s utf8\n2  b\n1  a\n2  b\n");
  Fails("query\nSELECT i, s " + three + " ORDER BY i\n----\ni int64  s utf8\n2  b\n1  a\n2  b\n", 1, "the rows differ");
  Fails("query nosort\nSELECT i, s " + three + "\n----\ni int64  s utf8\n1  a\n2  b\n2  b\n", 1, "the rows differ");
  // How often a row is there counts, and which values are in a row together.
  Fails("query rowsort\nSELECT i, s " + three + "\n----\ni int64  s utf8\n2  b\n1  a\n", 1, "the rows differ");
  Fails("query rowsort\nSELECT i, s " + three + "\n----\ni int64  s utf8\n2  b\n1  a\n1  a\n", 1, "the rows differ");
  Fails("query rowsort\nSELECT i, s " + three + "\n----\ni int64  s utf8\n2  a\n1  b\n2  b\n", 1, "the rows differ");
  // Several rows need an order, and only an ORDER BY of the whole query is one.
  const std::string answer = "\n----\ni int64\n1\n2\n3\n", why = "the query has several rows and no ORDER BY";
  for (const std::string& sql : Words{"SELECT row_number() OVER (ORDER BY i) AS i " + three, "SELECT i FROM (SELECT 1::BIGINT AS i ORDER BY i) AS t",
                                      "SELECT 1 AS i -- ORDER BY i", "SELECT 1 AS i /* ORDER BY i */", "SELECT ' ORDER BY i' AS i", "SELECT 1 AS \" ORDER BY i\""})
    Fails("query\n" + sql + answer, 1, why);
  Fails("query\nSELECT i, s " + three + "\n----\n", 1, why);
  Passes("query\nSELECT row_number() OVER (ORDER BY i, s) AS i " + three + "\norder\n  by i\n----\ni int64\n1\n2\n3\n");
  Fails("query rowsort\nSELECT 1 AS i ORDER BY i\n----\ni int64\n1\n", 1, "Leave `rowsort` out");
}

// Without an answer in the file, all runs have to agree with a plain one.
void TestSame() {
  const std::string table = "statement ok\nCREATE TABLE t AS SELECT i, i * 7919 % 1009 AS k, 'text ' || i AS s FROM range(3000) AS r(i)\n\n";
  Passes(table + "query same\nSELECT k, max(s) AS s, count(*) AS n FROM t GROUP BY k\n\nquery same\nSELECT i, sum(k) OVER (ORDER BY i) AS s FROM t ORDER BY i\n");
  Fails("query same\nSELECT 1 AS x\n----\nx int64\n1\n", 3, "`query same` has no answer in the file");
  Fails("query same\nSELECT nothing\n", 1, "this failed in a plain run");
  Fails("query same\nCREATE TABLE t (x BIGINT)\n", 1, "this has no rows. Use `statement`");
  Fails("statement ok\nCREATE TABL t (x BIGINT)\n\nquery same\nSELECT 1 AS x\n", 1, "this failed");
  // The time is later in the second run.
  Fails("query same\nSELECT now() AS x\n", 1, "the rows differ from those of a plain run");
}

void TestStatements() {
  Passes("statement ok\nCREATE TABLE t (x BIGINT)\n\nstatement count 2\nINSERT INTO t VALUES (1), (2)\n\nstatement count 0\nDELETE FROM t WHERE x > 5\n\n"
         "statement error Invalid\nSELECT CAST('a' AS INTEGER)\n----\ncannot be converted to int32\n");
  Fails("statement count 3\nCREATE TABLE t AS SELECT 1 AS x\n", 1, "expected 3 changed rows, got 1");
  Fails("statement ok\nSELECT 2\n", 1, "this has rows, which `statement` does not check");
  Fails("statement ok\nDROP TABLE nothing\n", 1, "this failed");
  Fails("query\nCREATE TABLE t (x BIGINT)\n----\nx int64\n", 1, "this has no rows. Use `statement`");
  Fails("query\nSELECT nothing\n----\nx int64\n", 1, "this failed");
  Fails("statement error Invalid\nCREATE TABLE t (x BIGINT)\n----\nanything\n", 1, "this has to fail, and it did not");
  Fails("statement error Type\nSELECT CAST('a' AS INTEGER)\n----\ncannot be converted to int32\n", 1, "expected an error of the kind Type, got Invalid");
  Fails("statement error Invalid\nSELECT CAST('a' AS INTEGER)\n----\ncannot be converted to int64\n", 1, "the error message does not contain: cannot be converted to int64");
  Fails("statement error Invalid\nSELECT * FROM typo\n----\ntable\n\nstatement ok\nCREATE TABL t (x BIGINT)\n", 6, "this failed");
  Fails("statement error Invalid\nSELECT CAST('a' AS INTEGER)\n----\n", 1, "no part of the error message is below ----");
  Fails("statement ok\nCREATE TABL t (x BIGINT)\n\nquery\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n\nquery\nSELECT 2::BIGINT AS x\n----\nx int64\n2\n", 1,
        "this failed. 2 tests after it did not run");
  // After a query that should have failed, or a statement that failed in another way, the rest runs.
  const auto rest = Call({Write("rest.test", "statement error Invalid\nSELECT 1 AS x\n----\nanything\n\nstatement error Type\nCREATE TABL t (x BIGINT)\n----\nSQL\n\n"
                                             "query\nSELECT 1::BIGINT AS x\n----\nx int64\n2\n\nstatement error Invalid\nCREATE TABLE t (x BIGINT)\n----\nanything\n\n"
                                             "query\nSELECT 1::BIGINT AS x\n----\nx int64\n2\n")});
  Expect(Contains(rest.out, "1 query and 3 statements in 1 file: 4 failed") && Contains(rest.out, "it did not. 1 test after it did not run"), "four failures in one file", rest);
}

// Programs in Sancho have empty lines, and rows in an order. A `?` stands behind the type of a column that can have missing values.
void TestPrograms() {
  const std::string table = "statement ok\nCREATE TABLE t AS SELECT * FROM (VALUES (2.5::DOUBLE, 'b'), (1.5, 'a')) AS v(x, s)\n\n";
  const std::string program = "program\ninput t\n  x : float?\n  s : text\n\n\ntable r: each row of t\n  keep x, s\n\n----\n";
  Passes(table + program + "x float64?  s utf8\n2.5  b\n1.5  a\n\nquery\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n");
  Fails(table + program + "x float64?  s utf8\n1.5  a\n2.5  b\n", 4, "the rows differ");
  Fails(table + program + "x float64  s utf8\n2.5  b\n1.5  a\n", 4, "the names or types of the columns differ");
  Fails(table + program + "x float64?  s utf8?\n2.5  b\n1.5  a\n", 4, "the names or types of the columns differ");
  Fails(table + program, 4, "the answer is missing");
  Fails(program + "x float64?  s utf8\n", 1, "this failed");
  Passes("program error Invalid\ninput t\n  x : float\n\ntable r: each row of s\n----\nline 4, column 22: there is no table 's' above\n");
  Fails("program error Invalid\ninput t\n  x : float\n\ntable r: each row of s\n----\nline 4, column 2:\n", 1, "the error message does not contain");
  Fails(table + "program error Invalid\ninput t\n  s : text\n\ntable r: each row of t\n  keep s\n----\nline\n", 4, "this has to fail, and it did not");
  const std::string uses = "program\nuse twice from \"a/b.sancho\"\ninput t\n  x : float?\ntable r: each row of t\n  y = twice(x)\n----\ny float64?\n";
  Passes(table + "file a/b.sancho\nfunction twice(x) = 2 * x\n\nlet unused = 3\n----\n\n" + uses + "5.0\n3.0\n");
  Fails(table + uses + "5.0\n3.0\n", 4, "there is no file 'a/b.sancho'");
  Fails("file a/b.sancho\nlet x = 1\n", 1, "a line ---- is missing behind the file");
  Fails("file\nlet x = 1\n----\n", 1, "write it like this");
  Fails("program rowsort\ninput t\n----\n", 1, "`program` stands alone");
  Fails("program error\ninput t\n----\nx\n", 1, "`program error` needs one kind of error");
  Fails("program\ninput t\n  x : float\n\nquery\nSELECT 1\n", 1, "a line ---- is missing");
  Fails("program\n----\nx\n", 1, "the program is missing");
  Fails("# Why.\nskipif duckdb\nprogram\ninput t\n----\nx\n", 3, "DuckDB never runs a program");
}

// A mistake in a file is a failure, also where the rest of the file is right.
void TestMistakes() {
  const std::string good = "query\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n\n", sql = "\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n";
  Passes(good);
  for (const std::string word : {"spils", "spills", "tolerance", "sort", "Rowsort"}) Fails(good + "query " + word + sql, 7, "`query` can have one more word");
  Fails(good + "query rowsort nosort" + sql, 7, "`query` can have one more word");
  Fails(good + "querry" + sql, 7, "a test begins with `statement`, `query`, `program` or `file`, and not with `querry`");
  Fails(good + "query\nSELECT 1::BIGINT AS x\n\n----\nx int64\n1\n", 7, "a line ---- is missing");
  Fails(good + "query\nSELECT\n\n  1::BIGINT AS x\n----\nx int64\n1\n", 7, "a line ---- is missing");
  Fails(good + "query\n", 7, "the SQL is missing");
  Fails(good + "query\nSELECT 1::BIGINT AS x\n----\n", 7, "the answer is missing");
  Fails(good + "statement\nCREATE TABLE t (x BIGINT)\n", 7, "`statement` needs one of these");
  Fails(good + "statement okay\nCREATE TABLE t (x BIGINT)\n", 7, "`statement` needs one of these");
  Fails(good + "statement ok ok\nCREATE TABLE t (x BIGINT)\n", 7, "`statement` needs one of these");
  Fails(good + "statement ok\nCREATE TABLE t (x BIGINT)\n----\n1\n", 9, "have no answer");
  for (const std::string count : {"", " x", " 2x", " -1", " 1 2"})
    Fails(good + "statement count" + count + "\nCREATE TABLE t (x BIGINT)\n", 7, count == "" || count == " 1 2" ? "`statement` needs one of these" : "needs the number of rows");
  for (const std::string kind : {"", " invalid", " Internal", " Cancelled", " Invalid Type"})
    Fails(good + "statement error" + kind + "\nSELECT 1\n----\nx\n", 7, "`statement error` needs one kind of error: Invalid, Type, NotImplemented, ResourceLimit, IO");
  Fails(good + "set threads 1\n", 7, "a test begins with `statement`, `query`, `program` or `file`");
  Fails("# Only a comment.\n", 1, "the file has no tests");
  Fails("", 1, "the file has no tests");

  Passes("# DuckDB counts from zero.\nskipif duckdb\n" + good);
  Fails(good + "skipif duckdb\n" + good, 7, "say why DuckDB differs");
  Fails(good + "# Why.\n\nskipif duckdb\n" + good, 9, "say why DuckDB differs");
  Fails(good + "# Why.\nskipif sqlite\n" + good, 8, "only `skipif duckdb` is known");
  Fails(good + "# Why.\nskipif duckdb\n\n" + good, 9, "has to follow `skipif`");
  Fails(good + "# Why.\nskipif duckdb\n", 8, "has to follow `skipif`");

  const std::string limit = "answers with 64 KiB\n", needs = "a query with its answer has to follow `answers with`";
  Passes(limit + good);
  Passes("# Why.\n" + limit + "skipif duckdb\n" + good + "# Why.\nskipif duckdb\n" + limit + good);
  Fails(good + limit + "skipif duckdb\n" + good, 8, "say why DuckDB differs");
  Fails(good + limit + limit + good, 8, "the query already has a line `answers with`");
  for (const std::string words : {"", " with", " with KiB", " with 0 KiB", " with 1.5 KiB", " with -1 KiB", " with 64", " with 64 MiB", " with 64 KiB more"})
    Fails(good + "answers" + words + "\n" + good, 7, "write it like this, with a whole number: `answers with 160 KiB`");
  for (const auto& next : Words{"statement ok\nCREATE TABLE t (x BIGINT)\n", "statement error Invalid\nSELECT 1\n----\nx\n", "query same\nSELECT 1 AS x\n", "\nquery" + sql, "foreach x a b\n"})
    Fails(good + limit + next, 8, needs);
  Fails(good + limit, 7, needs);
}

void TestLoops() {
  Passes("foreach type SMALLINT INTEGER\n\nforeach x 1 \"1 + 1\"\n\nquery\nSELECT typeof((${x})::${type}) AS t, '${x}' AS x\n----\nt utf8  x utf8\n${type}  ${x}\n\nendloop\n\nendloop\n");
  Fails("foreach x 1 2 3\n\nquery\nSELECT ${x}::BIGINT AS x\n----\nx int64\n2\n\nendloop\n", 3, "with x = 1");
  Fails("foreach x 1 2 3\n\nquery\nSELECT ${x}::BIGINT AS x\n----\nx int64\n2\n\nendloop\n", 3, "with x = 3");
  const std::string query = "query\nSELECT ${x}::BIGINT AS x\n----\nx int64\n${x}\n\n", fixed = "query\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n\n";
  Fails("foreach x\n\n" + query + "endloop\n", 1, "needs a name and at least two values");
  Fails("foreach x 1\n\n" + query + "endloop\n", 1, "needs a name and at least two values");
  Fails("foreach x 1 2 1\n\n" + query + "endloop\n", 1, "a value is there twice");
  Fails("foreach x 1 2\n\n" + fixed + "endloop\n", 1, "nothing in the loop uses ${x}");
  Fails("foreach x 1 2\n\n# Nothing.\n\nendloop\n", 1, "the loop has no tests");
  Fails("foreach x 1 2\n\n" + query, 1, "this loop has no `endloop`");
  Fails(fixed + "endloop\n", 7, "`endloop` without a `foreach`");
  Fails(query, 2, "no loop sets ${x}");
  Fails("foreach y 1 2\n\n" + query + "endloop\n", 4, "no loop sets ${x}");
  Fails("foreach x 1 2\n\n" + query + "endloop\n\n" + query, 12, "no loop sets ${x}");
  Passes("query\nSELECT '${folder}/x' LIKE '%quixote sqltest%/x' AS x\n----\nx boolean\ntrue\n");
  Fails("foreach folder 1 2\n\nquery\nSELECT ${folder} AS x\n----\nx int64\n1\n\nendloop\n", 1, "${folder} is the folder of the run");
  Fails("foreach x 1 2\n\nforeach x 3 4\n\n" + query + "endloop\n\nendloop\n", 3, "an outer loop has the name x");
}

// What each type looks like in an answer.
void TestValues() {
  Passes(R"(query
SELECT (-128)::TINYINT AS a, 255::UTINYINT AS b, (-32768)::SMALLINT AS c, 65535::USMALLINT AS d, 4294967295::UINTEGER AS e,
  (-9223372036854775808)::BIGINT AS f, 18446744073709551615::UBIGINT AS g, true AS h, NULL::INTEGER AS i
----
a int8  b uint8  c int16  d uint16  e uint32    f int64               g uint64              h boolean  i int32
-128    255      -32768   65535     4294967295  -9223372036854775808  18446744073709551615  true       NULL

query
SELECT 0.1::FLOAT AS a, 0.1::DOUBLE AS b, 3::DOUBLE AS c, 1e300::DOUBLE AS d, 'nan'::DOUBLE AS e, '-inf'::DOUBLE AS f, -0.0::DOUBLE AS g
----
a float32  b float64  c float64  d float64  e float64  f float64  g float64
0.1        0.1        3.0        1e+300     nan        -inf       -0.0

query
SELECT 0.0001::DOUBLE AS a, 0.00001::DOUBLE AS b, 9007199254740992::DOUBLE AS c, 1e16::DOUBLE AS d, 1234567890123456789::DOUBLE AS e, 16777216::FLOAT AS f, 1.5e-7::FLOAT AS g
----
a float64  b float64  c float64           d float64  e float64               f float32   g float32
0.0001     1e-05      9007199254740992.0  1e+16      1.2345678901234568e+18  16777216.0  1.5e-07

query
SELECT 100000008::FLOAT AS a, 1e11::FLOAT AS b, 3.4028235e38::FLOAT AS c, -123456.75::FLOAT AS d, 0::DOUBLE AS e, 1000::DOUBLE AS f, 0.05::DOUBLE AS g
----
a float32    b float32       c float32      d float32   e float64  f float64  g float64
100000010.0  100000000000.0  3.4028235e+38  -123456.75  0.0        1000.0     0.05

query
SELECT 1.50::DECIMAL(5,2) AS a, -0.05::DECIMAL(5,2) AS b, 0::DECIMAL(38,0) AS c, -99999999999999999999999999999999999999::DECIMAL(38,0) AS d
----
a decimal128(5, 2)  b decimal128(5, 2)  c decimal128(38, 0)  d decimal128(38, 0)
1.50                -0.05               0                    -99999999999999999999999999999999999999

query
SELECT 'a b' AS a, '' AS b, 'NULL' AS c, ' x' AS d, 'x  y' AS e, 'say "hi"' AS f, 'x' || chr(10) || chr(9) || '\y' AS g, 'é' AS h, '\' AS i
----
a utf8  b utf8  c utf8  d utf8  e utf8  f utf8          g utf8       h utf8  i utf8
a b     ""      "NULL"  " x"    "x  y"  "say \"hi\""  "x\n\t\\y"  é       \

query
SELECT DATE '2024-02-29' AS a, DATE '1969-12-31' AS b, TIMESTAMP '1969-12-31 23:59:59.5' AS c, TIMESTAMP '2024-01-02 03:04:05' AS d
----
a date32    b date32    c timestamp(us)        d timestamp(us)
2024-02-29  1969-12-31  1969-12-31 23:59:59.5  2024-01-02 03:04:05

query
SELECT DATE '0044-03-15 (BC)' AS a, '2024-01-02 03:04:05.120'::TIMESTAMP(3) AS b, '2024-01-02 03:04:05.123456789'::TIMESTAMP(9) AS c,
  '1677-09-21 00:12:43.145224193'::TIMESTAMP(9) AS d, NULL AS e
----
a date32         b timestamp(ms)         c timestamp(ns)                d timestamp(ns)                e int32
0044-03-15 (BC)  2024-01-02 03:04:05.12  2024-01-02 03:04:05.123456789  1677-09-21 00:12:43.145224193  NULL

query
SELECT [1, NULL, 3] AS a, []::VARCHAR[] AS b, ['a, b', NULL, 'NULL'] AS c, {'x': 1, 'y': 'a'} AS d, NULL::INTEGER[] AS e
----
a list<item: int64>  b list<item: utf8>  c list<item: utf8>      d struct<x: int64, y: utf8>  e list<item: int32>
[1, NULL, 3]         []                  ["a, b", NULL, "NULL"]  {x: 1, y: "a"}               NULL

query
SELECT MAP {'k': 1, 'l': NULL} AS a, 'ab'::BLOB AS b, ''::BLOB AS c, 1 AS "two  spaces"
----
a map<utf8, int64>    b binary  c binary  "two  spaces" int64
{"k" = 1, "l" = NULL}  0x6162    0x        1

query
SELECT {'a  b': 1, 'c"d': 2} AS a, 'x'::LARGE_VARCHAR AS b, DATE '2024-02-29'::DATE64 AS c, (-1)::DATE64 AS d, DATE '1969-12-31'::DATE64 AS e
----
a "struct<a  b: int64, c\"d: int64>"  b large_utf8  c date64    d date64    e date64
{"a  b": 1, "c\"d": 2}                x             2024-02-29  1969-12-31  1969-12-31
)");
}

// The whole picture that a person gets of a wrong answer.
void TestPicture() {
  const auto path = Write("picture.test", R"(statement ok
CREATE TABLE t AS SELECT * FROM (VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five'), (6, 'six')) AS v(i, name)

# Each number has its name.
query
SELECT i, name
FROM t
ORDER BY i
----
i int64  name utf8
1        one
2        two
3        three
4        for
5        five
6        six
)");
  const auto outcome = Call({"--threads", "2", path});
  const std::string expected = path + ": 1 5\n\n" + path + R"(:5  the rows differ (with --threads 2)
    SELECT i, name
    FROM t
    ORDER BY i

      i int64  name utf8
      ... 1 more
      2        two
      3        three
    - 4        for   <- expected
    + 4        four   <- got
      5        five
      6        six

    again: sqltest --threads 2 )" + path + R"(:5

1 query and 1 statement in 1 file: 1 failed in 1 file
)";
  Expect(outcome.code == 1 && outcome.out == expected, "this picture:\n" + expected, outcome);
  const auto stress = Call({"--stress", path});
  Expect(Contains(stress.out, path + ":5  the rows differ (with --stress --threads 2)\n") && Contains(stress.out, "    again: sqltest --stress --threads 2 " + path + ":5\n"), "a failure that says how it ran", stress);
  const auto ordered = Call({"--stress", "--threads", "2", "--order", "7", path});
  Expect(ordered.code == 1 && Contains(ordered.out, "    again: sqltest --stress --threads 2 --order 7 " + path + ":5\n"), "a failure that says in which order it ran", ordered);
  const auto terminal = Call({path}, true);
  Expect(Contains(terminal.out, "\x1b[31m- 4        for   <- expected\x1b[0m"), "colors at a terminal", terminal);

  // Each wrong column has a line of its own, and a long value is cut around its difference.
  const auto columns = Call({Write("columns.test", "query\nSELECT 1 AS a, 2 AS b, 'x' AS c\n----\na int64  b int32  c utf8\n1  2  x\n")});
  Expect(Contains(columns.out, "\n      a int64\n    - b int32   <- expected\n    + b int64   <- got\n      c utf8\n"), "the wrong column", columns);
  const std::string half(300, 'x');
  const auto values = Call({Write("values.test", "query\nSELECT 1 AS a, '" + half + "yes" + half + "' AS b\n----\na int64  b utf8\n1  " + half + "no" + half + "\n")});
  Expect(Contains(values.out, "..." + half.substr(275) + "no" + half.substr(277) + "...   <- expected\n") && Contains(values.out, "..." + half.substr(275) + "yes" + half.substr(278) + "...   <- got\n"),
         "the difference of long values", values);

  // A long difference is cut.
  std::string rows;
  for (int i = 0; i < 1000; ++i) rows += "7\n";
  const auto large = Call({Write("large.test", "query rowsort\nSELECT i::BIGINT AS i FROM range(1000) AS r(i)\n----\ni int64\n" + rows)});
  Expect(large.code == 1 && large.out.size() < 3000, "a short picture of a long difference", large);
  std::string wrong;
  for (int i = 0; i < 30; ++i) wrong += "query\nSELECT " + std::to_string(i) + "::BIGINT AS x\n----\nx int64\n-1\n\n";
  const auto many = Call({Write("many.test", wrong)});
  Expect(many.code == 1 && Contains(many.out, "... and 20 more in ") && Contains(many.out, "30 failed in 1 file"), "the first ten of many failures", many);
}

void TestOneLine() {
  const std::string text = R"(statement ok
CREATE TABLE t AS SELECT 1::BIGINT AS x

query
SELECT x FROM t
----
x int64
99

statement count 1
UPDATE t SET x = 2

# The number two.
query
SELECT x FROM t
----
x int64
2

foreach n 3 4

query
SELECT ${n}::BIGINT AS x
----
x int64
3

endloop
)";
  const auto path = Write("lines.test", text);
  for (const int line : {13, 14, 15, 16, 18}) {
    const auto outcome = Call({path + ":" + std::to_string(line)});
    Expect(outcome.code == 0 && Contains(outcome.out, "1 query and 2 statements in 1 file passed"), "line " + std::to_string(line) + " alone, after both statements", outcome);
  }
  const auto wrong = Call({path + ":5"});
  Expect(wrong.code == 1 && Contains(wrong.out, "1 query and 1 statement in 1 file: 1 failed"), "the wrong query alone", wrong);
  const auto loop = Call({path + ":22"});
  Expect(loop.code == 1 && Contains(loop.out, "with n = 4") && Contains(loop.out, "2 queries and 2 statements in 1 file: 1 failed"), "both values of the loop", loop);
  const auto statement = Call({path + ":10"});
  Expect(statement.code == 0 && Contains(statement.out, "0 queries and 2 statements"), "a statement and those before it", statement);
  for (const int line : {3, 9, 12, 19, 20, 28, 500}) {
    const auto outcome = Call({path + ":" + std::to_string(line)});
    Expect(outcome.code == 1 && Contains(outcome.out, "no test is on this line"), "nothing on line " + std::to_string(line), outcome);
  }
  // Without its table the query has no meaning.
  const auto broken = Call({Write("broken.test", "statement ok\nCREATE TABLE t AS SELECT 1 / nothing AS x\n\nquery\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n") + ":4"});
  Expect(broken.code == 1 && Contains(broken.out, "1 test after it did not run"), "a statement before the chosen query fails", broken);
}

// The patch only adds lines: each hunk is a line of the file, the new ones, and the next line of the file.
std::string Apply(const std::string& text, const std::string& patch) {
  std::istringstream lines(text), changes(patch);
  std::string out, line, change;
  std::size_t read = 0;
  while (std::getline(changes, change)) {
    if (change.starts_with("@@ -")) {
      for (const auto start = std::stoul(change.substr(4)); read + 1 < start && std::getline(lines, line); ++read) out += line + "\n";
    } else if (change.starts_with(" ")) {
      CHECK(std::getline(lines, line) && line == change.substr(1));
      ++read, out += line + "\n";
    } else if (change.starts_with("+") && !change.starts_with("+++ ")) out += change.substr(1) + "\n";
  }
  while (std::getline(lines, line)) out += line + "\n";
  return out;
}

void TestComplete() {
  const std::string table = "statement ok\nCREATE TABLE t AS SELECT * FROM (VALUES (2, 'b  c'), (1, NULL)) AS v(i, s)\n\n";
  const std::string text = table + "query\nSELECT i, s FROM t ORDER BY i\n----\n\nquery\nSELECT count(*) AS n FROM t\n----\n\nforeach x 7 8\n\nquery rowsort\n" +
                           "SELECT i, ${x} > 1 AS more FROM t\n----\n\nendloop\n\nquery\nSELECT 5::BIGINT AS x\n----\n";
  const auto path = Write("complete.test", text);
  const auto missing = Call({path});
  Expect(missing.code == 1 && Contains(missing.out, "the answer is missing") && Contains(missing.out, "+ 2        \"b  c\""), "a missing answer is a failure", missing);
  const auto outcome = Call({"--complete", path});
  Expect(outcome.code == 0 && Contains(outcome.errors, "Check each row") && Read(path) == text, "a patch, and the file as it was", outcome);
  const auto complete = Apply(text, outcome.out);
  const std::string expected = table + "query\nSELECT i, s FROM t ORDER BY i\n----\ni int64  s utf8\n1        NULL\n2        \"b  c\"\n\n" +
                               "query\nSELECT count(*) AS n FROM t\n----\nn int64\n2\n\nforeach x 7 8\n\nquery rowsort\nSELECT i, ${x} > 1 AS more FROM t\n----\n" +
                               "i int64  more boolean\n1        true\n2        true\n\nendloop\n\nquery\nSELECT 5::BIGINT AS x\n----\nx int64\n5\n";
  Expect(complete == expected, "the file with its answers:\n" + complete, outcome);
  Passes(complete);

  const auto refuses = [](const std::string& file, const std::string& message) {
    const auto place = Write("refused.test", file);
    const auto refused = Call({"--complete", place});
    Expect(refused.code == 1 && Contains(refused.out, message) && !Contains(refused.out, "+++ ") && Read(place) == file, "no patch for this:\n" + file, refused);
  };
  const std::string empty = "\nquery\nSELECT 1::BIGINT AS x\n----\n";
  refuses("query\nSELECT 1::BIGINT AS x\n----\nx int64\n2\n" + empty, "the rows differ");
  refuses("statement error Invalid\nSELECT CAST('a' AS INTEGER)\n----\n" + empty, "no part of the error message is below ----");
  refuses("statement error Type\nSELECT CAST('a' AS INTEGER)\n----\nint32\n" + empty, "expected an error of the kind Type, got Invalid");
  refuses("query\nSELECT CAST('a' AS INTEGER)\n----\n", "this failed");
  refuses("query\nSELECT i FROM (VALUES (1), (2)) AS v(i)\n----\n", "the query has several rows and no ORDER BY");
  refuses("foreach x 1 2\n\nquery\nSELECT ${x}::BIGINT AS x\n----\n\nendloop\n", "the values of the loop have different answers");
  refuses("query\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n", "no answer is missing");
}

void TestArguments() {
  const auto good = Write("folder/a/one.test", "query\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n"), folder = (kFolder / "folder").generic_string();
  Write("folder/two.test", "statement ok\nCREATE TABLE t (x BIGINT)\n");
  Write("folder/README.md", "Not a test.\n");
  Write("folder/two.t.0.parquet", "Data of a test.\n");
  fs::create_directories(kFolder / "empty");
  for (const Words& words : {Words{folder}, {"-j", "1", folder}, {"-j", "8", folder}}) {
    const auto outcome = Call(words);
    Expect(outcome.code == 0 && outcome.out == "1 query and 1 statement in 2 files passed\n", "a folder", outcome);
  }
  const auto refuses = [](const Words& words, const std::string& message) {
    const auto outcome = Call(words);
    Expect(outcome.code == 2 && Contains(outcome.errors, message) && outcome.out.empty(), "wrong arguments: " + message, outcome);
  };
  refuses({}, "which files?");
  refuses({"--stres", good}, "no such option: --stres");
  refuses({"-j", "0", good}, "-j needs a number");
  refuses({"-j", "many", good}, "-j needs a number");
  refuses({"--threads"}, "--threads needs a number");
  refuses({"--memory", "0", good}, "--memory needs a number");
  refuses({"--little-memory", "--memory", "8", good}, "--little-memory has its own limits");
  refuses({"--complete", "--stress", good}, "--complete takes the answers of an ordinary run");
  refuses({good + "x"}, "no such file");
  refuses({good, (kFolder / "nothing.test").generic_string()}, "no such file");
  refuses({(kFolder / "empty").generic_string()}, "no tests in ");
  refuses({"--complete", folder}, "--complete needs one file");
  Write("folder/a/three.tests", "");
  refuses({folder}, "three.tests would never run");
  refuses({"--order", "1", good}, "--order needs --stress");
  refuses({"--list", good + ":1"}, "--list needs whole files");
  refuses({"--list", "--complete", good}, "--list needs whole files");
  const auto list = Call({"--list", Write("list.test", "foreach x a b\n\n# Why\nskipif duckdb\nquery rowsort\nSELECT '\t${x}' AS \"y\"\n----\ny utf8\n\"\\t${x}\"\n\nendloop\n\n"
                                                       "statement count 1\nCREATE TABLE t AS SELECT 1\n\nstatement error Invalid\nSELECT 1 +\n----\nSQL\n\n"
                                                       "file a\nlet x = \"y\"\n----\n\nfile b\n----\n\nprogram error Invalid\nuse z from \"a\"\n----\nz\n")});
  const std::string file = "{\"file\": \"" + (kFolder / "list.test").generic_string() + "\", ";
  Expect(list.code == 0 && list.out == file + R"("line": 5, "loop": "x = a", "sql": "SELECT '\u0009a' AS \"y\"", "duckdb_differs": "Why", "rowsort": true, "answer": [["y utf8"], ["\"\\ta\""]]})" "\n" +
                                           file + R"("line": 5, "loop": "x = b", "sql": "SELECT '\u0009b' AS \"y\"", "duckdb_differs": "Why", "rowsort": true, "answer": [["y utf8"], ["\"\\tb\""]]})" "\n" +
                                           file + R"("line": 13, "loop": "", "sql": "CREATE TABLE t AS SELECT 1", "duckdb_differs": "", "count": 1})" "\n" +
                                           file + R"("line": 16, "loop": "", "sql": "SELECT 1 +", "duckdb_differs": "", "kind": "Invalid", "error": "SQL"})" "\n" +
                                           file + R"("line": 28, "loop": "", "sql": "use z from \"a\"", "duckdb_differs": "", "kind": "Invalid", "error": "z", "program": true, )"
                                                  R"("refused": "Sancho error at line 1, column 5: there is no 'z' in a\u000a    it has x", "files": {"a": "let x = \"y\"", "b": ""}})" "\n", "the tests as JSON", list);
  const auto help = Call({"--help"});
  Expect(help.code == 0 && Contains(help.out, "usage: sqltest"), "help", help);

  Write("folder/a/three.tests", "");
  fs::remove(kFolder / "folder/a/three.tests");
  Write("folder/two.test", "statement ok\nDROP TABLE nothing\n");
  const auto one = Call({folder});
  Expect(one.code == 1 && Contains(one.out, "1 failed in 1 file"), "one of two files fails", one);
  // Also if the other one runs after it.
  const auto first = Call({"-j", "1", (kFolder / "folder/two.test").generic_string(), good});
  Expect(first.code == 1 && Contains(first.out, "1 failed in 1 file"), "the first of two files fails", first);
}

// The examples of the page about these files are one file, and it passes.
void TestPage() {
  std::istringstream page(Read(QUIXOTE_SQL_TESTS "/README.md"));
  std::string examples;
  bool inside = false;
  for (std::string line; std::getline(page, line);) {
    if (!line.empty() && line.back() == '\r') line.pop_back();
    if (line.starts_with("```")) inside = line == "```text", examples += "\n";
    else if (inside) examples += line + "\n";
  }
  for (const std::string word : {"statement ok", "statement count", "statement error", "query\n", "query rowsort", "foreach", "skipif", "answers with"})
    CHECK(Contains(examples, "\n" + word));
  Passes(examples);
}

#ifndef _WIN32
// The folder of a run, where the path of temporary files has an apostrophe.
void TestFolder() {
  const auto root = kFolder / "it's";
  fs::create_directories(root);
  const char* const set = std::getenv("TMPDIR");
  const std::string before = set ? set : "";
  setenv("TMPDIR", root.c_str(), 1);
  Passes("query\nSELECT '${folder}/x' LIKE '%/it''s/quixote sqltest%/x' AS x\n----\nx boolean\ntrue\n");
  if (set) setenv("TMPDIR", before.c_str(), 1);
  else unsetenv("TMPDIR");
}

// Runs `body` in a process of its own and reads what it writes. `end` gets each new piece and can end the process.
template <class Body, class End>
std::string InProcess(const Body& body, const End& end, int signal) {
  int pipes[2];
  CHECK(pipe(pipes) == 0);
  const auto child = fork();
  CHECK(child >= 0);
  if (!child) {
    dup2(pipes[1], STDOUT_FILENO), dup2(pipes[1], STDERR_FILENO);
    close(pipes[0]), close(pipes[1]);
    // Whoever runs the tests in the background ignores the interrupt.
    std::signal(SIGINT, SIG_DFL);
    alarm(40);  // Ends the process if `end` never does. Then this test fails, and nothing is left behind.
    sqltest::NameRunningAtTheEnd();
    body();
    _exit(0);
  }
  close(pipes[1]);
  std::string out;
  char buffer[4096];
  for (ssize_t n; (n = read(pipes[0], buffer, sizeof(buffer))) > 0;) end(child, out.append(buffer, static_cast<std::size_t>(n)));
  close(pipes[0]);
  int status = 0;
  CHECK(waitpid(child, &status, 0) == child);
  Expect(WIFSIGNALED(status) && WTERMSIG(status) == signal, "the process ends with signal " + std::to_string(signal), {status, out, ""});
  return out;
}

// All files that run at the time of a crash or an interrupt are named, and none that has ended.
void TestLastWords() {
  const auto nothing = [](pid_t, const std::string&) {};
  const auto crash = InProcess([] {
    const sqltest::Running a("a.test"), b("folder/b.test");
    sqltest::Running("ended.test").At(5);
    sqltest::Running c("c.test");
    c.At(120);
    std::abort();
  }, nothing, SIGABRT);
  Expect(crash == "\nThese tests had not ended:\n  a.test:0\n  folder/b.test:0\n  c.test:120\n", "three running tests", {0, crash, ""});

  // Another thread that writes all the time does not get between the names.
  const auto noise = InProcess([] {
    const sqltest::Running a("a.test"), b("folder/b.test");
    std::atomic<bool> writes = false;
    std::thread([&] { while (write(STDOUT_FILENO, ".", 1) == 1) writes = true; }).detach();
    while (!writes) std::this_thread::yield();
    std::abort();
  }, nothing, SIGABRT);
  Expect(Contains(noise, "\nThese tests had not ended:\n  a.test:0\n  folder/b.test:0\n"), "the names in one piece", {0, noise.substr(noise.size() - std::min<std::size_t>(noise.size(), 500)), ""});

  // Two files that would run for hours, and one that ends.
  const std::string slow = "query\nSELECT 1 AS x\n----\nx int64\n1\n\nquery\nSELECT count(*) AS n FROM range(1000000000000) AS r(i) WHERE i % 7 = 3\n----\nn int64\n1\n";
  const Words files{Write("hang/one.test", slow), Write("hang/quick.test", "query\nSELECT 1 AS x\n----\nx int64\n1\n"), Write("hang/two.test", slow)};
  bool stopped = false;
  const auto hang = InProcess([&] { sqltest::Program("sqltest", {"-j", "3", (kFolder / "hang").generic_string()}, std::cout, std::cerr, true); },
                              [&](pid_t child, const std::string& out) {
    // The file that ends has ended, and one of the others is at its second query, which hangs.
    if (stopped || !Contains(out, "1 of 3 files, ") || (!Contains(out, "one.test:7") && !Contains(out, "two.test:7"))) return;
    stopped = kill(child, SIGINT) == 0;
  }, SIGINT);
  const auto words = hang.substr(std::min(hang.size(), hang.find("These tests had not ended:")));
  // On a busy machine, the other one of these may not have begun yet.
  const auto named = [&](const std::string& file) { return Contains(words, file + ":7\n"); };
  Expect((named(files[0]) || named(files[2])) && !Contains(words, files[1]), "a file that hangs", {0, hang, ""});
}
#endif

void TestStress() {
  auto& rows = quixote::detail::RowsPerContext();
  auto& heaps = quixote::detail::HeapsBytes();
  auto& steps = quixote::detail::sort_step_rows;
  auto& look = quixote::sql::RowsWorthALook();
  auto& elements = quixote::detail::ElementsAtOnce();
  const auto usual = rows.load(), usual_heaps = heaps.load(), usual_look = look.load(), usual_elements = elements.load();
  const auto usual_steps = steps;
  const auto path = Write("stress.test", "query\nSELECT 1::BIGINT AS x\n----\nx int64\n1\n");
  Call({path});
  CHECK(usual > 1 && rows == usual && usual_heaps > 1 && heaps == usual_heaps && steps.output == usual_steps.output && usual_look > 1 && look == usual_look &&
        usual_elements > 3 && elements == usual_elements);
  const auto outcome = Call({"--stress", path});
  Expect(outcome.code == 0 && rows == 1 && heaps == 1 && look == 1 && elements == 3 && steps.output < usual_steps.output && Contains(outcome.out, "with --stress"), "small limits only with --stress", outcome);
  rows = usual, heaps = usual_heaps, look = usual_look, elements = usual_elements, steps = usual_steps;
}

// A query with little memory is right, or says that it needs more. Everything else is a failure.
void TestLittleMemory() {
  // The sort has to write to disk with 256 KiB, and it cannot run with 1 KiB.
  const std::string sorts = "query\nSELECT max(r) AS m, count(*) AS n FROM (SELECT row_number() OVER (ORDER BY i % 97, i) AS r FROM range(3000) AS t(i)) AS s\n----\nm int64  n int64\n3000     3000\n";
  const auto sort = Write("sort.test", sorts);
  for (const std::string stress : {"", "--stress"}) {
    Words arguments{"--memory", "256", sort};
    if (!stress.empty()) arguments.insert(arguments.begin(), stress);
    const auto written = Call(arguments);
    Expect(written.code == 0 && Contains(written.out, stress.empty() ? "1 query wrote to disk and 0 needed more memory" : sqltest::ContextsCanStand() ? "3 queries wrote to disk and 0 needed more memory" : "2 queries wrote to disk and 0 needed more memory"), "a sort that writes to disk", written);
  }
  const auto none = Call({"--memory", "1", sort});
  Expect(none.code == 0 && Contains(none.out, "0 queries wrote to disk and 1 needed more memory"), "a sort without memory", none);

  // The same sort has to answer. Only one thread is asked, and only with so much memory.
  const auto enough = Write("enough.test", "answers with 256 KiB\n" + sorts), little = Write("little.test", sorts + "\n# Why.\nanswers with 1 KiB\n" + sorts);
  for (const Words& arguments : {Words{"--little-memory", enough}, {"--threads", "2", "--memory", "1", little}, {"--stress", "--little-memory", little}, {little}}) {
    const auto passes = Call(arguments);
    Expect(passes.code == 0, "a query that has to answer does, or it is not asked", passes);
  }
  // With less than that it may still say that it needs more.
  const auto less = Call({"--threads", "1", "--memory", "1", enough});
  Expect(less.code == 0 && Contains(less.out, "0 queries wrote to disk and 1 needed more memory"), "a query that has to answer, with less memory", less);
  const auto numbers = Call({"--little-memory", enough});
  Expect(Contains(numbers.out, "1 query and 0 statements in 1 file passed, with --little-memory. In 4 runs,"), "the numbers are those of the four runs", numbers);
  for (const Words& arguments : {Words{"--little-memory", little}, {"--threads", "1", "--memory", "1", little}, {"--threads", "1", "--memory", "2", little}}) {
    const auto fails = Call(arguments);
    Expect(fails.code == 1 && Contains(fails.out, "1 failed") && Contains(fails.out, "little.test:9") &&
               Contains(fails.out, "this has to answer with 1 KiB, and it needed more memory. If the change is meant to need more, raise the number") && Contains(fails.out, "again: sqltest --threads 1 --memory "),
           "a query that has to answer and does not", fails);
  }

  const auto wrong = Call({"--little-memory", Write("wrong.test", "statement ok\nCREATE TABLE t AS SELECT i FROM range(20000) AS r(i)\n\nquery\nSELECT 1 AS x\n----\nx int64\n2\n")});
  Expect(wrong.code == 1 && Contains(wrong.out, "the rows differ (with --memory 256)") && Contains(wrong.out, "again: sqltest --memory 256 "), "a wrong answer with little memory", wrong);
  // The table is made without a limit. The query that has to fail does so, or needs more memory.
  const auto errors = Call({"--little-memory", Write("errors.test", "statement ok\nCREATE TABLE t AS SELECT i, i::VARCHAR || 'x' AS s FROM range(20000) AS r(i)\n\nstatement error Invalid\nSELECT s::INTEGER FROM t\n----\n"
                                                                    "cannot be converted to int32\n\nstatement error Type\nSELECT 1 + nothing\n----\nx\n")});
  Expect(errors.code == 1 && Contains(errors.out, "1 failed") && Contains(errors.out, "expected an error of the kind Type, got Invalid"), "another error is one", errors);
}
}  // namespace

int main() {
#ifndef _WIN32
  TestLastWords();  // Before there are other threads, which a new process would not have.
#endif
  TestStress();
  TestLittleMemory();
  TestAnswers();
  TestOrder();
  TestSame();
  TestStatements();
  TestPrograms();
  TestMistakes();
  TestLoops();
#ifndef _WIN32
  TestFolder();
#endif
  TestValues();
  TestPicture();
  TestOneLine();
  TestComplete();
  TestArguments();
  TestPage();
  fs::remove_all(kFolder);
  std::cout << (problems ? std::to_string(problems) + " problems" : "sqltest: ok") << "\n";
  return problems ? 1 : 0;
}
