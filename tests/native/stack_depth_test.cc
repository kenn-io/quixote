// SPDX-License-Identifier: MIT
// SQL that nests deeply either runs or fails with an error, also on a thread with a small
// stack. A crash of this program is the failure it looks for.
#include <algorithm>
#include <cctype>
#include <cstdio>
#include <functional>
#include <iterator>
#include <memory>
#include <random>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "check.h"
#include "failing_new.h"
#include "filter_pushdown.h"
#include "quixote/adbc.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "sancho/syntax.h"
#include "scan.h"
#include "small_stack.h"
#include "sql/ast.h"
#include "stack_guard.h"

#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

using namespace quixote;

namespace {
// Functions have larger frames with a sanitizer, and in a build without optimization.
constexpr bool kLargeFrames = detail::kFrameScale > 1;

std::string Repeat(std::string_view text, size_t n) {
  std::string out;
  for (size_t i = 0; i < n; ++i) out += text;
  return out;
}

// `each(i)` for i in [0, n), joined.
std::string Join(size_t n, std::string_view separator, const std::function<std::string(size_t)>& each) {
  std::string out;
  for (size_t i = 0; i < n; ++i) {
    if (i) out += separator;
    out += each(i);
  }
  return out;
}

struct Form {
  const char* name;
  std::function<std::string(size_t)> sql;
  size_t works;        // a size that has to run on the small stack, in every build with optimization
  size_t most = 1500;  // the largest to try, where a plan with many steps is slow
};

const std::vector<Form>& Forms() {
  static const std::vector<Form> forms = {
      {"add", [](size_t n) { return "SELECT 1" + Repeat(" + 1", n); }, 120},
      {"add in an aggregate", [](size_t n) { return "SELECT sum(k" + Repeat(" + 1", n) + ") FROM t"; }, 120},
      {"add in some groups", [](size_t n) { return "SELECT k" + Repeat(" + 1", n) + " AS x, count(*) FROM t GROUP BY 1 LIMIT 1"; }, 120},
      {"concat", [](size_t n) { return "SELECT 'a'" + Repeat(" || 'b'", n); }, 100},
      {"casts", [](size_t n) { return "SELECT k" + Repeat("::INTEGER::BIGINT", n / 2) + " FROM t"; }, 150},
      {"type of a struct in a struct", [](size_t n) { return "SELECT NULL::" + Repeat("STRUCT(a ", n) + "INTEGER" + Repeat(")", n) + " FROM t"; }, 30},
      {"or", [](size_t n) { return "SELECT k FROM t WHERE " + Join(n + 1, " OR ", [](size_t i) { return "k = " + std::to_string(i); }); }, 5000},
      {"and", [](size_t n) { return "SELECT k FROM t WHERE " + Join(n + 1, " AND ", [](size_t i) { return "k <> " + std::to_string(i + 9); }); }, 900},
      {"case", [](size_t n) { return "SELECT CASE " + Join(n + 1, " ", [](size_t i) { return "WHEN k = " + std::to_string(i) + " THEN 1"; }) + " END FROM t"; }, 200},
      {"simple case", [](size_t n) { return "SELECT " + Repeat("CASE k WHEN 1 THEN ", n) + "k" + Repeat(" ELSE k END", n) + " FROM t"; }, 20},
      {"concat_ws", [](size_t n) { return "SELECT " + Repeat("concat_ws(',', ", n) + "'a'" + Repeat(", k)", n) + " FROM t"; }, 15},
      {"in", [](size_t n) { return "SELECT " + Repeat("(true IN (", n) + "k = 1" + Repeat(", k = 2))", n) + " FROM t"; }, 10},
      {"parentheses", [](size_t n) { return "SELECT " + Repeat("(", n) + "k" + Repeat(")", n) + " FROM t"; }, 20},
      {"calls", [](size_t n) { return "SELECT " + Repeat("abs(", n) + "k" + Repeat(")", n) + " FROM t"; }, 15},
      {"not", [](size_t n) { return "SELECT k FROM t WHERE " + Repeat("NOT ", n) + "k = 1"; }, 100},
      {"subqueries", [](size_t n) { return "SELECT " + Repeat("(SELECT ", n) + "1" + Repeat(")", n); }, 10},
      {"exists", [](size_t n) { return "SELECT k FROM t WHERE " + Repeat("EXISTS (SELECT 1 FROM t WHERE ", n) + "k = 1" + Repeat(")", n); }, 8},
      {"lateral", [](size_t n) { return "SELECT z.k FROM t a, LATERAL (SELECT a.k" + Repeat(" + 1", n) + " AS k) z"; }, 100},
      {"lateral after joins", [](size_t n) { return "SELECT z.k FROM t a" + Join(n, "", [](size_t i) { const auto x = "a" + std::to_string(i); return " LEFT JOIN t " + x + " ON a.k = " + x + ".k"; }) + ", LATERAL (SELECT b.k FROM t b WHERE b.k < a.k) z"; }, 20, 100},
      {"lateral after lateral", [](size_t n) { return "SELECT t.k FROM t" + Join(n, "", [](size_t i) { return ", LATERAL (SELECT 1 AS x) a" + std::to_string(i); }) + " WHERE t.k > 0"; }, 10, 60},
      {"case with many branches", [](size_t n) { return "SELECT " + Join(n / 100 + 1, "", [n](size_t) { return "CASE" + Repeat(" WHEN false THEN 1", std::min<size_t>(n, 100)) + " ELSE "; }) + "1 % 0" + Repeat(" END", n / 100 + 1) + " FROM t WHERE k < 0"; }, 90},
      {"correlated comparison", [](size_t n) { return "SELECT k FROM t a WHERE a.k > (SELECT min(b.k) FROM t b WHERE b.k <> a.k" + Repeat(" + 1", n) + ")"; }, 100},
      {"conditions of an outer join", [](size_t n) { return "SELECT a.k FROM t a LEFT JOIN t b ON a.k < b.k" + Join(n, "", [](size_t i) { return " AND a.k + b.k <> " + std::to_string(i + 9); }); }, 1500},
      {"conditions on one table of a left join", [](size_t n) { return "SELECT a.k FROM t a LEFT JOIN t b ON a.k = b.k" + Join(n, "", [](size_t i) { return " AND a.k <> " + std::to_string(i + 9); }); }, 5000},
      {"conditions on one table of a full join", [](size_t n) { return "SELECT a.k FROM t a FULL JOIN t b ON a.k = b.k" + Join(n, "", [](size_t i) { return (i % 2 ? " AND a.k <> " : " AND b.k <> ") + std::to_string(i + 9); }); }, 5000},
      {"ordered aggregates", [](size_t n) { return "SELECT list(k ORDER BY k" + Repeat(" + 1", n) + ") FILTER (WHERE k" + Repeat(" + 1", n) + " > 0), median(k" + Repeat(" + 1", n) + ") FROM t"; }, 100},
      {"derived tables", [](size_t n) { return "SELECT k FROM " + Repeat("(SELECT k FROM ", n) + "t" + Repeat(") q", n); }, 20},
      {"union all", [](size_t n) { return Join(n + 1, " UNION ALL ", [](size_t) { return "SELECT k FROM t"; }); }, 100, 450},
      {"left join", [](size_t n) { return "SELECT count(*) FROM t a" + Join(n, "", [](size_t i) { const auto x = "a" + std::to_string(i); return " LEFT JOIN t " + x + " ON a.k = " + x + ".k"; }); }, 40, 200},
      // The planner takes the condition of the first through every join. That of the second turns all of them into inner joins.
      {"filtered left join", [](size_t n) { return "SELECT count(*) FROM t a" + Join(n, "", [](size_t i) { const auto x = "a" + std::to_string(i); return " LEFT JOIN t " + x + " ON a.k = " + x + ".k"; }) + " WHERE a.k > 1"; }, 40, 200},
      {"opened left join", [](size_t n) { return "SELECT count(*) FROM t a0" + Join(n, "", [](size_t i) { return " LEFT JOIN t a" + std::to_string(i + 1) + " ON a" + std::to_string(i) + ".k = a" + std::to_string(i + 1) + ".k"; }) + " WHERE a" + std::to_string(n) + ".k > 1"; }, 40, 200},
      {"right-deep left join", [](size_t n) { return "SELECT count(*) FROM t a0" + Join(n, "", [](size_t i) { return " LEFT JOIN (t a" + std::to_string(i + 1); }) + Join(n, "", [n](size_t i) { return ") ON a" + std::to_string(n - i - 1) + ".k = a" + std::to_string(n - i) + ".k AND a" + std::to_string(n - i) + ".k < 3"; }) + " WHERE a0.k > 1"; }, 15, kLargeFrames ? 40 : 200},
      {"joins of joins", [](size_t n) { return "SELECT count(*) FROM t a0" + Join(n, "", [](size_t i) { return " LEFT JOIN t a" + std::to_string(i + 1); }) + Join(n, "", [n](size_t i) { return " ON a" + std::to_string(n - i - 1) + ".k = a" + std::to_string(n - i) + ".k"; }); }, 12, 200},
      {"concat arguments", [](size_t n) { return "SELECT concat(" + Join(n + 1, ", ", [](size_t) { return "'a'"; }) + ")"; }, 5000},
      {"rows of values", [](size_t n) { return "SELECT count(*) FROM (VALUES " + Join(n + 1, ", ", [](size_t i) { return "(abs(" + std::to_string(i) + "))"; }) + ") v"; }, 3000},
      {"cube", [](size_t n) { return "SELECT count(*) FROM t GROUP BY CUBE(" + Join(n, ", ", [](size_t i) { return "k + " + std::to_string(i); }) + ")"; }, 10, 10},
      {"tables that read one another", [](size_t n) { return "WITH c0 AS (SELECT k FROM t)" + Join(n, "", [](size_t i) { return ", c" + std::to_string(i + 1) + " AS (SELECT coalesce(k, 1) AS k FROM c" + std::to_string(i) + ")"; }) + " SELECT k FROM c" + std::to_string(n); }, 2000},
      // Deep parts of a step that changes in each round and of one that does not.
      {"step", [](size_t n) { return "WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM " + Repeat("(SELECT k FROM ", n) + "r" + Repeat(") s WHERE k < 3", n) + ") SELECT max(k) FROM r"; }, 10},
      {"kept part of a step", [](size_t n) { return "WITH RECURSIVE r(k) AS (SELECT 1 UNION ALL SELECT r.k + 1 FROM r JOIN (SELECT a.k FROM t a" + Join(n, "", [](size_t i) { const auto x = "a" + std::to_string(i); return " JOIN t " + x + " ON a.k = " + x + ".k"; }) + ") j ON j.k = r.k WHERE r.k < 3) SELECT max(k) FROM r"; }, 40, 100},
      {"recursions that read one another", [](size_t n) { return "WITH RECURSIVE c0(k) AS (SELECT 1 UNION SELECT k + 1 FROM c0 WHERE k < 3)" + Join(n, "", [](size_t i) { const auto x = "c" + std::to_string(i + 1); return ", " + x + "(k) AS (SELECT k FROM c" + std::to_string(i) + " UNION SELECT k + 1 FROM " + x + " WHERE k < 3)"; }) + " SELECT k FROM c" + std::to_string(n); }, 15, 100},
      {"recursions in each other's last part", [](size_t n) { return "SELECT k FROM (" + Join(n, "", [](size_t i) { const auto x = "r" + std::to_string(i); return "WITH RECURSIVE " + x + "(k) AS (SELECT 1 UNION SELECT k + 1 FROM " + x + " WHERE k < 3 AND k < ("; }) + "SELECT 4" + Join(n, "", [&](size_t i) { return ")) SELECT max(k) + 1 AS k FROM r" + std::to_string(n - 1 - i); }) + ") q"; }, 5, 30},
      {"limits that read one another", [](size_t n) { return "WITH c0 AS (SELECT k FROM t)" + Join(n, "", [](size_t i) { return ", c" + std::to_string(i + 1) + " AS (SELECT k FROM c" + std::to_string(i) + " LIMIT 9)"; }) + " SELECT k FROM c" + std::to_string(n); }, 300, 300},
  };
  return forms;
}

// Forms that fail at their innermost level, so that the error passes through all the others. On Windows a handler
// runs on top of the function that threw.
const std::vector<Form>& FailingForms() {
  static const std::vector<Form> forms = {
      {"call outside of the groups", [](size_t n) { return "SELECT " + Repeat("abs(", n) + "k" + Repeat(")", n) + " FROM t GROUP BY k * 2"; }, 0},
      {"add outside of the groups", [](size_t n) { return "SELECT k" + Repeat(" + 1", n) + " FROM t GROUP BY k * 2"; }, 0},
      {"case outside of the groups", [](size_t n) { return "SELECT " + Repeat("CASE WHEN true THEN ", n) + "k" + Repeat(" END", n) + " FROM t GROUP BY k * 2"; }, 0},
      {"having outside of the groups", [](size_t n) { return "SELECT count(*) FROM t GROUP BY k * 2 HAVING " + Repeat("abs(", n) + "k" + Repeat(")", n) + " > 0"; }, 0},
      {"aggregate in an aggregate", [](size_t n) { return "SELECT sum(" + Repeat("abs(", n) + "sum(k)" + Repeat(")", n) + ") FROM t"; }, 0},
      {"filter of a call", [](size_t n) { return "SELECT " + Repeat("abs(", n) + "nope(k)" + Repeat(") FILTER (WHERE true)", n) + " FROM t"; }, 0},
      {"with", [](size_t n) { return Repeat("WITH a AS (", n) + "SELECT nope FROM t" + Repeat(") SELECT * FROM a", n); }, 0},
      {"recursive with, first part", [](size_t n) { return Repeat("WITH RECURSIVE a(k) AS (", n) + "SELECT nope FROM t" + Repeat(" UNION ALL SELECT k + 1 FROM a WHERE k < 3) SELECT * FROM a", n); }, 0},
      {"recursive with, last part", [](size_t n) { return Repeat("WITH RECURSIVE a(k) AS (SELECT 1 UNION ALL (", n) + "SELECT nope FROM a" + Repeat(")) SELECT * FROM a", n); }, 0},
      // The type of the NULL is guessed at each level, so the statement is planned many times.
      {"recursive with, untyped NULL", [](size_t n) { return Repeat("WITH RECURSIVE a(k) AS (SELECT NULL UNION ALL (", n) + "SELECT nope FROM a" + Repeat(")) SELECT * FROM a", n); }, 0, kLargeFrames ? 1 : 20},
      {"file of a parameter", [](size_t n) { return "SELECT * FROM " + Repeat("(SELECT * FROM ", n) + "read_parquet(?)" + Repeat(") q", n); }, 0},
      {"file of a parameter beside", [](size_t n) { return "SELECT 1" + Repeat(" + ?", 300) + " FROM " + Repeat("(SELECT * FROM ", n) + "read_parquet(?)" + Repeat(") q", n); }, 0},
      {"file of a parameter in with", [](size_t n) { return Repeat("WITH a AS (", n) + "SELECT * FROM read_parquet(?)" + Repeat(") SELECT * FROM a", n); }, 0},
      {"cast of a text", [](size_t n) { return "SELECT " + Repeat("abs(", n) + "CAST('x' AS BIGINT)" + Repeat(")", n) + " FROM t"; }, 0},
      // Each level looks whether the error names its place.
      {"type of an operand", [](size_t n) { return "SELECT " + Repeat("abs(", n) + "sqrt(DATE '2024-01-01')" + Repeat(")", n) + " FROM t"; }, 0},
      {"type of the first term", [](size_t n) { return "SELECT max(sqrt(DATE '2024-01-01')" + Repeat(" + 1", n) + ") FROM t"; }, 0},
      {"type of an operand of an aggregate", [](size_t n) { return "SELECT max(" + Repeat("-(", n) + "sqrt(DATE '2024-01-01')" + Repeat(")", n) + ") FROM t"; }, 0},
  };
  return forms;
}

// `sql` with a column that does not exist in the place of k.
std::string WithUnknownColumn(const std::string& sql) {
  const auto letter = [&](size_t i) { return i < sql.size() && (std::isalnum(static_cast<unsigned char>(sql[i])) || sql[i] == '_'); };
  std::string out;
  for (size_t i = 0; i < sql.size(); ++i) {
    if (sql[i] == 'k' && !letter(i + 1) && (i == 0 || !letter(i - 1))) out += "nope";
    else out += sql[i];
  }
  return out;
}

// The same with calls of the host function same(), each of which becomes a step of the plan.
const std::vector<Form>& HostForms() {
  static const std::vector<Form> forms = {
      {"host calls", [](size_t n) { return "SELECT " + Repeat("same(", n) + "k" + Repeat(")", n) + " FROM t"; }, 15},
      {"add in a host call", [](size_t n) { return "SELECT same(k" + Repeat(" + 1", n) + ") FROM t"; }, 120},
      {"host call in add", [](size_t n) { return "SELECT same(k)" + Repeat(" + 1", n) + " FROM t"; }, 120},
      {"host calls side by side", [](size_t n) { return "SELECT " + Join(n, ", ", [](size_t i) { return "same(k + " + std::to_string(i) + ")"; }) + " FROM t"; }, 40, 300},
      {"host calls in derived tables", [](size_t n) { return "SELECT k FROM " + Repeat("(SELECT same(k) AS k FROM ", n) + "t" + Repeat(") q", n); }, 20},
      {"groups of a host call", [](size_t n) { const auto call = "same(k" + Repeat(" + 1", n) + ")"; return "SELECT " + call + ", count(*) FROM t GROUP BY " + call; }, 100},
  };
  return forms;
}

// Statements that put the forms inside each other. A seed always gives the same one.
class Mixed {
 public:
  explicit Mixed(uint32_t seed) : random_(seed) {
    constexpr size_t kLargest[] = {20, 60, 150, 300, 380, 450, 700, 990};
    largest_ = kLargest[Pick(std::size(kLargest))];
  }

  std::string Statement() { return Query(1 + Pick(4)); }

 private:
  size_t Pick(size_t n) { return random_() % n; }

  size_t Size(size_t most = 1000) {
    const size_t sizes[] = {1, 3, 33, largest_ / 8 + 1, largest_ / 2 + 1, largest_};
    return std::min(most, sizes[Pick(std::size(sizes))]);
  }

  // A query with one column, k.
  std::string Query(size_t levels) {
    if (levels == 0) return "SELECT k FROM t";
    const auto query = [&] { return "(" + Query(levels - 1) + ")"; };
    const auto number = [&] { return Number(levels - 1); };
    const auto logic = [&] { return Logic(levels - 1); };
    const auto joins = [&](size_t n) {
      return Join(n, "", [](size_t i) { const auto x = "a" + std::to_string(i); return " LEFT JOIN t " + x + " ON a.k = " + x + ".k"; });
    };
    switch (Pick(20)) {
      case 0: return query() + Repeat(" UNION ALL SELECT 1", Size(400));
      case 1: return Repeat("SELECT 1 AS k UNION ALL ", Size(200)) + query();
      case 2: return query() + Repeat(" EXCEPT SELECT 9", Size(200));
      case 3: return "SELECT k FROM " + query() + " q WHERE " + logic();
      case 4: return "SELECT " + number() + " AS k FROM t";
      case 5: return "SELECT max(" + number() + ") AS k FROM t GROUP BY " + Number(0) + " HAVING max(" + Number(0) + ") > 0";
      case 6: return "SELECT a.k FROM t a" + joins(Size(90)) + " WHERE a.k IN " + query();
      case 7: return "SELECT a.k FROM " + query() + " a LEFT JOIN t b ON a.k" + Repeat(" + 1", Size()) + " = b.k" + joins(Size(90));
      case 8: { const size_t n = Size(40); return Repeat("SELECT k FROM (", n) + Query(levels - 1) + Repeat(") q", n); }
      case 9: { const size_t n = Size(60); return Repeat("(", n) + Query(levels - 1) + Repeat(" LIMIT 5)", n); }
      case 10: return "SELECT k FROM " + query() + " q ORDER BY " + number();
      case 11: {
        const size_t n = Size(300);
        return "WITH c0 AS " + query() + Join(n, "", [](size_t i) { return ", c" + std::to_string(i + 1) + " AS (SELECT k + 1 AS k FROM c" + std::to_string(i) + ")"; }) +
               " SELECT k FROM c" + std::to_string(n);
      }
      case 12: return "SELECT z.k FROM " + query() + " a, LATERAL (SELECT a.k" + Repeat(" + 1", Size()) + " AS k) z";
      case 13:
        return "SELECT z.k FROM t a" + joins(Size(60)) + ", LATERAL (SELECT q.k + a.k AS k FROM " + query() + " q WHERE q.k >= a.k" +
               Repeat(" + 1", Size()) + " LIMIT 1) z";
      case 14: return "SELECT k FROM t a WHERE a.k" + Repeat(" + 1", Size()) + " > (SELECT min(q.k) FROM " + query() + " q WHERE q.k <> a.k)";
      case 15: return "SELECT a.k FROM " + query() + " a LEFT JOIN " + query() + " b ON a.k" + Repeat(" + 1", Size()) + " < b.k" + Repeat(" AND a.k <> 9", Size(300));
      case 16: return "SELECT k FROM " + query() + " a NATURAL JOIN " + query() + " b WHERE " + logic();
      case 17:
        return "SELECT length(string_agg('x', ',' ORDER BY " + number() + ") FILTER (WHERE " + Logic(0) + ")) + median(" + number() +
               ")::BIGINT + quantile_disc(k, 0.5) AS k FROM t GROUP BY " + Number(0);
      case 18: return "SELECT max(" + number() + ") OVER (PARTITION BY k ORDER BY " + Number(0) + ") AS k FROM t";
      default: return "SELECT k FROM (VALUES (1" + Repeat(" + 1", Size()) + "), (2)) v(k) WHERE " + logic();
    }
  }

  // A number made from k.
  std::string Number(size_t levels) {
    const auto inner = [&] { return levels ? Number(levels - 1) : std::string("k"); };
    const size_t kind = Pick(levels ? 9 : 5);
    const size_t n = Size(kind == 0 ? 1000 : kind == 3 ? 300 : 40);
    switch (kind) {
      case 0: return "(" + inner() + Repeat(" + 1", n) + ")";
      case 1: return Repeat("(", n) + inner() + Repeat(")", n);
      case 2: return Repeat("abs(", n) + inner() + Repeat(")", n);
      case 3: return "CASE " + Join(n, " ", [](size_t i) { return "WHEN k = " + std::to_string(i) + " THEN 1"; }) + " ELSE " + inner() + " END";
      case 4: return "coalesce(" + Repeat("k, ", n) + inner() + ")";
      case 5: return "CASE WHEN " + Logic(levels - 1) + " THEN " + inner() + " ELSE 0 END";
      case 6: return "(SELECT max(k) FROM (" + Query(levels - 1) + ") q)";
      case 7: return "(" + inner() + ")" + Repeat("::INTEGER::BIGINT", n);
      default: return "(" + inner() + " - " + inner() + ")";
    }
  }

  std::string Logic(size_t levels) {
    const auto inner = [&] { return levels ? Logic(levels - 1) : std::string("k = 1"); };
    switch (Pick(levels ? 8 : 4)) {
      case 0: return "(" + inner() + Repeat(" OR FALSE", Size()) + ")";
      case 1: return "(" + Repeat("TRUE AND ", Size()) + inner() + ")";
      case 2: { const size_t n = Size(60); return Repeat("(" + Repeat("FALSE OR ", 33) + Repeat("TRUE AND ", 33), n) + inner() + Repeat(")", n); }
      case 3: return Repeat("NOT ", Size(100)) + "(" + inner() + ")";
      case 4: return Number(levels - 1) + " > 0";
      case 5: return "EXISTS (" + Query(levels - 1) + ")";
      case 6: return "k IN (" + Query(levels - 1) + ")";
      default: return "k IN (" + Repeat("k + 1, ", Size(200)) + Number(levels - 1) + ")";
    }
  }

  std::mt19937 random_;
  size_t largest_;
};

// A sanitizer takes ten times as long, and sees at each size what it sees at the others. So it gets a few, up to both
// sides of the limit of 128 levels in the parser. So does a build without optimization. The parser refuses some
// forms at 128 already, and these use most of the stack at 120.
constexpr size_t kAllSizes[] = {1, 5, 12, 20, 25, 30, 40, 60, 90, 120, 128, 129, 200, 300, 450, 700, 990, 1001, 1500};
constexpr size_t kFewSizes[] = {1, 12, 40, 120, 128, 129};
constexpr std::span<const size_t> kSizes = kLargeFrames ? std::span<const size_t>(kFewSizes) : kAllSizes;

// Whether an error is the one that a deep statement gets.
bool IsDepthError(std::string_view text) {
  for (const auto* part : {"depth", "deep", "expression that is too large"})
    if (text.find(part) != text.npos) return true;
  return false;
}

// Runs every form at every size with an error at the innermost level. All that matters is that `run` returns.
void RunFailing(const char* api, const std::function<std::string(const std::string&)>& run) {
  const auto all = [&](const std::vector<Form>& forms, const std::function<std::string(const std::string&)>& change) {
    for (const auto& form : forms) {
      std::fprintf(stderr, "%s, failing %s:", api, form.name);
      size_t failed = 0;
      for (size_t size : kSizes) {
        if (size > form.most) break;
        std::fprintf(stderr, " %zu", size);
        std::fflush(stderr);
        failed += !run(change(form.sql(size))).empty();
      }
      std::fprintf(stderr, ", %zu failed\n", failed);
    }
  };
  all(FailingForms(), [](const std::string& sql) { return sql; });
  all(Forms(), WithUnknownColumn);
  // Here the first part is complete, and is destroyed after the second one has failed.
  all({{"simple case, else", [](size_t n) { return "SELECT CASE k WHEN 1 THEN " + Repeat("CASE k WHEN 1 THEN ", n) + "k" + Repeat(" ELSE k END", n) + " ELSE nope END FROM t"; }, 0},
       {"concat_ws, last", [](size_t n) { return "SELECT concat_ws(',', " + Repeat("concat_ws(',', ", n) + "k" + Repeat(", k)", n) + ", nope) FROM t"; }, 0},
       {"in, last", [](size_t n) { return "SELECT true IN (" + Repeat("(true IN (", n) + "k = 1" + Repeat(", k = 2))", n) + ", nope) FROM t"; }, 0}},
      [](const std::string& sql) { return sql; });
}

// Runs every form at every size through `run`, which returns the error or an empty string.
void RunForms(const char* api, const std::vector<Form>& forms, const std::function<std::string(const std::string&)>& run, std::span<const size_t> sizes = kSizes) {
  for (const auto& form : forms) {
    std::fprintf(stderr, "%s, %s\n", api, form.name);
    for (size_t size : sizes) {
      if (size > form.most) break;
      const auto error = run(form.sql(size));
      if (!error.empty() && !IsDepthError(error)) {
        std::fprintf(stderr, "%s, %s, size %zu: %s\n", api, form.name, size, error.c_str());
        CHECK(false);
      }
    }
    if (kLargeFrames) continue;  // How deep a statement can go depends on the size of the frames.
    if (const auto error = run(form.sql(form.works)); !error.empty()) {
      std::fprintf(stderr, "%s, %s must run at size %zu: %s\n", api, form.name, form.works, error.c_str());
      CHECK(false);
    }
  }
}

void RunMixed(const char* api, const std::function<std::string(const std::string&)>& run) {
  constexpr uint32_t kStatements = kLargeFrames ? 30 : 500;
  size_t ran = 0;
  for (uint32_t seed = 0; seed < kStatements; ++seed) {
    const auto sql = Mixed(seed).Statement();
    std::fprintf(stderr, "%s, seed %u (%zu bytes)\n", api, seed, sql.size());
    const auto error = run(sql);
    ran += error.empty();
    if (!error.empty() && !IsDepthError(error)) {
      std::fprintf(stderr, "%s, seed %u: %s\n%.2000s\n", api, seed, error.c_str(), sql.c_str());
      CHECK(false);
    }
  }
  CHECK(ran > kStatements / 5);
}

void SessionTest() {
  const auto runtime = Runtime::Make({.cpu_threads = 2});
  Session session(runtime);
  (void)session.Execute("CREATE TABLE t (k BIGINT); INSERT INTO t VALUES (1), (2), (3)");
  // With a host function in the session, the planner looks for calls in every statement.
  struct Same final : FunctionEvaluator {
    Batch Evaluate(const Batch& arguments) override { return arguments; }
    void RequestCancel() noexcept override {}
  };
  session.RegisterFunction("same", {{Type::Int64}, Type::Int64, [](const CallRequest&) { return std::make_shared<Same>(); }});
  const auto run = [&](const std::string& sql) -> std::string {
    try {
      const Query query = session.Sql(sql);
      (void)query.Explain();
      (void)query.Collect();
      return {};
    } catch (const EngineError& e) {
      CHECK(e.code() == ErrorCode::Invalid);
      return e.what();
    }
  };
  RunForms("session", Forms(), run);
  // Far more levels than any stack has room for. The first type is not even complete.
  const auto levels = Repeat("STRUCT(a ", 20'000);
  for (const auto& sql : {"SELECT NULL::" + levels, "SELECT NULL::" + levels + "INTEGER" + Repeat(")", 20'000)}) CHECK(IsDepthError(run(sql)));
  RunForms("session", HostForms(), run);
  RunFailing("session", [&](const std::string& sql) -> std::string {
    try { (void)session.Sql(sql); } catch (const EngineError& e) { return e.what(); }
    return {};
  });
  RunMixed("session", run);
}

// What the parser counts as depth does not depend on the stack, so this has a large one.
void CountedDepthTest() {
  Session session(Runtime::Make({.cpu_threads = 1}));
  const auto run = [&](const std::string& sql) -> std::string {
    try { (void)session.Sql(sql).Collect(); } catch (const EngineError& e) { return e.what(); }
    return {};
  };
  // Parentheses do not hide a chain, and a long OR is no depth at all.
  CHECK(IsDepthError(run("SELECT " + Repeat("NOT ", 129) + "TRUE")) && IsDepthError(run("SELECT 1" + Repeat(" + 1", 1001))));
  std::string sums = "1", ors = "FALSE", distinct = "TRUE", cases = "1";
  for (int i = 0; i < 5; ++i) {
    sums = "(" + sums + Repeat(" + 1", 300) + ")";
    ors = "(" + ors + Repeat(" OR FALSE", 300) + ")";
  }
  CHECK(IsDepthError(run("SELECT " + sums)));
  // Forms that are written twice when they are planned. Planning them again at each level would never end here.
  for (int i = 0; i < 24; ++i) {
    distinct = "(" + distinct + " IS DISTINCT FROM FALSE)";
    cases = "CASE " + cases + " WHEN 0 THEN 2 WHEN 1 THEN 1 ELSE 3 END";
  }
  CHECK(run("SELECT CAST(CASE WHEN NOT " + ors + " AND (" + ors + " OR TRUE) AND " + distinct + " AND " + cases +
            " = 1 THEN '1' ELSE 'wrong' END AS INTEGER)").empty());
}

// The conditions of WHERE go down through a chain of LATERAL by a second recursion, on top of the first. A small stack
// ends the first one before the second can overflow, so this takes a larger one. The second one comes closest to its
// end in the longest chain that the first one gets through, which is found by halving.
void LateralChainTest() {
  Session session(Runtime::Make({.cpu_threads = 1}));
  (void)session.Execute("CREATE TABLE t (k BIGINT)");
  const auto plans = [&](size_t size) {
    std::fprintf(stderr, "session, chain of %zu LATERAL\n", size);
    std::string sql = "SELECT t.k FROM t";
    for (size_t i = 0; i < size; ++i) sql += ", LATERAL (SELECT 1 AS x) a" + std::to_string(i);
    try {
      (void)session.Sql(sql + " WHERE t.k > 0");
      return true;
    } catch (const EngineError& e) {
      CHECK(IsDepthError(e.what()));
      return false;
    }
  };
  size_t planned = 20, refused = 700;
  CHECK(plans(planned) && !plans(refused));
  while (refused - planned > 1) {
    const size_t size = (planned + refused) / 2;
    (plans(size) ? planned : refused) = size;
  }
}

// A program can put selects on top of each other in a loop. The question what a chain of casts can
// be must not take stack for each of them.
void CastChainTest() {
  const auto runtime = Runtime::Make({.cpu_threads = 1});
  Session session(runtime);
  (void)session.Execute("CREATE TABLE t (k BIGINT)");
  auto query = session.Sql("SELECT k FROM t");
  for (int i = 0; i < 20'000; ++i) query = query.Select({Col("k").Cast(i % 2 ? Type::Int64 : Type::Int32).Alias("k")});
  std::string error;
  try { (void)query.Select({Col("k").Modulo(Col("k").Add(Col("k"))).Alias("k")}); }
  catch (const EngineError& e) { error = e.what(); }
  CHECK(error.empty() || IsDepthError(error));
}

// A program can nest expressions in a loop as well. Selecting such a one is an error, and freeing it takes no stack.
void NestedExpressionTest() {
  const auto runtime = Runtime::Make({.cpu_threads = 1});
  Session session(runtime);
  const auto query = session.Sql("SELECT 1 AS k");
  const std::function<Expr(Expr)> steps[]{
      [](Expr e) { return StructPack({{"a", std::move(e)}}); },
      [](Expr e) { return StructPack({{"a", Col("k")}, {"b", std::move(e)}}).StructField("b"); },
      [](Expr e) { return Coalesce({std::move(e), Col("k")}); },
      [](Expr e) { return IfElse(Col("k").IsNull(), Col("k"), std::move(e)); },
  };
  for (const auto& step : steps) {
    auto nested = Col("k");
    for (int i = 0; i < 100'000; ++i) nested = step(std::move(nested));
    std::string error;
    try { (void)query.Select({nested.Alias("x")}); }
    catch (const EngineError& e) { error = e.what(); }
    CHECK(IsDepthError(error));
  }
}

// A program can join the queries of statements in a loop. A statement that reads the result by a name tells it to the text of
// each of them, before anything looks at the stack. That took few bytes for each step, so there are many.
void LongUnionTest() {
  Session session(Runtime::Make({.cpu_threads = 1}));
  auto query = session.Sql("SELECT 1 AS x");
  const auto other = session.Sql("SELECT 2 AS x");
  for (int i = 0; i < 300'000; ++i) query = query.UnionAll(other);
  std::string error;
  try { (void)session.Sql("SELECT count(*) AS n FROM many", {}, {{"many", query}}); }
  catch (const EngineError& e) { error = e.what(); }
  CHECK(error.empty() || IsDepthError(error));
}

// Once a query has read a file of the application, each query looks through its plan for more of them. Steps that become
// one, such as these, can be there in any number.
void LongChainTest() {
  detail::host_files_seen = true;
  Session session(Runtime::Make({1, 1, 512 << 20}), 256 << 20);
  auto query = session.Sql("SELECT 1 AS x");
  for (int i = 0; i < 20'000; ++i) query = query.Select({Col("x")});
  CHECK(query.Collect().num_rows() == 1);
  detail::host_files_seen = false;
}

// Programs in Sancho have a parser and a checker of their own.
void SanchoTest(std::span<const size_t> sizes = kSizes) {
  Session session(Runtime::Make({.cpu_threads = 1}));
  (void)session.Execute("CREATE TABLE t AS SELECT 'a' AS s, TIMESTAMPTZ '2026-01-05 14:30:00+00' AS ts, 1.0::DOUBLE AS x");
  (void)session.Execute("CREATE TABLE c AS SELECT 'a' AS s, 'a' AS x");
  const auto run = [&](const std::string& program) -> std::string {
    try { (void)session.Sancho(program).Collect(); }
    catch (const EngineError& e) { return e.what(); }
    return {};
  };
  const std::string input = "input t\n  series s : text\n  time ts : instant\n  x : float\n\n";
  const auto row = [&](const std::string& value) { return input + "table r: each row of t\n  y = " + value + "\n"; };
  const auto last = [&](const std::string& value) { return row("last(" + value + ").x"); };
  // f0 has the body `first`, and each other function uses the one before it.
  const auto functions = [&](size_t n, const std::string& first, const std::string& more) {
    return Join(n, "", [&](size_t i) { return "function f" + std::to_string(i) + "(a) = " + (i ? "f" + std::to_string(i - 1) + "(a)" + more : first) + "\n"; }) +
           row("f" + std::to_string(n - 1) + "(x)");
  };
  // The same with values that a table defines, and measures of its rows.
  const auto defined = [&](size_t n, const std::string& word, const std::string& first, const std::string& more, const std::string& use) {
    return input.substr(0, input.size() - 1) +
           Join(n, "", [&](size_t i) { return "  " + word + " d" + std::to_string(i) + " = " + (i ? "d" + std::to_string(i - 1) + more : first) + "\n"; }) + "\n" + use + std::to_string(n - 1) + "\n";
  };
  RunForms("sancho", {
      {"sum", [&](size_t n) { return row("x" + Repeat(" + x", n)); }, 150},
      {"sum of whole numbers", [&](size_t n) { return row("x" + Repeat(" * 1", n)); }, 150},
      {"brackets", [&](size_t n) { return row(Repeat("(", n) + "x" + Repeat(")", n)); }, 60},
      {"sums in brackets", [&](size_t n) { return row(Repeat("x - (", n) + "x" + Repeat(")", n)); }, 60},
      {"minus signs", [&](size_t n) { return row(Repeat("- ", n) + "x"); }, 60},
      {"calls", [&](size_t n) { return row(Repeat("float(", n) + "x" + Repeat(")", n)); }, 60},
      {"calls of two values", [&](size_t n) { return row(Repeat("greatest(", n) + "x" + Repeat(", x)", n)); }, 60},
      {"calls in the second value", [&](size_t n) { return row(Repeat("least(x, ", n) + "x" + Repeat(")", n)); }, 60},
      {"texts in texts", [&](size_t n) { return row(Repeat("concat(text(", n) + "x" + Repeat("), s)", n)); }, 20, 200},
      {"weeks of weeks", [&](size_t n) { return row(Repeat("floor(", n) + "date(ts, \"UTC\")" + Repeat(", 1 week)", n)); }, 60},
      {"lookups before weeks of weeks", [&](size_t n) { return last("t of s before midnight(" + Repeat("floor(", n) + "date(ts, \"UTC\")" + Repeat(", 1 week)", n) + ", \"UTC\")"); }, 60},
      {"powers", [&](size_t n) { return row(Repeat("(", n) + "x" + Repeat(" ^ 2)", n)); }, 60},
      {"conditions", [&](size_t n) { return row("1 if x > 0" + Repeat(" and x > 1 or x > 2", n / 2) + " else 2"); }, 100},
      {"conditions in brackets", [&](size_t n) { return row(Repeat("(x > 0) == (", n) + "x > 1" + Repeat(")", n)); }, 40},
      {"negations", [&](size_t n) { return row(Repeat("not ", n) + "x > 1"); }, 60},
      {"choices", [&](size_t n) { return row(Repeat("1 if x > 2 else ", n) + "2"); }, 40},
      {"functions that build on one another", [&](size_t n) { return functions(n, "a + 1", " + 1"); }, 60},
      {"functions that pass on a value", [&](size_t n) { return functions(n, "a + 1", ""); }, 5000},
      {"definitions that build on one another", [&](size_t n) { return defined(n, "define", "x + 1", " + 1", "table r: each row of t\n  y = d"); }, 60},
      {"definitions that pass on a value", [&](size_t n) { return defined(n, "define", "x + 1", "", "table r: each row of t\n  y = d"); }, 5000},
      {"measures that build on one another", [&](size_t n) { return defined(n, "measure", "sum(x)", " + 1", "table r: each group of t by s\n  y = d"); }, 60},
      {"measures with more and more conditions", [&](size_t n) { return defined(n, "measure", "sum(x)", "(where x > 0)", "table r: each row of t\n  let near = t of s through ts\n  y = near.d"); }, 60, 200},
      {"tables that are made from one another", [&](size_t n) { return input + "table f(T): each row of T\n  keep all\n\n" + Join(n, "", [](size_t i) { return "table t" + std::to_string(i) + " = f(t" + (i ? std::to_string(i - 1) : "") + ")\n"; }); }, 700},
      {"a deep value for a parameter", [&](size_t n) { return input + "table f(T, v): each row of T\n  y = v\n\ntable r = f(t, " + Repeat("- ", n) + "x)\n"; }, 60},
      {"a deep value in a table with parameters", [&](size_t n) { return input + "table f(T, v): each row of T\n  y = " + Repeat("(", n) + "v" + Repeat(" ^ 2)", n) + "\n\ntable r = f(t, x)\n"; }, 60},
      {"facts", [&](size_t n) { return input + "table r: each row of t where " + Join(n + 1, " and ", [](size_t i) { return "x / " + std::to_string(i) + " is present"; }) + "\n  y = x\n"; }, 100},
      {"values that read one another", [&](size_t n) { return row("x" + Join(n, "", [](size_t i) { return "\n  let a" + std::to_string(i) + " = " + (i ? "a" + std::to_string(i - 1) : "x") + " + x"; }) + "\n  z = a" + std::to_string(n - 1)); }, 300, 700},
      {"tables that read one another", [&](size_t n) { return input + Join(n, "", [](size_t i) { return "table t" + std::to_string(i) + ": each row of t" + (i ? std::to_string(i - 1) : "") + "\n  keep all\n"; }); }, 700},
      {"lookups", [&](size_t n) { return row("x" + Join(n, "", [](size_t i) { return "\n  a" + std::to_string(i) + " = last(t of s through ts).x"; })); }, 40, 200},
      {"lookups in lookups", [&](size_t n) { return last(Repeat("t of s through last(", n) + "t of s through ts" + Repeat(").ts", n)); }, 40, 200},
      {"lookups of the same time in lookups", [&](size_t n) { return last(Repeat("t of s at last(", n) + "t of s at ts" + Repeat(").ts", n)); }, 40, 200},
      {"windows in windows", [&](size_t n) { return row(Repeat("max(last up to 2 rows of ", n) + "x" + Repeat(")", n)); }, 40, 200},
      {"conditions of windows in one another", [&](size_t n) { return row(Repeat("count(history of this where 0 < ", n) + "x" + Repeat(")", n)); }, 40, 200},
      {"rows before rows", [&](size_t n) { return row(Repeat("prior(", n) + "x" + Repeat(")", n)); }, 40, 200},
      {"conditions about other rows", [&](size_t n) { return row("count(t as o through ts where o.s == s" + Repeat(" and o.x > 0", n) + ")"); }, 60},
      {"many other rows", [&](size_t n) { return row("0" + Join(n, "", [](size_t i) { return "\n  a" + std::to_string(i) + " = count(t as o through ts where o.s == s and o.x > " + std::to_string(i) + ")"; })); }, 40, 200},
      {"keys in keys", [&](size_t n) { return "input c\n  key s : text\n  x : text\n\ntable r: each row of c\n  y = " + Repeat("c[", n) + "s" + Repeat("].x", n) + "\n"; }, 40, 200},
      {"times that read one another", [&](size_t n) { return row("x" + Join(n, "", [](size_t i) { return "\n  let a" + std::to_string(i) + " = " + (i ? "a" + std::to_string(i - 1) : "ts") + " - 1 s"; }) + "\n  z = last(t of s through a" + std::to_string(n - 1) + ").x"); }, 300, 700},
  }, run, sizes);
  // Here a program is a number of files that use one another.
  RunForms("sancho", {{"files that use one another", [](size_t n) { return std::to_string(n); }, 100}}, [&](const std::string& number) -> std::string {
    const auto n = std::stoul(number);
    std::map<std::string, std::string> files;
    for (size_t i = 1; i <= n; ++i)
      files["f" + std::to_string(i)] = i < n ? "use a" + std::to_string(i + 1) + " from \"f" + std::to_string(i + 1) + "\"\nlet a" + std::to_string(i) + " = a" + std::to_string(i + 1) : "let a" + number + " = 1";
    try { (void)session.Sancho("use a1 from \"f1\"\n\n" + row("x * a1"), {}, {}, files).Collect(); }
    catch (const EngineError& e) { return e.what(); }
    return {};
  }, sizes);
  // These are refused at every size, and only a stack that is too small for them would end the program.
  const auto refused = [&](const char* name, const std::function<std::string(size_t)>& program) {
    std::fprintf(stderr, "sancho, refused %s\n", name);
    for (const size_t size : {2, 40, 128, 499, 500, 501, 999, 1000, 1001, 100'000}) CHECK(!run(program(size)).empty());
  };
  refused("rows of rows", [&](size_t n) { return last(Repeat("t of ", n) + "s through ts"); });
  refused("rows of rows in brackets", [&](size_t n) { return last(Repeat("t of (", n) + "s" + Repeat(")", n) + " through ts"); });
  refused("columns of columns", [&](size_t n) { return row("x" + Repeat(".x", n)); });
  refused("aggregates of aggregates", [&](size_t n) { return input + "table r: each group of t by s\n  y = " + Repeat("max(", n) + "x" + Repeat(")", n) + "\n"; });
  // The message says for each function where it is used.
  refused("a mistake below many functions", [&](size_t n) { return functions(n, "a + \"b\"", ""); });
  refused("sum of an unknown name", [&](size_t n) { return row("nope" + Repeat(" + x", n)); });
  refused("power of powers and an unknown name", [&](size_t n) { return row(Repeat("x ^ ", n) + "nope"); });
  refused("power of negative powers and an unknown name", [&](size_t n) { return row(Repeat("x ^ -", n) + "nope"); });
  refused("days after days of an unknown name", [&](size_t n) { return row("nope" + Repeat(" + 1 day", n)); });
  refused("midnights of an unknown name", [&](size_t n) { return row(Repeat("midnight(date(", n) + "nope" + Repeat(", \"UTC\"), \"UTC\")", n)); });
  refused("lookups before days that are too late", [&](size_t n) { return last("t of s before midnight(date(ts, \"UTC\")" + Repeat(" + 1 day", n) + ", \"UTC\")"); });
  // Each of them is a shallow definition of its own, and all together say where a month begins.
  refused("lookups before months that are too late", [&](size_t n) {
    return input + "table m: each group of t by s, month = floor(date(ts, \"UTC\"), 1 month)\n  x = sum(x)\n\ntable r: each row of t\n  let a0 = floor(date(ts, \"UTC\"), 1 month)" +
           Join(n, "", [](size_t i) { return "\n  let a" + std::to_string(i + 1) + " = a" + std::to_string(i) + " + 1 month"; }) + "\n  y = last(m of s before a" + std::to_string(n) + ").x\n";
  });
  for (const auto* open : {"(", "- ", "max(", "t of (", "t of ", "last(t of s through ", "not ", "1 if x > 2 else ", "1 if ", "x in (", "x otherwise ", "x < ", "prior(", "max(history of ", "count(where ", "sum(x within (", "t[", "exists(t as o where ", "x ^ ", "x ^ -", "greatest(x, ", "concat(s, ", "round(", "midnight(date("})
    refused(open, [&](size_t n) { return row(Repeat(open, n)); });
}

void AdbcTest() {
  AdbcDriver driver{};
  AdbcError error = ADBC_ERROR_INIT;
  AdbcDatabase db{};
  AdbcConnection connection{};
  CHECK(QuixoteAdbcDriverInit(ADBC_VERSION_1_1_0, &driver, &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseNew(&db, &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseSetOption(&db, "quixote.cpu_threads", "2", &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseInit(&db, &error) == ADBC_STATUS_OK);
  CHECK(driver.ConnectionNew(&connection, &error) == ADBC_STATUS_OK);
  CHECK(driver.ConnectionInit(&connection, &db, &error) == ADBC_STATUS_OK);
  const auto run = [&](const std::string& sql, bool prepare) -> std::string {
    AdbcStatement statement{};
    ArrowArrayStream stream{};
    ArrowSchema schema{};
    int64_t affected = 0;
    std::string message;
    const auto check = [&](AdbcStatusCode status) {
      if (status != ADBC_STATUS_OK) message = error.message ? error.message : "an error without a message";
      if (error.release) error.release(&error);
      error = ADBC_ERROR_INIT;
      return status == ADBC_STATUS_OK;
    };
    CHECK(check(driver.StatementNew(&connection, &statement, &error)));
    if (check(driver.StatementSetSqlQuery(&statement, sql.c_str(), &error)) &&
        (!prepare || (check(driver.StatementPrepare(&statement, &error)) &&
                      check(driver.StatementExecuteSchema(&statement, &schema, &error)))) &&
        check(driver.StatementExecuteQuery(&statement, &stream, &affected, &error)) && stream.release) {
      ArrowArray batch{};
      do {
        if (batch.release) batch.release(&batch);
        if (stream.get_next(&stream, &batch) != 0) message = stream.get_last_error(&stream);
      } while (message.empty() && batch.release);
    }
    if (stream.release) stream.release(&stream);
    if (schema.release) schema.release(&schema);
    CHECK(driver.StatementRelease(&statement, &error) == ADBC_STATUS_OK);
    return message;
  };
  CHECK(run("CREATE TABLE t (k BIGINT)", false).empty() && run("INSERT INTO t VALUES (1), (2), (3)", false).empty());
  RunForms("adbc", Forms(), [&](const std::string& sql) { return run(sql, true); });
  RunMixed("adbc", [&](const std::string& sql) { return run(sql, true); });
  RunFailing("adbc", [&](const std::string& sql) { return run(sql, true); });
  CHECK(driver.ConnectionRelease(&connection, &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseRelease(&db, &error) == ADBC_STATUS_OK);
  if (driver.release) CHECK(driver.release(&driver, &error) == ADBC_STATUS_OK);
}

struct Node {
  explicit Node(int& count) : alive(count) { ++alive; }
  ~Node() { --alive; }
  int& alive;
  detail::TreePtr<Node> left, right;
};

void ReleaseTest() {
  int alive = 0;
  {
    detail::TreePtr<Node> root = std::make_shared<Node>(alive);
    for (int i = 0; i < 300'000; ++i) {
      auto parent = std::make_shared<Node>(alive);
      parent->right = std::make_shared<Node>(alive);
      (i % 2 ? parent->left : parent->right->left) = std::move(root);
      root = std::move(parent);
    }
    const detail::TreePtr<Node> shared = root->right;
    CHECK(alive == 600'001);
    root.reset();
    CHECK(alive >= 1 && shared.use_count() == 1);
  }
  CHECK(alive == 0);
}

// Without memory for the list of nodes to free, a deep tree may leak but not crash.
void ReleaseWithoutMemoryTest() {
  // Keeps the nodes that leak reachable, so that a leak checker accepts them.
  static auto& nodes = *new std::vector<const Node*>;
  for (int depth : {10, 100'000}) {
    int alive = 0;
    detail::TreePtr<Node> root;
    for (int i = 0; i < depth; ++i) {
      auto parent = std::make_shared<Node>(alive);
      parent->left = std::move(root);
      nodes.push_back(parent.get());
      root = std::move(parent);
    }
    const int failures = FailedNewCount();
    FailNewAfter(0);
    root.reset();
    FailNewAfter(-1);
    CHECK(FailedNewCount() > failures);
    CHECK(depth == 10 ? alive == 0 : alive < depth);
  }
}

// An error can have to destroy a statement where the stack ends. On Windows it runs the
// destructors on top of the frame that threw.
void DestroyStatementTest() {
  const auto plus = Repeat(" + 1", 800);
  const std::string statements[] = {
      "SELECT k" + plus + " FROM t",
      "SELECT 1 WHERE " + Repeat("NOT ", 120) + "(1" + plus + " > 0)",
      // A sanitizer takes long to free these, so there only some of them are deep.
      Join(901, " UNION ALL ", [&](size_t i) { return "SELECT 1" + (kLargeFrames && i % 100 ? "" : plus); }),
      "SELECT sum(k" + plus + ") FILTER (WHERE k" + plus + " > 0) OVER (PARTITION BY k" + plus + " ORDER BY k" + plus + ") FROM t",
      "SELECT a.k FROM t a" + Join(900, "", [&](size_t i) { return " JOIN t b" + std::to_string(i) + (i % 100 ? " ON TRUE" : " ON 1" + plus + " > 0"); }),
      Repeat("SELECT k FROM (", 60) + "SELECT (SELECT 1" + plus + ") AS k" + Repeat(") q", 60),
      "WITH c AS (SELECT 1" + plus + ") SELECT * FROM (VALUES (1" + plus + ")) v ORDER BY 1" + plus,
  };
  for (const auto& text : statements) {
    auto parsed = std::make_unique<std::vector<sql::StatementAst>>(sql::ParseScript(text));
    auto copy = std::make_unique<std::vector<sql::StatementAst>>(*parsed);
    OnSmallStack([&] { parsed.reset(); copy.reset(); }, detail::kFrameScale * 64 * 1024);
  }
  // Without memory for the loop, a deep statement may leak but not crash, and another is freed.
  for (const size_t depth : {size_t{20}, size_t{900}}) {
    auto parsed = std::make_unique<std::vector<sql::StatementAst>>(sql::ParseScript("SELECT 1" + Repeat(" + 1", depth)));
    // Keeps what leaks reachable, so that a leak checker accepts it.
    static auto& kept = *new std::vector<const void*>;
    const auto& select = std::get<sql::SelectAst>(std::get<sql::QueryAst>(parsed->front().body).body);
    for (const auto* e = &select.items[0].expr; !e->args.empty(); e = &e->args[0]) kept.push_back(e->args.data());
    CHECK(kept.size() >= depth);
    const int failures = FailedNewCount();
    OnSmallStack([&] {
      const int before = FailedNewCount();
      FailNewAfter(0);
      parsed.reset();
      FailNewAfter(-1);
      CHECK((FailedNewCount() > before) == (depth > 32));
    }, detail::kFrameScale * 64 * 1024);
    CHECK(FailedNewCount() == failures);  // counted for each thread
  }
}

// The same for a program in Sancho, whose tree the parser and the checker hand on by moving it.
void DestroyProgramTest() {
  const auto plus = Repeat(" + 1", 900);
  sancho::Uses uses;
  auto parsed = std::make_unique<sancho::Program>(sancho::Parse(sancho::Gather(
      "let many = 1" + plus + "\n\ninput t\n  ts : instant\n  x : float\n  define a = x" + plus + "\n\n" +
      "table f(T, v = x" + plus + "): each row of T where x > 1" + Repeat(" and x > 1", 900) + "\n  y = " + Repeat("not ", 450) + "v > 1\n\n" +
      "table r = f(t, " + Repeat("(", 400) + "x" + Repeat(" ^ 2)", 400) + ")\n\n" +
      "table s: each row of t\n  y = max(history of x where x > 1" + Repeat(" or x > 2", 900) + ")\n  z = " + Repeat("1 if x > 2 else ", 450) + "2\n", {}), uses));
  OnSmallStack([&] { parsed.reset(); }, detail::kFrameScale * 32 * 1024);
}

void StackLeftTest() {
  // A system may round the size up or put its own data on the stack.
  const size_t left = detail::StackLeft();
  if (left > kSmallStack * 5 / 4 || left < kSmallStack / 2) std::fprintf(stderr, "%zu bytes of stack left\n", left);
  CHECK(left <= kSmallStack * 5 / 4 && left >= kSmallStack / 2);
  detail::CheckStack();
  bool thrown = false;
  try {
    detail::CheckStack(2 * kSmallStack / detail::kStackPerLevel);
  } catch (const EngineError& e) {
    thrown = e.code() == ErrorCode::Invalid && IsDepthError(e.what());
  }
  CHECK(thrown);
  CHECK(detail::DepthLimit(10) == 10 && detail::DepthLimit(1'000'000) < 1'000);
}

// Threads have stacks of different sizes, and a new one can lie where another one was. None may use the limit of the
// other. So many levels need twice the small stack.
void StackOfEachThreadTest() {
  const auto is_low = [] { return detail::StackIsLow(2 * kSmallStack / detail::kStackPerLevel); };
  CHECK(!is_low());
  OnSmallStack([&] {
    CHECK(is_low());
    OnSmallStack([&] { CHECK(!is_low()); }, 4 * kSmallStack);
    CHECK(is_low());
  });
  OnSmallStack([&] { CHECK(!is_low()); }, 4 * kSmallStack);
  OnSmallStack([&] { CHECK(is_low()); });
  CHECK(!is_low());
#ifndef _WIN32
  // A forked child goes on with the stack of the thread that made it, whether that has asked before or not.
  for (const bool asked : {false, true}) {
    OnSmallStack([&] {
      if (asked) CHECK(is_low());
      const auto child = fork();
      if (!child) _exit(is_low() && !detail::StackIsLow() ? 0 : 1);
      int status = 0;
      CHECK(child > 0 && waitpid(child, &status, 0) == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    });
  }
#endif
}
}  // namespace

// The tests of one API, or all of them.
int main(int argc, char** argv) {
  const std::string_view part = argc > 1 ? argv[1] : "";
  const auto runs = [&](std::string_view name) { return part.empty() || part == name; };
  CHECK(runs("session") || runs("sancho") || runs("adbc"));
  detail::RowsWorthFiltering() = 1;  // Else the pass leaves small tables alone.
  if (runs("session")) {
    OnSmallStack(StackLeftTest);
    OnSmallStack(StackOfEachThreadTest, 4 * kSmallStack);
    OnSmallStack(DestroyStatementTest, 4 * kSmallStack * 4);
    OnSmallStack(DestroyProgramTest, 16 * kSmallStack);
    OnSmallStack(ReleaseTest);
    OnSmallStack(ReleaseWithoutMemoryTest);
#ifdef __OPTIMIZE__
    OnSmallStack(SessionTest);
#else
    // The small stack is four times as large here, but the one of a user's thread is not.
    OnSmallStack(SessionTest, 512 * 1024);
#endif
    OnSmallStack(CountedDepthTest, 16 * kSmallStack);
    OnSmallStack(LateralChainTest, kLargeFrames ? kSmallStack : 2 * kSmallStack);
    OnSmallStack(CastChainTest);
    OnSmallStack(NestedExpressionTest);
    OnSmallStack(LongUnionTest);
    OnSmallStack(LongChainTest);
  }
  if (runs("sancho")) {
    OnSmallStack([] { SanchoTest(); });
    // A thread can get a larger stack than it has asked for. There the limits for depth and for work come first.
    constexpr size_t kBelowTheLimit[] = {990};
    if (!kLargeFrames) OnSmallStack([&] { SanchoTest(kBelowTheLimit); }, 4 * kSmallStack);
  }
  if (runs("adbc")) OnSmallStack(AdbcTest);
  return 0;
}
