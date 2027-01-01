// SPDX-License-Identifier: MIT
// The states of aggregates have to come back from disk. With too little memory a query may fail, so a test that allows this
// does not notice if a state never comes back. Here each query has enough, writes to disk, and gives the right rows.
#include <algorithm>
#include <filesystem>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "batch.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
constexpr int64_t kGroups = 6000;

struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-aggregate-spill");
};

// Each group g has three rows p. All first ones come before all second ones, so each run on disk has a part of many groups.
const std::string kRows = "(SELECT range % 6000 AS g, range // 6000 AS p FROM range(18000)) t";

// Runs `SELECT g, <values> FROM <rows> GROUP BY g`. Group g has to give the row `want(g)`.
void Check(const std::string& values, const std::string& rows, uint64_t limit, const std::function<std::string(int64_t)>& want) {
  const Directory directory;
  for (const size_t threads : {1, 3}) {
    const auto runtime = MakeTestRuntime({threads, 1, 64 << 20, directory.path});
    Session session(runtime, limit);
    const auto fail = [&](const std::string& what) { throw std::runtime_error(values + ", " + std::to_string(threads) + " threads: " + what); };
    std::vector<bool> seen(kGroups);
    auto stream = session.Sql("SELECT g, " + values + " FROM " + rows + " GROUP BY g").Stream();
    while (const auto batch = stream.Next())
      for (uint64_t row = 0; row < batch->num_rows(); ++row) {
        const auto got = detail::ShowRow(*batch, row);
        const auto g = std::stoll(got);
        if (g < 0 || g >= kGroups || seen[g]) fail("group " + std::to_string(g) + " is there twice or wrong");
        seen[g] = true;
        if (const auto right = std::to_string(g) + " | " + want(g); got != right) fail("a row is\n" + got + "\nand not\n" + right);
      }
    if (std::ranges::count(seen, true) != kGroups) fail("a group is missing");
    const auto stats = runtime->stats();
    if (!stats.total_spilled_bytes) fail("nothing went to disk");
    if (stats.spilled_bytes) fail("something stays on disk");
  }
}

// The numbers of a group come in two pairs that are far apart, so its variance is merged from parts that have one, too. An infinite number or a NaN
// leaves none.
void Spreads() {
  const std::string rows = "(SELECT g, CASE g % 6 WHEN 0 THEN g + [0, 2, 6, 8][n + 1] WHEN 1 THEN CASE n WHEN 0 THEN 'inf'::DOUBLE ELSE 1 END"
                           " WHEN 2 THEN CASE n WHEN 0 THEN 4 WHEN 3 THEN '-inf'::DOUBLE END WHEN 3 THEN CASE n WHEN 1 THEN 'nan'::DOUBLE ELSE 2 END"
                           " WHEN 4 THEN CASE n WHEN 0 THEN 'inf'::DOUBLE WHEN 3 THEN '-inf'::DOUBLE END ELSE CASE n WHEN 2 THEN 7 END END::DOUBLE AS x"
                           " FROM (SELECT range // 2 % 6000 AS g, range // 12000 * 2 + range % 2 AS n FROM range(24000)) t) r";
  std::string values;
  for (const std::string call : {"var_pop", "var_samp", "stddev_pop", "stddev_samp"})
    values += (values.empty() ? "" : ", ") + ("CASE WHEN isnan(" + call + "(x)) THEN 'none' ELSE CAST(round(" + call + "(x), 6) AS VARCHAR) END AS ") + call;
  Check(values, rows, 1 << 20, [](int64_t g) -> std::string {
    // Of four numbers with the distances -4, -2, 2 and 4 from their mean, and of a single one.
    if (g % 6 == 0) return "'10.0' | '13.333333' | '3.162278' | '3.651484'";
    if (g % 6 == 5) return "'0.0' | NULL | '0.0' | NULL";
    return "'none' | 'none' | 'none' | 'none'";
  });
}

// One row of each group has a value. It is the first, the second or the last one, so the state of the others is empty.
void AnyValues() {
  const struct { std::string sql; std::function<std::string(int64_t)> shown; } types[]{
      {"CAST(g % 100 AS TINYINT)", [](int64_t g) { return std::to_string(g % 100); }}, {"CAST(-g AS SMALLINT)", [](int64_t g) { return std::to_string(-g); }},
      {"CAST(g AS INTEGER)", [](int64_t g) { return std::to_string(g); }}, {"g * 1000000007", [](int64_t g) { return std::to_string(g * 1'000'000'007); }},
      {"CAST(g AS UTINYINT) FILTER (WHERE g < 200)", [](int64_t g) { return g < 200 ? std::to_string(static_cast<int8_t>(g)) : "NULL"; }},
      {"CAST(g AS FLOAT) = g", [](int64_t) { return "true"; }}, {"DATE '1970-01-01' + CAST(g AS INTEGER)", [](int64_t g) { return std::to_string(g); }},
      {"CAST(g AS DECIMAL(15, 2))", [](int64_t g) { return std::to_string(g * 100); }}, {"CAST(-1 - g AS DECIMAL(38, 0))", [](int64_t g) { return std::to_string(-1 - g); }},
      {"'é🌍 ' || g", [](int64_t g) { return "'é🌍 " + std::to_string(g) + "'"; }}, {"CAST('b' || g AS BLOB)", [](int64_t g) { return "'b" + std::to_string(g) + "'"; }},
      {"[g, NULL]", [](int64_t g) { return "[" + std::to_string(g) + ", NULL]"; }}, {"struct_pack(n := g, t := 't' || g)", [](int64_t g) { return "{" + std::to_string(g) + ", 't" + std::to_string(g) + "'}"; }}};
  std::string values;
  size_t number = 0;
  for (const auto& type : types) {
    const auto filter = type.sql.find(" FILTER");
    values += (number ? ", " : "") + ("any_value(CASE WHEN p = (g + " + std::to_string(number) + ") % 3 THEN " + type.sql.substr(0, filter) + " END)" +
              (filter == std::string::npos ? "" : type.sql.substr(filter)) + " AS v" + std::to_string(number));
    ++number;
  }
  Check(values, kRows, 4 << 20, [&](int64_t g) {
    std::string row;
    for (const auto& type : types) row += (row.empty() ? "" : " | ") + type.shown(g);
    return row;
  });
}

// The key of a row is (p + g) % 3, so the least one is in another part for each third of the groups.
void KeptValues() {
  Check("arg_min(g * 10 + p, (p + g) % 3) AS a, arg_max(CAST(g * 10 + p AS DECIMAL(38, 0)), (p + g) % 3) AS b, first('t' || p ORDER BY (p + g) % 3) AS c,"
        " count(DISTINCT p // 2) AS d, sum(CAST(g AS DECIMAL(38, 0))) AS e, avg(p) AS f, min('m' || p) AS m, bit_or(p) AS o", kRows, 2 << 20, [](int64_t g) {
    const auto least = (3 - g % 3) % 3, most = (5 - g % 3) % 3;
    return std::to_string(g * 10 + least) + " | " + std::to_string(g * 10 + most) + " | 't" + std::to_string(least) + "' | 2 | " + std::to_string(3 * g) +
           " | 4607182418800017408 | 'm0' | 3";  // The bits of 1.0.
  });
}
// 20 aggregates of 17 bytes make 340 bytes for each group, and its key a few more. If the groups of a file do not fit into
// a table, all of them are read, divided and written a second time.
void EachGroupIsWrittenOnce() {
  constexpr uint64_t groups = 20000;
  std::string values;
  for (int i = 0; i < 20; ++i) values += ", max(k + " + std::to_string(i) + ") AS m" + std::to_string(i);
  const Directory directory;
  for (const size_t threads : {1, 3}) {
    const auto runtime = MakeTestRuntime({threads, 1, 64 << 20, directory.path});
    Session session(runtime, 2 << 20);
    const auto rows = std::to_string(groups);
    auto stream = session.Sql("SELECT k" + values + " FROM (SELECT range * 7919 % " + rows + " AS k FROM range(" + rows + ")) t GROUP BY k").Stream();
    uint64_t seen = 0;
    while (const auto batch = stream.Next()) seen += batch->num_rows();
    if (seen != groups) throw std::runtime_error(std::to_string(seen) + " groups");
    const auto written = runtime->stats().total_spilled_bytes / groups;
    if (written < 340 || written > 400) throw std::runtime_error(std::to_string(written) + " bytes are written for each group");
  }
}
// A frame of groups is divided among the files, and each part of it has a header. If the table has just become larger, there can be room
// for the frame and not for all of its parts together. So a limit above one that works must not fail. One thread does the same each time.
void EveryLimitAboveOneThatWorksDoes() {
  const Directory directory;
  uint64_t first = 0;
  for (uint64_t limit = 18 << 10; limit <= 36 << 10; limit += 96) {
    const auto runtime = MakeTestRuntime({1, 1, 64 << 20, directory.path});
    Session maker(runtime, 1 << 20), session(runtime, limit);
    session.RegisterTable("t", maker.Sql("SELECT i // 14 AS k FROM range(8000) AS r(i)").Collect());
    uint64_t rows = 0;
    try {
      auto stream = session.Sql("SELECT k FROM t GROUP BY k").Stream();
      while (const auto batch = stream.Next()) rows += batch->num_rows();
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      if (first) throw std::runtime_error(std::to_string(limit) + " bytes are not enough, but " + std::to_string(first) + " were");
      continue;
    }
    if (rows != 572) throw std::runtime_error(std::to_string(rows) + " groups with " + std::to_string(limit) + " bytes");
    if (!first) first = limit;
  }
  // The smallest one is too little for anybody, so the ladder begins below.
  if (first <= 18 << 10) throw std::runtime_error("the smallest limit works, or none: " + std::to_string(first));
}

}  // namespace

int main() {
  try {
    RUN(Spreads());
    RUN(AnyValues());
    RUN(KeptValues());
    RUN(EachGroupIsWrittenOnce());
    RUN(EveryLimitAboveOneThatWorksDoes());
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
