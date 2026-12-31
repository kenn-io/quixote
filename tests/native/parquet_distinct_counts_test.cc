// SPDX-License-Identifier: MIT
// When count(DISTINCT x) with other aggregates beside it takes two groupings: only if the statistics of a file promise many keys.
// Nobody knows them for a table in memory. So the same rows go both ways, and have to give the same.
#include "parquet_answers.h"
#include "check.h"
#include "filter_pushdown.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"

using namespace quixote;
using namespace quixote::test;

namespace {
struct Folder {
  ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-distinct-counts");
};

// 300 rows. The keys `k` have one to nine rows each, in any order, and one key is NULL. Each has up to five different `x`, some
// of them in several rows, with other values beside them. `lot` is a key in order, and there is only one `one`.
const std::string kRows =
    "SELECT CASE WHEN r % 31 <> 4 THEN r * r % 97 END AS k, r // 3 AS lot, 1 AS one, CASE WHEN r % 7 > 0 THEN r * r % 5 + r // 200 END AS x, "
    "CASE WHEN r % 5 > 0 THEN r % 100 - 50 END::SMALLINT AS a, (r * 7000000 - 1000000000)::INTEGER AS i, r * 1000003 AS wide, "
    "(r % 90 - 30)::DECIMAL(9, 2) AS price, CASE WHEN r % 3 > 0 THEN 'text ' || (r % 11) END AS s, r::DOUBLE / 4 AS d, r % 2 = 0 AS b "
    "FROM (SELECT range AS r FROM range(300)) q";

class Tables {
 public:
  Tables(const Folder& folder, bool disk, const std::string& name = "rows", const std::string& sql = kRows)
      : session_(MakeTestRuntime({2, 1, 64 << 20, disk ? folder.path : std::filesystem::path()}), 32 << 20) {
    const auto rows = Make(sql);
    const auto path = (folder.path / (name + ".parquet")).string();
    if (!std::filesystem::exists(path)) WriteParquet(session_.FromTable(rows), path, {.row_group_rows = 30, .page_rows = 30});
    session_.RegisterQuery("file", ScanParquet(session_, path));
    session_.RegisterTable("memory", rows);
  }

  // Whether the rows of the file are grouped twice. They have to give what those in memory give, and more than one row.
  bool TwoSteps(const std::string& sql) {
    const auto from_file = Run(sql, "file"), from_memory = Run(sql, "memory");
    CHECK(from_file.schema().fields == from_memory.schema().fields);
    CHECK(Exact(from_file) == Exact(from_memory));
    CHECK(from_file.num_rows() > 0 && Groupings(from_memory) == 1);
    const bool two = Groupings(from_file) == 2;
    CHECK((session_.Sql(With(sql, "file")).Explain().find("group in two steps [") != std::string::npos) == two);
    return two;
  }

  // How many rows all groupings read together.
  uint64_t RowsGrouped(const std::string& sql) {
    const auto from_file = Run(sql, "file");
    CHECK(Exact(from_file) == Exact(Run(sql, "memory")));
    const auto profile = *from_file.profile();
    uint64_t rows = 0;
    for (const auto& step : profile.operators) if (step.name == "GroupBy") rows += step.rows_in;
    return rows;
  }

 private:
  Table Run(const std::string& sql, const std::string& table) { return session_.Sql(With(sql, table)).Collect({.profile = true}); }
  static int64_t Groupings(const Table& table) { return std::ranges::count(table.profile()->operators, "GroupBy", &OperatorProfile::name); }
  Session session_;
};

void ManyKeysTakeTwoSteps(const Folder& folder) {
  Tables tables(folder, true);
  const auto two_steps = [&](const std::string& values, const std::string& rest = "GROUP BY k") {
    return tables.TwoSteps("SELECT k, " + values + " FROM {} " + rest + " ORDER BY k");
  };
  CHECK(two_steps("count(DISTINCT x) AS xs, count(*) AS n"));
  CHECK(two_steps("sum(a) AS sa, avg(a) AS aa, count(DISTINCT x) AS xs, count(a) AS ca, count(x) AS cx, avg(i) AS ai, sum(i) AS si"));
  CHECK(two_steps("min(a) AS la, max(a) AS ha, min(s) AS ls, max(s) AS hs, min(price) AS lp, max(b) AS hb, sum(price) AS sp, count(DISTINCT s) AS ss"));
  CHECK(two_steps("sum(a) AS sa, count(DISTINCT k) AS ks, sum(a) AS again, count(DISTINCT k) + sum(a) AS both, max(k) AS hk"));
  CHECK(two_steps("count(DISTINCT a + 1) FILTER (WHERE x > 1) AS xs, sum(a) FILTER (WHERE x = 1) AS sa, count(*) FILTER (WHERE b) AS n"));
  CHECK(two_steps("count(DISTINCT [x, a]) AS xs, count(*) AS n") && two_steps("count(DISTINCT d) AS ds, count(d) AS n"));
  CHECK(two_steps("count(DISTINCT x) AS xs, sum(a) AS sa", "WHERE b GROUP BY k HAVING count(DISTINCT x) > 1 AND count(*) > 2"));
  CHECK(tables.TwoSteps("SELECT xs, n FROM (SELECT k, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY k) q ORDER BY n DESC, xs, k LIMIT 7"));
}

// No part of a sum may leave 64 bits, and one for an average has to be exact as a DOUBLE. That depends on the values, by their
// types and literals, and on the number of rows.
void SumsHaveToBeExact(const Folder& folder) {
  Tables tables(folder, true);
  const auto two_steps = [&](const std::string& sum, const std::string& join = "") {
    return tables.TwoSteps("SELECT k, count(DISTINCT x) AS xs, " + sum + " AS s FROM {}" + join + " GROUP BY k ORDER BY k");
  };
  // Whole numbers in a query are BIGINT, but these are small.
  CHECK(two_steps("sum(CASE WHEN a > 0 THEN 1 ELSE 0 END)") && two_steps("avg(CASE WHEN x = 1 THEN i ELSE -1 END)") && two_steps("sum(i * 1000)"));
  // 300 of them are less than 2^62 or 2^53, or more.
  CHECK(two_steps("sum(CASE WHEN b THEN 15000000000000000 ELSE a END)") && !two_steps("sum(CASE WHEN b THEN 16000000000000000 ELSE a END)"));
  CHECK(two_steps("avg(CASE WHEN b THEN 30000000000000 ELSE a END)") && !two_steps("avg(CASE WHEN b THEN 31000000000000 ELSE a END)"));
  CHECK(!two_steps("sum(wide)") && !two_steps("avg(wide)") && !two_steps("sum(CASE WHEN b THEN wide ELSE 0 END)"));
  // Three times this number is 2^53 + 1, which is not a DOUBLE, and with one less it fits.
  Tables three(folder, true, "three", "SELECT 1 AS k, range AS x FROM range(3)");
  const auto average = [&](const std::string& value) {
    return three.TwoSteps("SELECT k, count(DISTINCT x) AS xs, avg(CASE WHEN x >= 0 THEN " + value + " ELSE 0 END) AS v FROM {} GROUP BY k");
  };
  CHECK(!average("3002399751580331") && average("3002399751580330"));
  // Nobody knows how many rows a join or a list makes.
  for (const std::string more : {" JOIN (SELECT range % 2 AS one FROM range(4)) AS j USING (one)", ", unnest([a, i]) AS u(e)"})
    CHECK(two_steps("sum(a)", more) && two_steps("sum(CASE WHEN a > 0 THEN 1 ELSE 0 END)", more) && !two_steps("sum(i)", more) && !two_steps("avg(a)", more));
}

// A set is faster for few keys. The others could give something else in two steps, or nobody knows how many keys there are.
void AllElseTakesOne(const Folder& folder) {
  Tables tables(folder, true);
  for (const std::string sql : {"SELECT one, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY one",
                                "SELECT s, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY s ORDER BY s",
                                "SELECT k + 1 AS k1, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY k + 1 ORDER BY k1",
                                "SELECT k, one, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY k, one ORDER BY k",
                                "SELECT count(DISTINCT x) AS xs, count(*) AS n FROM {}",
                                "SELECT k, count(DISTINCT x) AS xs, count(DISTINCT a) AS different FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, bit_xor(a) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, sum(d) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, avg(d) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, avg(price) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, min(d) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, max([a])[1] AS v FROM {} GROUP BY k ORDER BY k"})
    CHECK(!tables.TwoSteps(sql));
  // The statistics can be wrong, and then the pairs of the first step take more memory than the sets.
  CHECK(!Tables(folder, false).TwoSteps("SELECT k, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY k ORDER BY k"));
}

// What the plan does with the grouping comes first: a count that nobody reads is not there, a condition above reaches the rows of
// the file, and a number that does not fit is no error in a row that this condition drops.
void ThePlanSeesOneGrouping(const Folder& folder) {
  Tables tables(folder, true);
  const auto groups = [](const std::string& values) { return "(SELECT lot, " + values + " FROM {} GROUP BY lot) AS q"; };
  CHECK(tables.RowsGrouped("SELECT lot, n FROM " + groups("count(DISTINCT x) AS xs, count(*) AS n") + " ORDER BY lot") == 300);
  CHECK(tables.TwoSteps("SELECT lot, xs FROM " + groups("count(DISTINCT x) AS xs, count(*) AS n") + " ORDER BY lot"));
  for (const std::string value : {"count(*)", "count(a)", "sum(price)", "sum(i)", "avg(i)", "max(s)"}) {
    const auto all = "SELECT * FROM " + groups("count(DISTINCT wide) AS xs, " + value + " AS v");
    // Three rows of the file have this key, and three groups come from the first step.
    CHECK(tables.RowsGrouped(all + " WHERE lot = 20") == 6);
    CHECK(tables.RowsGrouped("SELECT * FROM (" + all + " UNION ALL " + all + ") AS u WHERE lot = 20") <= 12);
  }
  for (const std::string values : {"count(DISTINCT x + 9223372036854775807) AS xs, sum(price) AS v", "count(DISTINCT x) AS xs, max(x + 9223372036854775807) AS v"})
    CHECK(tables.RowsGrouped("SELECT * FROM " + groups(values) + " WHERE lot = 200") == 0);
}
}  // namespace

int main() try {
  detail::RowsWorthFiltering() = 1;
  const Folder folder;
  ManyKeysTakeTwoSteps(folder);
  SumsHaveToBeExact(folder);
  AllElseTakesOne(folder);
  ThePlanSeesOneGrouping(folder);
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
