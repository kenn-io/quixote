// SPDX-License-Identifier: MIT
// When count(DISTINCT x) with other aggregates beside it takes two groupings: only if the statistics of a file promise many keys.
// Nobody knows them for a table in memory. So the same rows go both ways, and have to give the same.
#include "array_fixture.h"
#include "parquet_answers.h"
#include "check.h"
#include "filter_pushdown.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "radix_group.h"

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
  Tables(const Folder& folder, bool disk, const std::string& name = "rows", const std::string& sql = kRows, size_t threads = 2)
      : session_(MakeTestRuntime({threads, 1, 64 << 20, disk ? folder.path : std::filesystem::path()}), 32 << 20) {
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

  // How many rows the first of two groupings gives.
  uint64_t PairsForLimit(const std::string& sql) {
    const auto profile = *session_.Sql(sql).Collect({.profile = true}).profile();
    std::vector<uint64_t> rows;
    for (const auto& step : profile.operators) if (step.name == "GroupBy") rows.push_back(step.rows_out);
    CHECK(rows.size() == 2);
    return *std::ranges::max_element(rows);
  }

  // What the query says if it fails, and where. The lines after the first one quote it.
  std::string Error(const std::string& sql, const std::string& table) {
    try { Run(sql, table); } catch (const EngineError& error) { return std::string(error.what()).substr(0, std::string_view(error.what()).find('\n')); }
    return {};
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

// The parts of a sum are exact however large they are, and an average is rounded once. So the types and the number of rows do not matter.
void SumsAreExact(const Folder& folder) {
  Tables tables(folder, true);
  const auto two_steps = [&](const std::string& sum, const std::string& join = "") {
    return tables.TwoSteps("SELECT k, count(DISTINCT x) AS xs, " + sum + " AS s FROM {}" + join + " GROUP BY k ORDER BY k");
  };
  for (const std::string sum : {"sum(CASE WHEN a > 0 THEN 1 ELSE 0 END)", "avg(CASE WHEN x = 1 THEN i ELSE -1 END)", "sum(i * 1000)", "sum(wide)", "avg(wide)", "avg(price)",
                                "sum(CASE WHEN b THEN 15000000000000000 ELSE a END)", "sum(CASE WHEN b THEN 16000000000000000 ELSE a END)", "sum(wide) FILTER (WHERE b)", "avg(wide) FILTER (WHERE x = 1)"})
    CHECK(two_steps(sum));
  // Nobody knows how many rows a join or a list makes.
  for (const std::string more : {" JOIN (SELECT range % 2 AS one FROM range(4)) AS j USING (one)", ", unnest([a, i]) AS u(e)"})
    for (const std::string sum : {"sum(a)", "sum(CASE WHEN a > 0 THEN 1 ELSE 0 END)", "sum(i)", "avg(a)", "avg(wide)"}) CHECK(two_steps(sum, more));
}

// Sums whose parts leave 64 bits in both directions, with a total that fits or does not, and averages between two numbers.
void LargeNumbersAddUp(const Folder& folder) {
  // A key has eight rows, two for each x. Both have the same sign, so their sum leaves 64 bits, and the other parts bring it back.
  const std::string rows = "SELECT r // 8 AS k, r % 4 AS x, CASE WHEN r // 8 % 11 <> 5 THEN (CASE WHEN r % 4 < 2 THEN 1 ELSE -1 END) * (9223372036854775807 - r * r % 5) END AS v, "
                           "(18446744073709551615 - r * r % 1000)::UBIGINT AS u, 4503599627370496 + r * r % 3 AS near, CASE WHEN r // 8 % 3 = 0 THEN r END AS some, "
                           "((r * 7919 % 100003) || '.125')::DECIMAL(18, 3) AS d FROM (SELECT range AS r FROM range(2400)) AS q";
  struct Partitions {  // From how many groups on the rows are divided first, which has loops of its own.
    explicit Partitions(size_t groups) { detail::PartitionedGroupingActivationGroups() = groups; }
    ~Partitions() { detail::PartitionedGroupingActivationGroups() = 0; }
  };
  for (const auto [threads, groups] : {std::pair<size_t, size_t>{1, 0}, {4, 0}, {4, 1}}) {
    const Partitions partitions(groups);
    Tables tables(folder, true, "large", rows, threads);
    const auto two_steps = [&](const std::string& values, const std::string& rest = "GROUP BY k") {
      return tables.TwoSteps("SELECT k, count(DISTINCT x) AS xs, " + values + " FROM {} " + rest + " ORDER BY k");
    };
    CHECK(two_steps("sum(v) AS sv, avg(v) AS av, count(v) AS cv, avg(u) AS au, avg(near) AS an, sum(near) AS sn"));
    CHECK(two_steps("sum(some) AS ss, avg(some) AS sa, sum(v) FILTER (WHERE x IN (0, 2)) AS f, avg(u) FILTER (WHERE v > 0) AS g, avg(d) AS ad, sum(d) AS sd"));
    CHECK(two_steps("sum(v) AS sv", "GROUP BY k HAVING sum(v) > 0 AND avg(v) < 1e18"));
    CHECK(tables.TwoSteps("SELECT k, count(DISTINCT x) AS xs, sum(v) AS sv, avg(u) AS au FROM {} GROUP BY k ORDER BY sv DESC, k LIMIT 9"));
    CHECK(tables.TwoSteps("SELECT k, count(DISTINCT x) AS xs, avg(v) AS av FROM {} GROUP BY k ORDER BY av, k LIMIT 9"));
    // A LIMIT needs only a few groups, so the first step can drop the rows of the others.
    for (const std::string values : {"count(*)", "sum(near)", "avg(near)", "avg(v)", "avg(u)", "avg(d)", "sum(some)", "avg(some)"}) CHECK(tables.PairsForLimit("SELECT k, count(DISTINCT x) AS xs, " + values + " AS s FROM file GROUP BY k LIMIT 2") < 20);
    // Only the whole sum has to fit, and the error is that of one step, also if a condition drops the group.
    for (const std::string sum : {"sum(u)", "sum(abs(v))", "sum(-abs(v))", "sum(CASE WHEN k = 7 THEN abs(v) END)"})
      for (const std::string rest : {"", " HAVING count(*) < 0", " ORDER BY k LIMIT 2"}) {
        const auto sql = "SELECT k, count(DISTINCT x) AS xs, avg(v) AS av, " + sum + " AS s FROM {} GROUP BY k" + rest;
        const auto from_file = tables.Error(sql, "file"), from_memory = tables.Error(sql, "memory");
        if (from_file != from_memory || from_file.find("a sum of integers does not fit into 64 bits") == std::string::npos)
          throw std::runtime_error(sql + "\n" + from_file + "\n" + from_memory);
      }
  }
}

// A set is faster for few keys. The others could give something else in two steps, or nobody knows how many keys there are.
void AllElseTakesOne(const Folder& folder) {
  Tables tables(folder, true);
  for (const std::string sql : {"SELECT one, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY one",
                                "SELECT s, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY s ORDER BY s",
                                "SELECT k + 1 AS k1, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY k + 1 ORDER BY k1",
                                "SELECT k, one, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY k, one ORDER BY k",
                                "SELECT count(DISTINCT x) AS xs, count(*) AS n FROM {}",
                                "SELECT k, count(DISTINCT x) AS xs, count(DISTINCT a) AS different, sum(d) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, bit_xor(a) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, sum(d) AS v FROM {} GROUP BY k ORDER BY k",
                                "SELECT k, count(DISTINCT x) AS xs, avg(d) AS v FROM {} GROUP BY k ORDER BY k",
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

// Each part of a file has its own dictionary, with other texts for the same numbers. A thread looks at a text once for each
// dictionary, and no text may be missing or count twice. Every text comes five times in its part, next to some that are NULL.
void TextsOfSeveralDictionaries(const Folder& folder) {
  const auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 128 << 20);
  for (const auto& [parts, each] : {std::pair{6, 40}, {12, 1000}}) {
    const auto rows = std::to_string(6 * each), all = std::to_string(6 * each * parts), path = (folder.path / ("texts" + all + ".parquet")).string();
    WriteParquet(session.Sql("SELECT range AS r, CASE WHEN range % " + rows + " < " + std::to_string(5 * each) + " THEN 'part ' || (range // " + rows + ") || ', text ' || (range % " + std::to_string(each) +
                             ") END AS s FROM range(" + all + ")"), path, {.row_group_rows = static_cast<uint32_t>(6 * each), .page_rows = static_cast<uint32_t>(2 * each)});
    session.RegisterQuery("texts", ScanParquet(session, path));
    const auto count = [&](const std::string& sql) { return Values(session.Sql(sql).Collect()); };
    CHECK(count("SELECT count(DISTINCT s) AS n FROM texts") == std::vector{Cell(parts * each)});
    // Of each part the first texts are left, and one row of them.
    CHECK(count("SELECT count(DISTINCT s) AS n FROM texts WHERE r % " + rows + " < " + std::to_string(each / 2)) == std::vector{Cell(parts * each / 2)});
    CHECK(count("SELECT count(DISTINCT s) AS n FROM texts WHERE r % 2 = 1") == std::vector{Cell(parts * each / 2)});
    CHECK(count("SELECT count(DISTINCT s) AS n FROM texts WHERE r % " + rows + " >= " + std::to_string(5 * each)) == std::vector{Cell(0)});
    CHECK(count("SELECT count(DISTINCT s) AS n, min(s) AS least, count(*) AS rows FROM texts") == std::vector{Cell(parts * each)});
  }
}
}  // namespace

int main() try {
  detail::RowsWorthFiltering() = 1;
  const Folder folder;
  ManyKeysTakeTwoSteps(folder);
  SumsAreExact(folder);
  LargeNumbersAddUp(folder);
  AllElseTakesOne(folder);
  ThePlanSeesOneGrouping(folder);
  TextsOfSeveralDictionaries(folder);
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
