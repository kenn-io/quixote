// SPDX-License-Identifier: MIT
// When count(DISTINCT x) with other aggregates beside it takes two groupings: only if the statistics of a file promise many keys.
// Nobody knows them for a table in memory. So the same rows go both ways, and have to give the same.
#include "parquet_answers.h"
#include "check.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"

using namespace quixote;
using namespace quixote::test;

namespace {
struct Folder {
  ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-distinct-counts");
};

// 30,000 rows. 10,000 keys `many`, or 3 keys `few`. Some of the others are NULL.
const std::string kRows =
    "SELECT range * 7 % 10000 AS many, range % 3 AS few, (range * 7 % 10000)::VARCHAR AS text, CASE WHEN range % 5 > 0 THEN range % 4 END AS x, "
    "CASE WHEN range % 7 > 0 THEN range % 100 END::SMALLINT AS a, range::BIGINT * 1000003 AS wide, range::DOUBLE / 4 AS d, "
    "(range % 90)::DECIMAL(9, 2) AS price, (range - 15000)::INTEGER AS i FROM range(30000)";

class Tables {
 public:
  Tables(const Folder& folder, bool disk) : session_(MakeTestRuntime({2, 1, 256 << 20, disk ? folder.path : std::filesystem::path()}), 64 << 20) {
    const auto rows = Make(kRows);
    const auto path = (folder.path / "rows.parquet").string();
    if (!std::filesystem::exists(path)) WriteParquet(session_.FromTable(rows), path, {.row_group_rows = 5000, .page_rows = 1000});
    session_.RegisterQuery("file", ScanParquet(session_, path));
    session_.RegisterTable("memory", rows);
  }

  // Whether the rows of the file are grouped twice. They have to give what those in memory give.
  bool TwoSteps(const std::string& sql) {
    const auto from_file = session_.Sql(With(sql, "file")).Collect({.profile = true}), from_memory = session_.Sql(With(sql, "memory")).Collect({.profile = true});
    CHECK(from_file.schema().fields == from_memory.schema().fields);
    CHECK(Exact(from_file) == Exact(from_memory));
    CHECK(Groupings(from_memory) == 1);
    return Groupings(from_file) == 2;
  }

 private:
  static int64_t Groupings(const Table& table) {
    const auto profile = *table.profile();
    return std::ranges::count(profile.operators, "GroupBy", &OperatorProfile::name);
  }
  Session session_;
};

void ManyKeysTakeTwoSteps(const Folder& folder) {
  Tables tables(folder, true);
  CHECK(tables.TwoSteps("SELECT many, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many ORDER BY many"));
  CHECK(tables.TwoSteps("SELECT many, avg(a) AS aa, count(DISTINCT x) AS xs, sum(i) AS si, count(a) AS ca, min(d) AS lo, max(price) AS hi, sum(price) AS sp, avg(i) AS ai "
                        "FROM {} GROUP BY many ORDER BY many"));
  CHECK(tables.TwoSteps("SELECT many, count(DISTINCT x + 1) FILTER (WHERE a > 3) AS xs, sum(a) FILTER (WHERE x = 1) AS sa FROM {} GROUP BY many ORDER BY many"));
  CHECK(tables.TwoSteps("SELECT many, count(DISTINCT text) AS xs, count(*) AS n FROM {} GROUP BY many ORDER BY many"));
  CHECK(tables.TwoSteps("SELECT many, count(DISTINCT x) AS xs, max(text) AS t FROM {} WHERE few < 2 GROUP BY many HAVING count(DISTINCT x) > 1 ORDER BY t DESC LIMIT 7"));
}

// No part of a sum may leave 64 bits. That depends on the values, by their types and literals, and on the rows of the file.
void SumsHaveToFit(const Folder& folder) {
  Tables tables(folder, true);
  const auto two_steps = [&](const std::string& sum, const std::string& join = "") {
    return tables.TwoSteps("SELECT many, count(DISTINCT x) AS xs, " + sum + " AS s FROM {}" + join + " GROUP BY many ORDER BY many");
  };
  // Whole numbers in a query are BIGINT, but these are small.
  CHECK(two_steps("sum(CASE WHEN a > 50 THEN 1 ELSE 0 END)") && two_steps("avg(CASE WHEN x = 1 THEN i ELSE -1 END)") && two_steps("sum(i * 1000)"));
  CHECK(two_steps("sum(CASE WHEN x = 2 THEN 100000000000000 ELSE 0 END)") && !two_steps("sum(CASE WHEN x = 2 THEN 200000000000000 ELSE 0 END)"));
  CHECK(!two_steps("sum(wide)") && !two_steps("avg(wide)") && !two_steps("sum(CASE WHEN a > 50 THEN wide ELSE 0 END)"));
  // Nobody knows how many rows a join makes.
  const std::string join = " JOIN (SELECT range % 3 AS third FROM range(6)) AS j ON few = third";
  CHECK(two_steps("sum(a)", join) && two_steps("sum(CASE WHEN a > 50 THEN 1 ELSE 0 END)", join) && !two_steps("sum(i)", join) && !two_steps("avg(i)", join));
}

// A set is faster for few keys. The others are not planned in two steps, or nobody knows how many keys there are.
void AllElseTakesOne(const Folder& folder) {
  Tables tables(folder, true);
  for (const std::string sql : {"SELECT few, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY few ORDER BY few",
                                "SELECT text, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY text ORDER BY text",
                                "SELECT many + 1 AS k, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many + 1 ORDER BY k",
                                "SELECT many, few, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many, few ORDER BY many, few",
                                "SELECT many, count(DISTINCT x) AS xs, count(DISTINCT a) AS different, count(*) AS n FROM {} GROUP BY many ORDER BY many",
                                // The order of the rows decides about the last digits.
                                "SELECT many, count(DISTINCT x) AS xs, sum(d) AS s FROM {} GROUP BY many ORDER BY many",
                                "SELECT many, count(DISTINCT x) AS xs, avg(d) AS s FROM {} GROUP BY many ORDER BY many",
                                "SELECT many, count(DISTINCT x) AS xs, bit_xor(a) AS b FROM {} GROUP BY many ORDER BY many",
                                "SELECT count(DISTINCT x) AS xs, count(*) AS n FROM {}"})
    CHECK(!tables.TwoSteps(sql));
  // The statistics can be wrong, and then the pairs of the first step take more memory than the sets.
  CHECK(!Tables(folder, false).TwoSteps("SELECT many, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many ORDER BY many"));
}

// If nobody reads the distinct count, nothing is computed for its argument, and there is one grouping again.
void AnUnreadCountCostsNothing(const Folder& folder) {
  Tables tables(folder, true);
  const std::string groups = " FROM (SELECT many, count(DISTINCT x + 9223372036854775807) AS xs, count(*) AS n, avg(a) AS aa FROM {} GROUP BY many) q ORDER BY many";
  CHECK(!tables.TwoSteps("SELECT many, n, aa" + groups) && !tables.TwoSteps("SELECT many" + groups));
  bool fails = false;
  try { tables.TwoSteps("SELECT many, xs" + groups); } catch (const EngineError&) { fails = true; }
  CHECK(fails);
}
}  // namespace

int main() try {
  const Folder folder;
  ManyKeysTakeTwoSteps(folder);
  SumsHaveToFit(folder);
  AllElseTakesOne(folder);
  AnUnreadCountCostsNothing(folder);
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
