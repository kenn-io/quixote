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
    "(range % 90)::DECIMAL(9, 2) AS price FROM range(30000)";

class Tables {
 public:
  Tables(const Folder& folder, bool disk, uint64_t limit = 64 << 20, size_t threads = 2)
      : session_(MakeTestRuntime({threads, 1, 256 << 20, disk ? folder.path : std::filesystem::path()}), limit) {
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
  for (const bool disk : {false, true}) {
    Tables tables(folder, disk);
    CHECK(tables.TwoSteps("SELECT many, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many ORDER BY many"));
    CHECK(tables.TwoSteps("SELECT many, avg(a) AS aa, count(DISTINCT x) AS xs, sum(a) AS sa, count(a) AS ca, min(d) AS lo, max(price) AS hi, sum(price) AS sp, avg(d) AS ad "
                          "FROM {} GROUP BY many ORDER BY many"));
    CHECK(tables.TwoSteps("SELECT many, count(DISTINCT x + 1) FILTER (WHERE a > 3) AS xs, sum(a) FILTER (WHERE x = 1) AS sa FROM {} GROUP BY many ORDER BY many"));
    CHECK(tables.TwoSteps("SELECT many, count(DISTINCT x) AS xs, count(*) AS n FROM {} WHERE few < 2 GROUP BY many HAVING count(DISTINCT x) > 1 ORDER BY n DESC, many LIMIT 7"));
  }
}

// A set is faster for few keys. The others are not planned in two steps, or nobody knows how many keys there are.
void AllElseTakesOne(const Folder& folder) {
  Tables tables(folder, true);
  for (const std::string sql : {"SELECT few, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY few ORDER BY few",
                                "SELECT text, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY text ORDER BY text",
                                "SELECT many + 1 AS k, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many + 1 ORDER BY k",
                                "SELECT many, few, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY many, few ORDER BY many, few",
                                "SELECT many, count(DISTINCT x) AS xs, count(DISTINCT a) AS different, count(*) AS n FROM {} GROUP BY many ORDER BY many",
                                "SELECT many, count(DISTINCT x) AS xs, sum(wide) AS s FROM {} GROUP BY many ORDER BY many",
                                "SELECT many, count(DISTINCT x) AS xs, avg(wide) AS s FROM {} GROUP BY many ORDER BY many",
                                "SELECT many, count(DISTINCT x) AS xs, bit_xor(a) AS b FROM {} GROUP BY many ORDER BY many",
                                "SELECT count(DISTINCT x) AS xs, count(*) AS n FROM {}"})
    CHECK(!tables.TwoSteps(sql));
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

// One thread adds up floating-point numbers in the order of the rows.
void OneThreadKeepsTheOrder(const Folder& folder) {
  Tables one(folder, true, 64 << 20, 1);
  CHECK(!one.TwoSteps("SELECT many, count(DISTINCT x) AS xs, sum(d) AS s FROM {} GROUP BY many ORDER BY many"));
  CHECK(!one.TwoSteps("SELECT many, count(DISTINCT x) AS xs, avg(d) AS s FROM {} GROUP BY many ORDER BY many"));
  CHECK(one.TwoSteps("SELECT many, count(DISTINCT x) AS xs, max(d) AS s, sum(a) AS sa FROM {} GROUP BY many ORDER BY many"));
}

// The statistics can be wrong, and then the pairs of the first step take more memory than the sets. Without a directory there
// has to be room for a pair from each row: 30,000 times 2 * (16 + 2 * 9 + 6 * 16) bytes, which are 7.8 million.
void LittleMemoryTakesOneWithoutADirectory(const Folder& folder) {
  const std::string sql = "SELECT many, count(DISTINCT x) AS xs, count(*) AS n, count(a) AS ca, sum(a) AS sa, min(d) AS lo, max(d) AS hi, max(a) AS ha FROM {} GROUP BY many ORDER BY many";
  CHECK(!Tables(folder, false, 7'500'000).TwoSteps(sql) && Tables(folder, false, 8'100'000).TwoSteps(sql));
  // Nobody knows how long texts are.
  const std::string texts = "SELECT many, count(DISTINCT text) AS xs, count(*) AS n FROM {} GROUP BY many ORDER BY many";
  CHECK(!Tables(folder, false).TwoSteps(texts) && Tables(folder, true).TwoSteps(texts));
}
}  // namespace

int main() try {
  const Folder folder;
  ManyKeysTakeTwoSteps(folder);
  AllElseTakesOne(folder);
  AnUnreadCountCostsNothing(folder);
  OneThreadKeepsTheOrder(folder);
  LittleMemoryTakesOneWithoutADirectory(folder);
} catch (const std::exception& error) {
  std::fprintf(stderr, "%s\n", error.what());
  return 1;
}
