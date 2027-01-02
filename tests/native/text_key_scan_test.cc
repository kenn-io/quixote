// SPDX-License-Identifier: MIT
// A join by texts tells the scan of a Parquet file which texts the other side has. The scan then leaves out the row groups and pages whose
// statistics rule out all of them. It never looks at single rows for that, and the join still compares every key.
#include <algorithm>
#include <filesystem>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "join.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint64_t kGroup = 100, kPage = 10;

struct Fixture {
  std::filesystem::path dir = MakeTestDirectory("quixote-text-key-scan");
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({4, 2, 256 << 20, dir / "disk"});
  Session session{runtime, 128 << 20};
  ~Fixture() { std::filesystem::remove_all(dir); }
  // `rows` as SQL gives k, j and v. They are in the table rows_of_NAME and in the file NAME.
  void File(const std::string& name, const std::string& rows, ParquetWriteOptions options = {.row_group_rows = kGroup, .page_rows = kPage}) {
    session.Execute("CREATE OR REPLACE TABLE rows_of_" + name + " AS " + rows);
    const auto path = (dir / (name + ".parquet")).generic_string();
    options.overwrite = true;
    WriteParquet(session.Sql("SELECT * FROM rows_of_" + name), path, options);
    RegisterParquet(session, name, path);
  }
  struct Answer {
    std::string row;
    uint64_t scanned = 0, groups_out = 0;
  };
  // The first row, and what the scan of the file handed on and left out.
  Answer Run(const std::string& sql, bool disk = false) {
    const JoinsGoToDisk always(disk);
    const auto result = session.Sql(sql).Collect({.profile = true});
    Answer out;
    for (size_t c = 0; c < result.schema().fields.size(); ++c) {
      const auto cell = Values(result, c).at(0);
      out.row += (c ? "|" : "") + (cell ? std::to_string(*cell) : "NULL");
    }
    const auto profile = result.profile();
    for (const auto& op : profile->operators) if (op.name == "ParquetScan") out.scanned += op.rows_out, out.groups_out += op.row_groups_pruned;
    return out;
  }
};

// Rows with the texts of 0 to 999, or more, in order or not.
std::string Numbered(const std::string& order, int rows = 1000) { return "SELECT 'text ' || lpad((range)::VARCHAR, 4, '0') AS k, range AS v FROM range(" + std::to_string(rows) + ") ORDER BY " + order; }

void OnlyPartsWithAKeyAreRead() {
  Fixture f;
  f.File("sorted", Numbered("v"));
  f.File("mixed", Numbered("md5(v::VARCHAR)"));
  const auto few = [&](const std::string& where) { f.session.Execute("CREATE OR REPLACE TABLE s AS SELECT k, v AS w FROM rows_of_sorted WHERE " + where); };
  const std::string inner = "SELECT count(*), sum(t.v)::BIGINT FROM sorted AS t JOIN s ON t.k = s.k";
  // Two keys far apart: their pages and nothing between them.
  few("v IN (5, 977)");
  auto got = f.Run(inner);
  CHECK(got.row == "2|982" && got.scanned == 2 * kPage && got.groups_out == 8);
  // All joins that drop rows of the file without a partner. Those that keep them have to read all.
  CHECK(f.Run("SELECT count(*), sum(v)::BIGINT FROM sorted WHERE k IN (SELECT k FROM s)").scanned == 2 * kPage);
  CHECK(f.Run("SELECT count(t.v), count(*) FROM sorted AS t RIGHT JOIN s ON t.k = s.k").scanned == 2 * kPage);
  for (const std::string sql : {"SELECT count(s.w), count(*) FROM sorted AS t LEFT JOIN s ON t.k = s.k", "SELECT count(s.w), count(*) FROM sorted AS t FULL JOIN s ON t.k = s.k"}) {
    got = f.Run(sql);
    CHECK(got.row == "2|1000" && got.scanned == 1000);
  }
  got = f.Run("SELECT count(*), sum(v)::BIGINT FROM sorted WHERE k NOT IN (SELECT k FROM s)");
  CHECK(got.row == "998|" + std::to_string(999 * 500 - 982) && got.scanned == 1000);
  // Of many keys only the least and the greatest one count. Without any, nothing is read.
  f.File("longer", Numbered("v", 4000));
  few("v BETWEEN 350 AND 449");
  got = f.Run("SELECT count(*), sum(t.v)::BIGINT FROM longer AS t JOIN s ON t.k = s.k");
  CHECK(got.row == "100|39950" && got.scanned == 100 && got.groups_out == 38);
  // But with so many of them for so few rows, the join does not look at them.
  CHECK(f.Run(inner).scanned == 1000);
  few("v < 0");
  got = f.Run("SELECT count(*), count(t.v) FROM sorted AS t JOIN s ON t.k = s.k");
  CHECK(got.row == "0|0" && !got.scanned);
  // In a file without an order, nearly every page can have a key from the middle.
  few("v IN (480, 521)");
  got = f.Run("SELECT count(*), sum(t.v)::BIGINT FROM mixed AS t JOIN s ON t.k = s.k");
  CHECK(got.row == "2|1001" && got.scanned > 900);
  // The keys of two joins one after the other, and one join by two keys. Each of them leaves out something.
  f.File("two", "SELECT 'a' || lpad((v // 100)::VARCHAR, 2, '0') AS k, 'b' || lpad((v % 100)::VARCHAR, 2, '0') AS j, v FROM (" + Numbered("v") + ")");
  f.session.Execute("CREATE TABLE ks AS SELECT 'a03' AS k");
  f.session.Execute("CREATE TABLE js AS SELECT 'b41' AS j");
  f.session.Execute("CREATE TABLE both AS SELECT k, j FROM ks, js");
  for (const std::string sql : {"SELECT count(*), sum(v)::BIGINT FROM two JOIN ks ON two.k = ks.k JOIN js ON two.j = js.j", "SELECT count(*), sum(v)::BIGINT FROM two JOIN both ON two.k = both.k AND two.j = both.j"}) {
    got = f.Run(sql);
    CHECK(got.row == "1|341" && got.scanned == kPage && got.groups_out == 9);
  }
  // A computed key is none of the file, and NULL can be a partner of NULL.
  few("v IN (5, 977)");
  CHECK(f.Run("SELECT count(*), sum(t.v)::BIGINT FROM sorted AS t JOIN s ON upper(t.k) = upper(s.k)").row == "2|982");
  f.File("some", "SELECT CASE WHEN v < 900 THEN k END AS k, v FROM (" + Numbered("v") + ")");
  f.session.Execute("INSERT INTO s VALUES (NULL, 1)");
  CHECK(f.Run("SELECT count(*), count(t.k) FROM some AS t JOIN s ON t.k IS NOT DISTINCT FROM s.k").row == "101|1");
  CHECK(f.Run("SELECT count(*), sum(t.v)::BIGINT FROM some AS t JOIN s ON t.k = s.k").row == "1|5");
  // A table with nothing but NULL has no key at all, and keeps its own rows in an outer join.
  f.session.Execute("DELETE FROM s WHERE k IS NOT NULL");
  got = f.Run("SELECT count(t.v), count(*) FROM some AS t RIGHT JOIN s ON t.k = s.k");
  CHECK(got.row == "0|1" && !got.scanned);
}

// The left side is a grouping, so no scan gives its key. It can have more keys than values, or none of these.
void AGroupingOnTheLeft() {
  Fixture f;
  f.File("t", "SELECT 'a' || v % 7 AS j, k, v FROM (" + Numbered("v") + ")");
  f.session.Execute("CREATE TABLE s AS SELECT j, k, v AS w FROM rows_of_t WHERE v IN (5, 977)");
  for (const std::string left : {"SELECT DISTINCT k FROM t", "SELECT j, k, count(*) AS n FROM t GROUP BY j, k", "SELECT k, max(j) AS j FROM t GROUP BY k", "SELECT j, v, k FROM t GROUP BY ALL"}) {
    const auto got = f.Run("SELECT count(*), sum(s.w)::BIGINT FROM (" + left + ") AS g JOIN s ON g.k = s.k");
    CHECK(got.row == "2|982" && got.scanned == 1000);
  }
  CHECK(f.Run("SELECT count(*), sum(s.w)::BIGINT FROM (SELECT DISTINCT j, k FROM t) AS g JOIN s ON g.k = s.k AND g.j = s.j").row == "2|982");
}

// Between the scan and a join by texts there is another join, by a number, by a computed text or without a key. It has nothing to say, and
// must not say anything in the name of the join above, whose keys stand at other places.
void AnotherJoinBelow() {
  Fixture f;
  f.File("t", "SELECT k, 'j' || v % 50 AS j, v % 50 AS n, v FROM (" + Numbered("v", 4000) + ")");
  f.session.Execute("CREATE TABLE s AS SELECT j, k, v AS w FROM rows_of_t WHERE v IN (5, 977)");
  f.session.Execute("CREATE TABLE numbers AS SELECT range AS n, 'name ' || range AS label FROM range(50)");
  f.session.Execute("CREATE TABLE names AS SELECT 'name ' || range AS label, range AS n, 'J' || range AS j FROM range(50)");
  f.session.Execute("CREATE TABLE one AS SELECT 1 AS x, 'z' AS z");
  for (const std::string below : {"t JOIN numbers AS b ON t.n = b.n", "t JOIN names AS b ON t.n = b.n", "t JOIN names AS b ON upper(t.j) = b.j", "t CROSS JOIN one AS b",
                                  "t JOIN numbers AS c ON t.n = c.n JOIN names AS b ON t.n = b.n", "t JOIN names AS b ON t.n = b.n AND upper(t.j) = b.j"})
    for (const std::string on : {"u.k = s.k", "u.j = s.j AND u.k = s.k", "u.n = s.w % 50 AND u.k = s.k"}) {
      const auto got = f.Run("SELECT count(*), sum(u.v)::BIGINT FROM (SELECT t.k, t.j, t.n, t.v, b.* EXCLUDE (" + std::string(below.find("one") < below.size() ? "x" : below.find("names") < below.size() ? "n, j" : "n") +
                             ") FROM " + below + ") AS u JOIN s ON " + on);
      // The scan hears of a key if all steps between it and the join hand that on and none of them can fail.
      CHECK(got.row == "2|982" && (got.scanned <= 2 * kPage || below.find("upper") < below.size() || below.find("CROSS") < below.size()));
    }
  const auto got = f.Run("SELECT count(*), sum(u.v)::BIGINT FROM (SELECT k, v FROM t WHERE n IN (SELECT n FROM numbers)) AS u JOIN s ON u.k = s.k");
  CHECK(got.row == "2|982" && got.scanned == 2 * kPage);
}

// A join that goes to disk never has all of its keys in memory. One whose keys are long or many says nothing, or only a range.
void NothingIsLostWithoutTheKeys() {
  Fixture f;
  f.File("t", "SELECT repeat('long ', 300) || k AS k, v FROM (" + Numbered("v") + ")");
  f.session.Execute("CREATE TABLE s AS SELECT k, v AS w FROM rows_of_t WHERE v % 100 = 7");
  const std::string sql = "SELECT count(*), sum(t.v)::BIGINT FROM t JOIN s ON t.k = s.k";
  for (const bool disk : {false, true}) CHECK(f.Run(sql, disk).row == "10|4570");
  f.File("u", Numbered("v"));
  f.session.Execute("CREATE TABLE many AS SELECT 'text ' || lpad((range % 500)::VARCHAR, 4, '0') AS k FROM range(40000)");
  for (const bool disk : {false, true}) CHECK(f.Run("SELECT count(*), sum(v)::BIGINT FROM u WHERE k IN (SELECT k FROM many)", disk).row == "500|124750");
}

// Joins of a file with one or two tables, in many orders and types. The same rows in memory have no such scan and give the expected answer.
void RandomJoins(unsigned seed) {
  std::mt19937_64 random(seed);
  const auto pick = [&](uint64_t n) { return random() % n; };
  const auto one_of = [&](std::vector<std::string> from) { return from[pick(from.size())]; };
  Fixture f;
  for (int round = 0; round < 12; ++round) {
    // Few or many different texts. They are short, or begin alike for longer than statistics keep, or hold bytes that are greatest in any order.
    const auto different = std::to_string(1 + pick(pick(2) ? 6 : 900));
    const auto number = "(range * " + std::to_string(1 + 2 * pick(5000)) + " % " + different + ")";
    const auto text = pick(3) ? one_of({"#::VARCHAR", "'x' || lpad(#::VARCHAR, 5, '0')", "repeat('same ', 40) || #::VARCHAR", "chr(65 + (# % 50)::INTEGER) || repeat('z', (# % 9)::INTEGER)", "CASE WHEN # % 3 = 0 THEN '' ELSE #::VARCHAR || 'é' END"})
                              : one_of({"('\\xFF\\xFF' || #::VARCHAR)::BLOB", "('\\xFF\\x' || (10 + # % 90)::VARCHAR || #::VARCHAR)::BLOB", "(#::VARCHAR)::BLOB"});
    const auto key = [&](const std::string& number) {
      std::string out;
      for (const char c : text) c == '#' ? out += number : out += c;
      return out;
    };
    const auto rows = 1 + pick(8000);
    const auto source = "SELECT CASE WHEN range % " + std::to_string(2 + pick(30)) + " > 0 THEN " + key(number) + " END AS k, " + key("(range % 5)") + " AS j, range AS v FROM range(" + std::to_string(rows) + ")";
    const auto group = static_cast<uint32_t>(50 + pick(800));
    f.File("t", "SELECT * FROM (" + source + ") ORDER BY " + one_of({"k, v", "k DESC, v", "v", "v // 500, k, v", "j, k, v"}),
           {.row_group_rows = group, .page_rows = static_cast<uint32_t>(1 + pick(std::min<uint32_t>(group, 200)))});
    for (const std::string name : {"a", "b"}) {
      const auto some = std::to_string(pick(3) ? pick(5) : pick(2) ? pick(250) : pick(900));
      f.session.Execute("CREATE OR REPLACE TABLE " + name + " AS SELECT CASE WHEN range % 7 < 6 THEN " + key("((range * 31 + " + std::to_string(pick(900)) + ") % " + std::to_string(1 + pick(1200)) + ")") + " END AS k, " +
                        key("(range % 4)") + " AS j, range AS w FROM range(" + some + ")");
    }
    const std::vector<std::string> queries{
        "SELECT count(*), sum(t.v)::BIGINT, sum(a.w)::BIGINT FROM T AS t JOIN a ON t.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(a.w)::BIGINT FROM T AS t LEFT JOIN a ON t.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(a.w)::BIGINT FROM T AS t RIGHT JOIN a ON t.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(a.w)::BIGINT FROM T AS t FULL JOIN a ON t.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT FROM T AS t WHERE k IN (SELECT k FROM a)",
        "SELECT count(*), sum(t.v)::BIGINT FROM T AS t WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.k = t.k)",
        "SELECT count(*), sum(a.w)::BIGINT FROM a WHERE EXISTS (SELECT 1 FROM T AS t WHERE a.k = t.k)",
        "SELECT count(*), sum(a.w)::BIGINT FROM a WHERE NOT EXISTS (SELECT 1 FROM T AS t WHERE a.k = t.k)",
        "SELECT count(*), sum(t.v)::BIGINT, sum(a.w)::BIGINT FROM T AS t JOIN a ON t.k = a.k AND t.j = a.j WHERE t.v % 3 = 1",
        "SELECT count(*), sum(t.v)::BIGINT, sum(a.w)::BIGINT FROM T AS t JOIN a ON t.k = a.k AND t.v > a.w WHERE t.v > 100",
        "SELECT count(*), sum(t.v)::BIGINT, sum(b.w)::BIGINT FROM T AS t JOIN a ON t.k = a.k JOIN b ON t.j = b.j",
        "SELECT count(*), sum(t.v)::BIGINT, sum(b.w)::BIGINT FROM T AS t JOIN b ON t.v % 300 = b.w JOIN a ON t.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(b.w)::BIGINT FROM T AS t JOIN b ON t.v = b.w * 3 JOIN a ON t.j = a.j AND t.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(b.w)::BIGINT FROM T AS t JOIN b ON t.v % 300 = b.w JOIN a ON t.k = a.k JOIN b AS c ON t.v % 200 = c.w JOIN a AS d ON t.k = d.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(b.w)::BIGINT FROM T AS t JOIN b ON coalesce(t.j, t.k) = b.j AND t.v % 100 = b.w JOIN a ON t.k = a.k",
        "SELECT count(*), sum(u.v)::BIGINT, sum(a.w)::BIGINT FROM (SELECT * FROM T AS t WHERE v % 250 IN (SELECT w FROM b)) AS u JOIN a ON u.k = a.k",
        "SELECT count(*), sum(t.v)::BIGINT, sum(b.w)::BIGINT FROM T AS t LEFT JOIN a ON t.k = a.k JOIN b ON t.k = b.k",
        "SELECT count(*), sum(u.v)::BIGINT, sum(b.w)::BIGINT FROM (SELECT k AS key, v FROM T WHERE v % 2 = 0) AS u JOIN b ON u.key = b.k",
        "SELECT count(*), sum(u.n)::BIGINT, sum(b.w)::BIGINT FROM (SELECT j, k, count(*) AS n FROM T GROUP BY j, k) AS u JOIN b ON u.k = b.k",
        "SELECT count(*), sum(u.n)::BIGINT, sum(b.w)::BIGINT FROM (SELECT t.k, count(*) AS n FROM T AS t JOIN a ON t.j = a.j GROUP BY t.k) AS u JOIN b ON u.k = b.k",
        "SELECT count(*), sum(v)::BIGINT FROM (SELECT t.v FROM T AS t JOIN a ON t.k = a.k ORDER BY t.v, a.w LIMIT 7)"};
    for (const auto& query : queries)
      for (const bool disk : {false, true}) {
        const auto over = [&](const std::string& table) {
          auto sql = query;
          sql.replace(sql.find(" T "), 3, " " + table + " ");
          return sql;
        };
        const auto want = f.Run(over("rows_of_t")).row, got = f.Run(over("t"), disk).row;
        if (got != want) std::fprintf(stderr, "seed %u, round %d%s: %s, not %s\n  %s\n  %s\n", seed, round, disk ? ", on disk" : "", got.c_str(), want.c_str(), query.c_str(), source.c_str());
        CHECK(got == want);
      }
  }
}
}  // namespace

int main(int argc, char** argv) {
  RUN(OnlyPartsWithAKeyAreRead());
  RUN(AGroupingOnTheLeft());
  RUN(AnotherJoinBelow());
  RUN(NothingIsLostWithoutTheKeys());
  const unsigned seeds = argc > 1 ? static_cast<unsigned>(std::stoul(argv[1])) : 3;
  for (unsigned seed = 1; seed <= seeds; ++seed) RUN(RandomJoins(seed));
}
