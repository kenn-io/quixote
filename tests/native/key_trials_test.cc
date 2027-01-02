// SPDX-License-Identifier: MIT
// A scan that gets the keys of a join stops to test its rows with them while nearly all pass, and begins again later. That is only right if the
// join compares every key itself. If the test of the scan is the whole join, no row may be left out of it.
#include <filesystem>
#include <string>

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
constexpr uint64_t kRows = 60'000;

struct Trial {
  explicit Trial(uint64_t rows) { KeyTrials().rows = rows; }
  ~Trial() { KeyTrials().rows = usual; }
  const uint64_t usual = KeyTrials().rows;
};

struct Fixture {
  std::filesystem::path dir = MakeTestDirectory("quixote-key-trials");
  Session session;
  explicit Fixture(size_t threads) : session(MakeTestRuntime({threads, 2, 256 << 20, dir / "disk"}), 128 << 20) {
    // The keys are all even numbers up to 1998, and `k` has a third of odd ones from row 40,000 on. They have gaps, so that no range can
    // say that all of them are there.
    session.Execute("CREATE TABLE rows AS SELECT range * 7919 % 1000 * 2 + CASE WHEN range >= 40000 AND range % 3 = 0 THEN 1 ELSE 0 END AS k, range * 7919 % 1000 * 2 AS even, "
                    "CASE WHEN range % 50 > 0 THEN range % 50 * 3 END AS j, range AS v FROM range(" + std::to_string(kRows) + ")");
    session.Execute("CREATE TABLE evens AS SELECT range * 2 AS id, range % 10 AS g FROM range(1000)");
    session.Execute("CREATE TABLE threes AS SELECT range * 3 AS id, range % 7 AS g FROM range(50)");
    session.Execute("CREATE TABLE few AS SELECT range * 30 AS id, range AS g FROM range(1, 4)");
    const auto path = (dir / "rows.parquet").generic_string();
    // With eight or more row groups the join looks at their statistics before the scan, and can find that all keys match.
    WriteParquet(session.Sql("SELECT * FROM rows"), path, {.row_group_rows = 12'000, .page_rows = 1000});
    RegisterParquet(session, "file", path);
  }
  ~Fixture() { std::filesystem::remove_all(dir); }
  struct Answer {
    std::string rows;
    uint64_t tested = 0, left_out = 0;
  };
  Answer Run(std::string sql, const std::string& table) {
    sql.replace(sql.find(" T "), 3, " " + table + " ");
    const auto result = session.Sql(sql).Collect({.profile = true});
    Answer out;
    for (size_t c = 0; c < result.schema().fields.size(); ++c)
      for (const auto& cell : Values(result, c)) out.rows += (cell ? std::to_string(*cell) : "NULL") + "|";
    const auto profile = result.profile();
    for (const auto& op : profile->operators)
      if (op.name == "ParquetScan") out.tested += op.runtime_filter_rows_in, out.left_out += op.runtime_filter_rows_pruned;
    return out;
  }
};

void SameRows(size_t threads) {
  Fixture f(threads);
  enum class Tests { All, Fewer, Any };
  const std::pair<std::string, Tests> queries[] = {
      // The join has to look up `g`, so it compares each key.
      {"SELECT count(*), sum(v)::BIGINT, sum(g)::BIGINT FROM T AS t JOIN evens ON t.even = evens.id", Tests::Fewer},
      {"SELECT count(*), sum(v)::BIGINT, sum(g)::BIGINT FROM T AS t JOIN evens ON t.k = evens.id", Tests::Fewer},
      {"SELECT count(*), sum(v)::BIGINT, sum(g)::BIGINT FROM T AS t JOIN threes ON t.j = threes.id", Tests::Fewer},
      {"SELECT count(*), sum(v)::BIGINT, sum(g)::BIGINT FROM T AS t JOIN evens ON t.k = evens.id WHERE v % 5 <> 2", Tests::Fewer},
      {"SELECT count(*), count(v) FROM T AS t RIGHT JOIN evens ON t.k = evens.id", Tests::Fewer},
      // One of the two drops nearly all rows, so that goes on. The other one drops none or a few.
      {"SELECT count(*), sum(v)::BIGINT, sum(evens.g)::BIGINT, sum(few.g)::BIGINT FROM T AS t JOIN evens ON t.k = evens.id JOIN few ON t.j = few.id", Tests::Any},
      {"SELECT count(*), sum(v)::BIGINT, sum(evens.g)::BIGINT FROM T AS t JOIN evens ON t.even = evens.id WHERE j IN (SELECT id FROM few)", Tests::Any},
      // Nobody compares these keys after the scan.
      {"SELECT count(*), sum(v)::BIGINT FROM T AS t WHERE k IN (SELECT id FROM evens)", Tests::All},
      {"SELECT count(*), sum(v)::BIGINT FROM T AS t JOIN evens ON t.k = evens.id", Tests::All},
      {"SELECT count(*), sum(v)::BIGINT FROM T AS t WHERE j IN (SELECT id FROM threes)", Tests::All}};
  for (const auto& [sql, tests] : queries) {
    const auto want = f.Run(sql, "rows").rows;
    const auto always = [&] { const Trial never(UINT64_MAX); return f.Run(sql, "file"); }();
    if (always.rows != want || !always.tested) std::fprintf(stderr, "%s: %s, not %s, and %zu tests\n", sql.c_str(), always.rows.c_str(), want.c_str(), static_cast<size_t>(always.tested));
    CHECK(always.rows == want && always.tested);
    for (const uint64_t rows : {1, 700, 5000}) {
      const Trial trial(rows);
      const auto got = f.Run(sql, "file");
      CHECK(got.rows == want);
      if (tests == Tests::All) CHECK(got.tested == always.tested && got.left_out == always.left_out);
      if (tests == Tests::Fewer) CHECK(got.tested && got.tested < always.tested);
    }
  }
}

// One thread reads the file from the start to the end. It stops early, and later it finds the rows without a partner again.
void ItLooksAgain() {
  Fixture f(1);
  const Trial trial(1000);
  // With a condition of the query, another step lists the rows while the scan does not test them.
  for (const std::string where : {"", " WHERE v % 5 <> 2"}) {
    const auto got = f.Run("SELECT count(*), sum(g)::BIGINT FROM T AS t JOIN evens ON t.k = evens.id" + where, "file");
    CHECK(got.tested < kRows / 2 && got.left_out > 1000);
  }
  // Filters that are worth it go on.
  const auto useful = f.Run("SELECT count(*), sum(g)::BIGINT FROM T AS t JOIN few ON t.j = few.id", "file");
  CHECK(useful.tested == kRows);
}
}  // namespace

int main() {
  for (const size_t threads : {1, 4}) RUN(SameRows(threads));
  RUN(ItLooksAgain());
}
