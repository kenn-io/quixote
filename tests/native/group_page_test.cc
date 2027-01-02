// SPDX-License-Identifier: MIT
// Pages of groups. A LIMIT without ORDER BY can return any groups, but each of them has to be complete, and none may come
// twice. With an ORDER BY it has to be the page of all groups, which this test sorts in a second step.
#include <algorithm>
#include <filesystem>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "grouping.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-pages");
};
struct Page {
  int64_t limit, offset;  // Counted from the last group if they are negative.
};
struct Run {
  size_t threads;
  bool file = false;
  uint64_t memory = 512 << 20;
  bool disk = false;
};

class Groups {
 public:
  // The batches are small, so that the groups of a page are chosen after a few of them, and every thread gets some.
  Groups(const std::string& rows, uint64_t batch_rows, uint32_t row_group_rows) {
    rows_ = InBatchesOf(batch_rows, main_.Sql(rows).Collect());
    main_.RegisterTable("t", *rows_);
#ifdef QUIXOTE_TEST_PARQUET
    WriteParquet(main_.FromTable(*rows_), file_, {.row_group_rows = row_group_rows, .page_rows = std::min(row_group_rows, 32u)});
#endif
  }

  // `sql` has no ORDER BY.
  void AnyPages(const std::string& sql, const std::vector<Page>& pages, const std::vector<Run>& runs) {
    const auto full = main_.Sql(sql).Collect();
    main_.RegisterTable("full", full);
    const auto count = Number("SELECT count(*) FROM full");
    for (auto page : pages) {
      if (page.limit < 0) page.limit = std::max<int64_t>(0, page.limit + count);
      if (page.offset < 0) page.offset = std::max<int64_t>(0, page.offset + count);
      const auto& run = runs[turn_++ % runs.size()];
      const auto text = sql + Text(page);
      QueryProfile profile;
      const auto groups = Collect(text, run, &profile, true);
      Expect(static_cast<int64_t>(groups.num_rows()) == std::clamp<int64_t>(count - page.offset, 0, page.limit), text, run);
      main_.RegisterTable("page", groups);
      Expect(groups.schema().fields == full.schema().fields, text, run, "wrong types");
      Expect(Number("SELECT count(*) FROM (SELECT * FROM page EXCEPT ALL SELECT * FROM full) x") == 0, text, run);
      // The rows of most other groups are dropped early, and a scan does not even read them if the key is one number without NULLs.
      if (run.disk || count < 1000 || page.limit + page.offset > 100 || sql.find("HAVING") != std::string::npos || sql.find("WHERE") != std::string::npos) continue;
      for (const auto& step : profile.operators)
        if (step.name == "GroupBy" || step.name == "Distinct" || (step.name == "ParquetScan" && sql.starts_with("SELECT a")))
          Expect(step.rows_out < rows_->num_rows() / 8, text, run, step.name + " gave " + std::to_string(step.rows_out) + " rows");
    }
  }

  // By an expression over a group, and then by its first row.
  void FirstPages(const std::string& keys, const std::string& by, const std::string& direction, const std::string& having, const std::vector<Page>& pages,
                  const std::vector<Run>& runs) {
    const auto groups = " FROM t GROUP BY " + keys + having;
    const auto all = main_.Sql("SELECT " + keys + ", min(i) AS id, count(*) AS c, " + by + " AS o" + groups).Collect();
    main_.RegisterTable("full", all);
    for (const auto& page : pages) {
      const auto& run = runs[turn_++ % runs.size()];
      const auto sorted = "SELECT id FROM full ORDER BY o " + direction + ", id";
      const auto text = "SELECT " + keys + ", min(i) AS id, count(*) AS c" + groups + " ORDER BY " + by + " " + direction + ", id" + Text(page);
      QueryProfile profile;
      const auto got = Collect(text, run, &profile);
      Expect(Values(got, got.schema().fields.size() - 2) == Values(main_.Sql(sorted + Text(page)).Collect()), text, run);
      main_.RegisterTable("page", got);
      Expect(Number("SELECT count(*) FROM (SELECT * FROM page EXCEPT ALL SELECT * EXCLUDE (o) FROM full) x") == 0, text, run);
      // For a short page the sort only gets the groups up to the last one of it, and those that are equal to that one. An
      // expression over aggregates and a filter other than a range of counts come later, and up to 16 groups are not worth it.
      // From the disk each file hands on a page of its own, and how many files there are depends on the memory.
      if (run.threads > 1 || all.num_rows() <= GroupState::small_groups || page.limit + page.offset > static_cast<int64_t>(GroupTopK::max_rows) || by.find(" + ") != std::string::npos ||
          having.find(" = ") != std::string::npos) continue;
      const auto last = std::to_string(page.limit + page.offset - 1);
      const auto most = Number("SELECT count(*) FROM full WHERE o IS NOT DISTINCT FROM (SELECT o FROM full ORDER BY o " + direction + ", id LIMIT 1 OFFSET " + last + ")");
      const auto sorted_groups = static_cast<uint64_t>(run.disk ? all.num_rows() / 4 : page.limit + page.offset + most);
      for (const auto& step : profile.operators)
        if (step.name == "TopK") Expect(step.rows_in <= sorted_groups, text, run, "the sort got " + std::to_string(step.rows_in) + " groups");
    }
  }

 private:
  static std::string Text(const Page& page) { return " LIMIT " + std::to_string(page.limit) + " OFFSET " + std::to_string(page.offset); }
  static void Expect(bool condition, const std::string& text, const Run& run, const std::string& what = "wrong groups") {
    if (!condition) throw std::runtime_error(what + " with " + std::to_string(run.threads) + " threads" + (run.file ? ", from a file" : "") + "\n" + text);
  }
  int64_t Number(const std::string& sql) { return *Values(main_.Sql(sql).Collect())[0]; }
  // `any`: without an order, so that a page can be complete before all groups are there.
  Table Collect(const std::string& sql, const Run& run, QueryProfile* profile, bool any = false) {
    auto& runtime = runtimes_[{run.threads, run.disk}];
    if (!runtime) runtime = MakeTestRuntime({run.threads, 1, uint64_t{1} << 30, run.disk ? folder_.path / "disk" : std::filesystem::path()});
    const auto spilled = runtime->stats().total_spilled_bytes;
    Session session(runtime, run.memory);
#ifdef QUIXOTE_TEST_PARQUET
    if (run.file) RegisterParquet(session, "t", file_); else
#endif
    session.RegisterTable("t", *rows_);
    const auto result = session.Sql(sql).Collect({.profile = true});
    *profile = *result.profile();
    // With several threads, chance decides whether that is before the groups have to go to disk.
    if (const bool wrote = runtime->stats().total_spilled_bytes > spilled; wrote || !any || run.threads == 1)
      Expect(wrote == run.disk, sql, run, wrote ? "groups went to disk" : "no groups went to disk");
    Expect(!runtime->stats().working_live_bytes && !runtime->stats().spilled_bytes, sql, run, "memory or a file is left");
    return result;
  }

  Session main_{MakeTestRuntime({1, 1, 1 << 30}), 256 << 20};
  std::optional<Table> rows_;
  size_t turn_ = 0;
  const Directory folder_;
  std::map<std::pair<size_t, bool>, std::shared_ptr<Runtime>> runtimes_;
  const std::string file_ = (folder_.path / "t.parquet").string();
};

// A group has about four rows, and the rows of the second half are in the order of the groups. So its row groups and its
// pages each have few keys.
std::string Rows(int rows, int groups) {
  const auto n = std::to_string(rows), count = std::to_string(groups);
  return "WITH a AS (SELECT range AS i, CASE WHEN range < " + n + " // 2 THEN range * 7919 % " + count + " ELSE range * 2 % " + n + " * " + count + " // " + n + " END AS g FROM range(" + n + ")),"
         " b AS (SELECT *, CASE g % 50 WHEN 0 THEN 'nan' WHEN 1 THEN '-nan' WHEN 2 THEN '0.0' WHEN 3 THEN '-0.0' WHEN 4 THEN NULL WHEN 5 THEN 'inf' ELSE CAST(g / 8.0 AS VARCHAR) END AS z FROM a)" R"(
  SELECT i, CASE WHEN g % 9 <> 1 THEN (g - 7) * 1537228672809129 END AS k, CAST(CASE WHEN g % 10 <> 2 THEN g // 2 END AS INTEGER) AS n,
    CASE g % 11 WHEN 3 THEN NULL WHEN 4 THEN '' ELSE 'https://example.com/a/long/path/shared/by/every/key/' || g % 2000 END AS s,
    CASE WHEN g % 12 <> 5 THEN CAST(g AS UBIGINT) + CAST('9223372036854775800' AS UBIGINT) END AS u,
    CASE WHEN g % 13 <> 6 THEN CAST(repeat('9', 30) || 1000 + g AS DECIMAL(38, 0)) END AS m, CASE WHEN g % 14 <> 7 THEN CAST(g - 9 AS SMALLINT) END AS b,
    DATE '1969-12-28' + CAST(g AS INTEGER) AS a, CASE WHEN g % 15 <> 8 THEN CAST(DATE '1969-12-28' + CAST(g AS INTEGER) AS TIMESTAMP) END AS t, CAST(z AS DOUBLE) AS f, CAST(z AS REAL) AS r,
    CASE WHEN i % 13 > 0 AND g % 40 <> 3 THEN i * 31 % 2003 - 1000 END AS v, i % 4 AS x, CASE WHEN g % 30 > 0 THEN 'v' || i * 7 % 997 END AS e,
    CASE WHEN i <= g AND g < 2000 AND g % 9 <> 1 AND g % 11 NOT IN (3, 4) THEN CAST(g AS UBIGINT) + CAST('9223372036854775800' AS UBIGINT) END AS h,
    CASE WHEN g % 60 > 0 THEN CAST(repeat('9', 33) || '.5' AS DECIMAL(38, 1)) - i END AS w FROM b)";
}

const std::vector<std::string> kKeys{"k", "n", "s", "u", "m", "b", "a", "t", "f", "r"};
const std::vector<Run> kRuns{{1}, {4}, {3, true}, {1, true}, {5}};

void CheckAnyPages(Groups& groups, const std::vector<Page>& pages) {
  auto all = kKeys;
  all.insert(all.end(), {"k, s", "s, n", "x, a"});
  for (const auto& keys : all) {
    for (const std::string rest : {"", ", count(*) AS c, sum(v) AS total, max(v) // 2 AS half", ", count(DISTINCT x) AS d", ", min(e) AS low, count(v) AS c"})
      groups.AnyPages("SELECT " + keys + rest + " FROM t GROUP BY " + keys, pages, kRuns);
    groups.AnyPages("SELECT DISTINCT " + keys + " FROM t", pages, kRuns);
    groups.AnyPages("SELECT " + keys + ", count(*) AS c FROM t WHERE i % 3 <> 1 GROUP BY " + keys, pages, kRuns);
    groups.AnyPages("SELECT " + keys + " FROM t GROUP BY " + keys + " HAVING count(*) > 4", pages, kRuns);
  }
}

void CheckFirstPages(Groups& groups, const std::vector<Page>& pages) {
  size_t turn = 0;
  const std::vector<std::string> having{"", " HAVING count(v) > 1", "", " HAVING count(*) = 4", " HAVING count(*) <= 3"};
  for (const std::string keys : {"k", "s", "n, s"})
    for (const auto& [by, direction] : std::vector<std::pair<std::string, std::string>>{
             {"sum(v)", "DESC NULLS LAST"}, {"sum(v)", "NULLS FIRST"}, {"min(v)", ""}, {"max(v)", "DESC NULLS FIRST"}, {"avg(v)", "DESC NULLS LAST"},
             {"avg(f)", "DESC NULLS FIRST"}, {"min(f)", ""}, {"max(f)", "DESC NULLS LAST"}, {"count(*)", "DESC"}, {"count(v)", ""}, {"count(DISTINCT x)", "DESC"},
             {"max(e)", "DESC NULLS FIRST"}, {"min(e)", ""}, {"sum(w)", "DESC NULLS LAST"}, {"max(u)", "DESC NULLS LAST"}, {"sum(h)", "DESC NULLS LAST"}, {"sum(v) + count(*)", "DESC"}})
      groups.FirstPages(keys, by, direction, having[turn++ % having.size()], pages, kRuns);
  for (const auto& key : kKeys)
    for (const std::string direction : {"NULLS FIRST", "DESC NULLS LAST"}) groups.FirstPages(key, key, direction, "", pages, kRuns);
}
void ManyGroups() {
  Groups groups(Rows(12000, 3001), 700, 300);
  CheckAnyPages(groups, {{1, 0}, {57, 3}, {1000, 500}, {-2, 0}, {9, -4}});
  // The scan can skip pages and row groups without a chosen key.
  for (const Run& run : {Run{1, true}, Run{3, true}}) groups.AnyPages("SELECT a, count(*) AS c FROM t GROUP BY a", {{1, 0}, {5, 0}, {57, 3}}, {run});
  CheckFirstPages(groups, {{3, 40}, {100, 28}, {100, 29}});
}

// The first batches have fewer groups than a page.
void FewGroups() {
  for (const int count : {8, 23}) {
    Groups groups(Rows(80, count), 2, 5);
    CheckAnyPages(groups, {{3, 0}, {2, 7}, {30, 0}});
    CheckFirstPages(groups, {{2, 3}});
  }
}

void OtherGroups() {
  // Before a page is chosen, some groups go to disk, and come back beside others that never were complete.
  Groups texts("SELECT range AS i, range * 7919 % 2003 AS k, (range * 7919 % 2003) || repeat('x', 4000) AS s, range % 11 AS v FROM range(6009)", 100, 300);
  const std::vector<Run> disk{{1, false, 3 << 20, true}, {2, false, 5 << 20, true}};
  for (const std::string keys : {"s", "k, s"}) texts.AnyPages("SELECT " + keys + ", count(*) AS c, sum(v) AS total FROM t GROUP BY " + keys, {{500, 0}, {500, 9}}, disk);
  texts.FirstPages("s", "sum(v)", "DESC", "", {{5, 0}, {9, 90}}, disk);
  // More groups than are sorted in one step. And a thread can keep a text twice if nearly every row has a new one.
  Groups repeated("SELECT range AS i, 'customer ' || CASE WHEN range % 10 > 7 THEN range - 2 ELSE range END AS s FROM range(200000)", 2048, 20000);
  for (const auto& [by, direction] : {std::pair{"s", ""}, {"count(*)", "DESC"}, {"max(i)", "DESC"}}) repeated.FirstPages("s", by, direction, "", {{5, 0}, {28, 100}}, {{1}, {4}});
  repeated.AnyPages("SELECT DISTINCT s FROM t", {{50000, 0}, {40000, 15000}, {-10, 0}}, {{2}});
  // The first three rows are the groups of the page. A filter of the last two would also let the first pass, and the scan would
  // skip the row groups in which it comes again.
  Groups skipped("SELECT range AS i, CASE range WHEN 1 THEN 0 WHEN 2 THEN 10000000 ELSE 67895 END AS k FROM range(13)", 3, 3);
  skipped.AnyPages("SELECT k, count(*) AS c FROM t GROUP BY k", {{2, 0}, {2, 0}}, {{1, true}, {4, true}});
  // Of a page with one group that is NULL, a scan needs none of the numbers.
  Groups null("SELECT range AS i, CASE WHEN range % 9 > 1 THEN range END AS k FROM range(60)", 2, 6);
  null.AnyPages("SELECT k, count(*) AS c FROM t GROUP BY k", {{1, 0}, {1, 0}, {1, 0}}, {{1}, {1, true}, {4, true}});
  // Several threads read the groups back, and each keeps its first ones. With 16 MiB all groups fit if one thread gets nearly all rows.
  Groups numbers("SELECT range AS i, range * 7919 % 200003 * 4294967296 AS k, range % 1009 AS v FROM range(200000)", 4096, 20000);
  for (const auto& [by, direction] : {std::pair{"sum(v)", "DESC"}, {"k", ""}}) numbers.FirstPages("k", by, direction, "", {{5, 0}, {9, 90}}, {{4, false, 8 << 20, true}, {2, false, 8 << 20, true}});
  // A page takes no more memory than all groups.
  Groups one("SELECT range AS i, 7 AS k FROM range(32768)", 32768, 32768);
  one.AnyPages("SELECT k, count(*) AS c FROM t GROUP BY k", {{1, 0}, {1, 0}}, {{1, false, 96 << 10}, {1, false, 192 << 10}});
}
}  // namespace

int main(int argc, char** argv) {
  quixote::detail::PrepareMergeHooks().all_begin = true;  // These tests say which context gets which rows, or count on tables in all of them.
  try {
    // CTest runs the parts side by side.
    const std::string part = argc > 1 ? argv[1] : "";
    if (part.empty() || part == "many") ManyGroups();
    if (part.empty() || part == "few") FewGroups();
    if (part.empty() || part == "other") OtherGroups();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
