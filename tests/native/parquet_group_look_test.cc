// SPDX-License-Identifier: MIT
// A grouping with count(DISTINCT x) and other aggregates looks at some of its rows first, if nobody knows how many groups there
// are, and then takes one step or two. Both have to give the same, and no query may fail because of the choice.
#include <atomic>
#include <cmath>
#include <functional>
#include <map>
#include <optional>
#include <random>
#include <stdexcept>
#include <thread>

#include "check.h"
#include "chosen_order.h"
#include "group_look.h"
#include "parquet_answers.h"
#include "parquet_field_ids.h"
#include "parquet_pages.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "run_test.h"
#include "show_row.h"

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::test;

namespace {
struct Folder {
  ~Folder() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  std::string File(const std::string& name) const { return (path / (name + ".parquet")).string(); }
  const std::filesystem::path path = MakeTestDirectory("quixote-group-look"), disk = path / "disk";
};

// Each grouping looks, however few rows there are, or none does.
struct Looks {
  explicit Looks(bool on) { RowsForGroupLook() = on ? 1 : UINT64_MAX; }
  ~Looks() { RowsForGroupLook() = before; }
  const uint64_t before = RowsForGroupLook();
};

constexpr int64_t kRows = 24'000;
// Keys with a row each, with 3 rows, with 1,000, and with 1,000 that lie together, NULL in nine of ten rows and in some, and a few texts.
const std::string kMade =
    "SELECT r, 'page ' || (r * 7919 % 24000) AS each, 'of three ' || (r * 7919 % 8000) AS three, 'of many ' || (r * 7919 % 24) AS many, "
    "'block ' || (r // 1000) AS block, CASE WHEN r % 10 = 3 THEN 'page ' || r END AS mostly, CASE WHEN r % 7 > 0 THEN 'word ' || (r * r % 12007) END AS word, "
    "(r % 24000)::DECIMAL(30, 2) AS price, r % 2 = 0 AS even, CASE WHEN r % 2 = 0 THEN 'left' ELSE 'right' END AS side, (r * 7919 % 24000)::INTEGER AS number, r * 1000003 % 8000 AS third, r // 100 AS run, "
    "r * r % 1009 AS x, (r % 50)::INTEGER AS fifty, (r % 1000)::SMALLINT AS a, 'x' || (r * r % 13) AS s, r::DOUBLE / 4 AS d FROM (SELECT range AS r FROM range(24000)) AS q";

struct Tables {
  explicit Tables(const Folder& folder) {
    Session session(Runtime::Make({4, 2, uint64_t{1} << 30}), 512 << 20);
    rows = session.Sql(kMade).Collect();
    WriteParquet(session.FromTable(*rows), folder.File("rows"), {.row_group_rows = 3000, .page_rows = 1000});
    WriteParquet(session.FromTable(*rows), folder.File("two"), {.row_group_rows = 12000, .page_rows = 1000});
    WriteParquet(session.FromTable(*rows), folder.File("small"), {.row_group_rows = 500, .page_rows = 500});
    WriteParquet(session.FromTable(*rows), folder.File("four"), {.row_group_rows = 6000, .page_rows = 1000});
    session.RegisterTable("rows", *rows);
    WriteParquet(session.Sql("SELECT * FROM rows WHERE r < 4000"), folder.File("few"), {.row_group_rows = 500, .page_rows = 250});
  }
  void Register(Session& session, const Folder& folder) const {
    session.RegisterTable("memory", *rows);
    for (const auto* name : {"rows", "two", "small", "four"}) RegisterParquet(session, name, folder.File(name));
  }
  std::optional<Table> rows;
};

RowSums Sums(const Table& table) {
  RowSums sums;
  for (const auto& batch : table.batches()) sums.Add(batch);
  return sums;
}
int64_t Groupings(const QueryProfile& profile) { return std::ranges::count(profile.operators, "GroupBy", &OperatorProfile::name); }

// What the choice is, for all kinds of keys, and that two steps give the answer of a query that does not look.
void ManyGroupsTakeTwoSteps(const Folder& folder, const Tables& tables) {
  for (const auto& disk : {folder.disk, std::filesystem::path()}) {
    Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30, disk}), 512 << 20);
    tables.Register(session, folder);
    const auto takes = [&](int64_t steps, const std::string& table, const std::string& keys, const std::string& more = "count(*) AS n", const std::string& where = "") {
      const auto sql = "SELECT " + keys + ", count(DISTINCT x) AS xs, " + more + " FROM " + table + " " + where + " GROUP BY ALL";
      const auto run = [&](bool on) {
        const Looks looks(on);
        const auto query = session.Sql(sql);
        if (!on) CHECK(query.Explain().find("group in one or two steps [") == std::string::npos);
        return query.Collect({.profile = true});
      };
      const auto looked = run(true);
      const auto took = Groupings(*looked.profile());
      if (took != steps) throw std::runtime_error(std::to_string(took) + " and not " + std::to_string(steps) + " steps: " + sql);
      if (steps == 1 || disk.empty()) return;  // That is the way without a look, or the rows are the same as with a directory.
      const auto other = run(false);
      if (other.schema().fields != looked.schema().fields || !Sums(other).SameRows(Sums(looked))) throw std::runtime_error("other rows: " + sql);
    };
    if (!disk.empty()) takes(2, "small", "each");
    for (const std::string table : {"rows", "memory"}) {
      const bool file = table == "rows";
      // Without a directory, only what differs then.
      for (const std::string many : disk.empty() ? std::vector<std::string>{"three"} : file ? std::vector<std::string>{"three", "word", "mostly", "price", "number", "third", "even, three", "many, block, a", "substr(three, 1, 30)", "r // 2"} : std::vector<std::string>{"each", "even, three"}) takes(2, table, many);
      // Without a directory nobody knows how long the texts are that an expression makes where the look has not been.
      takes(disk.empty() ? 1 : 2, table, "upper(three)");
      takes(disk.empty() ? 1 : 2, table, "CASE WHEN r < 23000 THEN three ELSE repeat(three, 200) END");
      for (const std::string few : file && !disk.empty() ? std::vector<std::string>{"many", "block", "many, even", "substr(three, 1, 6)", "r % 40"} : std::vector<std::string>{"many"}) takes(1, table, few);
      // Rows with one key lie together, so the guess can be too low. Statistics that promise many groups weigh something too.
      takes(table != "memory" && !disk.empty() ? 2 : 1, table, "run");
      // A filter can leave few rows for each group.
      takes(2, table, "three", "count(*) AS n", "WHERE number < 100");
      if (!file) continue;
      // Stored texts have a length that the file knows, also beside the keys. Without a directory nobody knows what the others
      // would take for each pair. Nested keys are such texts too.
      takes(2, table, "three", "min(word) AS w, max(substr(many, 1, 9)) AS m, count(*) AS n");
      takes(disk.empty() ? 1 : 2, table, "three", "min(upper(word)) AS w");
      takes(disk.empty() ? 1 : 2, table, "[r]");
      for (const std::string x : {"word", "left(word, 5)", "upper(word)"})
        for (const bool on : {true, false}) {
          const Looks looks(on);
          const auto profile = *session.Sql("SELECT three, count(DISTINCT " + x + ") AS xs, count(*) AS n FROM " + table + " GROUP BY three").Collect({.profile = true}).profile();
          CHECK(Groupings(profile) == (on && (!disk.empty() || x != "upper(word)") ? 2 : 1));
        }
      if (disk.empty()) continue;
      takes(2, table, "many", "count(*) AS n", "WHERE r % 201 = 7");
      // With more aggregates, one step is faster for longer.
      takes(2, table, "third", "sum(a) AS s, avg(a) AS v, min(a) AS l, max(a) AS h, count(a) AS c, sum(number) AS t, count(*) AS n");
      takes(2, table, "r // 40", "count(*) AS n");
      takes(1, table, "r // 40", "sum(a) AS s, min(a) AS l, max(a) AS h, count(a) AS c");
      // These have no parts to put together.
      takes(1, table, "three", "sum(d) AS s");
      // Two steps for each argument.
      takes(4, table, "three", "count(DISTINCT a) AS other");
    }
    // A LIMIT ends the grouping after a few groups, but not if a step between them needs all of them.
    const auto groupings = [&](const std::string& rest) {
      const Looks looks(true);
      return Groupings(*session.Sql("SELECT each AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY each" + rest).Collect({.profile = true}).profile());
    };
    CHECK(groupings(" LIMIT 3") == 1 && groupings(" ORDER BY n DESC, k LIMIT 3") == 2 && groupings("") == 2);
    // Two row groups say too little about all others.
    takes(1, "two", "each");
    // Statistics can say that there are few groups, but not that there are many.
    const Looks looks(true);
    const auto plan = [&](const std::string& key, const std::string& from = "four") {
      return session.Sql("SELECT " + key + ", count(DISTINCT x) AS xs, count(*) AS n FROM " + from + " GROUP BY " + key).Explain();
    };
    CHECK(plan("number").find("-> group in one or two steps [") != std::string::npos && plan("fifty").find("-> group [") != std::string::npos);
    // They also rule out a quarter of the rows here, or all others.
    RowsForGroupLook() = 10000;
    CHECK(plan("each", "rows WHERE r >= 6000").find("in one or two steps") != std::string::npos && plan("each", "rows WHERE r < 6000").find("in one or two steps") == std::string::npos);
    // Here the filter leaves so few rows that it does not matter how many groups there are. Then the statistics decide, if there are any.
    const auto few_rows = [&](const std::string& table) {
      return Groupings(*session.Sql("SELECT number, count(DISTINCT x) AS xs, count(*) AS n FROM " + table + " WHERE a % 50 = 7 GROUP BY number").Collect({.profile = true}).profile());
    };
    CHECK(few_rows("rows") == (disk.empty() ? 1 : 2) && few_rows("memory") == 1);
    // The file has a small dictionary for this one. The other is in order, and takes even less.
    CHECK(plan("side").find("-> group [") != std::string::npos && plan("mostly").find("-> group in one or two steps [") != std::string::npos);
  }
}

// A single thread has no parts of others to put together. So two steps pay only with a few rows for each group.
void OneThreadTakesOneStepForLonger(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30, folder.disk}), 512 << 20);
  tables.Register(session, folder);
  const auto groupings = [&](const std::string& key) {
    return Groupings(*session.Sql("SELECT " + key + " AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY 1").Collect({.profile = true}).profile());
  };
  CHECK(groupings("r // 40") == 1 && groupings("r // 3") == 2);
}

// How near the number of groups is, from a few thousand rows.
void TheGuessIsNear(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  tables.Register(session, folder);
  const auto guess = [&](const std::string& table, const std::string& key, const std::string& where = "") {
    const auto look = MakeGroupLook(QueryAccess::Share(session.Sql("SELECT " + key + " AS k, x FROM " + table + " " + where)), std::vector{Col("k")});
    CHECK(look);
    return Guess(*look, QueryAccess::Of(LookQuery(*look)).Collect());
  };
  const auto about = [](double value, double truth, double factor) { return value <= truth * factor && value >= truth / factor; };
  // The look sees one row of twelve here, and has to say what the others are like.
  session.RegisterTable("large", session.Sql("SELECT 'page ' || r AS each, 'page ' || (r * 7919 % 400000 // 4) AS four, 'word ' || (r * 7919 % 4000) AS word, 'block ' || (r // 1000) AS block, "
                                             "CASE WHEN r % 10 = 3 THEN 'page ' || r END AS mostly, r AS x FROM (SELECT range AS r FROM range(400000)) AS q").Collect());
  WriteParquet(session.Sql("SELECT * FROM large"), folder.File("large"), {.row_group_rows = 32000, .page_rows = 4000});
  RegisterParquet(session, "large_file", folder.File("large"));
  for (const std::string table : {"large", "large_file"}) {
    CHECK(about(guess(table, "each").groups, 400'000, 1.02) && about(guess(table, "each").rows, 400'000, 1.02));
    CHECK(about(guess(table, "four").groups, 100'000, 4) && about(guess(table, "mostly").groups, 40'000, 1.1));
    CHECK(about(guess(table, "substr(word, 1, 40)").groups, 4000, 1.3) && about(guess(table, "substr(block, 1, 40)").groups, 400, 1.5));
  }
  // The rows are in order, and the last five of 13 row groups can have these. All places lie in those five.
  const auto late = MakeGroupLook(QueryAccess::Share(session.Sql("SELECT each AS k FROM large_file WHERE x >= 256000")), std::vector{Col("k")});
  CHECK(late && late->all_rows == 144'000 && std::ranges::all_of(late->begins, [](uint64_t begin) { return begin >= 256'000; }));
  CHECK(CountedRows(*late, QueryAccess::Of(CountQuery(*late)).Collect()) == 144'000);
  CHECK(guess("large_file", "each", "WHERE x >= 256000").rows == 144'000);
  for (const std::string table : {"small", "memory"}) {
    const auto each = guess(table, "each"), three = guess(table, "three"), many = guess(table, "substr(many, 1, 40)"), filtered = guess(table, "each", "WHERE even");
    CHECK(each.rows == kRows && each.groups == kRows && about(each.key_bytes, 9.8, 1.05));
    CHECK(three.rows == kRows && about(three.groups, kRows / 3, 2) && about(three.key_bytes, 13.4, 1.05));
    CHECK(many.groups == 24);
    CHECK(about(filtered.rows, kRows / 2, 1.05) && about(filtered.groups, kRows / 2, 1.05));
    // Rows with one key lie together. So each place has other keys, but not more than one for each thousand rows.
    CHECK(about(guess(table, "block || ''").groups, 24, 2));
    CHECK(about(guess(table, "mostly").groups, kRows / 10, 1.5));
    CHECK(guess(table, "each", "WHERE r % 2 = 5").rows == 0);
  }
  // Seven of eight rows are hidden: positions go on to the end of the file, far beyond the number of rows that are left.
  std::vector<RowRange> hidden;
  for (uint64_t row = 0; row < kRows; row += 8) hidden.push_back({row + 1, row + 8});
  session.RegisterQuery("seen", ScanParquet(session, std::vector<ParquetFile>{{.path = folder.File("rows"), .hidden = hidden}}));
  CHECK(guess("seen", "each").rows == kRows / 8 && guess("seen", "'rest ' || r % 8").groups == 1);
}

// From more than enough down to where nothing works.
void NoQueryFailsBecauseOfTwoSteps(const Folder& folder) {
  const std::string inner = "SELECT {} AS k, count(DISTINCT x) AS xs, count(*) AS n, sum(a) AS s FROM rows GROUP BY {}";
  const std::vector<std::string> cases{With(inner, "word") + " ORDER BY n DESC, k LIMIT 10",
                                       "SELECT a.k, b.n FROM (" + With(inner, "each") + ") AS a JOIN (" + With(inner, "three") + ") AS b ON a.xs = b.xs AND a.s = b.s"};
  for (const auto& disk : {folder.disk, std::filesystem::path()})
    for (const auto& sql : cases)
      for (const size_t contexts : {1, 4}) {
        if (contexts == 1 && (&sql != &cases[0] || disk.empty())) continue;
        size_t two = 0, failed = 0;
        for (const uint64_t kib : {409600, 9000, 1024}) {
          std::optional<RowSums> answers[2];
          for (const bool on : {false, true}) {
            const Looks looks(on);
            const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 512 << 20, disk});
            order->Seed(kib);
            {
              Session session(runtime, kib << 10);
              RegisterParquet(session, "rows", folder.File("few"));
              auto stream = session.Sql(sql).Stream({.profile = true});
              RowSums rows;
              try {
                for (;;) {
                  order->RunAll();
                  CHECK(stream.WaitFor(std::chrono::milliseconds(0)));  // Else nobody has woken a context that waits.
                  const auto batch = stream.Next();
                  if (!batch) break;
                  rows.Add(*batch);
                }
                answers[on] = rows;
                two += on && Groupings(*stream.profile()) > (sql.find("JOIN") == std::string::npos ? 1 : 2);
              } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::ResourceLimit); }
              order->RunAll();
            }
            const auto stats = runtime->stats();
            CHECK(stats.working_live_bytes == 0 && stats.active_reserved_bytes == 0 && stats.spilled_bytes == 0);
          }
          failed += !answers[0];
          if (answers[0] && !answers[1]) throw std::runtime_error(sql + "\n" + std::to_string(contexts) + " contexts, " + std::to_string(kib) + " KiB: fails only because of the look");
          if (answers[0]) CHECK(answers[0]->SameRows(*answers[1]));
        }
        CHECK(failed || !disk.empty());
        CHECK(two || (contexts == 1 && disk.empty()));
      }
}

// All groupings of a query together get half of the limit, if none can go to disk.
void GroupingsShareTheLimit(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  const std::string part = "SELECT {} AS k, count(DISTINCT x) AS xs, count(*) AS n FROM long GROUP BY 1";
  const auto groupings = [&](uint64_t limit) {
    Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), limit);
    tables.Register(session, folder);
    session.RegisterTable("long", session.Sql("SELECT rpad(three, 400, '.') AS three, rpad(third::VARCHAR, 400, '.') AS third, x FROM rows").Collect());
    return Groupings(*session.Sql("SELECT sum(xs) AS xs, sum(n) AS n FROM (" + With(part, "three") + " UNION ALL " + With(part, "third") + ")").Collect({.profile = true}).profile());
  };
  // Each needs 564 bytes for a row at most, so 13.5 MB, and 134 MB for the tables. The sums over both are a grouping as well.
  const auto all = groupings(600 << 20), some = groupings(400 << 20);
  if (all != 5 || some != 4) throw std::runtime_error(std::to_string(all) + " and " + std::to_string(some) + " groupings");
  // Two parts of a query read the same grouping, and only the second one needs the text. Without a directory nobody knows what that
  // would take in two steps, whichever part comes first. If none needs it, both have to fit.
  const auto twice = [&](const std::string& first, const std::string& second, uint64_t limit) {
    Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), limit);
    tables.Register(session, folder);
    return Groupings(*session.Sql("WITH g AS (SELECT three AS k, count(DISTINCT x) AS xs, count(*) AS n, min(upper(word)) AS w FROM rows GROUP BY three) "
                                  "SELECT k, " + first + " AS v FROM g UNION ALL SELECT k, " + second + " AS v FROM g").Collect({.profile = true}).profile());
  };
  const auto steps = std::array{twice("(n + xs)::VARCHAR", "w || xs", 900 << 20), twice("w || xs", "(n + xs)::VARCHAR", 900 << 20), twice("n + xs", "n * xs", 900 << 20), twice("n + xs", "n * xs", 400 << 20)};
  if (steps != std::array<int64_t, 4>{2, 2, 4, 2}) throw std::runtime_error("read twice: " + std::to_string(steps[0]) + " " + std::to_string(steps[1]) + " " + std::to_string(steps[2]) + " " + std::to_string(steps[3]) + " groupings");
}

// A filter can keep other rows than those that the look sees, and keys can be longer there. The limit must not rely on what it saw.
void WhatNobodySawNeedsMemory(const Folder& folder) {
  const Looks looks(true);
  Session maker(MakeTestRuntime({4, 2, uint64_t{4} << 30}), uint64_t{1} << 30);
  const auto rows = maker.Sql("SELECT range AS r, rpad((range // 4)::VARCHAR, 400, '.') AS k, range * range % 1009 AS x FROM range(100000)").Collect();
  const auto groupings = [&](uint64_t limit) {
    Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), limit);
    session.RegisterTable("t", rows);
    // It looks at 4,096 rows from each multiple of 13,700 on, and finds 300 rows. In all there are 61,907.
    return Groupings(*session.Sql("SELECT k, count(DISTINCT x) AS xs, count(*) AS n FROM t "
                                  "WHERE r < 300 OR (r % 13700 BETWEEN 4200 AND 13000 AND r < 95900) GROUP BY 1").Collect({.profile = true}).profile());
  };
  // The tables need 134 MB, the keys 50 MB more, and what else a row has 6 MB. Half of the limit has to be enough.
  const auto all = groupings(480 << 20), none = groupings(358 << 20);
  if (all != 2 || none != 1) throw std::runtime_error(std::to_string(all) + " and " + std::to_string(none) + " groupings");
  // Here the keys are short where it looks, in a table and in a file with eight row groups. In all they have 28 MB.
  maker.RegisterTable("t", rows);
  for (const std::string apart : {"13700", "12500"}) {
    const auto keys = maker.Sql("SELECT CASE WHEN r % " + apart + " < 4200 THEN 'k' || r // 4 ELSE k END AS k, x FROM t").Collect();
    const bool file = apart == "12500";
    if (file) {
      maker.RegisterTable("keys", keys);
      WriteParquet(maker.Sql("SELECT *, struct_pack(name := k, number := x) AS st FROM keys"), folder.File("long"), {.row_group_rows = 12500});
    }
    const auto steps = [&](uint64_t limit, const std::string& key = "k", const std::string& x = "x") {
      Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), limit);
      if (file) RegisterParquet(session, "u", folder.File("long"));
      else session.RegisterTable("u", keys);
      return Groupings(*session.Sql("SELECT " + key + " AS k, count(DISTINCT " + x + ") AS xs, count(*) AS n FROM u GROUP BY ALL").Collect({.profile = true}).profile());
    };
    if (file && (steps(480 << 20, "st.name") != 2 || steps(300 << 20, "st.name") != 1)) throw std::runtime_error("keys in a struct");
    // Two pieces of one text take twice as much, if each is nearly all of it.
    if (steps(480 << 20, "substr(k, 2) AS other, k") != 2 || steps(380 << 20, "substr(k, 2) AS other, k") != 1 || steps(380 << 20) != 2) throw std::runtime_error("two pieces of a key, every " + apart + " rows");
    if (steps(480 << 20, "k", "substr(k, 2)") != 2 || steps(380 << 20, "k", "substr(k, 2)") != 1) throw std::runtime_error("texts that are counted, every " + apart + " rows");
    if (steps(480 << 20) != 2 || steps(300 << 20) != 1) throw std::runtime_error("keys that are short in every " + apart + " rows");
  }
}

// With less memory than two steps could need at worst, they still need less than one step if most rows of each thread start a group
// in its table. To know that of a table in memory, the query looks once more, all around it.
void LittleMemoryTakesTheWayThatNeedsLess(const Folder& folder) {
  constexpr int64_t kMore = 200'000;  // A look sees 32,768 of them.
  const Looks looks(true);
  std::optional<Table> rows, texts;
  {
    Session maker(MakeTestRuntime({4, 2, uint64_t{1} << 30}), 512 << 20);
    // `chance` has nearly as many values as rows, in no order.
    rows = maker.Sql("SELECT r, 'page ' || r AS each, r % 100000 AS twice, (r * r % 200003 * r + r) % 200003 AS chance, r * 7919 % 1009 AS x, "
                     "'word ' || r * 31 % 977 AS word FROM (SELECT range AS r FROM range(" + std::to_string(kMore) + ")) AS q").Collect();
    WriteParquet(maker.FromTable(*rows), folder.File("more"), {.row_group_rows = 25000});
    texts = maker.Sql("SELECT r, r % 1009 AS x, rpad(r::VARCHAR, 100, '.') AS long, left(r::VARCHAR, 5) AS short FROM (SELECT range AS r FROM range(100000)) AS q").Collect();
  }
  for (const size_t contexts : {2, 16}) {
    const auto runtime = MakeTestRuntime({contexts, 2, uint64_t{1} << 30});
    Session session(runtime, 256 << 20), more(runtime, 768 << 20);
    for (auto* each : {&session, &more}) each->RegisterTable("t", *rows), each->RegisterTable("texts", *texts);
    RegisterParquet(session, "file", folder.File("more"));
    const auto takes = [&](bool two, const std::string& key, const std::string& values = "count(*) AS n", const std::string& from = "t") {
      const auto sql = "SELECT " + key + " AS k, count(DISTINCT x) AS xs, " + values + " FROM " + from + " GROUP BY 1";
      const auto looked = session.Sql(sql).Collect({.profile = true});
      if (Groupings(*looked.profile()) != (two ? 2 : 1)) throw std::runtime_error(std::to_string(contexts) + " threads take " + (two ? "one step: " : "two steps: ") + sql);
      const Looks none(false);
      if (two && !Sums(more.Sql(sql).Collect()).SameRows(Sums(looked))) throw std::runtime_error("other rows: " + sql);
    };
    for (const std::string key : {"r", "each", "chance", "twice"}) takes(true, key);
    takes(true, "each", "min(word) AS a, max(word) AS b");
    // With six rows for each group, nearly each group is in the tables of both threads, but only in a few of sixteen.
    takes(contexts == 16, "chance // 6");
    // The same keys come again and again in the same order. At places with equal distances they would all differ.
    takes(contexts == 16, "r % 50000", "min(word) AS a");
    for (const std::string key : {"r // 4", "r % 10000", "r % 100"}) takes(false, key);
    // The rest of the rows have one key. Two steps have the texts of a min() for each pair, so they pay a little later.
    takes(true, "CASE WHEN r % 2 = 0 THEN -1 ELSE r END");
    takes(false, "CASE WHEN r % 2 = 0 THEN -1 ELSE r END", "min(word) AS a");
    // All rows differ at the eight places of the first look, and only there.
    takes(false, "CASE WHEN r % 27986 < 4200 THEN r ELSE -1 END");
    // Nobody knows enough here. In a file it would take too long to look all around.
    takes(false, "[r]");
    takes(true, "r", "min(short) AS a", "texts");
    takes(false, "r", "min(long) AS a", "texts");
    takes(false, "r", "count(*) AS n", "t WHERE x < 1000");
    takes(false, "each", "count(*) AS n", "file");
    // Each grouping of a query has its own looks.
    const std::string one = "SELECT r % 10000 AS k, count(DISTINCT x) AS xs, count(*) AS n FROM t GROUP BY 1", two = "SELECT r AS k, count(DISTINCT x) AS xs, count(*) AS n FROM t GROUP BY 1";
    for (const auto& both : {one + " UNION ALL " + two, two + " UNION ALL " + one})
      CHECK(Groupings(*session.Sql(both).Collect({.profile = true}).profile()) == 3);
    // Only the second look meets these rows. If the query does not get there, nobody hears of it.
    const std::string fails = "SELECT CASE WHEN r BETWEEN 5000 AND 9000 THEN CAST(each AS INTEGER) ELSE r END AS k, count(DISTINCT x) AS xs, count(*) AS n FROM t GROUP BY 1";
    Fails(ErrorCode::Invalid, [&] { session.Sql(fails).Collect(); });
    CHECK(session.Sql("SELECT * FROM (SELECT 1 AS k, 2 AS xs, 3 AS n UNION ALL " + fails + ") LIMIT 1").Collect().num_rows() == 1);
    // One step needs 70 MiB with 2 threads and 95 with 16, and two steps need 31 and 47.
    Session little(runtime, (contexts == 2 ? 48 : 66) << 20);
    little.RegisterTable("t", *rows);
    const auto query = little.Sql("SELECT each, count(DISTINCT x) AS xs, count(*) AS n FROM t GROUP BY each");
    CHECK(query.Collect().num_rows() == kMore);
    const Looks none(false);
    Fails(ErrorCode::ResourceLimit, [&] { query.Collect(); });
  }
}

// What a look copies is not counted for the query. So it has to be little, whatever it is made of, and it is known before.
void LooksCopyLittle() {
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 512 << 20);
  // 1,024 batches with 32 rows each, as from a look at random places.
  const auto copied = [&](const std::string& columns) {
    const auto table = session.Sql("SELECT " + columns + " FROM range(32768) AS r(r)").Collect();
    std::vector<Batch> pieces;
    const auto owner = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
    for (const auto& batch : table.batches())
      for (uint64_t row = 0; row < batch.num_rows(); row += 32) {
        std::vector<Column> part(Columns(batch).begin(), Columns(batch).end());
        for (auto& column : part) column.offset += row;
        pieces.push_back(MakeUncheckedBatch(owner, table.schema(), std::min<uint64_t>(32, batch.num_rows() - row), part));
      }
    const std::vector<bool> wanted(table.schema().fields.size(), true);
    // It fails if it takes more.
    const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), kMostBytesInOneBatch + (1 << 20));
    const auto one = InOneBatch(budget, table.schema(), wanted, pieces);
    if (one) CHECK(Sums(MakeTable(table.schema(), std::make_shared<BudgetResource>(owner), {*one})).SameRows(Sums(table)));
    return one.has_value();
  };
  const auto many = [](const std::string& column, int count) {
    std::string all;
    for (int i = 0; i < count; ++i) all += (i ? ", " : "") + column + " AS c" + std::to_string(i);
    return all;
  };
  CHECK(copied("r, r // 7 AS k, 'word ' || r AS t, CASE WHEN r % 3 > 0 THEN r::SMALLINT END AS s, r % 2 = 0 AS b, r::DECIMAL(30, 2) AS d, CASE WHEN r % 5 > 0 THEN 'x' || r % 9 END AS u"));
  CHECK(copied(many("r + 1", 15)) && !copied(many("r + 1", 17)) && !copied(many("r::DECIMAL(30, 2)", 9)));
  CHECK(copied(many("'x'", 20)) && !copied(many("'x'", 32)) && !copied("rpad(r::VARCHAR, 200, '.') AS t"));
  CHECK(!copied("[r] AS l") && !copied("struct_pack(a := r) AS st"));
}

// Two parts of a query can share the rows that a filter leaves of a table. Then a grouping reads rows that no file and no table has,
// and without a directory nobody knows how long its texts are. Each part reads a file by itself.
void SharedRowsHaveNoLengths(const Folder& folder, const Tables& tables) {
  const std::string some = "WITH s AS (SELECT three, word, x FROM {} WHERE r % 3 < 2) ", part = "(SELECT three, count(DISTINCT word) AS words, max(word) AS m FROM s GROUP BY three)";
  for (const auto& disk : {folder.disk, std::filesystem::path()})
    for (const std::string table : {"rows", "memory"})
      for (const auto& rest : {"SELECT s.x, g.* FROM s JOIN " + part + " AS g ON s.three = g.three",
                               "SELECT g.*, h.n FROM " + part + " AS g JOIN (SELECT word, count(*) AS n FROM s GROUP BY word) AS h ON g.m = h.word"}) {
        Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30, disk}), 512 << 20);
        tables.Register(session, folder);
        std::optional<RowSums> answers[2];
        for (const bool on : {false, true}) {
          const Looks looks(on);
          const auto answer = session.Sql(With(some, table) + rest).Collect({.profile = true});
          answers[on] = Sums(answer);
          const auto more = Groupings(*answer.profile()) - (rest.find(" AS h ") == std::string::npos ? 1 : 2);
          if (more != (on && (!disk.empty() || table == "rows")))
            throw std::runtime_error(std::to_string(more) + " more steps with" + (disk.empty() ? "out" : "") + " a directory: " + table + ", " + rest);
        }
        CHECK(answers[0]->rows && answers[0]->SameRows(*answers[1]));
      }
}

// A file can have each text once, in a dictionary, and not say how long all of them are together. A text that a file does not have
// but its list does, such as a partition, is in no metadata either. Two steps need memory for each copy, so without a directory
// they need to know.
void RepeatedTextsNeedMemory() {
  const Looks looks(true);
  std::vector<int64_t> keys, numbers;
  std::vector<std::optional<std::string>> texts;
  for (int64_t r = 0; r < kRows; ++r) keys.push_back(r * 7919 % 8000), numbers.push_back(r), texts.push_back(std::to_string(r % 50) + std::string(300, '.'));
  for (const auto& [coding, sizes, steps] : {std::tuple{Coding::Dictionary, true, 2}, {Coding::Dictionary, false, 1}, {Coding::EndsEarly, false, 1}, {Coding::Plain, false, 2}}) {
    const auto bytes = MakeFile({Integers("k", keys), Integers("x", numbers), Texts("t", texts, coding)}, {.group_rows = 3000, .page_rows = 1000, .text_sizes = sizes});
    Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), 512 << 20);
    auto file = InMemory(bytes);
    file.values = {{"place", Value::Utf8(std::string(300, 'p'))}};
    session.RegisterQuery("t", ScanParquet(session, {file}, {.columns = {{"k", Type::Int64}, {"x", Type::Int64}, {"t", Type::Utf8}, {"place", Type::Utf8}}}));
    for (const std::string more : {"count(DISTINCT t)", "count(DISTINCT x), min(t)", "count(DISTINCT x), max(place)", "count(DISTINCT x)"}) {
      const auto took = Groupings(*session.Sql("SELECT k, count(*) AS n, " + more + " FROM t GROUP BY k").Collect({.profile = true}).profile());
      if (took != (more.find("place") != std::string::npos ? 1 : more == "count(DISTINCT x)" ? 2 : steps)) throw std::runtime_error(std::to_string(took) + " steps for " + more + ", coding " + std::to_string(static_cast<int>(coding)));
    }
  }
}

// Bytes of a fixed length have no lengths in the file, also inside a struct. If a query needs the whole struct, it reads them there.
void FixedBytesInAStructNeedMemory() {
  const Looks looks(true);
  // The rows share 50 values, so the file is small.
  const auto file = [](size_t width) {
    std::vector<int64_t> keys, numbers;
    PageColumn bytes{PageType("b", format::Type::FIXED_LEN_BYTE_ARRAY), {}, Coding::Dictionary};
    bytes.type.__set_type_length(static_cast<int32_t>(width));
    for (int64_t r = 0; r < kRows; ++r) keys.push_back(r * 7919 % 8000), numbers.push_back(r), bytes.values.push_back(std::string(width, static_cast<char>(r % 50)));
    return WithFooter(*MakeFile({Integers("k", keys), Integers("x", numbers), std::move(bytes)}, {.group_rows = 3000, .page_rows = 100}), [](format::FileMetaData& footer) {
      format::SchemaElement group;
      group.__set_name("st");
      group.__set_num_children(1);
      group.__set_repetition_type(format::FieldRepetitionType::REQUIRED);
      footer.schema.insert(footer.schema.begin() + 3, group);
      for (auto& row_group : footer.row_groups) row_group.columns[2].meta_data.__set_path_in_schema({"st", "b"});
    });
  };
  const auto groupings = [&](size_t width, uint64_t limit) {
    Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), limit);
    session.RegisterQuery("t", ScanParquet(session, std::vector{InMemory(file(width))}));
    const auto answer = session.Sql("SELECT k, count(DISTINCT x) AS n, count(st) AS c, min(st.b) AS b FROM t GROUP BY k").Collect({.profile = true});
    CHECK(answer.num_rows() == 8000);
    return Groupings(*answer.profile());
  };
  CHECK(groupings(300, 512 << 20) == 2);
  // One step keeps 10,000 bytes for each of 8,000 groups, and that fits from about 300 MiB on. The first of two steps keeps them for
  // each of 24,000 rows.
  CHECK(groupings(10000, 360 << 20) == 1);
}

// Counts the reads, and fails at one that the test chooses.
struct WatchedFile final : parquet_scan::File {
  explicit WatchedFile(const std::string& path) : file(parquet_scan::OpenFile(path)) {}
  int64_t size() const override { return file->size(); }
  // As if the system had all of it in memory. Then a step reads by itself, and does not hand that over.
  bool CanReadAvailable() const noexcept override { return at_once; }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> out) const override {
    if (!at_once) return 0;
    Read(offset, out);
    return out.size();
  }
  void Read(int64_t offset, std::span<std::byte> out) const override {
    if (reads++ == fails_at) throw EngineError(ErrorCode::IO, "the read fails");
    file->Read(offset, out);
  }
  const std::shared_ptr<parquet_scan::File> file;
  mutable std::atomic<int> reads{0};
  int fails_at = -1;
  bool at_once = false;
};
std::shared_ptr<WatchedFile> Register(Session& session, const std::string& path) {
  const auto file = std::make_shared<WatchedFile>(path);
  session.RegisterQuery("rows", QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session))))));
  file->reads = 0;
  return file;
}

// A look reads rows that the query may never get to, and some that are deleted. If it fails, the query goes on without its answer.
void NoQueryFailsBecauseOfALook(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  const std::string grouping = "SELECT {} AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY 1";
  for (const bool at_once : {false, true}) {
    // How many reads there are, and whether it gives all groups.
    const auto run = [&](int fails_at) {
      const auto [runtime, order] = ChosenOrder::Make({3, 1, 256 << 20});
      order->Seed(1);
      int reads = 0;
      bool ok = true;
      {
        Session session(runtime, 64 << 20);
        const auto file = Register(session, folder.File("few"));
        file->fails_at = fails_at;
        file->at_once = at_once;
        auto stream = session.Sql(With(grouping, "upper(each)") + " HAVING count(*) = 1").Stream();
        try { CHECK(order->TakeAll(stream) == 4000); } catch (const EngineError& error) {
          CHECK(error.code() == ErrorCode::IO);
          ok = false;
        }
        order->RunAll();
        reads = file->reads;
      }
      CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      return std::pair(reads, ok);
    };
    // The first reads are those of the look, and then come those of the query.
    const auto [all, ended] = run(-1);
    int forgiven = 0, failed = 0;
    for (int read = 0; read < all; ++read) {
      const bool ok = run(read).second;
      CHECK(!ok || !failed);
      ++(ok ? forgiven : failed);
    }
    if (!ended || !forgiven || !failed) throw std::runtime_error(std::to_string(forgiven) + " reads of the look, and " + std::to_string(failed) + " others");
  }

  // Some keys are no numbers.
  Session session(MakeTestRuntime({1, 1, uint64_t{1} << 30}), 256 << 20);
  tables.Register(session, folder);
  WriteParquet(session.Sql("SELECT CASE WHEN r % 100 = 7 THEN 'none' ELSE each END AS t, x FROM rows"), folder.File("texts"), {.row_group_rows = 3000, .page_rows = 1000});
  std::vector<RowRange> hidden;
  for (uint64_t row = 7; row < kRows; row += 100) hidden.push_back({row, row + 1});
  session.RegisterQuery("deleted", ScanParquet(session, std::vector<ParquetFile>{{.path = folder.File("texts"), .hidden = hidden}}));
  RegisterParquet(session, "texts", folder.File("texts"));
  const std::string numbers = "SELECT CAST(substr(t, 6) AS INTEGER) AS k, count(DISTINCT x) AS xs, count(*) AS n FROM {} GROUP BY 1";
  const auto rows = [&](const std::string& sql) { return session.Sql(sql).Collect().num_rows(); };
  Fails(ErrorCode::Invalid, [&] { rows(With(numbers, "texts")); });
  CHECK(rows(With(numbers, "deleted")) == kRows - kRows / 100);
  // The first branch is enough, and the look at the second one fails: in each of its places, in a key and in the filter.
  const auto first = [&](const std::string& second) { return rows("SELECT * FROM (SELECT 1 AS k, 2 AS xs, 3 AS n UNION ALL " + second + ") LIMIT 1"); };
  CHECK(first(With(numbers, "texts")) == 1);
  for (const int place : {0, 9000, 21000}) {
    const auto fails = "CASE WHEN r = " + std::to_string(place) + " THEN CAST(each AS INTEGER) ELSE number END";
    for (const auto& second : {With(grouping, fails), "SELECT number, count(DISTINCT x) AS xs, count(*) AS n FROM rows WHERE " + fails + " >= 0 GROUP BY 1"}) {
      Fails(ErrorCode::Invalid, [&] { rows(second); });
      CHECK(first(second) == 1);
    }
  }
}

// The steps of a query that looks are known only after its looks. Its profile has a place for each of them, also if the query ends at
// once: behind a LIMIT, or because the caller closes the stream after any number of batches.
void ProfilesKnowTheStepsOfEachBranch(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  constexpr int kBranches = 5;
  std::string all = "SELECT 'one' AS k, 2 AS xs, 3 AS n";
  for (int i = 0; i < kBranches; ++i) all += " UNION ALL SELECT each || '" + std::to_string(i) + "' AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows WHERE r < " + std::to_string(1000 * (i + 1)) + " GROUP BY 1";
  const uint64_t rows = 1 + 1000 * kBranches * (kBranches + 1) / 2;
  const auto runtime = MakeTestRuntime({4, 2, uint64_t{1} << 30});
  {
    Session session(runtime, 256 << 20);
    tables.Register(session, folder);
    // It has memory for all of them, though the query does next to nothing itself.
    RegisterParquet(session, "few", folder.File("few"));
    std::string many = "SELECT 'one' AS k, 2 AS xs, 3 AS n";
    for (int i = 0; i < 40; ++i) many += " UNION ALL SELECT each || '" + std::to_string(i) + "' AS k, count(DISTINCT x) AS xs, count(*) AS n FROM few GROUP BY 1";
    const auto ended = session.Sql("SELECT * FROM (" + many + ") LIMIT 1").Collect({.profile = true});
    CHECK(ended.num_rows() == 1 && Groupings(*ended.profile()) >= 40);
    for (const std::string limit : {"", " LIMIT 1", " LIMIT 5000"}) {
      const auto query = session.Sql("SELECT * FROM (" + all + ")" + limit);
      const auto wanted = limit.empty() ? rows : std::stoull(limit.substr(7));
      const auto table = query.Collect({.profile = true});
      CHECK(table.num_rows() == wanted && Groupings(*table.profile()) >= kBranches);
      for (const int taken : {0, 1, 3}) {
        auto stream = query.Stream({.profile = true});
        uint64_t got = 0;
        for (int i = 0; i < taken; ++i) {
          const auto batch = stream.Next();
          if (!batch) break;
          got += batch->num_rows();
        }
        stream.Close();
        CHECK(got <= wanted && stream.profile());
      }
    }
  }
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

// Programs ask with LIMIT 0 which columns a query has.
void NobodyLooksForNoRows(const Folder& folder) {
  const Looks looks(true);
  Session session(MakeTestRuntime({3, 1, uint64_t{1} << 30}), 256 << 20);
  const auto file = Register(session, folder.File("rows"));
  // A result that is taken as a whole shares the groups that are read twice, and a stream does not.
  const auto reads = [&](const std::string& sql) {
    file->reads = 0;
    session.Sql(sql).Collect();
    auto stream = session.Sql(sql).Stream();
    while (stream.Next()) {}
    return file->reads.load();
  };
  const std::string grouping = "SELECT upper(each) AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY 1", sorted = "SELECT * FROM (" + grouping + ") ORDER BY k";
  const std::string twice = "WITH g AS (" + grouping + ") SELECT a.k, a.xs, b.n FROM g AS a JOIN g AS b ON a.k = b.k";
  CHECK(reads(grouping) > 0 && reads(sorted) > 0 && reads(twice) > 0);
  CHECK(reads(grouping + " LIMIT 0") == 0 && reads(sorted + " LIMIT 0") == 0 && reads(twice + " LIMIT 0") == 0);
  CHECK(reads("SELECT 'one' AS k, 2 AS xs, 3 AS n UNION ALL SELECT * FROM (" + sorted + " LIMIT 0)") == 0);
}

// A look can end at any time, like the query. The error is the one that the query would have.
void ItEndsLikeAQuery(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  const std::string sql = "SELECT word || three AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY 1";
  // How many reads it begins, and whether it ends with a cancel. It hands each read over, also if the system has the bytes in memory.
  const auto run = [&](int cancelled_at) {
    const auto [runtime, order] = ChosenOrder::Make({3, 1, 256 << 20});
    order->Seed(1);
    int begun = 0;
    bool cancelled = false;
    {
      Session session(runtime, 64 << 20);
      const auto file = Register(session, folder.File("rows"));
      auto stream = session.Sql(sql).Stream();
      const auto cancel = QueryAccess::CancelHandle(stream);
      order->on_io = [&](bool begins) { if (begins && begun++ == cancelled_at) cancel(); };
      try { order->TakeAll(stream); } catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
      order->RunAll();
      order->on_io = {};
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    return std::pair(begun, cancelled);
  };
  const auto [all, ended] = run(-1);
  RowsForGroupLook() = UINT64_MAX;
  const auto without = run(-1).first;
  RowsForGroupLook() = 1;
  CHECK(!ended && without > 0 && all > without);  // The first ones are those of the look.
  for (int read = 0; read < all; ++read) CHECK(run(read).second);
  Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), 256 << 20);
  tables.Register(session, folder);
  // A table in memory takes no reads, and with so little memory two looks. Here the cancel comes after any number of steps.
  const auto few = session.Sql("SELECT each, x FROM memory LIMIT 2000").Collect();
  for (size_t steps = 0, more = 1; more; ++steps) {
    const auto [runtime, order] = ChosenOrder::Make({3, 1, 256 << 20});
    order->Seed(1);
    {
      Session little(runtime, 200 << 20);
      little.RegisterTable("few", few);
      auto stream = little.Sql("SELECT each, count(DISTINCT x) AS xs, count(*) AS n FROM few GROUP BY each").Stream();
      order->RunSteps(steps);
      more = order->waiting();
      QueryAccess::CancelHandle(stream)();
      if (more) Fails(ErrorCode::Cancelled, [&] { order->TakeAll(stream); });
    }
    order->RunAll();
    CHECK(runtime->stats().working_live_bytes == 0);
    if (!more && steps < 10) throw std::runtime_error("only " + std::to_string(steps) + " steps");
  }
  const auto message = [&](const std::string& key) {
    try { session.Sql("SELECT " + key + " AS k, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY 1").Collect(); }
    catch (const EngineError& error) { return std::string(error.what()); }
    return std::string();
  };
  const auto with = message("CAST(word AS INTEGER)");
  RowsForGroupLook() = UINT64_MAX;
  CHECK(!with.empty() && with.substr(0, 20) == message("CAST(word AS INTEGER)").substr(0, 20));
}

// Another part of the query reads from the application. It hears of a cancel, though its pipeline begins only after the look.
struct Endless final : BatchSource {
  explicit Endless(Schema schema) : schema_(std::move(schema)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override {
    std::unique_lock lock(mutex);
    asked = true;
    changed.notify_all();
    changed.wait(lock, [&] { return cancelled; });
    return {};
  }
  void RequestCancel() noexcept override {
    std::lock_guard lock(mutex);
    cancelled = true;
    changed.notify_all();
  }
  const Schema schema_;
  std::mutex mutex;
  std::condition_variable changed;
  bool asked = false, cancelled = false;
};
void SourcesHearOfACancel(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), 256 << 20);
  tables.Register(session, folder);
  const auto groups = session.Sql("SELECT three, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY three");
  const auto source = std::make_shared<Endless>(groups.schema());
  auto stream = session.FromSource(source).UnionAll(groups).Stream();
  {
    std::unique_lock lock(source->mutex);
    source->changed.wait(lock, [&] { return source->asked; });
  }
  session.Cancel();
  try { while (stream.Next()) {} } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Cancelled); }
  CHECK(source->cancelled);
}

// The same query many times at once, and into a file. What the look finds does not stay in the plan.
void PlansRunManyTimes(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30, folder.disk}), 128 << 20);
  tables.Register(session, folder);
  const auto query = session.Sql("SELECT three, count(DISTINCT x) AS xs, count(*) AS n FROM rows GROUP BY three");
  const auto expected = Sums(query.Collect());
  std::atomic<int> good = 0;
  std::vector<std::thread> threads;
  for (int t = 0; t < 4; ++t)
    threads.emplace_back([&] {
      for (int i = 0; i < 3; ++i) {
        const auto result = query.Collect({.profile = true});
        good += Sums(result).SameRows(expected) && Groupings(*result.profile()) == 2;
      }
    });
  for (auto& thread : threads) thread.join();
  CHECK(good == 12);
  // The step that writes knows the step below it only after the look.
  const auto profile = WriteParquetWithProfile(query, folder.File("out"), {}, {.profile = true});
  CHECK(Groupings(profile) == 2 && std::ranges::count_if(profile.operators, [](const auto& step) { return !step.parent_id; }) == 1);
  CHECK(Sums(ScanParquet(session, folder.File("out")).Collect()).SameRows(expected));
}

// The functions of C++ and Python know nothing of the planner of SQL.
void ItNeedsNoSql(const Folder& folder, const Tables& tables) {
  const Looks looks(true);
  Session session(MakeTestRuntime({4, 2, uint64_t{1} << 30}), 512 << 20);
  tables.Register(session, folder);
  for (const auto& rows : {ScanParquet(session, folder.File("rows")), session.FromTable(*tables.rows)}) {
    const auto groups = [&](const std::string& key) {
      return Groupings(*rows.Filter(Col("even")).GroupBy({Col(key)}, {Col("x").CountDistinct().Alias("xs"), CountRows().Alias("n")}).Collect({.profile = true}).profile());
    };
    CHECK(groups("three") == 2 && groups("block") == 1);
  }
}

// Random keys, aggregates and filters, both ways.
void RandomQueries(const Folder& folder, const Tables& tables) {
  std::mt19937 random(11);
  const auto pick = [&](const std::vector<std::string>& all) { return all[random() % all.size()]; };
  Session disk(MakeTestRuntime({4, 2, uint64_t{1} << 30, folder.disk}), 13 << 20), memory(MakeTestRuntime({4, 2, uint64_t{1} << 30}), 512 << 20);
  tables.Register(disk, folder);
  tables.Register(memory, folder);
  int64_t two = 0;
  constexpr int kQueries = 12;
  for (int i = 0; i < kQueries; ++i) {
    std::string keys, values;
    for (size_t k = 0, n = 1 + random() % 3; k < n; ++k)
      keys += pick({"each", "three", "many", "block", "mostly", "word", "price", "even", "number", "third", "a", "r // 3", "lower(word)", "d", "[a, x]", "DATE '2020-01-01' + r::INTEGER"}) + " AS k" + std::to_string(k) + ", ";
    for (size_t v = 0, n = 1 + random() % 3; v < n; ++v)
      values += ", " + pick({"count(*)", "count(word)", "sum(a)", "avg(number)", "min(word)", "max(price)", "min(a)", "sum(number)", "count(mostly)", "max(s)", "sum(third)", "avg(r)", "avg(price)", "sum(r * -1000000007)"}) + " AS v" + std::to_string(v);
    const auto x = pick({"x", "word", "a", "s", "price", "x + a", "[x]"});
    const auto sql = "SELECT " + keys + "count(DISTINCT " + x + ") AS xs" + values + " FROM " + pick({"rows", "small", "memory"}) +
                     pick({"", "", " WHERE even", " WHERE number < 1500", " WHERE word LIKE '%7%'"}) + " GROUP BY ALL";
    Session& session = i % 2 == 0 ? disk : memory;
    std::vector<Table> both;
    for (const bool on : {false, true}) {
      const Looks looks(on);
      both.push_back(session.Sql(sql).Collect({.profile = true}));
    }
    if (!Sums(both[0]).SameRows(Sums(both[1])) || both[0].schema().fields != both[1].schema().fields) throw std::runtime_error("other rows: " + sql);
    two += Groupings(*both[1].profile()) == 2;
  }
  if (!two || two == kQueries) throw std::runtime_error(std::to_string(two) + " of " + std::to_string(kQueries) + " queries took two steps");
}
}  // namespace

int main() {
  try {
    const Folder folder;
    const Tables tables(folder);
    RUN(ManyGroupsTakeTwoSteps(folder, tables));
    RUN(OneThreadTakesOneStepForLonger(folder, tables));
    RUN(TheGuessIsNear(folder, tables));
    RUN(NoQueryFailsBecauseOfTwoSteps(folder));
    RUN(GroupingsShareTheLimit(folder, tables));
    RUN(WhatNobodySawNeedsMemory(folder));
    RUN(LittleMemoryTakesTheWayThatNeedsLess(folder));
    RUN(LooksCopyLittle());
    RUN(SharedRowsHaveNoLengths(folder, tables));
    RUN(RepeatedTextsNeedMemory());
    RUN(FixedBytesInAStructNeedMemory());
    RUN(NoQueryFailsBecauseOfALook(folder, tables));
    RUN(ProfilesKnowTheStepsOfEachBranch(folder, tables));
    RUN(NobodyLooksForNoRows(folder));
    RUN(ItEndsLikeAQuery(folder, tables));
    RUN(SourcesHearOfACancel(folder, tables));
    RUN(PlansRunManyTimes(folder, tables));
    RUN(ItNeedsNoSql(folder, tables));
    RUN(RandomQueries(folder, tables));
  } catch (const std::exception& error) {
    std::fprintf(stderr, "%s\n", error.what());
    return 1;
  }
}
