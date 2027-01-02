// SPDX-License-Identifier: MIT
// Groupings of long texts with little memory. Each query needs so much memory however its threads take turns: a dictionary
// holds a text once for all of its rows, and what makes or decodes long texts takes fewer rows at a time.
#include <filesystem>
#include <iostream>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#ifdef QUIXOTE_TEST_PARQUET
#include "quixote/parquet.h"
#endif
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;

namespace {
struct Directory {
  ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
  const std::filesystem::path path = MakeTestDirectory("quixote-texts");
};
struct Run {
  size_t threads;
  uint64_t kib;
  bool file = true, disk = false, spills = false;
};
struct Input {
  std::string rows;
  uint64_t batch_rows;
  uint32_t row_group_rows;  // Of its file, or 0 without one.
  uint64_t first_batch_rows = UINT64_MAX;
};

class Texts {
 public:
  explicit Texts(const Input& input) : rows_(InBatchesOf(input.batch_rows, main_.Sql(input.rows).Collect(), input.first_batch_rows)) {
    main_.RegisterTable("t", rows_);
#ifdef QUIXOTE_TEST_PARQUET
    if (input.row_group_rows) WriteParquet(main_.FromTable(rows_), file_, {.row_group_rows = input.row_group_rows, .page_rows = std::min(input.row_group_rows, 8192u)});
#endif
  }

  // The first grouping of the query, or its filter, may get at most so many batches from each thread. The answer is that of
  // the query itself with much memory, or of another one.
  void Check(const std::string& sql, const std::vector<Run>& runs, uint64_t batches = UINT64_MAX, const std::string& other = "") {
    const auto expected = main_.Sql(other.empty() ? sql : other).Collect();
    main_.RegisterTable("expected", expected);
    for (const auto& run : runs) {
#ifndef QUIXOTE_TEST_PARQUET
      if (run.file) continue;
#endif
      const auto name = std::to_string(run.threads) + " threads and " + std::to_string(run.kib) + " KiB" + (run.file ? ", from a file" : "") + (run.disk ? ", with a disk" : "") + "\n" + sql;
      const auto runtime = MakeTestRuntime({run.threads, 1, uint64_t{1} << 30, run.disk ? folder_.path / "disk" : std::filesystem::path()});
      Session session(runtime, run.kib << 10);
#ifdef QUIXOTE_TEST_PARQUET
      if (run.file) RegisterParquet(session, "t", file_); else
#endif
      session.RegisterTable("t", rows_);
      try {
        const auto got = session.Sql(sql).Collect({.profile = true});
        main_.RegisterTable("got", got);
        CHECK(got.num_rows() == expected.num_rows());
        CHECK(Values(main_.Sql("SELECT count(*) FROM (SELECT * FROM got EXCEPT ALL SELECT * FROM expected) x").Collect())[0] == 0);
        CHECK(!run.spills || runtime->stats().total_spilled_bytes);
        const auto profile = got.profile();
        for (const auto& step : profile->operators)
          if (step.name == "GroupBy" || step.name == "Filter") CHECK(step.batches_in <= batches * run.threads);
      } catch (const std::exception& error) {
        throw std::runtime_error(name + "\n" + error.what());
      }
    }
  }

 private:
  Session main_{MakeTestRuntime({1, 1, uint64_t{2} << 30}), 1 << 30};
  const Table rows_;
  const Directory folder_;
  const std::string file_ = (folder_.path / "t.parquet").string();
};

// How many KiB a grouping by texts needs, with one and with three threads, and the same with a disk. These are about a quarter
// more. With a copy of the text for each row, the first would need 13 MiB. With so little memory only one thread reads at a
// time. Mostly it is always the same one, but another one can go on. Then both have a table and buffers of 130 KiB. So the
// limits for three threads are what they need if each has read a part. That is rare: two of them read in one of 2,000 runs.
void Keys() {
  const auto number = [](const std::string& of, int digits, int times) {
    return "repeat(lpad(CAST(" + of + " AS VARCHAR), " + std::to_string(digits) + ", '0'), " + std::to_string(times) + ")";
  };
  const std::string few = " FROM range(20000)", many = " FROM range(60000)", different = "'key ' || " + number("range * 7919 % 1000003", 7, 1) + " || range % 10 AS s";
  const struct { std::string columns; uint32_t row_group_rows; std::string query; uint64_t one, three, one_disk, three_disk; } all[]{
      {number("range % 20", 4, 500) + " AS s" + few, 7000, "s", 420, 840, 420, 640},
      {"'value ' || range % 7 AS s" + many, 20000, "s", 200, 560, 180, 450},
      {number("range % 30", 3, 100) + " AS s, " + number("range % 11", 2, 200) + " AS u" + few, 7000, "s, u", 640, 850, 520, 780},
      {different + many, 20000, "s", 8000, 16000, 2300, 2600},
      // Few rows of a dictionary with many texts.
      {"range AS i, " + different + many, 60000, "s FROM t WHERE i % 6000 = 7 GROUP BY s", 880, 880, 710, 710},
      // The file gives up the dictionary in the middle of the column.
      {"CASE WHEN range < 30000 THEN " + number("range % 50", 3, 40) + " ELSE " + number("range % 5000", 4, 30) + " END AS s" + many, 60000, "s", 5900, 5900, 4300, 4300}};
  for (const auto& c : all) {
    const bool whole = c.query.find("FROM") != std::string::npos;
    Texts({"SELECT " + c.columns, 4096, c.row_group_rows})
        .Check(whole ? "SELECT count(*) AS n, " + c.query : "SELECT " + c.query + ", count(*) AS n FROM t GROUP BY " + c.query,
               {{1, c.one}, {3, c.three}, {1, c.one_disk, true, true}, {3, c.three_disk, true, true}});
  }
}

// All threads together have a quarter of the limit in the making over a table, and an eighth over a file. Where each of 16
// threads takes a whole batch, these need more than the limit.
void Expressions() {
  std::vector<Run> runs;
  for (const size_t threads : {1, 3, 16}) runs.push_back({threads, 8 << 10, false}), runs.push_back({threads, 14 << 10});
  // A file has a dictionary for the first ones only.
  for (const std::string text : {"repeat(chr(97 + range % 26), 4096)", "repeat(chr(97 + range % 26), 4090) || range"}) {
    Texts texts({"SELECT range AS i, " + text + " AS s, 'w' || range AS w FROM range(5120)", 256, 1024});
    for (const std::string query : {
             "SELECT count(*) AS n FROM t WHERE length(concat(s, s)) > 5 AND i % 4 <> 1", "SELECT sum(length(concat(s, s))) AS n FROM t",
             "SELECT max(upper(s)) AS x, min(i) AS i FROM t", "SELECT i % 7 AS k, count(*) AS n FROM t WHERE length(concat(s, s)) > 5 GROUP BY k",
             "SELECT i % 7 AS k, max(length(concat(s, s)) + i) AS n FROM t GROUP BY k", "SELECT substr(upper(s), 1, 5) AS k, count(*) AS n FROM t GROUP BY k",
             "SELECT count(DISTINCT substr(concat(s, s), 1, 9)) AS n, count(DISTINCT i) AS m FROM t", "SELECT sum(length(repeat(w, 2000))) AS n FROM t",
             "SELECT count(*) AS n FROM t WHERE s LIKE '%zz%'", "SELECT substr(s, 1, 9) AS k, count(*) AS n FROM t GROUP BY k"})
      texts.Check(query, runs);
  }
  // A small batch tells that 200 bytes come in the place of each letter. The next ones would make 20 MB.
  Texts({"SELECT repeat('a', 50) AS s FROM range(4104)", 2048, 2048, 8}).Check("SELECT sum(length(replace(s, 'a', '" + std::string(200, 'b') + "'))) AS n FROM t", {{1, 16 << 10, false}});
}

// The batches may only be small where the texts are long.
void Batches() {
  // One text of 2 MB among many short ones.
  Texts one({"SELECT 'ab' AS s, CASE WHEN range = 50000 THEN 1000000 ELSE 1 END AS c FROM range(100000)", 100000, 100000});
  for (const std::string query : {"SELECT max(length(repeat(s, c))) AS n FROM t", "SELECT count(*) AS n FROM t WHERE length(repeat(s, c)) > 5", "SELECT c, max(length(repeat(s, c))) AS n FROM t GROUP BY c"})
    one.Check(query, {{1, 64 << 10, false}, {1, 64 << 10}, {8, 64 << 10}}, 40);
  // A grouping gets the numbers of the entries. As texts, a batch would have 64 MB.
  Texts numbers({"SELECT range AS i, repeat(lpad(CAST(range // 5 % 20 AS VARCHAR), 4, '0'), 500) AS s FROM range(100000)", 4096, 100000});
  for (const std::string where : {"", " WHERE i % 5 = 1", " WHERE i % 5000 = 1"}) numbers.Check("SELECT s, count(*) AS n FROM t" + where + " GROUP BY s", {{8, 8 << 10}}, 20);
  // A grouping that can go to disk takes a part of a batch, and then the rest. That is not many times a few rows.
  numbers.Check("SELECT s, max(length(concat(s, 'x'))) AS x, count(*) AS n FROM t GROUP BY s", {{1, 16 << 10, true, true}}, 1000);
  Texts two({"SELECT repeat(lpad(CAST(range % 80 AS VARCHAR), 4, '0'), 500) AS s, repeat(lpad(CAST(range % 80 AS VARCHAR), 4, '0'), 500) AS u FROM range(20000)", 4096, 20000});
  two.Check("SELECT s, u, count(*) AS n FROM t GROUP BY s, u", {{1, 4 << 10, true, true}}, 1000);
  // 2 MB of different texts, which the second step only counts. It needs none of them, so they come at once and not in many parts.
  Texts different({"SELECT CASE WHEN range > 0 THEN lpad(CAST(range AS VARCHAR), 2000, 'x') END AS s, range % 3 AS u FROM range(1000)", 100, 0});
  for (const std::string query : {"SELECT count(s) AS n FROM (SELECT DISTINCT s FROM t) x", "SELECT count(*) AS n, count(s) AS m, max(u) AS u FROM (SELECT DISTINCT s, u FROM t) x"})
    different.Check(query, {{1, 4 << 10, false}}, 2);
}

// From 32 MiB for each thread they write long keys to disk side by side. With 128 MiB, no key may be longer than 1 MiB.
void Flushes() {
  Texts texts({"SELECT range AS i, lpad(CAST(range % 4300 AS VARCHAR), 6, '0') || repeat('a', CASE WHEN range = 2000 THEN 1200000 ELSE 65536 END) AS s FROM range(4600)", 64, 0});
  for (const std::string where : {"WHERE i <> 2000", ""})
    texts.Check("SELECT substr(s, 1, 6) AS k, length(s) AS l, n FROM (SELECT s, count(*) AS n FROM t " + where + " GROUP BY s) x", {{2, 256 << 10, false, true, true}});
}

// Of rows with the same `t`, first and last take the one that comes first and last in the table, also if it was on disk.
void Ties() {
  Texts texts({"SELECT range AS i, range % 60 AS g, range // 200 AS t, range || repeat(' x', 4500) AS s FROM range(400)", 8, 100});
  const auto query = [](const std::string& order) {
    return "SELECT g, substr(first(s ORDER BY " + order + "), 1, 4) AS a, substr(last(s ORDER BY " + order + "), 1, 4) AS b FROM t GROUP BY g";
  };
  texts.Check(query("t"), {{1, 3 << 10, false, true, true}, {8, 3 << 10, false, true, true}, {1, 4 << 10, true, true, true}}, UINT64_MAX, query("t, i"));
}
}  // namespace

int main(int argc, char** argv) {
  try {
    // CTest runs the parts side by side.
    const std::string part = argc > 1 ? argv[1] : "";
    if (part.empty() || part == "keys") Keys();
    if (part.empty() || part == "values") Expressions();
    if (part.empty() || part == "batches") Batches();
    if (part.empty() || part == "flushes") Flushes();
    if (part.empty() || part == "ties") Ties();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
