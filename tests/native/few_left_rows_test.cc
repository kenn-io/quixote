// SPDX-License-Identifier: MIT
// A window join or an as-of join with few left rows tells the scan on its right side which times and keys it needs, see
// timeseries/left_first.h. That changes what is read, and no answer. So every join here also runs without it, and that answer is right.
// The random joins in window_join_test and asof_join_test, which know their answers, run with few rows and with more, too.
#include <algorithm>
#include <filesystem>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "batches_source.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "show_row.h"
#include "test_platform.h"
#include "timeseries/left_first.h"
#include "timeseries/series_probe.h"

using namespace quixote;

namespace {
struct Few {
  explicit Few(uint64_t rows, uint64_t bytes = detail::FewRows().bytes) { detail::FewRows().rows = rows, detail::FewRows().bytes = bytes; }
  ~Few() { detail::FewRows().rows = usual_rows, detail::FewRows().bytes = usual_bytes; }
  const uint64_t usual_rows = detail::FewRows().rows, usual_bytes = detail::FewRows().bytes;
};
struct Answer {
  std::vector<std::string> rows;
  uint64_t taken = 0, skipped = 0;  // the right rows that the join gets, and the row groups that the last scan does not read
  uint64_t tested = 0;              // rows whose key that scan compares with those of the left rows
};
Answer Run(const Query& query) {
  const auto table = query.Collect({.profile = true});
  Answer out;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) out.rows.push_back(detail::ShowRow(batch, row));
  const auto profile = *table.profile();
  for (const auto& op : profile.operators) {
    if (op.name == "WindowJoin" || op.name == "AsofJoin") out.taken += op.build_rows;
    if (op.name == "ParquetScan") out.skipped = op.row_groups_pruned, out.tested = op.runtime_filter_rows_in;
  }
  return out;
}
using KeySets = std::vector<std::vector<std::string>>;
FrameBound Seconds(int64_t n) { return {n, "second"}; }

// A quote each second from 10:00 to 10:50, for three symbols in turn, in a table and in files with and without the smallest and the largest times.
// A file has 30 row groups. There is a trade every ten seconds from 10:10:00 to 10:11:50, for two of the symbols.
struct Tables {
  explicit Tables(const std::string& folder) {
    EnableParquetSql(session);
    session.Execute("CREATE TABLE memory AS SELECT range % 3 AS k, 's' || range % 3 AS sym, TIMESTAMP '2026-01-05 10:00:00' + range * INTERVAL 1 SECOND AS ts, range % 7 AS bid FROM range(3000)");
    session.Execute("CREATE TABLE trades AS SELECT range % 2 AS k, 's' || range % 2 AS sym, TIMESTAMP '2026-01-05 10:10:00' + range * INTERVAL 10 SECOND AS at FROM range(12)");
    const auto path = folder + "/quotes.parquet";
    WriteParquet(session.Sql("SELECT * FROM memory"), path, {.row_group_rows = 100, .page_rows = 50});
    session.Execute("CREATE VIEW file AS SELECT * FROM read_parquet('" + path + "')");
  }
  Session session{Runtime::Make({2, 1, 256 << 20}), 128 << 20};
};

struct Case {
  std::string name;
  Query query;
  uint64_t taken, skipped;
  uint64_t more = 0;  // of a file, where each batch has a newest or an oldest row of each series, and some batches stay whole
};
void Check(const std::vector<Case>& cases, bool file) {
  for (const auto& test : cases) {
    const auto all = [&] { const Few none(0); return Run(test.query); }();
    const auto some = Run(test.query);
    const auto need = [&](bool good, const std::string& what) { if (!good) throw std::runtime_error(test.name + (file ? " over a file: " : " over a table: ") + what); };
    need(!all.rows.empty() || test.name == "no left rows", "no rows");
    need(some.rows == all.rows, "another answer");
    need(all.taken == 3000, "without it the join got " + std::to_string(all.taken) + " rows");
    need(some.taken >= test.taken && some.taken <= test.taken + (file ? test.more : 0), "the join got " + std::to_string(some.taken) + " rows");
    need(!file || some.skipped == test.skipped, "the scan left out " + std::to_string(some.skipped) + " row groups");
  }
}

void TheRightSideGivesWhatCounts(Session& session) {
  const std::vector<Expr> sums{CountRows().Alias("n"), Col("bid").Sum().Alias("bids")}, mean{Col("bid").TimeMean().Alias("mean")};
  const auto trades = session.Sql("SELECT * FROM trades"), one = session.Sql("SELECT * FROM trades WHERE k = 1"), none = session.Sql("SELECT * FROM trades WHERE at < TIMESTAMP '2026-01-05 10:00:00'"),
             missing = session.Sql("SELECT k, sym, if(k = 9, at, NULL) AS at FROM trades"), ends = session.Sql("SELECT *, at - INTERVAL 20 SECOND AS a, at + INTERVAL 5 SECOND AS b FROM trades");
  for (const bool file : {false, true}) {
    const auto quotes = session.Sql(std::string("SELECT k, sym, ts, bid FROM ") + (file ? "file" : "memory"));
    const auto longer = session.Sql(std::string("SELECT *, ts + INTERVAL 1 HOUR AS until FROM ") + (file ? "file" : "memory") + " WHERE ts < ts + INTERVAL 5 HOUR");
    const auto window = [&](const Query& left, TimeRange range, const std::string& by = "k", const std::vector<Expr>& what = {}) {
      return left.WindowJoin(quotes, {by}, {by}, "at", "ts", what.empty() ? sums : what, std::move(range));
    };
    const auto asof = [&](const Query& left, AsofOptions options, const std::string& by = "k") { return left.AsofJoin(quotes, {by}, {by}, "at", "ts", std::move(options)); };
    const auto held = [](FrameBound age) { return TimeRange{.start = Seconds(-30), .end = Seconds(0), .valid_at_start = true, .valid_for = std::move(age)}; };
    // The trades need the symbols 0 and 1, and only a number has a range. So two of three quotes are left: 94 of the 141 from 10:09:30 to 10:11:50.
    Check({{"a window", window(trades, {Seconds(-30), Seconds(0)}), 94, 27},
           {"a window by a text", window(trades, {Seconds(-30), Seconds(0)}, "sym"), 94, 27},
           {"a window by one text", window(one, {Seconds(-30), Seconds(0)}, "sym"), 44, 27},
           {"a window without a start", window(trades, {{}, Seconds(0)}), 474, 22},
           {"a window without an end", window(trades, {Seconds(0), {}}), 1600, 6},
           {"a window whose ends are columns", ends.WindowJoin(quotes, {"k"}, {"k"}, "", "ts", sums, {Col("a"), Col("b")}), 91, 27},
           {"the row that is valid at the start", window(trades, held({})), 96, 22, 378},
           {"that row if it is not too old", window(trades, held(Seconds(15))), 104, 27},
           {"the row that is valid at a start without an end", window(trades, {.start = Seconds(1000), .valid_at_start = true}), 935, 0, 62},
           {"a mean over time", window(trades, {Seconds(-30), Seconds(0)}, "k", mean), 96, 22, 378},
           {"the last quote", asof(trades, {}), 76, 22, 398},
           {"the last quote of ten seconds", asof(trades, {.within = Seconds(10)}), 80, 27},
           {"the next quote", asof(trades, {.forward = true}), 76, 6, 1524},
           {"the next quote of ten seconds", asof(trades, {.forward = true, .within = Seconds(10)}), 81, 28},
           {"the last quote of one text", asof(one, {.within = Seconds(10)}, "sym"), 37, 28},
           // A time can lie so near its end that an interval does not fit any more. That keeps no condition from the scan.
           {"a view that adds an interval", trades.WindowJoin(longer, {"k"}, {"k"}, "at", "ts", sums, {Seconds(-30), Seconds(0)}), 94, 27},
           {"no left rows", window(none, {Seconds(-30), Seconds(0)}), 0, 0},
           {"no times", window(missing, {Seconds(-30), Seconds(0)}), 0, 0}},
          file);
    // As many rows as the limit are few, and one more is not.
    for (const uint64_t limit : {12, 11}) {
      const Few few(limit);
      Check({{"twelve rows with a limit of " + std::to_string(limit), window(trades, {Seconds(-30), Seconds(0)}), limit == 12 ? 94U : 3000U, limit == 12 ? 27U : 0U}}, file);
    }
  }
}

// Ten trades over all of the time. One range of time for all of them says little, but the join leaves out most quotes before it sorts them.
void TradesFarApart(Session& session) {
  session.Execute("CREATE TABLE apart AS SELECT range % 2 AS k, 's' || range % 2 AS sym, TIMESTAMP '2026-01-05 10:02:00' + range * INTERVAL 5 MINUTE AS at FROM range(10)");
  const std::vector<Expr> sums{CountRows().Alias("n"), Col("bid").Sum().Alias("bids"), Col("bid").FirstValue().Alias("first")};
  const auto trades = session.Sql("SELECT * FROM apart"), ends = session.Sql("SELECT k, sym, at - INTERVAL 20 SECOND AS a, at + INTERVAL 5 SECOND AS b FROM apart"),
             gaps = session.Sql("SELECT k, NULLIF(sym, 's1') AS sym, if(at < TIMESTAMP '2026-01-05 10:20:00', NULL, at) AS at FROM apart");
  // All of them have the same rows. So the right answers come from the first one, where they take least, and the others do not try all keys again. The last
  // one computes its time, which could leave its type.
  std::map<std::string, Answer> answers;
  for (const std::string source : {"memory", "file", "(SELECT k, sym, ts - INTERVAL 1 HOUR + INTERVAL 1 HOUR AS ts, bid FROM file)"}) {
    const auto quotes = session.Sql("SELECT k, sym, ts, bid FROM " + source);
    const auto check = [&](const std::string& name, const Query& query) {
      if (source == "memory") { const Few none(0); answers[name] = Run(query); }
      const auto& all = answers.at(name);
      const auto some = Run(query);
      if (some.rows != all.rows || some.rows.size() != 10) throw std::runtime_error(name + " over " + source + ": another answer");
      // A batch of which nearly all rows can count stays whole.
      if (all.taken != 3000 || some.taken > 1500) throw std::runtime_error(name + " over " + source + ": the join got " + std::to_string(some.taken) + " rows");
    };
    const std::vector<std::string> number{"k"}, text{"sym"}, both{"sym", "k"};
    const auto keys = source == "memory" ? KeySets{number, text, both, {}} : source == "file" ? KeySets{number, text} : KeySets{number};
    for (const auto& by : keys) {
      const auto name = std::to_string(by.size()) + " keys" + (by.empty() ? "" : " from " + by.front());
      check("a window, " + name, trades.WindowJoin(quotes, by, by, "at", "ts", sums, {Seconds(-30), Seconds(0)}));
      check("the last quote of ten seconds, " + name, trades.AsofJoin(quotes, by, by, "at", "ts", {.within = Seconds(10)}));
      check("the next quote of ten seconds, " + name, trades.AsofJoin(quotes, by, by, "at", "ts", {.forward = true, .within = Seconds(10)}));
    }
    const auto held = [](FrameBound start) { return TimeRange{.start = std::move(start), .end = Seconds(0), .valid_at_start = true}; };
    for (const auto& by : source == "memory" ? keys : KeySets{number}) {
      const auto name = std::to_string(by.size()) + " keys" + (by.empty() ? "" : " from " + by.front());
      check("the last quote, " + name, trades.AsofJoin(quotes, by, by, "at", "ts"));
      check("the last quote before it, " + name, trades.AsofJoin(quotes, by, by, "at", "ts", {.strict = true}));
      check("the next quote, " + name, trades.AsofJoin(quotes, by, by, "at", "ts", {.forward = true}));
      check("the next quote after it, " + name, trades.AsofJoin(quotes, by, by, "at", "ts", {.forward = true, .strict = true}));
      check("the row that is valid at the start, " + name, trades.WindowJoin(quotes, by, by, "at", "ts", sums, held(Seconds(-30))));
      check("a mean over time, " + name, trades.WindowJoin(quotes, by, by, "at", "ts", {Col("bid").TimeMean().Alias("mean")}, {Seconds(-30), Seconds(0)}));
    }
    if (source != "memory" && source != "file") continue;  // What follows is about the ranges, and not about what the scan hears of them.
    // With whole seconds no row can lie between 1.5 and 1.2 seconds before the trade. The one before that still counts, whether its piece of time has
    // others after it or not.
    for (const int64_t at : {0, 1, 7}) {
      const auto whole = [&](const std::string& time, const std::string& from) { return session.Sql("SELECT *, (" + time + " + INTERVAL " + std::to_string(at) + " SECOND)::TIMESTAMP_S AS s FROM " + from); };
      const auto left = whole("at", "apart").Select({Col("k"), Col("s").Alias("at")}), right = session.Sql("SELECT k, ts::TIMESTAMP_S AS ts, bid FROM " + source);
      const FrameBound start{-1500, "millisecond"}, end{-1200, "millisecond"};
      check("a window between two seconds, " + std::to_string(at), left.WindowJoin(right, number, number, "at", "ts", sums, {.start = start, .end = end, .valid_at_start = true}));
      check("a mean between two seconds, " + std::to_string(at), left.WindowJoin(right, number, number, "at", "ts", {Col("bid").TimeMean().Alias("mean")}, {start, end}));
    }
    check("the row that is valid at a start after the end", ends.WindowJoin(quotes, number, number, "", "ts", sums, {.start = Col("b"), .end = Col("a"), .valid_at_start = true}));
    check("the row that is valid at a start that is a column", ends.WindowJoin(quotes, number, number, "", "ts", sums, {.start = Col("a"), .end = Col("b"), .valid_at_start = true}));
    check("a quote at the same time", trades.AsofJoin(quotes, number, number, "at", "ts", {.within = Seconds(0)}));
    check("a window whose ends are columns", ends.WindowJoin(quotes, number, number, "", "ts", sums, {Col("a"), Col("b")}));
    check("rows without a time or a key", gaps.WindowJoin(quotes, text, text, "at", "ts", sums, {Seconds(-30), Seconds(30)}));
  }
  // A batch of which a condition leaves only one or a few rows.
  for (const int rows : {1, 4}) {
    const auto quotes = session.Sql("SELECT k, sym, ts, bid FROM file WHERE (epoch(ts)::BIGINT * 7919) % 50 < " + std::to_string(rows));
    for (const bool forward : {false, true}) {
      const auto query = trades.AsofJoin(quotes, {"sym"}, {"sym"}, "at", "ts", {.forward = forward});
      const auto all = [&] { const Few none(0); return Run(query); }();
      if (Run(query).rows != all.rows) throw std::runtime_error("batches of " + std::to_string(rows) + " rows: another answer");
    }
  }
}

// A condition on a key of the left rows also holds for the right rows that they can take, however many left rows there are.
void AConditionOnAKeyHoldsOnBothSides(Session& session) {
  const Few none(0);
  // That one can overflow, so it stays where it is: a quote must not make a query fail.
  const auto all = session.Sql("SELECT * FROM trades WHERE k + 1 = 2");
  session.Execute("CREATE TABLE gaps AS SELECT CASE k WHEN 0 THEN 7 ELSE NULLIF(k, if(at = TIMESTAMP '2026-01-05 10:10:10', 1, 0)) END AS k, at FROM trades");
  for (const std::string source : {"memory", "file"}) {
    const auto quotes = session.Sql("SELECT k, sym, ts, bid FROM " + source);
    const auto asof = [&](const Query& left) { return left.AsofJoin(quotes, {"k"}, {"k"}, "at", "ts"); };
    const auto window = [&](const Query& left) { return left.WindowJoin(quotes, {"k"}, {"k"}, "at", "ts", {CountRows().Alias("n")}, {Seconds(-30), Seconds(0)}); };
    const auto twice = [&](const Query& left) { return asof(asof(left).Select({Col("k"), Col("bid").Alias("first"), Col("at")})); };
    const auto check = [&](const std::string& name, const Query& query, const Query& same, uint64_t taken) {
      const auto got = Run(query), want = Run(same);
      if (got.rows != want.rows || got.rows.size() != 6) throw std::runtime_error(name + " over " + source + ": another answer");
      if (got.taken != taken || want.taken % 3000) throw std::runtime_error(name + " over " + source + ": the join got " + std::to_string(got.taken) + " rows");
    };
    const auto one = session.Sql("SELECT * FROM trades WHERE k = 1");
    check("the last quote", asof(one), asof(all), 1000);
    check("a window", window(one), window(all), 1000);
    check("two joins", twice(one), twice(all), 2000);
    check("a condition on another column", asof(session.Sql("SELECT * FROM trades WHERE sym = 's1'")), asof(all), 3000);
    // A trade without a key and one whose key no quote has stay, and find nothing.
    const auto gaps = [&](const std::string& condition) { return session.Sql("SELECT * FROM gaps WHERE " + condition); };
    for (const auto& [condition, same, taken] : {std::tuple{"k = 1 OR k IS NULL", "k + 1 = 2 OR k IS NULL", 1000}, {"k = 7", "k + 1 = 8", 0}, {"k IS NULL", "(k + 1) IS NULL", 0}}) {
      const auto got = Run(asof(gaps(condition))), want = Run(asof(gaps(same)));
      if (got.rows != want.rows || got.rows.empty() || want.taken != 3000 || got.taken != static_cast<uint64_t>(taken))
        throw std::runtime_error(std::string(condition) + " over " + source + ": " + std::to_string(got.rows.size()) + " rows, and the join got " + std::to_string(got.taken));
    }
  }
}

// The same for a hash join with a range. The few rows are in memory there, and the scan of the other side hears where their ranges begin and end.
void TheScanOfAJoinGivesWhatCounts(Session& session) {
  struct Join { std::string sql; uint64_t table, file; };  // and how many rows come to the join
  const std::string around = "q.ts BETWEEN t.at - INTERVAL 30 SECOND AND t.at";
  const std::vector<Join> joins{
      // The 141 quotes from 10:09:30 to 10:11:50. A scan of a file also knows that the trades have only two of the three keys.
      {"trades t JOIN quotes q ON q.k = t.k AND " + around, 141, 94},
      {"quotes q JOIN trades t ON q.k = t.k AND " + around, 141, 94},
      {"trades t LEFT JOIN quotes q ON q.k = t.k AND " + around, 141, 94},
      {"trades t JOIN quotes q ON q.sym = t.sym AND " + around, 141, 141},
      {"trades t JOIN quotes q ON " + around, 141, 141},
      {"trades t JOIN quotes q ON q.sym = t.sym AND q.ts >= t.at AND q.ts < t.at + INTERVAL 5 SECOND", 116, 116},
      {"trades t JOIN quotes q ON q.sym = t.sym AND abs(q.ts - t.at) <= INTERVAL 10 SECOND", 131, 131},
      {"trades t JOIN quotes q ON q.sym = t.sym AND q.ts < t.at - INTERVAL 1 MINUTE", 651, 651},
      {"quotes q WHERE EXISTS (SELECT 1 FROM trades t WHERE q.sym = t.sym AND q.ts >= t.at AND q.ts <= t.at)", 111, 111},
      {"(SELECT * FROM trades WHERE k > 5) t JOIN quotes q ON q.sym = t.sym AND " + around, 0, 0},
      // Every quote comes out of these, or an end on the side of the quotes could fail, and that must not depend on the other one.
      {"trades t FULL JOIN quotes q ON q.sym = t.sym AND " + around, 3000, 3000},
      {"quotes q LEFT JOIN trades t ON q.sym = t.sym AND " + around, 3000, 3000},
      {"trades t JOIN quotes q ON q.sym = t.sym AND t.at BETWEEN q.ts AND q.ts + INTERVAL 30 SECOND", 3000, 3000}};
  for (const bool file : {false, true}) {
    for (const auto& join : joins) {
      const auto query = session.Sql("WITH quotes AS (SELECT * FROM " + std::string(file ? "file" : "memory") + ") SELECT count(*) AS n, sum(q.bid)::BIGINT AS bids, min(q.ts) AS first, max(q.ts) AS last FROM " + join.sql);
      const auto run = [&](uint64_t& probed) {
        const auto table = query.Collect({.profile = true});
        const auto profile = *table.profile();
        for (const auto& op : profile.operators) if (op.name == "HashJoin") probed = op.probe_rows;
        return detail::ShowRow(table.batches().front(), 0);
      };
      uint64_t all = 0, some = 0;
      const auto expected = [&] { const Few none(0); return run(all); }();
      const auto got = run(some), about = join.sql + (file ? " (a file): " : " (a table): ");
      if (got != expected) throw std::runtime_error(about + got + " and not " + expected);
      if (some != (file ? join.file : join.table)) throw std::runtime_error(about + std::to_string(some) + " rows come to the join, and without the range " + std::to_string(all));
    }
  }
}

// A batch takes memory even if it has only one row. So twelve trades in one batch each can be too many where twelve in one batch are few.
void SmallBatchesCount(Session& session) {
  std::vector<Batch> rows;
  for (int row = 0; row < 12; ++row) {
    const auto one = session.Sql("SELECT * FROM trades ORDER BY at LIMIT 1 OFFSET " + std::to_string(row)).Collect();
    rows.push_back(one.batches().front());
  }
  session.RegisterTable("single", Table::FromBatches(rows.front().schema(), rows));
  const auto quotes = session.Sql("SELECT k, ts, bid FROM memory");
  for (const auto& [left, taken] : {std::pair{"trades", 94}, {"single", 3000}}) {
    const Few few(100, 4096);
    const auto query = session.Sql(std::string("SELECT * FROM ") + left).WindowJoin(quotes, {"k"}, {"k"}, "at", "ts", {CountRows().Alias("n")}, {Seconds(-30), Seconds(0)});
    const auto got = Run(query);
    if (got.rows.size() != 12 || got.taken != static_cast<uint64_t>(taken)) throw std::runtime_error(std::string(left) + ": the join got " + std::to_string(got.taken) + " rows");
  }
}

// A grouping takes the memory that is free when it starts. So with little memory the right side comes first, as it cannot make do with less. And
// each thread needs some for the left rows at hand.
void ALeftSideThatNeedsMemoryWaits() {
  struct Limit { uint64_t kib, rows, plain, grouped; };  // and how many right rows the join gets for a left side without and with a grouping
  for (const auto& [kib, rows, plain, grouped] : {Limit{64 << 10, 10'000, 2, 2}, {1 << 10, 10'000, 2, 10'000}, {400, 3'000, 3'000, 3'000}}) {
    Session session(Runtime::Make({2, 1, 256 << 20}), kib << 10);
    session.Execute("CREATE TABLE numbers AS SELECT range AS at FROM range(" + std::to_string(rows) + ")");
    for (const auto& [left, want] : {std::pair{"SELECT at FROM numbers WHERE at = 1000", plain}, {"SELECT at, count(*) AS c FROM numbers WHERE at = 1000 GROUP BY at", grouped}}) {
      const auto got = Run(session.Sql(left).WindowJoin(session.Sql("SELECT * FROM numbers"), {}, {}, "at", "at", {CountRows().Alias("n")}, {-1, 0}));
      if (got.rows.size() != 1 || got.taken != want)
        throw std::runtime_error(std::string(left) + " with " + std::to_string(kib) + " KiB: the join got " + std::to_string(got.taken) + " rows");
    }
  }
}

// An as-of join goes to disk while several threads still leave out right rows. No row may get lost or come twice, and of those at one time the last one
// still counts. Three rows share each time, and there is a left row at the beginning, one at the end and some between them.
void TheRestGoesToDisk(const std::string& folder) {
  struct Early {
    Early() { detail::series_step_rows.spill = true; }
    ~Early() { detail::series_step_rows.spill = false; }
  };
  const auto runtime = Runtime::Make({.cpu_threads = 4, .io_threads = 1, .memory_limit = 256 << 20, .spill_directory = folder});
  Session session(runtime, 64 << 20);
  EnableParquetSql(session);
  session.Execute("CREATE TABLE memory AS SELECT range % 2 AS k, range // 3 AS ts, range AS id FROM range(9000)");
  const auto path = folder + "/three.parquet";
  WriteParquet(session.Sql("SELECT * FROM memory"), path, {.row_group_rows = 300, .page_rows = 100});
  session.Execute("CREATE VIEW file AS SELECT * FROM read_parquet('" + path + "')");
  const auto left = session.Sql("SELECT range % 2 AS k, range * 333 + 1 AS at FROM range(10)");
  for (const std::string source : {"memory", "file"})
    for (const auto& by : {std::vector<std::string>{}, {"k"}})
      for (const bool forward : {false, true}) {
        const auto query = left.AsofJoin(session.Sql("SELECT * FROM " + source), by, by, "at", "ts", {.forward = forward, .within = FrameBound{5}});
        const auto want = [&] { const Few none(0); return Run(query); }(), fewer = Run(query);
        for (int run = 0; run < 2; ++run) {
          const Early early;
          const auto got = Run(query);
          if (got.rows != want.rows || got.rows.size() != 10) throw std::runtime_error(source + (forward ? ", forward" : "") + ": another answer on disk");
          // The table comes in one batch. The file has ninety, and only the first of them went through the filter.
          if (source == "file" && (got.taken <= fewer.taken || got.taken >= want.taken)) throw std::runtime_error("the join got " + std::to_string(got.taken) + " rows on disk");
        }
      }
}

// A view computes the time from whole numbers, and the sum could be too large. So the scan only hears of the keys. If the left rows lie close together
// at the end of a long history, the join has to leave out the rest by itself.
void AViewOfTheTime(Session& session) {
  const auto left = session.Sql("SELECT k, bid + 2990 AS at FROM memory WHERE ts < TIMESTAMP '2026-01-05 10:00:20' AND k < 2");
  const std::vector<Expr> sums{CountRows().Alias("n"), Col("bid").Sum().Alias("bids")};
  for (const std::string source : {"memory", "file"}) {
    const auto right = session.Sql("SELECT k, epoch(ts)::BIGINT - 1767607200 AS ts, bid FROM " + source);
    for (const auto& query : {left.WindowJoin(right, {"k"}, {"k"}, "at", "ts", sums, {-10, 0}), left.AsofJoin(right, {"k"}, {"k"}, "at", "ts", {.within = FrameBound{10}})}) {
      const auto all = [&] { const Few none(0); return Run(query); }(), some = Run(query);
      if (some.rows != all.rows || all.taken != 3000 || some.taken > 300) throw std::runtime_error(source + ": the join got " + std::to_string(some.taken) + " rows");
    }
  }
}

// A scan takes no condition on unsigned times. So the join alone leaves out what no left row can take, also if the scan waits for the keys, and if the
// left rows lie close together at the end of a long history.
void UnsignedTimes(Session& session) {
  session.Execute("CREATE TABLE counted AS SELECT range % 3 AS k, range::UBIGINT AS ts, range % 7 AS bid FROM range(3000)");
  const auto right = session.Sql("SELECT * FROM counted"), apart = session.Sql("SELECT k, ts AS at FROM counted WHERE ts % 300 = 150"), close = session.Sql("SELECT k, ts AS at FROM counted WHERE ts >= 2950");
  const std::vector<Expr> sums{CountRows().Alias("n"), Col("bid").Sum().Alias("bids")};
  for (const auto& [name, left, by] : std::vector<std::tuple<std::string, Query, std::vector<std::string>>>{{"apart", apart, {}}, {"apart, with a key", apart, {"k"}}, {"close", close, {}}, {"close, with a key", close, {"k"}}})
    for (const auto& query : {left.WindowJoin(right, by, by, "at", "ts", sums, {-10, 0}), left.AsofJoin(right, by, by, "at", "ts", {.within = FrameBound{10}})}) {
      const auto all = [&] { const Few none(0); return Run(query); }(), some = Run(query);
      if (some.rows != all.rows || all.taken < 1000 || some.taken > 700) throw std::runtime_error(name + ": the join got " + std::to_string(some.taken) + " of " + std::to_string(all.taken) + " rows");
    }
}

// Small unsigned times stand for numbers near -2^63, where doubles are 1,024 apart. The ranges still have to keep their lengths, or each of them gets
// a hundred pieces of time, and nothing is left out.
void RangesOfSmallUnsignedTimes() {
  Session session(Runtime::Make({2, 1, 256 << 20}), 128 << 20);
  session.Execute("CREATE TABLE counted AS SELECT range::UBIGINT AS ts FROM range(20000)");
  const auto right = session.Sql("SELECT * FROM counted"), left = session.Sql("SELECT ts AS at FROM counted WHERE ts % 1024 = 300");
  const auto query = left.WindowJoin(right, {}, {}, "at", "ts", {CountRows().Alias("n")}, {-100, 0});
  const auto all = [&] { const Few none(0); return Run(query); }(), some = Run(query);
  if (some.rows != all.rows || some.rows.size() != 20 || some.taken > 6000) throw std::runtime_error("the join got " + std::to_string(some.taken) + " rows");
}

// Two trades of two of a hundred symbols, over all of the time. Their ranges say nothing then, but the other symbols can go. A scan finds the numbers among
// them by itself, and if its file is in the order of the symbols, it does not read the others.
void FewOfManyKeys(const std::string& folder) {
  Session session(Runtime::Make({2, 1, 256 << 20}), 128 << 20);
  EnableParquetSql(session);
  session.Execute("CREATE TABLE memory AS SELECT (range % 100)::INTEGER AS k, 's' || range % 100 AS sym, range // 100 AS ts, range % 7 AS bid FROM range(5000)");
  session.Execute("CREATE TABLE trades AS SELECT k::INTEGER AS k, sym, at::BIGINT AS at FROM (VALUES (3, 's3', 47), (90, 's90', 49), (NULL, NULL, 48), (3, NULL, 49), (NULL, 's90', 49)) AS v(k, sym, at)");
  const auto view = [&](const std::string& name, const std::string& order, uint32_t rows = 250) {
    const auto path = folder + "/" + name + ".parquet";
    WriteParquet(session.Sql("SELECT * FROM memory ORDER BY " + order), path, {.row_group_rows = rows, .page_rows = rows});
    session.Execute("CREATE VIEW " + name + " AS SELECT * FROM read_parquet('" + path + "')");
  };
  view("by_time", "ts, k"), view("by_key", "k, ts"), view("one_key", "k, ts", 50), view("mixed", "(ts * 7919 + k * 104729) % 20011, k, ts");
  const auto trades = session.Sql("SELECT * FROM trades");
  const std::vector<Expr> sums{CountRows().Alias("n"), Col("bid").Sum().Alias("bids"), Col("bid").FirstValue().Alias("first")};
  // All of them have the same rows. So the right answers come from the first one, and the files try the key that a scan can test.
  std::map<std::string, Answer> answers;
  for (const std::string source : {"memory", "by_time", "by_key", "one_key", "mixed"})
    for (const auto& by : source == "memory" ? KeySets{{"k"}, {"sym"}, {"k", "sym"}} : source == "by_time" ? KeySets{{"k"}, {"sym"}} : KeySets{{"k"}}) {
      const auto quotes = session.Sql("SELECT * FROM " + source);
      const auto check = [&](const std::string& name, const Query& query, uint64_t most) {
        const auto keys = std::to_string(by.size()) + " keys from " + by.front();
        if (source == "memory") { const Few none(0); answers[name + keys] = Run(query); }
        const auto& all = answers.at(name + keys);
        const auto some = Run(query);
        const auto about = name + " over " + source + ", " + keys + ": ";
        if (some.rows != all.rows || some.rows.size() != 5) throw std::runtime_error(about + "another answer");
        if (all.taken != 5000 || some.taken > most) throw std::runtime_error(about + "the join got " + std::to_string(some.taken) + " rows");
        // For a mean the scan has a step above it that does not hand the keys on, so the join alone leaves out the others.
        if (name == "a mean without a start") return;
        // Each of 20 groups has five symbols, or each of 100 has one. Two have those of the trades.
        if ((source == "by_key" || source == "one_key") && by.front() == "k" && some.skipped != (source == "by_key" ? 18 : 98)) throw std::runtime_error(about + "the scan left out " + std::to_string(some.skipped) + " row groups");
        // In a file without an order, a short range of time leaves so few rows that it is not worth it to read the keys of all.
        const bool tests = by.front() == "k" && source != "memory" && !(source == "mixed" && (name == "a short window" || name == "the next quote"));
        if ((some.tested > 0) != tests) throw std::runtime_error(about + "the scan tested " + std::to_string(some.tested) + " keys");
      };
      check("a short window", trades.WindowJoin(quotes, by, by, "at", "ts", sums, {-1, 0}), 100);
      // By chance a filter lets other symbols through, here none.
      check("a window", trades.WindowJoin(quotes, by, by, "at", "ts", sums, {-49, 0}), 100);
      check("a window without a start", trades.WindowJoin(quotes, by, by, "at", "ts", sums, {{}, 0}), 100);
      check("a window with the row before", trades.WindowJoin(quotes, by, by, "at", "ts", sums, {.start = -25, .end = 0, .valid_at_start = true}), 100);
      check("a mean without a start", trades.WindowJoin(quotes, by, by, "at", "ts", {Col("bid").TimeMean().Alias("mean")}, {{}, 0}), 100);
      check("the last quote", trades.AsofJoin(quotes, by, by, "at", "ts"), 100);
      check("the next quote", trades.AsofJoin(quotes, by, by, "at", "ts", {.forward = true}), 100);
    }
}

// A table in one batch, in the order of its symbols. It begins with 500 rows of the one that the left row has, and they say nothing about the others.
void TheFirstRowsSayLittle() {
  Session session(Runtime::Make({2, 1, 256 << 20}), 128 << 20);
  session.Execute("CREATE TABLE sorted AS SELECT 's' || range // 500 AS sym, range % 500 AS ts FROM range(5000)");
  const auto query = session.Sql("SELECT 's0' AS sym, 499 AS at UNION ALL SELECT 's7', 400").WindowJoin(session.Sql("SELECT * FROM sorted"), {"sym"}, {"sym"}, "at", "ts", {CountRows().Alias("n")}, {-499, 0});
  const auto all = [&] { const Few none(0); return Run(query); }(), some = Run(query);
  if (some.rows != all.rows || all.taken != 5000 || some.taken != 1000) throw std::runtime_error("the join got " + std::to_string(some.taken) + " of " + std::to_string(all.taken) + " rows");
}

// If all keys are there, the scan stops to test them after a while. The rows that it gives then are the same.
void TheScanStopsToTestKeys(const std::string& folder) {
  struct Trial {
    explicit Trial(uint64_t rows) { detail::FewRows().trial = rows; }
    ~Trial() { detail::FewRows().trial = usual; }
    const uint64_t usual = detail::FewRows().trial;
  };
  Session session(Runtime::Make({2, 1, 256 << 20}), 128 << 20);
  EnableParquetSql(session);
  // From row 6000 on there are other keys between those of the left rows. All keys and times of the file lie between the smallest and the largest ones
  // that the join can take, so the scan has nothing else to test.
  session.Execute("CREATE TABLE memory AS SELECT greatest((range % 5) * 1000 - CASE WHEN range < 6000 THEN 0 ELSE range % 3 END, 0) AS k, range // 5 AS ts, range % 7 AS bid, 't' || range AS note FROM range(9000)");
  const auto path = folder + "/stops.parquet";
  WriteParquet(session.Sql("SELECT * FROM memory"), path, {.row_group_rows = 1000, .page_rows = 500});
  const auto left = session.Sql("SELECT range * 1000 AS k, 300 * range + 590 AS at FROM range(5)"), right = session.Sql("SELECT * FROM read_parquet('" + path + "')"),
             odd = session.Sql("SELECT * FROM read_parquet('" + path + "') WHERE bid <> 3"),
             joined = session.Sql("SELECT q.* FROM read_parquet('" + path + "') q JOIN (SELECT range AS b FROM range(6)) ON bid = b");
  const std::vector<Query> all_quotes{right, odd, joined};
  for (const auto& quotes : all_quotes) {
    const auto query = left.WindowJoin(quotes, {"k"}, {"k"}, "at", "ts", {CountRows().Alias("n"), Col("bid").Sum().Alias("bids"), Col("note").LastValue().Alias("note")}, {-1700, 300});
    const auto all = [&] { const Few none(0); return Run(query); }();
    std::vector<uint64_t> tested;
    for (const uint64_t rows : {0, 700, 1'000'000}) {
      const Trial trial(rows);
      const auto got = Run(query);
      if (got.rows != all.rows || all.rows.size() != 5) throw std::runtime_error("another answer after " + std::to_string(rows) + " rows");
      tested.push_back(got.tested);
    }
    // Whoever reads the first rows stops after them.
    if (&quotes == &all_quotes.front() && (!tested.front() || tested.front() >= tested.back())) throw std::runtime_error("the scan tested " + std::to_string(tested.front()) + " and " + std::to_string(tested.back()) + " keys");
  }
}

// The join reads the columns of a table in memory where they are. To leave out half of the rows makes a copy of the others. That only happens if it takes
// less than the rows that go would have taken, or if there is room for all.
void ACopyNeedsRoom() {
  // With the shorter range a quarter of the rows stays. Their copy takes 9 bytes for each row that there was, and the index has only 8 for one.
  for (const int range : {200, 100})
  for (const auto& [mib, fewer] : {std::pair{4, false}, {64, true}}) {
    Session session(Runtime::Make({1, 1, 256 << 20}), static_cast<uint64_t>(mib) << 20);
    session.Execute("CREATE TABLE numbers AS SELECT range AS at, range AS a, range AS b, range AS c, range AS d FROM range(20000)");
    const auto left = session.Sql("SELECT at FROM numbers WHERE at % 1000 = 500"), right = session.Sql("SELECT * FROM numbers");
    const auto got = Run(left.WindowJoin(right, {}, {}, "at", "at", {Col("a").Sum().Alias("a"), Col("b").Sum().Alias("b"), Col("c").Sum().Alias("c"), Col("d").Sum().Alias("d")}, {-range, 0}));
    if (got.rows.size() != 20 || (got.taken < 15'000) != fewer) throw std::runtime_error(std::to_string(range) + " before, " + std::to_string(mib) + " MiB: the join got " + std::to_string(got.taken) + " rows");
  }
}

// The rows that stay can have nearly all of the bytes. Then a copy of these few takes as much as the table. What comes from a file belongs to the query,
// so a copy only takes more than there was if the same column is there twice.
void ACopyOfLongTextsNeedsRoom(const std::string& folder) {
  const auto path = folder + "/texts.parquet";
  for (const auto& [mib, fewer] : {std::pair{4, false}, {64, true}}) {
    Session session(Runtime::Make({1, 1, 256 << 20}), static_cast<uint64_t>(mib) << 20);
    EnableParquetSql(session);
    session.Execute("CREATE TABLE texts AS SELECT range AS at, repeat('x', CASE WHEN range % 1000 BETWEEN 480 AND 500 THEN 3000 ELSE 1 END) AS a FROM range(20000)");
    if (!std::filesystem::exists(path)) WriteParquet(session.Sql("SELECT * FROM texts"), path, {.row_group_rows = 2000, .page_rows = 2000});
    const auto left = session.Sql("SELECT at FROM texts WHERE at % 1000 = 500");
    for (const auto& source : {std::string("texts"), "read_parquet('" + path + "')"}) {
      const auto right = session.Sql("SELECT at, a, a AS b FROM " + source);
      const auto got = Run(left.WindowJoin(right, {}, {}, "at", "at", {Col("a").FirstValue().Alias("a"), Col("b").LastValue().Alias("b")}, {-20, 0}));
      if (got.rows.size() != 20 || (got.taken < 15'000) != fewer) throw std::runtime_error(source + ", " + std::to_string(mib) + " MiB: the join got " + std::to_string(got.taken) + " rows");
    }
    // The same for a struct. It has no buffer of its own, as the texts lie below it, and its first field has none either.
    if (!std::filesystem::exists(path + ".structs")) WriteParquet(session.Sql("SELECT at, {'none': '', 'a': a} AS s FROM texts"), path + ".structs", {.row_group_rows = 2000, .page_rows = 2000});
    const auto structs = session.Sql("SELECT at, s AS a, s AS b FROM read_parquet('" + path + ".structs')");
    const auto got = Run(left.AsofJoin(structs, {}, {}, "at", "at", {.within = FrameBound{20}}));
    if (got.rows.size() != 20 || (got.taken < 15'000) != fewer) throw std::runtime_error("structs, " + std::to_string(mib) + " MiB: the join got " + std::to_string(got.taken) + " rows");
  }
}

// Nobody knows how many rows a stream of the application has. So a grouping of them counts as large, and the right side comes first.
void AStreamCountsAsLarge(Session& session) {
  const auto trades = session.Sql("SELECT k, at FROM trades").Collect();
  const auto taken = [&](const Query& left, const Query& right) {
    return Run(left.WindowJoin(right, {"k"}, {"k"}, "at", "ts", {CountRows().Alias("n")}, {Seconds(-30), Seconds(0)})).taken;
  };
  const auto stream = [&] { return session.FromSource(std::make_shared<BatchesSource>(trades)); };
  const auto grouped = [](const Query& rows) { return rows.GroupBy({Col("k"), Col("at")}, {CountRows().Alias("c")}); };
  const auto table = session.Sql("SELECT k, ts, bid FROM memory");
  for (const auto& [name, got, want] : {std::tuple{"a stream", taken(stream(), table), 94}, {"a grouping of a table", taken(grouped(session.Sql("SELECT k, at FROM trades")), table), 94},
                                        {"a grouping of a stream", taken(grouped(stream()), table), 3000}})
    if (got != static_cast<uint64_t>(want)) throw std::runtime_error(std::string(name) + ": the join got " + std::to_string(got) + " rows");
}

// A limit ends the join before it has taken all the left rows that it looked at. They must go then, and not stay until the end of the query: here
// that would be 96 KiB for each of forty joins, one after the other, in 2 MiB.
void ALimitFreesTheLeftRows() {
  Session session(Runtime::Make({1, 1, 64 << 20}), 2 << 20);
  session.Execute("CREATE TABLE numbers AS SELECT range AS at FROM range(16)");
  std::vector<Batch> rows;
  for (int row = 0; row < 16; ++row) {
    const auto one = session.Sql("SELECT at FROM numbers WHERE at = " + std::to_string(row)).Collect();
    rows.push_back(one.batches().front());
  }
  const auto table = Table::FromBatches(rows.front().schema(), rows);
  std::optional<Query> all;
  for (int part = 0; part < 40; ++part) {
    // Each row comes in a batch of its own, and the query makes a long text for it.
    const auto name = "stream_" + std::to_string(part);
    session.RegisterQuery(name, session.FromSource(std::make_shared<BatchesSource>(table)));
    const auto one = session.Sql("SELECT at, rpad(at::VARCHAR, 6144, 'x') AS note FROM " + name)
                         .WindowJoin(session.Sql("SELECT * FROM numbers"), {}, {}, "at", "at", {CountRows().Alias("n")}, {-1, 0}).Limit(1);
    all = all ? all->UnionAll(one) : one;
  }
  if (const auto got = all->Collect().num_rows(); got != 40) throw std::runtime_error(std::to_string(got) + " rows");
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-few-left-rows");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  Tables tables(dir.generic_string());
  RUN(TheRightSideGivesWhatCounts(tables.session));
  RUN(TradesFarApart(tables.session));
  RUN(AConditionOnAKeyHoldsOnBothSides(tables.session));
  RUN(TheScanOfAJoinGivesWhatCounts(tables.session));
  RUN(SmallBatchesCount(tables.session));
  RUN(ALeftSideThatNeedsMemoryWaits());
  RUN(TheRestGoesToDisk(dir.generic_string()));
  RUN(AViewOfTheTime(tables.session));
  RUN(UnsignedTimes(tables.session));
  RUN(RangesOfSmallUnsignedTimes());
  RUN(TheFirstRowsSayLittle());
  RUN(FewOfManyKeys(dir.generic_string()));
  RUN(TheScanStopsToTestKeys(dir.generic_string()));
  RUN(ACopyNeedsRoom());
  RUN(ACopyOfLongTextsNeedsRoom(dir.generic_string()));
  RUN(AStreamCountsAsLarge(tables.session));
  RUN(ALimitFreesTheLeftRows());
}
