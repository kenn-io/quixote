// SPDX-License-Identifier: MIT
// A scan with hidden rows gives what the same file gives when it is written without them.
#include <algorithm>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "check.h"
#include "parquet/file.h"
#include "parquet_files.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
constexpr int64_t kRows = 12000, kSplit = 5000;

// Which rows are hidden, once for SQL and once for C++.
struct Pattern { std::string sql; bool (*hidden)(int64_t id); };
#define QUIXOTE_PATTERN(expr) Pattern{#expr, [](int64_t id) { return expr; }}
const Pattern kPatterns[] = {
    QUIXOTE_PATTERN(id < 1),
    QUIXOTE_PATTERN(id >= 11999),
    QUIXOTE_PATTERN((id - 3000) * (id - 5999) <= 0),  // A row group.
    QUIXOTE_PATTERN((id - 2700) * (id - 10100) <= 0),
    QUIXOTE_PATTERN(id * 7919 % 100 < 1),
    QUIXOTE_PATTERN(id * 7919 % 331 < 1),
    QUIXOTE_PATTERN(id % 2 < 1),
    QUIXOTE_PATTERN((id - id % 37) * 7919 % 1000 < 400),
    QUIXOTE_PATTERN(id % 4999 > 0),
    QUIXOTE_PATTERN(id >= 0),
};

// For one row group whose parts begin at multiples of 500. The rows around each of these are hidden.
const Pattern kBorders = QUIXOTE_PATTERN(((id + 30) % 500 - 60) * ((id * 7919 + 50) % 100 - 1) < 0);

// The hidden rows among those from `first` to `last`, counted from `first`. Some ranges touch.
std::vector<RowRange> Hidden(const Pattern& pattern, int64_t first, int64_t last) {
  std::vector<RowRange> ranges;
  for (auto id = first; id < last; ++id) {
    if (!pattern.hidden(id)) continue;
    const auto row = static_cast<uint64_t>(id - first);
    if (!ranges.empty() && ranges.back().end == row && id % 100) ++ranges.back().end;
    else ranges.push_back({row, row + 1});
  }
  return ranges;
}

// A hidden row differs from the others in every column but `id` and `g`, and a CAST of x, y or big fails on it.
std::string Data(std::string_view hidden, int64_t first, int64_t last, bool without) {
  const std::string where = without ? " WHERE NOT gone" : "";
  return "WITH r AS (SELECT range AS id FROM range(" + std::to_string(first) + ", " + std::to_string(last) + ")),"
      " f AS (SELECT id, " + std::string(hidden) + " AS gone FROM r),"
      " lists AS (SELECT id, list(v ORDER BY v) AS l FROM (SELECT id, CASE WHEN gone THEN -1 ELSE id END AS v FROM f"
      "   UNION ALL SELECT id, id + 1 FROM f UNION ALL SELECT id, 7 FROM f WHERE id % 5 = 0) GROUP BY id)"
      " SELECT f.id, id_group AS g,"
      " CASE WHEN gone THEN -5 WHEN f.id % 11 = 0 THEN NULL ELSE f.id * 7919 % 1000 END AS k,"
      " CASE WHEN gone THEN 'abc' ELSE CAST(f.id % 7 AS VARCHAR) END AS x,"
      " CASE WHEN gone THEN 'abc' || CAST(f.id AS VARCHAR) ELSE CAST(f.id * 3 AS VARCHAR) END AS y,"
      " CASE WHEN gone THEN 5000000000 + f.id % 3 ELSE f.id % 50 END AS big,"
      " CASE WHEN gone THEN 'hidden' ELSE 'tag' || CAST(f.id % 13 AS VARCHAR) END AS s,"
      " CASE WHEN gone THEN 'hidden' || CAST(f.id AS VARCHAR) ELSE 'text' || CAST(f.id * 31 AS VARCHAR) END AS w,"
      " CASE WHEN gone THEN 'hidden' WHEN f.id % 5 = 0 THEN NULL ELSE 'may' || CAST(f.id % 9 AS VARCHAR) END AS o,"
      " CAST(CASE WHEN gone THEN 77777 ELSE f.id % 997 END AS DECIMAL(12, 2)) AS p,"
      " CAST(CASE WHEN gone THEN 77 ELSE f.id % 50 END AS DECIMAL(12, 2)) AS q,"
      " CASE WHEN gone THEN -1e9 ELSE CAST(f.id AS DOUBLE) / 3 END AS d,"
      " l,"
      " struct_pack(n := CASE WHEN gone THEN -1 ELSE f.id END, t := CASE WHEN gone THEN 'hidden' ELSE 'in' END) AS st"
      " FROM (SELECT id, gone, id - id % 7 AS id_group FROM f) f JOIN lists ON f.id = lists.id" + where + " ORDER BY f.id";
}

const char* const kQueries[] = {
    // Without a filter.
    "SELECT count(*) FROM t",
    // The footer could answer these, but its counts and bounds include hidden rows.
    "SELECT count(*), count(k), min(k), max(id), min(id), max(s) FROM t",
    "SELECT min(s), count(o) FROM t",
    "SELECT CAST(max(p) AS DOUBLE), count(w) FROM t",
    "SELECT count(*), sum(id), sum(k), count(k), min(k), max(id), min(d) FROM t",
    "SELECT CAST(sum(p) AS DOUBLE), CAST(sum(p * q) AS DOUBLE), max(w), max(s), min(s) FROM t",
    "SELECT sum(length(w)), sum(length(s)), max(length(y)) FROM t",
    "SELECT sum(strlen(w)), sum(strlen(s)), max(strlen(y)) FROM t",
    "SELECT sum(strlen(w)), sum(strlen(s)) FROM t WHERE k < 500 AND strlen(x) = 1",
    "SELECT id, g, k, x, y, big, s, w, CAST(p AS DOUBLE), d, len(l), l[1], st.n, st.t FROM t ORDER BY id",
    "SELECT sum(CAST(x AS BIGINT)), sum(CAST(y AS BIGINT)), max(CAST(CAST(big AS INTEGER) AS BIGINT)) FROM t",
    "SELECT id, CAST(y AS BIGINT), o FROM t",
    // A condition of every kind.
    "SELECT count(*), sum(id) FROM t WHERE CAST(x AS INTEGER) > 3",
    "SELECT count(*), sum(id) FROM t WHERE CAST(y AS INTEGER) % 5 = 1",
    "SELECT count(*), sum(id) FROM t WHERE CAST(big AS INTEGER) < 20",
    "SELECT id, w FROM t WHERE s LIKE 'tag1%' AND CAST(x AS INTEGER) = 2",
    "SELECT id, w, d FROM t WHERE s <> 'tag3' AND k < 40",
    "SELECT id, s FROM t WHERE w LIKE '%9%' AND s NOT LIKE '%2%'",
    "SELECT count(*), sum(k) FROM t WHERE s = 'tag5' OR k < 100",
    "SELECT count(*), sum(id) FROM t WHERE k IS NULL",
    "SELECT count(*), sum(id) FROM t WHERE k IS NOT NULL AND id BETWEEN 2500 AND 9500 AND k IN (1, 2, 3, 77, 912, 913)",
    "SELECT count(*), sum(id) FROM t WHERE big IN (1, 5, 7, 49)",
    "SELECT count(*), sum(id) FROM t WHERE k > d",
    "SELECT count(*), sum(id) FROM t WHERE length(w) > 8",
    "SELECT id, o, w FROM t WHERE o < s OR y || 'x' = CAST(id * 3 AS VARCHAR) || o",
    "SELECT count(*), count(o), max(o) FROM t WHERE coalesce(o, w) > s",
    "SELECT id, l[1], st.t FROM t WHERE len(l) = 3 AND st.n % 3 = 1",
    // Conditions that hold for every row, by the statistics of the whole file or only without the hidden rows.
    "SELECT count(*), sum(id), sum(k) FROM t WHERE id >= 0",
    "SELECT count(*), count(k), min(k), max(id), min(s) FROM t WHERE id >= 0",
    "SELECT count(*), min(id), max(w) FROM t WHERE big < 100 AND id IS NOT NULL",
    // Sums that read the filter together with the values.
    "SELECT CAST(sum(p * q) AS DOUBLE) FROM t WHERE id >= 1000 AND id < 9000 AND p BETWEEN 10 AND 500 AND q < 24",
    "SELECT sum(k) FROM t WHERE id < 9000",
    "SELECT s, x, CAST(sum(p) AS DOUBLE), CAST(sum(p * q) AS DOUBLE), avg(d), count(*) FROM t WHERE id <= 11000 GROUP BY s, x",
    // The best rows, where a hidden row would often win.
    "SELECT id, k FROM t ORDER BY k NULLS LAST, id LIMIT 7",
    "SELECT id, k, w, s FROM t ORDER BY k DESC NULLS FIRST, id LIMIT 7 OFFSET 2",
    "SELECT id, w, x, l[1], st.n FROM t ORDER BY w LIMIT 5",
    "SELECT id, w, y, d FROM t ORDER BY id LIMIT 3",
    "SELECT id, w, y, d FROM t ORDER BY id DESC LIMIT 3",
    "SELECT id, d FROM t ORDER BY d LIMIT 3",
    "SELECT id, w, y FROM t WHERE s <> 'tag5' AND CAST(x AS INTEGER) < 6 ORDER BY k NULLS LAST, id LIMIT 5",
    // Groups.
    "SELECT g, count(*), sum(id) FROM t GROUP BY g",
    "SELECT g, CAST(sum(q) AS DOUBLE) FROM t GROUP BY g HAVING sum(q) > 170",
    "SELECT s, count(DISTINCT k), min(w) FROM t GROUP BY s",
    "SELECT s, count(*), sum(id) FROM t GROUP BY s",
    "SELECT o, count(*), sum(k) FROM t GROUP BY o",
    "SELECT DISTINCT x FROM t",
    "SELECT sum(r) FROM (SELECT row_number() OVER (ORDER BY id) * k AS r FROM t)",
    // Joins with hidden keys on either side. `u` has all rows.
    "SELECT count(*), sum(a.id) FROM t a JOIN t b ON a.id = b.id WHERE b.k < 100",
    "SELECT count(*), sum(a.id), sum(b.g) FROM t a JOIN t b ON a.id = b.id WHERE a.k < 100",
    "SELECT count(*), sum(u.v) FROM t JOIN u ON t.id = u.id",
    "SELECT count(*), count(t.k), sum(u.v) FROM u LEFT JOIN t ON u.id = t.id",
    "SELECT count(*), sum(v) FROM u WHERE id IN (SELECT id FROM t)",
    "SELECT count(*), sum(v) FROM u WHERE v > 11 AND id IN (SELECT id FROM t WHERE k < 300)",
    "SELECT count(*), sum(v) FROM u WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.id = u.id)",
    "SELECT count(*), sum(id) FROM t WHERE g IN (SELECT g FROM t WHERE k < 5)",
    "SELECT a.g, count(*), CAST(sum(a.q) AS DOUBLE) FROM t a JOIN (SELECT g FROM t GROUP BY g HAVING sum(q) > 170) b ON a.g = b.g GROUP BY a.g",
    "SELECT count(*), sum(id) FROM (SELECT id FROM t WHERE k < 500 UNION ALL SELECT id FROM t)",
    "SELECT count(*) FROM (SELECT id FROM t LIMIT 100)",
};
bool Has(std::string_view text, std::string_view part) { return text.find(part) != std::string_view::npos; }

// What the scans of a query say about the rows they have read.
std::pair<uint64_t, uint64_t> ScannedRows(const QueryProfile& profile) {
  uint64_t in = 0, out = 0;
  for (const auto& op : profile.operators)
    if (op.name == "ParquetScan") in += op.rows_in, out += op.rows_out;
  return {in, out};
}

std::set<std::string> operators;  // Of all queries so far.
struct Answer { std::vector<std::string> rows; std::pair<uint64_t, uint64_t> scanned; };
Answer Ask(Session& session, std::string_view sql, ExecutionOptions options = {}) {
  options.profile = true;
  try {
    const auto table = session.Sql(std::string(sql)).Collect(options);
    const auto profile = *table.profile();
    Answer answer{Rows(table), ScannedRows(profile)};
    for (const auto& op : profile.operators) operators.insert(op.name);
    // Only a sort at the end promises an order.
    const auto order = sql.rfind("ORDER BY"), close = sql.rfind(')');
    if (order == std::string_view::npos || (close != std::string_view::npos && order < close)) std::ranges::sort(answer.rows);
    return answer;
  } catch (const std::exception& error) {
    throw std::runtime_error(std::string(sql) + ": " + error.what());
  }
}
int differences = 0;
void Expect(const Answer& got, const Answer& want, std::string_view sql, std::string_view what) {
  // A limit can stop a scan earlier or later.
  if (got.rows == want.rows && (Has(sql, "LIMIT") || got.scanned == want.scanned)) return;
  const auto first = [](const Answer& a) { return a.rows.empty() ? "nothing" : a.rows.front(); };
  const auto text = [&](const Answer& a) {
    return std::to_string(a.rows.size()) + " rows, " + std::to_string(a.scanned.first) + " in, " +
        std::to_string(a.scanned.second) + " out, first " + first(a);
  };
  ++differences;
  std::cerr << sql << " with " << what << ": " << text(got) << ", instead of " << text(want) << '\n';
}

class Folder {
 public:
  const std::filesystem::path dir = MakeTestDirectory("quixote-parquet-hidden");
  ~Folder() {
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }
  std::string Write(Session& session, const std::string& sql, ParquetWriteOptions options = {.row_group_rows = 3000, .page_rows = 500}) {
    const auto path = (dir / ("f" + std::to_string(files_++) + ".parquet")).string();
    WriteParquet(session.Sql(sql), path, options);
    return path;
  }

 private:
  int files_ = 0;
};

// As ScanParquet of one file, but a row group is divided from fewer rows on.
Query ScanInParts(const Session& session, const std::string& path, std::vector<RowRange> hidden, uint32_t range_rows) {
  using namespace detail;
  return QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
      {{.path = path, .hidden = std::move(hidden)}}, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), std::nullopt, range_rows)));
}

const std::string kOther = "SELECT range AS id, range % 17 AS v FROM range(0, 12000)";

void EveryQueryLeavesThemOut() {
  Folder folder;
  // Four threads have enough memory to read ahead.
  Session one(MakeTestRuntime({1, 1, 512 << 20})), four(MakeTestRuntime({4, 2, 1 << 30}), 512 << 20);
  for (auto* session : {&one, &four}) session->Execute("CREATE TABLE u AS " + kOther);
  for (const auto& pattern : kPatterns) {
    const auto whole = folder.Write(four, Data(pattern.sql, 0, kRows, false));
    const auto left = folder.Write(four, Data(pattern.sql, 0, kSplit, false), {.row_group_rows = 400, .page_rows = 100});
    const auto right = folder.Write(four, Data(pattern.sql, kSplit, kRows, false), {.row_group_rows = 400, .page_rows = 100});
    const auto without = folder.Write(four, Data(pattern.sql, 0, kRows, true));
    const std::vector<ParquetFile> single{{.path = whole, .hidden = Hidden(pattern, 0, kRows)}};
    const std::vector<ParquetFile> both{{.path = left, .hidden = Hidden(pattern, 0, kSplit)},
                                        {.path = right, .hidden = Hidden(pattern, kSplit, kRows)}};
    one.RegisterQuery("t", ScanParquet(one, without));
    std::vector<Answer> want;
    for (const auto* sql : kQueries) want.push_back(Ask(one, sql));
    // Two of the four combinations for each pattern, in turn. All of them would take the sanitizers too long.
    const bool swap = (&pattern - kPatterns) % 2;
    for (const auto& [session, files] : {std::pair{&one, swap ? &both : &single}, std::pair{&four, swap ? &single : &both}}) {
      session->RegisterQuery("t", ScanParquet(*session, *files));
      for (size_t q = 0; q < std::size(kQueries); ++q)
        Expect(Ask(*session, kQueries[q]), want[q], kQueries[q], pattern.sql);
    }
  }
  // Some of the queries look up the other columns of the best rows at the end.
  CHECK(operators.contains("Fetch") && operators.contains("RankGather"));
}
// The rows of one group are divided among the threads. Ranges of hidden rows cross each border.
void SplitRowGroups() {
  for (int64_t border = 500; border < 8000; border += 500) CHECK(kBorders.hidden(border - 1) && kBorders.hidden(border));
  Folder folder;
  Session session(MakeTestRuntime({16, 2, 1 << 30}));
  const auto data = [](bool without) {
    return "SELECT id, CASE WHEN gone THEN -1 WHEN id % 11 = 0 THEN NULL ELSE id * 7919 % 1000 END AS k,"
        " CASE WHEN gone THEN 'abc' ELSE CAST(id % 300 AS VARCHAR) END AS x"
        " FROM (SELECT id, " + kBorders.sql + " AS gone FROM (SELECT range AS id FROM range(0, 8000)))" +
        (without ? " WHERE NOT gone" : "") + " ORDER BY id";
  };
  const ParquetWriteOptions options{.row_group_rows = 8000, .page_rows = 150};
  const auto whole = folder.Write(session, data(false), options), without = folder.Write(session, data(true), options);
  const auto given = ScanInParts(session, whole, Hidden(kBorders, 0, 8000), 500);
  const auto expected = ScanParquet(session, without);
  for (const std::string sql : {"SELECT count(*), sum(id), sum(k), min(k) FROM t", "SELECT id, k, x FROM t WHERE k < 50",
                                "SELECT count(*), sum(id) FROM t WHERE CAST(x AS INTEGER) % 7 = 3",
                                "SELECT count(*), sum(id), max(k) FROM t WHERE id BETWEEN 2600 AND 3400",
                                "SELECT x, count(*), sum(id) FROM t GROUP BY x", "SELECT id, x FROM t ORDER BY k, id LIMIT 9"}) {
    session.RegisterQuery("t", expected);
    const auto want = Ask(session, sql);
    session.RegisterQuery("t", given);
    for (const size_t contexts : {1, 4, 16}) {
      const auto profile = *session.Sql(sql).Collect({.max_contexts = contexts, .profile = true}).profile();
      const size_t parts = std::ranges::count_if(profile.spans, [](const auto& s) { return s.name == "ParquetScan.RowRange"; });
      // A search for the best rows can leave out parts, and a second scan fetches their other columns.
      CHECK(contexts == 1 ? parts == 0 : Has(sql, "LIMIT") ? parts > 0 : parts == contexts);
      Expect(Ask(session, sql, {.max_contexts = contexts}), want, sql, std::to_string(contexts) + " contexts");
    }
  }
}

// The best rows of a group are found first and their other columns fetched at the end, by several
// threads. The rows to fetch lie at the borders of the parts, and between them there is little else to see.
void FetchBetweenHiddenRows() {
  Folder folder;
  Session session(MakeTestRuntime({16, 2, 1 << 30}));
  const std::string best = "id IN (0, 1999, 2000, 4800, 7999)";
  const auto path = folder.Write(session, "SELECT id, CASE WHEN " + best + " THEN 1 WHEN id >= 7000 THEN 1000 ELSE -1 END AS k,"
      " 'text' || CAST(id * 31 AS VARCHAR) AS w, CASE WHEN id % 2 = 1 THEN NULL ELSE 'even' || CAST(id AS VARCHAR) END AS e,"
      " CASE WHEN id % 4 = 3 THEN NULL ELSE id + 5 END AS v FROM (SELECT range AS id FROM range(0, 8000)) ORDER BY id",
      {.row_group_rows = 8000, .page_rows = 150});
  const std::string sql = "SELECT id, w, e, v FROM t ORDER BY k, id LIMIT 5";
  const auto row = [](int64_t id) {
    const auto text = std::to_string(id);
    return text + "|text" + std::to_string(id * 31) + "|" + (id % 2 ? "null" : "even" + text) + "|" + (id % 4 == 3 ? "null" : std::to_string(id + 5));
  };
  const auto ask = [&](std::vector<RowRange> hidden, uint64_t visible, int parts, const std::vector<std::string>& want) {
    session.RegisterQuery("t", ScanInParts(session, path, std::move(hidden), 2000));
    for (const size_t contexts : {1, 4, 16}) {
      const auto table = session.Sql(sql).Collect({.max_contexts = contexts, .profile = true});
      CHECK(Rows(table) == want);
      const auto profile = *table.profile();
      // Both passes go through the whole file, and neither counts a hidden row.
      CHECK((ScannedRows(profile) == std::pair{visible, visible}));
      const auto fetch = std::ranges::find(profile.operators, "Fetch", &OperatorProfile::name);
      CHECK(fetch != profile.operators.end() && fetch->rows_in == visible && fetch->rows_out == 5);
      uint64_t rows = 0;
      int divided = 0;
      for (const auto& span : profile.spans) {
        if (span.operator_id != fetch->id || !span.name.starts_with("ParquetScan.Row")) continue;
        rows += span.rows;
        divided += span.name == "ParquetScan.RowRange";
      }
      CHECK(rows == visible && divided == (contexts == 1 ? 0 : parts));
    }
  };
  // Each part has a row to fetch, and hidden rows only between them.
  ask({{1, 1999}, {2001, 4800}, {4801, 7000}}, 1004, 4, {row(0), row(1999), row(2000), row(4800), row(7999)});
  // One part has no row at all, so nobody reads it.
  ask({{1, 2000}, {2001, 7000}}, 1002, 3, {row(0), row(2000), row(7999), row(7000), row(7001)});
}

std::string fixtures;
// A long range is skipped in steps if the pages of the columns end at different rows.
void UnevenPages() {
  Session session(MakeTestRuntime({1, 1, 512 << 20}));
  const auto path = fixtures + "/arrow-uneven-pages.parquet";
  session.RegisterQuery("whole", ScanParquet(session, path));
  for (const uint64_t from : {0, 150, 2999}) {
    for (const uint64_t rows : {4095, 4096, 4150, 5500}) {
      session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = {{from, from + rows}, {8800, 8801}}}}));
      const auto left = "SELECT * FROM whole WHERE id < " + std::to_string(from) + " OR (id >= " + std::to_string(from + rows) + " AND id <> 8800)";
      for (const std::string sql : {"SELECT id, k, s FROM ", "SELECT max(id), sum(k), count(k), max(s) FROM ",
                                    "SELECT id, s FROM (SELECT * FROM # WHERE k < 900 AND s <> 'tag3')", "SELECT s, count(k), sum(id) FROM # GROUP BY s"}) {
        const auto ask = [&](const std::string& table) {
          const auto place = sql.find('#');
          return Ask(session, place == std::string::npos ? sql + table : std::string(sql).replace(place, 1, table)).rows;
        };
        CHECK(ask("t") == ask("(" + left + ")"));
      }
    }
  }
}

// The text of the hidden rows alone is more than a column can hold.
void LongTextInHiddenRows() {
  Session session(MakeTestRuntime({1, 1, 512 << 20}));
  const auto path = fixtures + "/arrow-long-dictionary-text.parquet";
  session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = {{1, 32768}}}}));
  const std::pair<std::string, std::string> cases[]{
      {"SELECT y FROM t", "a"},
      {"SELECT id, y FROM t WHERE y <> CAST(id AS VARCHAR)", "0|a"},
      {"SELECT max(y), count(*) FROM t", "a|1"},
      {"SELECT sum(strlen(y)) FROM t", "1"},
      {"SELECT y, count(*) FROM t WHERE y || CAST(id AS VARCHAR) = 'a0' GROUP BY y", "a|1"}};
  for (const auto& [sql, row] : cases) CHECK(Ask(session, sql, {.memory_limit = 6 << 20}).rows == std::vector<std::string>{row});
  auto stream = session.Sql("SELECT y FROM t").Stream();
  const auto batch = stream.Next();
  CHECK(batch && batch->num_rows() == 1 && !stream.Next());
}

// The same inside of a struct, a list and a list of structs. All text of the file together is 60 MB.
void LongTextInsideHiddenRows() {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 1 << 30}), 512 << 20);
  const std::string text = "CASE WHEN id = 5 THEN 'a' ELSE repeat('x', 100000) END";
  const auto path = folder.Write(session, "SELECT id, struct_pack(y := " + text + ", n := id) AS st, l, ls FROM (SELECT range AS id FROM range(0, 120)) JOIN"
      " (SELECT id AS i, list(" + text + ") AS l, list(struct_pack(y := " + text + ", n := id)) AS ls FROM"
      " (SELECT range AS id FROM range(0, 120) UNION ALL SELECT range FROM range(0, 120)) GROUP BY id) ON id = i ORDER BY id",
      {.row_group_rows = 120, .page_rows = 32});
  session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = {{0, 5}, {6, 120}}}}));
  for (const auto& [sql, row] : {std::pair<std::string, std::string>{"SELECT st.y, st.n FROM t", "a|5"}, {"SELECT l[1], l[2], ls[2].y FROM t", "a|a|a"},
                                 {"SELECT id FROM t WHERE st.y || l[1] = 'aa'", "5"}, {"SELECT st.y, l[2] FROM t ORDER BY id DESC LIMIT 1", "a|a"},
                                 {"SELECT max(st.y), count(*), sum(strlen(l[1])) FROM t", "a|1|1"}})
    CHECK(Ask(session, sql, {.memory_limit = 8 << 20}).rows == std::vector<std::string>{row});
}

// Values of hidden rows stand between those of others, on pages that end within a row. There are lists without
// items and none at all, items that are NULL and texts of all kinds.
void NestedTextBetweenHiddenRows() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto data = [](const std::string& where) {
    return "SELECT id, CASE WHEN id % 11 <> 0 THEN struct_pack(s := CASE WHEN id % 7 <> 0 THEN 's' || CAST(id % 50 AS VARCHAR) END, u := 'u' || CAST(id * 7919 AS VARCHAR)) END AS st,"
           " CASE WHEN id % 13 <> 0 THEN l END AS l FROM (SELECT range AS id FROM range(0, 3000)) LEFT JOIN"
           " (SELECT id AS i, list(CASE WHEN n % 3 <> 0 THEN CASE WHEN n % 5 = 0 THEN '' ELSE 't' || CAST(id * n AS VARCHAR) END END ORDER BY n) AS l"
           " FROM (SELECT range AS id FROM range(0, 3000)), (SELECT range AS n FROM range(0, 9)) WHERE n < id % 9 GROUP BY id) ON id = i" + where + " ORDER BY id";
  };
  const std::vector<std::vector<RowRange>> patterns{{{0, 1}}, {{2999, 3000}}, {{0, 700}, {701, 702}, {1400, 1500}, {2100, 3000}}, {{5, 2995}}, [] {
    std::vector<RowRange> odd;
    for (uint64_t row = 1; row < 3000; row += 2) odd.push_back({row, row + 1});
    return odd;
  }()};
  for (const auto compression : {ParquetCompression::Uncompressed, ParquetCompression::Zstd}) {
    const ParquetWriteOptions options{.compression = compression, .row_group_rows = 1000, .page_rows = 90};
    const auto path = folder.Write(session, data(""), options);
    for (const auto& hidden : patterns) {
      std::string where = " WHERE TRUE";
      if (hidden.size() > 10) where += " AND id % 2 = 0";
      else for (const auto& [begin, end] : hidden) where += " AND NOT (id >= " + std::to_string(begin) + " AND id < " + std::to_string(end) + ")";
      const auto without = ScanParquet(session, folder.Write(session, data(where), options));
      for (const std::string sql : {"SELECT id, st.s, st.u, CAST(CAST(st IS NULL AS INTEGER) AS BIGINT), array_length(l), l[1], l[2], l[5], l[8] FROM t",
                                    "SELECT id, l[2] FROM t WHERE st.s = 's7' OR l[2] = '' OR l[5] IS NOT NULL", "SELECT id, st.u, l[3] FROM t ORDER BY id DESC LIMIT 5",
                                    "SELECT st.s, count(*), max(l[2]) FROM t GROUP BY st.s"}) {
        session.RegisterQuery("t", without);
        const auto want = Ask(session, sql).rows;
        session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = hidden}}));
        if (Ask(session, sql).rows != want) throw std::runtime_error(sql + " with " + std::to_string(hidden.size()) + " hidden ranges");
      }
    }
  }
}

// Pages that end within a list, of a hidden row or of another one, and lists without items beside missing ones.
void ListsAcrossPages() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto path = fixtures + "/arrow-split-lists.parquet";
  session.RegisterQuery("whole", ScanParquet(session, path));
  for (const uint64_t step : {2, 3, 7, 50}) {
    std::vector<RowRange> hidden;
    std::string where;
    for (uint64_t row = step / 2; row < 400; row += step) {
      const auto end = std::min<uint64_t>(400, row + (step + 1) / 3 + (step == 50));
      hidden.push_back({row, end});
      where += (where.empty() ? " WHERE NOT (" : " OR ") + ("id >= " + std::to_string(row)) + " AND id < " + std::to_string(end);
    }
    const auto without = ScanParquet(session, folder.Write(session, "SELECT * FROM whole" + where + ") ORDER BY id"));
    const auto given = ScanParquet(session, {{.path = path, .hidden = hidden}});
    for (const std::string sql : {"SELECT id, array_length(coded), coded[1], coded[2], coded[8], array_length(plain), plain[1], plain[3], plain[7] FROM t",
                                  "SELECT id, plain[1] FROM t WHERE coded[2] IS NULL AND array_length(plain) > 1", "SELECT id, coded[1] FROM t WHERE plain[1] = ''",
                                  "SELECT count(*), max(plain[2]), min(coded[3]), sum(strlen(plain[4])) FROM t"}) {
      session.RegisterQuery("t", without);
      const auto want = Ask(session, sql).rows;
      session.RegisterQuery("t", given);
      if (want.empty() || Ask(session, sql).rows != want) throw std::runtime_error(sql + " with every row of " + std::to_string(step));
    }
  }
}

// One page has nine lists, one of them with 325,000 items. What says which of them to see must not grow with the page.
void ALongListBesideHiddenRows() {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 512 << 20}));
  const auto path = folder.Write(session, "SELECT i AS id, l FROM (SELECT i, list('a') AS l FROM (SELECT CASE WHEN range < 325000 THEN 8 ELSE range - 325000 END AS i"
      " FROM range(0, 325008)) GROUP BY i) ORDER BY i", {.compression = ParquetCompression::Uncompressed});
  const std::string sql = "SELECT sum(array_length(l)), count(l[1]) FROM t";
  session.RegisterQuery("t", ScanParquet(session, path));
  CHECK(Ask(session, sql, {.memory_limit = 9 << 20}).rows == std::vector<std::string>{"325008|9"});
  session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = {{0, 1}, {2, 3}, {5, 7}}}}));
  CHECK(Ask(session, sql, {.memory_limit = 9 << 20}).rows == std::vector<std::string>{"325004|5"});
}

// Two versions of a table read one file. The second scan can take over the rows that the first one has
// selected, if both look for the same keys and hide the same rows. Each key has four rows here.
void TwoVersionsOfOneFile() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const std::string data = "SELECT range AS id, range % 10000 * 7919 % 100003 AS k FROM range(0, 40000)";
  const ParquetWriteOptions options{.row_group_rows = 10000};
  const auto path = folder.Write(session, data, options);
  const auto few = session.Sql("SELECT range * 7919 % 100003 AS n FROM range(0, 10000, 100)");
  struct Version { std::string name; Query hidden, without; };
  std::vector<Version> versions;
  for (const auto& [from, to] : {std::pair<uint64_t, uint64_t>{0, 0}, {0, 14000}, {26000, 40000}}) {
    std::vector<RowRange> hidden;
    if (from < to) hidden.push_back({from, to});
    const auto without = folder.Write(session,
        data + " WHERE range < " + std::to_string(from) + " OR range >= " + std::to_string(to), options);
    versions.push_back({std::to_string(from) + " to " + std::to_string(to),
                        ScanParquet(session, {{.path = path, .hidden = hidden}}), ScanParquet(session, without)});
  }
  const auto ask = [&](const Query& outer, const Query& inner) {
    const auto sums = inner.Join(few, {"k"}, {"n"}, JoinType::LeftSemi).GroupBy({Col("k")}, {Col("id").Sum().Alias("m")});
    auto rows = Rows(outer.Join(sums, {"k"}, {"k"}).Select({Col("id"), Col("k"), Col("m")}).Collect());
    std::ranges::sort(rows);
    return rows;
  };
  for (const auto& outer : versions) {
    for (const auto& inner : versions) {
      const auto rows = ask(outer.hidden, inner.hidden);
      CHECK(!rows.empty() && rows == ask(outer.without, inner.without));
    }
  }
}

void SmallMemoryAndStreams() {
  Folder folder;
  Session session(MakeTestRuntime({2, 2, 512 << 20, folder.dir}));
  const auto path = folder.Write(session, "SELECT range AS id, 'text' || CAST(range * 31 AS VARCHAR) AS w FROM range(0, 60000)", {.row_group_rows = 30000});
  std::vector<RowRange> odd;
  for (uint64_t row = 1; row < 60000; row += 2) odd.push_back({row, row + 1});
  session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = odd}}));
  const auto spilled = session.Sql("SELECT count(*), sum(n), sum(id) FROM (SELECT w, id, count(*) AS n FROM t GROUP BY w, id)")
      .Collect({.memory_limit = 2 << 20, .profile = true});
  CHECK(Rows(spilled) == std::vector<std::string>{"30000|30000|899970000"});
  CHECK(spilled.profile()->total_spilled_bytes > 0);
  auto stream = session.Sql("SELECT id FROM t").Stream();
  uint64_t rows = 0;
  int64_t sum = 0;
  while (const auto batch = stream.Next()) {
    const auto& id = detail::Columns(*batch)[0];
    for (uint64_t r = 0; r < batch->num_rows(); ++r) sum += reinterpret_cast<const int64_t*>(id.values.data())[id.offset + r];
    rows += batch->num_rows();
  }
  CHECK(rows == 30000 && sum == 899970000);
  auto dropped = session.Sql("SELECT id FROM t").Stream();
  CHECK(dropped.Next());
}

// A limit needs more rows of the file than it gives, whatever the threads may read ahead.
void LimitsBehindHiddenRows() {
  Folder folder;
  Session session(MakeTestRuntime({4, 2, 1 << 30}), 512 << 20);  // Enough for the threads to read ahead.
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 60000)");
  for (const auto& hidden : std::vector<std::vector<RowRange>>{{{0, 5}}, {{0, 2999}}, {{0, 20000}}, {{3, 30000}, {30004, 59998}}}) {
    session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = hidden}}));
    std::vector<std::string> all;
    for (uint64_t row = 0; row < 60000; ++row)
      if (std::ranges::none_of(hidden, [&](const auto& range) { return range.begin <= row && row < range.end; })) all.push_back(std::to_string(row));
    for (const auto& [limit, offset] : {std::pair{1, 0}, {5, 0}, {4, 3}, {9, 0}, {10, 0}}) {
      const auto got = Rows(session.Sql("SELECT id FROM t LIMIT " + std::to_string(limit) + " OFFSET " + std::to_string(offset)).Collect({.max_contexts = 4}));
      const auto from = std::min<size_t>(offset, all.size()), to = std::min<size_t>(offset + limit, all.size());
      CHECK(got == std::vector<std::string>(all.begin() + from, all.begin() + to));
    }
  }
}

// Groups that are hidden as a whole are not read, and no count shows hidden rows.
void WhatAProfileShows() {
  Folder folder;
  Session session(MakeTestRuntime({1, 1, 512 << 20}));
  const auto bytes = Load(folder.Write(session, "SELECT range AS id, range % 10 AS k FROM range(0, 10000)", {.row_group_rows = 1000, .page_rows = 500}));
  auto file = InMemory(bytes, "part 1");
  file.hidden = {{0, 4000}, {4000, 6000}, {6100, 6103}, {7000, 10000}};
  session.RegisterQuery("t", ScanParquet(session, {file}));
  for (const std::string sql : {"SELECT sum(id) FROM t", "SELECT sum(id) FROM t WHERE k < 11"}) {
    const auto table = session.Sql(sql).Collect({.profile = true});
    CHECK(Rows(table) == std::vector<std::string>{std::to_string((6000 + 6999) * 500 - 6100 - 6101 - 6102)});
    const auto profile = *table.profile();
    CHECK((ScannedRows(profile) == std::pair<uint64_t, uint64_t>{997, 997}));
    uint64_t rows = 0;
    for (const auto& span : profile.spans)
      if (span.name == "ParquetScan.RowGroup") rows += span.rows;
    CHECK(rows == 997);
    for (const auto& op : profile.operators) {
      CHECK(op.rows_in <= 997 && op.rows_out <= 997);
      if (op.name == "ParquetScan") CHECK(op.row_groups_total == 10 && op.row_groups_pruned == 9);
    }
    const auto explained = Rows(*session.Execute("EXPLAIN ANALYZE " + sql).table);
    CHECK(std::ranges::any_of(explained, [](const auto& line) { return Has(line, "997"); }));
    CHECK(std::ranges::none_of(explained, [](const auto& line) { return Has(line, "1000"); }));
  }
}

// Join keys rule out whole pages by the page index, which counts the rows of these pages.
void WhatAJoinFilterCounts() {
  Folder folder;
  Session session(MakeTestRuntime({2, 1, 512 << 20}));
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 1000)", {.row_group_rows = 1000, .page_rows = 100});
  session.RegisterQuery("t", ScanParquet(session, {{.path = path, .hidden = {{1, 50}, {960, 962}}}}));
  const auto table = session.Sql("SELECT count(*), sum(id) FROM t WHERE id IN (SELECT range FROM range(950, 1000))").Collect({.profile = true});
  CHECK(Rows(table) == std::vector<std::string>{"48|46804"});
  const auto profile = *table.profile();
  for (const auto& op : profile.operators) {
    if (op.name != "ParquetScan") continue;
    CHECK(op.pages_total == 10 && op.pages_pruned == 9);
    CHECK(op.rows_in == 949 && op.runtime_filter_rows_in == 949 && op.runtime_filter_rows_pruned == 901);
  }
}

void MistakesAreErrors() {
  Folder folder;
  Session session(MakeTestRuntime());
  const auto path = folder.Write(session, "SELECT range AS id FROM range(0, 100)");
  const auto scan = [&](std::vector<RowRange> hidden) {
    return ScanParquet(session, {{.path = path}, {.path = path, .hidden = std::move(hidden)}});
  };
  CHECK(scan({{0, 100}}).Collect().num_rows() == 100);
  CHECK(scan({{0, 5}, {5, 6}, {99, 100}}).Collect().num_rows() == 193);
  for (const auto& wrong : std::vector<std::vector<RowRange>>{{{5, 5}}, {{7, 5}}, {{5, 7}, {6, 9}}, {{8, 9}, {1, 2}}, {{1, 2}, {1, 2}}, {{100, 101}},
                                                              {{99, 101}}, {{0, UINT64_MAX}}})
    CHECK(Has(Fails(ErrorCode::Invalid, [&] { (void)scan(wrong); }), path));
}
}  // namespace

int main(int argc, char** argv) {
  if (argc != 2) {
    std::cerr << "usage: parquet_hidden_rows_test FOLDER_OF_FIXTURES\n";
    return 2;
  }
  fixtures = argv[1];
  const std::pair<const char*, void (*)()> tests[]{
      {"every query", EveryQueryLeavesThemOut},
      {"split row groups", SplitRowGroups},
      {"fetch", FetchBetweenHiddenRows},
      {"uneven pages", UnevenPages},
      {"long text", LongTextInHiddenRows},
      {"long text inside", LongTextInsideHiddenRows},
      {"nested text", NestedTextBetweenHiddenRows},
      {"lists across pages", ListsAcrossPages},
      {"long list", ALongListBesideHiddenRows},
      {"two versions", TwoVersionsOfOneFile},
      {"small memory", SmallMemoryAndStreams},
      {"limits", LimitsBehindHiddenRows},
      {"profile", WhatAProfileShows},
      {"join filter", WhatAJoinFilterCounts},
      {"mistakes", MistakesAreErrors},
  };
  int failed = 0;
  for (const auto& [name, test] : tests) {
    try { test(); }
    catch (const std::exception& error) {
      std::cerr << name << ": " << error.what() << '\n';
      ++failed;
    }
  }
  return failed + (differences != 0);
}
