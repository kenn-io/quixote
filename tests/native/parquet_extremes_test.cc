// SPDX-License-Identifier: MIT
// MIN, MAX and COUNT that the statistics of a file can answer. They may only do so if they name values of the column. Otherwise
// the rows have to be read, and the answer is the same either way.
#include <filesystem>
#include <functional>

#include "parquet_field_ids.h"
#include "parquet_kinds.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using File = std::shared_ptr<const Bytes>;
using Lines = std::vector<std::string>;
constexpr size_t kRows = 3000, kGroup = 500;

struct Asked {
  Table table;
  uint64_t pages = 0, groups_skipped = 0, rows_in = 0, rows_out = 0;  // Of all scans.
};
Asked Ask(const Session& session, const std::string& sql, size_t threads = 4) {
  Asked out{session.Sql(sql).Collect({.max_contexts = threads, .profile = true})};
  const auto profile = *out.table.profile();
  for (const auto& op : profile.operators)
    if (op.name == "ParquetScan") out.pages += op.pages_total, out.groups_skipped += op.row_groups_pruned, out.rows_in += op.rows_in, out.rows_out += op.rows_out;
  return out;
}
void SetFiles(Session& session, const std::string& name, const std::vector<File>& files) {
  std::vector<ParquetFile> scanned;
  for (const auto& file : files) scanned.push_back(InMemory(file, name));
  session.RegisterQuery(name, ScanParquet(session, std::move(scanned)));
}
Session MakeSession(size_t threads = 4) { return Session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 2})); }

// Scans answer these from the footer, but not for BOOLEAN or for numbers with a point, whose bounds leave out NaN.
bool Answered(const Kind& kind) { return kind.read != Type::Boolean && !kind.read.is_floating(); }
bool Same(const Kind& kind, const std::optional<std::string>& a, const std::optional<std::string>& b) {
  return a == b || (a && b && kind.read.is_floating() && !Less(kind, *a, *b) && !Less(kind, *b, *a));
}

// Every type, with statistics for all columns, for every second one, and for none; and as our writer makes a file, which cuts long
// texts, so that some groups may have to be read.
struct Written {
  std::string name;
  File file;
  std::function<bool(size_t)> known;  // Whether the footer has all of a column.
};
File Own(const Session& session, const std::string& sql, ParquetWriteOptions options) {
  const auto folder = MakeTestDirectory("quixote-extremes");
  WriteParquet(session.Sql(sql), (folder / "t.parquet").string(), options);
  auto bytes = Load(folder / "t.parquet");
  std::filesystem::remove_all(folder);
  return bytes;
}
std::vector<Written> FilesOf(KindRows& rows) {
  std::vector<Written> out;
  const auto add = [&](const std::string& name, const PageLayout& layout, std::function<bool(size_t)> known) {
    for (size_t c = 0; c < rows.columns.size(); ++c) rows.columns[c].statistics = known(c);
    out.push_back({name, MakeFile(rows.columns, layout), std::move(known)});
  };
  const PageLayout layout{.group_rows = kGroup, .exact = true};
  auto indexed = layout, second = layout;
  indexed.index = true;
  second.version_2 = true;
  add("statistics", layout, [](size_t) { return true; });
  add("an index", indexed, [](size_t) { return true; });
  add("some statistics", second, [](size_t c) { return c % 2 == 0; });
  add("no statistics", layout, [](size_t) { return false; });
  auto session = MakeSession();
  SetFiles(session, "t", {out[0].file});
  out.push_back({"our writer", Own(session, "SELECT * FROM t", {.row_group_rows = kGroup, .page_rows = 100}), {}});
  return out;
}

void EveryType(bool nulls) {
  auto rows = AnyRows(kRows, kGroup, nulls, 3 + nulls);
  // In the first group, every column has only NULL if it can.
  for (const auto& [file, bytes, known] : FilesOf(rows)) {
    auto session = MakeSession();
    SetFiles(session, "t", {bytes});
    for (size_t c = 1; c < rows.columns.size(); ++c) {
      const auto& kind = Kinds()[c - 1];
      const auto name = "\"" + kind.name + "\"";
      std::optional<std::string> least, greatest;
      int64_t count = 0;
      for (const auto& value : rows.columns[c].values) {
        if (!value) continue;
        ++count;
        if (!least || Less(kind, *value, *least)) least = value;
        if (!greatest || Less(kind, *greatest, *value)) greatest = value;
      }
      const Cells expected{kind.result(*least), kind.result(*greatest), Raw(count), Raw(static_cast<int64_t>(kRows))};
      const std::pair<std::string, std::vector<size_t>> queries[] = {{"min({}) AS a, max({}) AS b", {0, 1}}, {"max({}) AS a", {1}}, {"count({}) AS a", {2}},
                                                                     {"count(*) AS n, max({}) AS a, count({}) AS b, min({}) AS c", {3, 1, 2, 0}}};
      for (auto [query, wanted] : queries) {
        const bool counts = query[0] == 'c' && query.find("(*)") == query.npos;
        for (size_t at; (at = query.find("{}")) != query.npos;) query.replace(at, 2, name);
        for (const size_t threads : {1, 4}) {
          const auto [table, pages, skipped, in, read] = Ask(session, "SELECT " + query + " FROM t", threads);
          CHECK(table.num_rows() == 1);
          bool right = true;
          for (size_t i = 0; i < wanted.size(); ++i) {
            CHECK(table.schema().fields[i].type == (wanted[i] < 2 ? kind.read : Type::Int64));
            right &= Same(kind, CellsOf(table, i)[0], expected[wanted[i]]);
          }
          if (known && known(c) && (counts || Answered(kind))) right &= pages == 0 && skipped == kRows / kGroup;
          if (known && !known(c)) right &= pages > 0 && skipped == 0;
          if (right) continue;
          std::fprintf(stderr, "%s, %zu threads: %s, with %llu pages and %llu groups without a page\n", file.c_str(), threads, query.c_str(), static_cast<unsigned long long>(pages),
                       static_cast<unsigned long long>(skipped));
          CHECK(false);
        }
      }
    }
  }
}

// Rows with a BIGINT id, a number that is often NULL, a text and a day.
std::vector<PageColumn> Simple(size_t rows, bool statistics) {
  std::vector<int64_t> ids;
  Values numbers, texts;
  for (size_t i = 0; i < rows; ++i) {
    ids.push_back(static_cast<int64_t>(i));
    numbers.push_back(i < kGroup || i % 7 == 0 ? std::nullopt : std::optional(Raw(static_cast<int64_t>(i * 7919 % 1000) - 500)));
    texts.push_back("t" + std::to_string(i * 31 % 997));
  }
  std::vector<PageColumn> out{Integers("id", ids), {PageType("n", Physical::INT64, true), numbers}, Texts("s", texts, Coding::Plain)};
  for (auto& column : out) column.statistics = statistics;
  return out;
}
const PageLayout kSimple{.group_rows = kGroup, .page_rows = 100, .exact = true};

void GroupsWithAndWithoutStatistics() {
  auto session = MakeSession();
  const auto known = MakeFile(Simple(kRows, true), kSimple), bare = MakeFile(Simple(kRows, false), kSimple);
  SetFiles(session, "both", {bare, known});
  SetFiles(session, "known", {known});
  SetFiles(session, "bare", {bare});
  const std::string query = "SELECT count(*) AS a, min(id) AS b, max(id) AS c, count(n) AS d, min(n) AS e, max(s) AS f FROM ";
  int64_t present = 0;
  for (size_t i = kGroup; i < kRows; ++i) present += i % 7 != 0;
  const auto expected = [&](int64_t files) { return Lines{std::to_string(files * static_cast<int64_t>(kRows)) + "|0|2999|" + std::to_string(files * present) + "|-500|t996"}; };
  for (const auto& [name, files, pages, skipped] : {std::tuple{"both", 2, true, kRows / kGroup}, {"known", 1, false, kRows / kGroup}, {"bare", 1, true, size_t{0}}}) {
    const auto asked = Ask(session, query + name);
    CHECK(Rows(asked.table) == expected(files) && (asked.pages > 0) == pages && asked.groups_skipped == skipped);
    // A profile counts the rows all the same.
    CHECK(asked.rows_in == static_cast<uint64_t>(files) * kRows && asked.rows_out == asked.rows_in);
  }
}

// Of more than 65,536 rows, so that several threads would read one group.
void ThreadsShareOnlyGroupsThatAreRead() {
  constexpr size_t kMany = 150'000;
  std::vector<int64_t> numbers;
  Values texts;
  for (size_t i = 0; i < kMany; ++i) numbers.push_back(static_cast<int64_t>(i * 7919 % kMany)), texts.push_back("t" + std::to_string(i % 977));
  std::vector columns{Integers("n", numbers), Texts("s", texts, Coding::Dictionary)};
  const auto bare = MakeFile(columns, {.page_rows = 20000});
  for (auto& column : columns) column.statistics = true;
  const auto known = MakeFile(columns, {.page_rows = 20000, .exact = true});
  auto session = MakeSession(8);
  for (const auto& [files, count] : {std::pair{std::vector{known}, kMany}, {std::vector{known, bare}, 2 * kMany}}) {
    SetFiles(session, "t", files);
    const auto asked = Ask(session, "SELECT count(*) AS a, count(s) AS b, min(n) AS c, max(n) AS d, max(s) AS e FROM t", 8);
    CHECK(Rows(asked.table) == Lines{std::to_string(count) + "|" + std::to_string(count) + "|0|149999|t99"});
    CHECK((asked.pages > 0) == (files.size() == 2) && asked.groups_skipped == 1);
  }
}

// Every other query has to look at the rows, whatever the statistics say.
void OtherQueries() {
  auto files = MakeSession(), memory = MakeSession();
  SetFiles(files, "t", {MakeFile(Simple(kRows, true), kSimple)});
  memory.RegisterTable("t", files.Sql("SELECT * FROM t").Collect());
  for (const std::string query : {
           "SELECT min(n) AS a, max(s) AS b FROM t WHERE id > 700", "SELECT min(n) AS a, count(*) AS b FROM t WHERE n IS NOT NULL", "SELECT max(id) AS a, count(*) AS b FROM (SELECT id FROM t ORDER BY id LIMIT 10) AS q",
           "SELECT max(id) AS a FROM (SELECT DISTINCT n % 5 AS m, id % 7 AS id FROM t) AS q", "SELECT max(id + 1) AS a, min(-id) AS b FROM t", "SELECT max(id) AS a, CAST(sum(id) AS BIGINT) AS b FROM t",
           "SELECT max(id) AS a, count(DISTINCT n) AS b FROM t", "SELECT max(id) FILTER (WHERE n > 0) AS a, max(id) AS b FROM t", "SELECT n, max(id) AS a FROM t GROUP BY n ORDER BY n",
           "SELECT max(length(s)) AS a, max(s) AS b FROM t", "SELECT max(a.id) AS a, min(b.s) AS b FROM t AS a JOIN t AS b ON a.id = b.id WHERE b.n = 5",
           "SELECT id, s FROM t WHERE n = (SELECT max(n) FROM t) ORDER BY id", "SELECT max(id) AS a FROM t HAVING count(*) > 5", "SELECT max(id) AS a FROM t HAVING count(n) > 5000",
           "WITH m AS (SELECT min(n) AS a, max(n) AS b FROM t) SELECT count(*) AS c FROM t, m WHERE n = a OR n = b"}) {
    const auto expected = Rows(memory.Sql(query).Collect());
    CHECK(query.find("5000") != query.npos ? expected.empty() : !expected.empty());
    if (Rows(files.Sql(query).Collect()) == expected) continue;
    std::fprintf(stderr, "%s\n", query.c_str());
    CHECK(false);
  }
}

// What a footer says about each group of the first column.
File WithStatistics(const File& file, const std::function<void(format::Statistics&)>& change) {
  return WithFooter(*file, [&](format::FileMetaData& footer) {
    for (auto& group : footer.row_groups) change(group.columns[0].meta_data.statistics);
  });
}

// The bounds of a number: those of old writers, those of new ones, and whether these are marked as values of the column. Between
// them are the rows 20, 10 and 15, whose extremes a file may only give if it is sure of them.
struct Bounds {
  std::vector<int64_t> old, now;
  std::optional<std::pair<bool, bool>> marks;
  bool counts;
};
void OnlyActualExtremesCount() {
  auto session = MakeSession();
  const auto kind = [](const std::string& name) -> const Kind& { return *std::ranges::find(Kinds(), name, &Kind::name); };
  for (const auto& [name, scale] : {std::pair{"INTEGER", 1}, {"BIGINT", 1}, {"UINTEGER", 1}, {"UBIGINT", 1}, {"DATE", 1}, {"DECIMAL(18, 1) as an integer", 10}}) {
    const auto type = kind(name).type;
    const auto stored = [&](int64_t value) { return Raw(value * scale).substr(0, type.type == Physical::INT64 ? 8 : 4); };
    const auto file = MakeFile({{type, {stored(20), stored(10), stored(15)}, Coding::Plain, 0, true}});
    for (const auto& [old, now, marks, counts] : {Bounds{{10, 20}, {10, 20}, {}, true}, {{10, 20}, {0, 100}, {}, false},  // Wider bounds without a mark are allowed.
                                                  {{10, 20}, {0, 20}, {}, false}, {{}, {0, 100}, {}, false}, {{}, {10, 20}, {}, false}, {{}, {10, 20}, std::pair(true, true), true},
                                                  {{10, 20}, {0, 100}, std::pair(false, false), false}, {{10, 20}, {10, 20}, std::pair(false, true), false}, {{10, 20}, {}, {}, true}}) {
      SetFiles(session, "t", {WithStatistics(file, [&](format::Statistics& statistics) {
        statistics = {};
        if (!old.empty()) statistics.__set_min(stored(old[0])), statistics.__set_max(stored(old[1]));
        if (!now.empty()) statistics.__set_min_value(stored(now[0])), statistics.__set_max_value(stored(now[1]));
        if (marks) statistics.__set_is_min_value_exact(marks->first), statistics.__set_is_max_value_exact(marks->second);
      })});
      const auto asked = Ask(session, "SELECT min(\"" + type.name + "\") AS a, max(\"" + type.name + "\") AS b FROM t");
      CHECK(CellsOf(asked.table, 0)[0] == kind(name).result(stored(10)) && CellsOf(asked.table, 1)[0] == kind(name).result(stored(20)));
      // The old fields order numbers as signed ones, so they say nothing here.
      CHECK((asked.pages == 0) == (counts && (std::string_view(name)[0] != 'U' || marks)));
    }
  }
}

void TextsNeedMarksAndCounts() {
  auto session = MakeSession();
  const auto file = MakeFile({{Texts("s", {"bbb", std::nullopt, "xyz", "abc"}, Coding::Plain, true).type, {"bbb", std::nullopt, "xyz", "abc"}, Coding::Plain, 0, true}});
  for (const auto& marks : {std::pair{std::optional(true), std::optional(true)}, {std::optional(false), std::optional(true)}, {std::optional(true), std::optional(false)}, {std::nullopt, std::nullopt}}) {
    SetFiles(session, "t", {WithStatistics(file, [&](format::Statistics& statistics) {
      if (marks.first) statistics.__set_is_min_value_exact(*marks.first);
      if (marks.second) statistics.__set_is_max_value_exact(*marks.second);
    })});
    const auto asked = Ask(session, "SELECT min(s) AS a, max(s) AS b, count(s) AS c FROM t");
    CHECK(Rows(asked.table) == Lines{"abc|xyz|3"} && (asked.pages == 0) == (marks.first.value_or(false) && marks.second.value_or(false)));
  }
  // Without the number of NULLs, the extremes are known, and the count is not.
  SetFiles(session, "t", {WithStatistics(file, [](format::Statistics& statistics) {
    statistics.__set_is_min_value_exact(true), statistics.__set_is_max_value_exact(true);
    statistics.__isset.null_count = false;
  })});
  const auto ends = Ask(session, "SELECT min(s) AS a, max(s) AS b FROM t"), counted = Ask(session, "SELECT max(s) AS b, count(s) AS c FROM t");
  CHECK(Rows(ends.table) == Lines{"abc|xyz"} && ends.pages == 0 && Rows(counted.table) == Lines{"xyz|3"} && counted.pages > 0);
}

// Two texts begin alike for longer than the statistics of our writer reach. The second group has short ones.
void LongTextsThatOurWriterCuts() {
  auto session = MakeSession();
  const auto file = Own(session, "SELECT * FROM (VALUES (repeat('m', 3000) || 'a'), (repeat('m', 3000) || 'z'), ('n'), ('o')) AS q(s)", {.row_group_rows = 2, .page_rows = 2});
  SetFiles(session, "t", {file});
  const auto asked = Ask(session, "SELECT min(s) AS a, max(s) AS b, count(*) AS n FROM t");
  CHECK(Rows(asked.table) == Lines{std::string(3000, 'm') + "a|o|4"} && asked.pages > 0 && asked.groups_skipped == 1);
}

// The texts of the statistics take 100 KB in the first group. The second group, without any, still has to find room for its pages.
void StatisticsLeaveTheMemoryToThePages() {
  std::vector<PageColumn> columns;
  std::string query = "SELECT ";
  for (int c = 0; c < 24; ++c) {
    const auto name = "c" + std::to_string(10 + c);
    Values values;
    for (int i = 0; i < 80; ++i) values.push_back("abcde"[i % 5] + std::string(i < 40 ? 2100 : 5100, static_cast<char>('a' + c)));
    columns.push_back(Texts(name, values, Coding::Plain));
    query += (c ? ", min(" : "min(") + name + ") AS a" + std::to_string(c) + ", max(" + name + ") AS b" + std::to_string(c);
  }
  const auto bare = MakeFile(columns, {.group_rows = 40});
  for (auto& column : columns) column.statistics = true;
  const auto first = WithFooter(*MakeFile(columns, {.group_rows = 40, .exact = true}), [](format::FileMetaData& footer) {
    for (auto& column : footer.row_groups[1].columns) column.meta_data.__isset.statistics = false;
  });
  Session session(MakeTestRuntime({.cpu_threads = 1, .io_threads = 1}));
  SetFiles(session, "bare", {bare});
  SetFiles(session, "first", {first});
  const auto answer = [&](const std::string& name, std::optional<uint64_t> limit) { return Rows(session.Sql(query + " FROM " + name).Collect({.memory_limit = limit})); };
  const auto expected = answer("bare", {});
  // How little is enough to read all rows. With statistics, about as much has to be enough.
  uint64_t too_little = 1 << 16, enough = 1 << 26;
  while (enough - too_little > 1 << 12) {
    const auto limit = (too_little + enough) / 2;
    try {
      CHECK(answer("bare", limit) == expected);
      enough = limit;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      too_little = limit;
    }
  }
  CHECK(answer("first", enough + (1 << 15)) == expected);
}

void NoRows() {
  auto session = MakeSession();
  SetFiles(session, "t", {MakeFile(Simple(0, true), kSimple)});
  CHECK(Rows(Ask(session, "SELECT count(*) AS a, count(id) AS b, min(id) AS c, max(s) AS d FROM t").table) == Lines{"0|0|null|null"});
}
}  // namespace

int main() {
  RUN(EveryType(false));
  RUN(EveryType(true));
  RUN(GroupsWithAndWithoutStatistics());
  RUN(ThreadsShareOnlyGroupsThatAreRead());
  RUN(OtherQueries());
  RUN(OnlyActualExtremesCount());
  RUN(TextsNeedMarksAndCounts());
  RUN(LongTextsThatOurWriterCuts());
  RUN(StatisticsLeaveTheMemoryToThePages());
  RUN(NoRows());
}
