// SPDX-License-Identifier: MIT
// MIN, MAX and COUNT that the statistics of a file can answer. They may only do so if they name values of the column. Otherwise
// the rows have to be read, and the answer is the same either way.
#include <cmath>
#include <filesystem>
#include <functional>
#include <limits>

#include "parquet_answers.h"
#include "parquet_field_ids.h"
#include "parquet/file.h"
#include "parquet_kinds.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;

namespace {
constexpr size_t kRows = 3000, kGroup = 500;

// Scans answer these from the footer, but not for BOOLEAN, for numbers with a point, whose bounds leave out NaN (see
// FloatsNeedAProof), or for INT96, whose bounds can be any.
bool Answered(const Kind& kind) { return kind.read != Type::Boolean && !kind.read.is_floating() && kind.type.type != Physical::INT96; }
// Whether two values of a result are equal. Zeros and NaN can have different bits.
bool Same(const Kind& kind, const std::optional<std::string>& a, const std::optional<std::string>& b) {
  if (a == b || !a || !b || !kind.read.is_floating()) return a == b;
  const auto number = [&](const std::string& bytes) { return kind.read == Type::Float32 ? static_cast<double>(pages::As<float>(bytes)) : pages::As<double>(bytes); };
  return number(*a) == number(*b) || (std::isnan(number(*a)) && std::isnan(number(*b)));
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
          const auto [table, pages, pages_skipped, skipped, in, read] = Ask(session, "SELECT " + query + " FROM t", threads);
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
    // Every footer has the number of rows, with or without statistics.
    for (const std::string count : {"count(*)", "count(1)", "count('x')"}) {
      const auto counted = Ask(session, "SELECT " + count + " AS a FROM " + name);
      CHECK(Rows(counted.table) == Lines{std::to_string(files * kRows)} && counted.pages == 0 && counted.groups_skipped == files * (kRows / kGroup));
      CHECK(counted.rows_in == static_cast<uint64_t>(files) * kRows && counted.rows_out == counted.rows_in);
    }
    CHECK(Rows(Ask(session, std::string("SELECT count(NULL) AS a, count(CAST(NULL AS INTEGER)) AS b FROM ") + name).table) == Lines{"0|0"});
  }
}

void ThreadsShareOnlyGroupsThatAreRead() {
  const auto bare = MakeFile(Simple(kRows, false), {.page_rows = 90}), known = MakeFile(Simple(kRows, true), {.page_rows = 90, .exact = true});
  for (const auto& [files, count] : {std::pair{std::vector{known}, kRows}, {std::vector{known, bare}, 2 * kRows}}) {
    auto session = MakeSession(8);
    const ScannedInParts scanned(session, files, 170);
    session.RegisterQuery("t", scanned.query());
    const auto asked = Ask(session, "SELECT count(*) AS a, count(s) AS b, min(id) AS c, max(id) AS d, max(s) AS e FROM t", 8);
    CHECK(Rows(asked.table) == Lines{std::to_string(count) + "|" + std::to_string(count) + "|0|2999|t996"});
    CHECK((asked.pages > 0) == (files.size() == 2) && asked.groups_skipped == 1 && ScannedInParts::Shared(*asked.table.profile()) == (files.size() == 2));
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

// The extremes of something that rises or falls with a column come from those of the column.
void ConvertedColumns() {
  auto session = MakeSession();
  SetFiles(session, "t", {Own(session, "SELECT epoch_ms(946555200000 + i * 3600000) AS ts, (i % 300 - 100)::SMALLINT AS small FROM range(1000) AS r(i)",
                              {.row_group_rows = 300, .page_rows = 100})});
  for (const auto& [query, reads] : {std::pair{"SELECT min(year(ts::DATE)) AS a, max(year(ts)) AS b, year(max(DATE '2000-01-01' - small::INTEGER)) AS c, min(7 - small::BIGINT) AS d FROM t", false},
                                     {"SELECT max(day(ts)) AS a FROM t", true}, {"SELECT min(small::BIGINT * small::BIGINT) AS a FROM t", true}}) {
    const auto [table, pages, pages_skipped, skipped, in, read] = Ask(session, query, 2);
    CHECK(table.num_rows() == 1 && (pages > 0) == reads);
    if (!reads) CHECK(Rows(table) == std::vector<std::string>{"1999|2000|2000|-192"});
  }
  // A grouping right above the scan, as the C++ and Python APIs make it.
  const auto direct = Ask(session.Sql("SELECT * FROM t").GroupBy({}, {Col("small").Cast(Type::Int64).Min().Alias("a"), Col("small").Cast(Type::Int64).Max().Alias("b")}), 2);
  CHECK(direct.pages == 0 && Rows(direct.table) == std::vector<std::string>{"-100|199"});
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

// Two row groups with the keys from 1 to 4 and from 3 to 6 are not in order as a whole, and with 5 to 8 in the second one they are. That
// goes by the extremes, whichever fields name them. Bounds that can be wider say nothing.
void OverlappingRowGroupsShow() {
  const auto stored = [](int64_t value) { return Raw(value); };
  const auto type = std::ranges::find(Kinds(), std::string("BIGINT"), &Kind::name)->type;
  enum class Fields { Old, Both, Now };
  for (const int64_t second : {3, 5})
    for (const auto fields : {Fields::Old, Fields::Both, Fields::Now}) {
      std::vector<std::optional<std::string>> values;
      for (const int64_t first : {int64_t{1}, second}) for (int64_t key = first; key < first + 4; ++key) values.push_back(stored(key));
      const auto file = WithStatistics(MakeFile({{type, values, Coding::Plain, 0, true}}, {.group_rows = 4}), [&](format::Statistics& statistics) {
        const auto low = statistics.min_value, high = statistics.max_value;
        statistics = {};
        if (fields != Fields::Now) statistics.__set_min(low), statistics.__set_max(high);
        if (fields != Fields::Old) statistics.__set_min_value(low), statistics.__set_max_value(high);
      });
      const auto ledger = std::make_shared<detail::MemoryLedger>();
      const auto plan = detail::parquet_scan::MakeScan(std::make_shared<detail::parquet_scan::HostFile>(InMemory(file, "keys").file, CancelToken{}), ledger);
      const auto scan = plan->Open(std::make_shared<detail::QueryBudget>(ledger, 16 << 20), {.outputs = {0}}, 2, {});
      CHECK(scan->IsOutOfOrder(0) == (second == 3 && fields != Fields::Now));
    }
}

// Another file has the column in a type with a sign. The numbers of this one are still read without, and so are its old bounds, which
// have the wrong order then and do not count.
void OldBoundsOfUnsignedNumbersInAWiderColumn() {
  const auto session = MakeSession();
  const auto kind = [](const std::string& name) { return std::ranges::find(Kinds(), name, &Kind::name)->type; };
  for (const std::string name : {"UINTEGER", "UBIGINT"}) {
    auto number = kind(name), wide = kind(name == "UINTEGER" ? "BIGINT" : "DOUBLE");
    number.name = wide.name = "u";
    const auto stored = [&](uint64_t value) { return Raw(value).substr(0, number.type == Physical::INT64 ? 8 : 4); };
    const uint64_t large = name == "UINTEGER" ? 3'000'000'000 : uint64_t{3} << 62;
    const auto old = WithStatistics(MakeFile({{number, {stored(large), stored(5)}, Coding::Plain, 0, true}}), [&](format::Statistics& statistics) {
      statistics = {};
      statistics.__set_min(stored(large));  // As if it had a sign.
      statistics.__set_max(stored(5));
    });
    const auto now = MakeFile({{wide, {Raw(wide.type == Physical::DOUBLE ? std::bit_cast<uint64_t>(1.0) : 1)}, Coding::Plain, 0, true}});
    const auto all = ScanParquet(session, {InMemory(old, "old"), InMemory(now, "now")}, {.union_by_name = true});
    CHECK(all.schema().fields[0].type == (name == "UINTEGER" ? Type::Int64 : Type::Float64));
    const auto number_of = [](const Query& query) { return Rows(query.Collect()); };
    CHECK(number_of(all.Select({Col("u").Max().Cast(Type::Decimal128(20, 0)).Cast(Type::Utf8).Alias("a")})) == Lines{std::to_string(large)});
    CHECK(number_of(all.Filter(Col("u").Greater(Lit(int64_t{100}).Cast(all.schema().fields[0].type))).Select({CountRows().Alias("n")})) == Lines{"1"});
  }
  bool refused = false;
  try { (void)ScanParquet(session, {InMemory(MakeFile({Texts("s", {"a"}, Coding::Plain)}), "f")}, {.columns = {{.name = "s", .type = Type::Utf8}}, .union_by_name = true}); }
  catch (const EngineError& error) { refused = error.code() == ErrorCode::Invalid; }
  CHECK(refused);
}

// The bounds of a floating-point column leave out NaN, which is the greatest value here, and may name either zero. So they count only
// with a proof that there is no NaN, and for a bound of zero that the column has one kind of it.
constexpr double kNan = std::numeric_limits<double>::quiet_NaN();
struct Floats {
  std::string name;
  std::vector<std::optional<double>> values;
  bool answered;  // Whether no row is read.
  std::vector<double> unused = {};  // Entries of the dictionary that no row has.
  Coding coding = Coding::Dictionary;
  bool page_counts = true;
  // What the footer says of the bounds, if not what a writer makes of the values.
  std::function<void(format::Statistics&, const std::function<std::string(double)>&)> change = {};
};
void FloatsNeedAProof() {
  // Each value stands in many rows, so the dictionary is small beside the pages.
  constexpr size_t kTimes = 200;
  const auto no_nan = [](format::Statistics& out, const auto&) { out.__set_nan_count(0); };
  const auto only_old = [](format::Statistics& out, const auto&) {
    out.__set_min(out.min_value), out.__set_max(out.max_value);
    out.__isset.min_value = out.__isset.max_value = out.__isset.is_min_value_exact = out.__isset.is_max_value_exact = false;
  };
  const auto as_both = [](format::Statistics& out, const auto&) {
    out.__set_min(out.min_value), out.__set_max(out.max_value);
    out.__isset.is_min_value_exact = out.__isset.is_max_value_exact = false;
  };
  const auto unmarked = [](format::Statistics& out, const auto&) { out.__isset.is_min_value_exact = out.__isset.is_max_value_exact = false; };
  const auto bounds = [](double low, double high) {
    return [=](format::Statistics& out, const auto& bytes) { out.__set_min_value(bytes(low)), out.__set_max_value(bytes(high)); };
  };
  const std::vector<Floats> cases = {
      {"the dictionary has no NaN", {1.5, -2.25, 7.0}, true},
      {"the footer does not say how the pages are coded", {1.5, -2.25, 7.0}, false, {}, Coding::Dictionary, false},
      {"the last pages do not use the dictionary", {1.5, -2.25, 7.0}, false, {}, Coding::EndsEarly},
      {"no dictionary", {1.5, -2.25, 7.0}, false, {}, Coding::Plain},
      {"no dictionary, and the footer counts no NaN", {1.5, -2.25, 7.0}, true, {}, Coding::Plain, false, no_nan},
      {"a NaN", {1.5, kNan, 7.0}, false},
      {"a NaN first", {kNan, 7.0, 1.5}, false},
      {"a NaN that the footer counts", {1.5, kNan, 7.0}, false, {}, Coding::Dictionary, true, [](format::Statistics& out, const auto&) { out.__set_nan_count(kTimes); }},
      {"a NaN that no row has", {1.5, -2.25, 7.0}, false, {kNan}},
      {"other entries that no row has", {1.5, -2.25, 7.0}, true, {-100.0, 100.0}},
      {"a NaN beside one value", {5.0, kNan, kNan}, false},
      {"only NaN", {kNan, kNan}, false},
      {"only NaN and NULL", {std::nullopt, kNan}, false},
      {"only NULL", {std::nullopt, std::nullopt}, true},
      {"NULL beside values", {std::nullopt, 4.5, -1.0}, true},
      {"infinities", {std::numeric_limits<double>::infinity(), 1.0, -std::numeric_limits<double>::infinity()}, true},
      // Writers name -0.0 as the least zero and 0.0 as the greatest one, whatever the column has.
      {"a least zero", {0.0, 3.0}, true, {}, Coding::Dictionary, true, bounds(-0.0, 3.0)},
      {"a least zero with a sign", {-0.0, 3.0}, true, {}, Coding::Dictionary, true, bounds(-0.0, 3.0)},
      {"a greatest zero", {0.0, -3.0}, true, {}, Coding::Dictionary, true, bounds(-3.0, 0.0)},
      {"a greatest zero with a sign", {-0.0, -3.0}, true, {}, Coding::Dictionary, true, bounds(-3.0, 0.0)},
      {"nothing but zero", {0.0, 0.0}, true, {}, Coding::Dictionary, true, bounds(-0.0, 0.0)},
      {"both zeros", {0.0, -0.0, 3.0}, false, {}, Coding::Dictionary, true, bounds(-0.0, 3.0)},
      {"the other zero in no row", {0.0, 3.0}, false, {-0.0}, Coding::Dictionary, true, bounds(-0.0, 3.0)},
      {"zeros inside the bounds", {0.0, -0.0, 3.0, -3.0}, true},
      {"a zero that only the footer knows", {0.0, 3.0}, false, {}, Coding::Plain, false, [](format::Statistics& out, const auto&) { out.__set_nan_count(0); }},
      {"a bound that is NaN", {1.5, 7.0}, false, {}, Coding::Dictionary, true, bounds(kNan, 7.0)},
      {"bounds the wrong way round", {1.5, 7.0}, false, {}, Coding::Dictionary, true, bounds(7.0, 1.5)},
      {"a bound of zero that is in no entry", {1.5, 7.0}, false, {}, Coding::Dictionary, true, bounds(0.0, 7.0)},
      {"only the old fields", {1.5, 7.0}, false, {}, Coding::Dictionary, true, only_old},
      {"the old fields and the new ones agree", {1.5, 7.0}, true, {}, Coding::Dictionary, true, as_both},
      {"no field says that the bounds are values", {1.5, 7.0}, false, {}, Coding::Dictionary, true, unmarked},
  };
  const auto check = [&]<class Float>(Float, format::Type::type physical) {
    const auto bytes = [](double value) { return Raw(static_cast<Float>(value)); };
    for (const auto& [name, few, answered, unused, coding, page_counts, change] : cases) {
      PageColumn column{PageType("x", physical, true), {}, coding, 0, true};
      std::optional<Float> least, greatest;
      int64_t count = 0;
      const auto above = [](Float a, Float b) { return std::isnan(a) ? !std::isnan(b) : a > b || (a == b && !std::signbit(a) && std::signbit(b)); };
      for (size_t i = 0; i < few.size() * kTimes; ++i) {
        const auto& value = few[i * few.size() / (few.size() * kTimes)];
        column.values.push_back(value ? std::optional(bytes(*value)) : std::nullopt);
        if (!value) continue;
        const auto number = static_cast<Float>(*value);
        ++count;
        if (!least || above(*least, number)) least = number;
        if (!greatest || above(number, *greatest)) greatest = number;
      }
      for (const double value : unused) column.unused.push_back(bytes(value));
      const auto file = WithStatistics(MakeFile({column}, {.page_rows = 64, .exact = true, .page_counts = page_counts}),
                                       [&](format::Statistics& statistics) { if (change) change(statistics, bytes); });
      for (const bool local : {false, true}) for (const size_t threads : {1, 4}) for (const int64_t window : {0, 1 << 20}) {
        auto session = MakeSession(threads);
        std::optional<ScannedInParts> parts;
        detail::parquet_scan::HostReadAhead().window = window;
        if (local) session.RegisterQuery("t", parts.emplace(session, std::vector{file}, 100).query());
        else SetFiles(session, "t", {file});
        const auto asked = Ask(session, "SELECT min(x) AS a, max(x) AS b, count(x) AS c, count(*) AS d FROM t", threads);
        const auto cell = [&](size_t c) { return CellsOf(asked.table, c)[0]; };
        const auto same = [&](size_t c, const std::optional<Float>& expected) {
          const auto got = cell(c);
          if (!got || !expected) return !got && !expected;
          const auto number = pages::As<Float>(*got);
          // Which zero comes out where the column has both depends on the order of the rows.
          const bool both = name == "both zeros";
          return std::isnan(*expected) ? std::isnan(number) : number == *expected && (both || std::signbit(number) == std::signbit(*expected));
        };
        // Several threads share the row group of a local file, and no part knows how many NULLs are in it.
        const bool known = answered && !(local && threads > 1 && count && count != static_cast<int64_t>(column.values.size()));
        if (same(0, least) && same(1, greatest) && cell(2) == Raw(count) && cell(3) == Raw(static_cast<int64_t>(column.values.size())) && (asked.pages == 0) == known &&
            asked.groups_skipped == known) continue;
        std::fprintf(stderr, "%s, %s, %s, %zu threads: %s, with %llu pages\n", name.c_str(), physical == format::Type::FLOAT ? "REAL" : "DOUBLE", local ? "a local file" : "a file of the application", threads,
                     Rows(asked.table)[0].c_str(), static_cast<unsigned long long>(asked.pages));
        CHECK(false);
      }
    }
  };
  check(double{}, format::Type::DOUBLE);
  check(float{}, format::Type::FLOAT);
  detail::parquet_scan::HostReadAhead().window = 16 << 20;
}

// Rows with an `id` from 0 on and 10 numbers from -4.5 to 4.5, in row groups of 400.
std::shared_ptr<const Bytes> CodedFloats(size_t rows, bool page_counts = true, std::vector<PagePlace>* places = nullptr) {
  std::vector<int64_t> ids;
  PageColumn floats{PageType("x", format::Type::DOUBLE), {}, Coding::Dictionary, 0, true};
  for (size_t i = 0; i < rows; ++i) ids.push_back(static_cast<int64_t>(i)), floats.values.push_back(Raw(static_cast<double>(i * 7 % 10) - 4.5));
  auto id = Integers("id", ids);
  id.statistics = true;
  return MakeFile({id, floats}, {.group_rows = 400, .page_rows = 20, .exact = true, .page_counts = page_counts}, places);
}
void FloatsUnderAFilterAndInDamagedFiles() {
  auto session = MakeSession();
  const std::string query = "SELECT min(x) AS a, max(x) AS b, count(*) AS c FROM t";
  const auto ask = [&](const std::shared_ptr<const Bytes>& file, const std::string& condition = "") {
    SetFiles(session, "t", {file});
    return Ask(session, query + condition);
  };
  CHECK(ask(CodedFloats(2000)).pages == 0);
  // Here the dictionary is most of the column.
  CHECK(ask(CodedFloats(20)).pages == 1);
  // The filter cuts the second and the fifth row group.
  const auto cut = ask(CodedFloats(2000), " WHERE id >= 790 AND id < 1605");
  CHECK(Rows(cut.table) == Lines{"-4.500000|4.500000|815"} && cut.groups_skipped == 3 && cut.pages > 0);
  const auto on_floats = ask(CodedFloats(2000), " WHERE x > -5"), some = ask(CodedFloats(2000), " WHERE x > -4.5");
  CHECK(Rows(on_floats.table) == Lines{"-4.500000|4.500000|2000"} && Rows(some.table) == Lines{"-3.500000|4.500000|1800"} && some.pages > 0);
  // Every dictionary has a NaN. A look into it is one more request, and after five in vain the scan does not look any more.
  const auto requests = [&](double odd, bool page_counts) {
    PageColumn column{PageType("x", format::Type::DOUBLE), {}, Coding::Dictionary, 0, true};
    for (int i = 0; i < 8000; ++i) column.values.push_back(Raw(i % 200 ? i % 3 + 0.5 : odd));
    auto count = std::make_shared<std::atomic<int>>(0);
    const auto file = std::make_shared<Remote>(MakeFile({column}, {.group_rows = 200, .page_rows = 20, .exact = true, .page_counts = page_counts}), [count](const CancelToken&) { ++*count; });
    session.RegisterQuery("t", ScanParquet(session, std::vector{ParquetFile{.file = file}}));
    *count = 0;
    const auto asked = Ask(session, query, 1);
    CHECK(Rows(asked.table) == Lines{std::string(std::isnan(odd) ? "0.500000|nan|8000" : "0.500000|7.500000|8000")});
    return count->load();
  };
  const int without = requests(kNan, false);
  CHECK(without >= 40 && requests(kNan, true) == without + 5 && requests(7.5, true) == 40);
  // A file has REAL where another one has DOUBLE.
  auto real = PageColumn{PageType("x", format::Type::FLOAT), {}, Coding::Dictionary, 0, true};
  for (int i = 0; i < 400; ++i) real.values.push_back(Raw(i % 4 ? 0.25F : -8.5F));
  session.RegisterQuery("t", ScanParquet(session, {InMemory(CodedFloats(2000), "a"), InMemory(MakeFile({real}, {.page_rows = 50, .exact = true, .page_counts = true}), "b")}, {.union_by_name = true}));
  CHECK(Rows(Ask(session, query).table) == Lines{"-8.500000|4.500000|2400"});
  // A damaged dictionary is the error that a reader of the rows finds, with the same text.
  std::vector<PagePlace> places;
  const auto whole = CodedFloats(400, true, &places), counted = CodedFloats(400, false);
  const auto damaged = [&](const Bytes& bytes) {
    auto copy = std::make_shared<Bytes>(bytes);
    const auto first = *std::ranges::find(places, size_t{1}, &PagePlace::column);
    for (size_t at = first.offset - 82; at < first.offset - 78; ++at) (*copy)[at] = std::byte{0xff};  // In the header before 80 bytes of numbers.
    return copy;
  };
  const auto error_of = [&](const std::shared_ptr<const Bytes>& file) -> std::string {
    try { return "no error: " + Rows(ask(file).table)[0]; }
    catch (const EngineError& error) { return error.what(); }
  };
  const auto error = error_of(damaged(*counted));
  CHECK(!error.empty() && error.find("no error") == error.npos && error_of(damaged(*whole)) == error);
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
  // The largest text is in the second row group, inside the range of a filter. So this one is read, and the third one is not.
  SetFiles(session, "t", {Own(session, "SELECT * FROM (VALUES (0, 'a'), (1, 'b'), (2, repeat('x', 3000) || 'a'), (3, repeat('x', 3000) || 'z'), (4, 'n'), (5, 'o')) AS q(id, s)", {.row_group_rows = 2, .page_rows = 2})});
  const auto range = Ask(session, "SELECT max(s) AS a, min(s) AS b, count(*) AS n FROM t WHERE id >= 1");
  CHECK(Rows(range.table) == Lines{std::string(3000, 'x') + "z|b|5"} && range.groups_skipped == 1);
}

// Our writer counts NaN, and says that the limits are values. Which zero a column has only its dictionary shows, if each page uses it.
void FloatsThatOurWriterWrites() {
  auto session = MakeSession();
  struct Case { std::string name, value; bool answered; };
  for (const auto& type : {"REAL", "DOUBLE"})
    for (const auto& [name, value, answered] : std::vector<Case>{
             {"all different", "i * 0.75 - 100", true},
             {"few", "i % 7 - 3.5", true},
             {"few, with NULL", "CASE WHEN i % 5 <> 0 THEN i % 7 + 1.5 END", true},
             {"all different, from zero", "i % 1000 * 0.75", false},
             {"few, from zero", "i % 7", true},
             {"few, from zero with a sign", "CASE WHEN i % 7 = 0 THEN '-0'::DOUBLE ELSE i % 7 END", true},
             {"both zeros", "CASE i % 3 WHEN 0 THEN '-0'::DOUBLE ELSE i % 3 - 1 END", false},
             {"a page of NULL, from zero", "CASE WHEN i % 1000 < 500 THEN i % 7 END", false},
             {"a page of NULL", "CASE WHEN i % 1000 < 500 THEN i % 7 + 1 END", true},
             {"a NaN among many", "CASE WHEN i % 1000 = 77 THEN 'nan'::DOUBLE ELSE i * 0.75 - 100 END", false},
             {"a NaN among few", "CASE WHEN i % 7 = 3 THEN 'nan'::DOUBLE ELSE i % 7 + 1 END", false},
             {"only NaN", "'nan'::DOUBLE", false}, {"only NULL", "NULL", true}}) {
      const auto rows = session.Sql("SELECT i, (" + value + ")::" + type + " AS x FROM range(3000) r(i)").Collect();
      const std::string sql = "SELECT min(x)::DOUBLE AS a, max(x)::DOUBLE AS b, count(x) AS c, count(*) AS d FROM t";
      session.RegisterQuery("t", session.FromTable(rows));
      auto want = Rows(session.Sql(sql).Collect());
      SetFiles(session, "t", {Own(session, "SELECT x FROM t ORDER BY i", {.row_group_rows = 1000, .page_rows = 100})});
      const auto asked = Ask(session, sql);
      auto got = Rows(asked.table);
      // Two zeros are equal, and which of them comes out depends on the threads. With one kind in the column it has to be that one.
      if (name == "both zeros")
        for (auto* rows : {&want, &got}) if (rows->front().starts_with('-')) rows->front().erase(0, 1);
      if (got != want || (asked.groups_skipped == 3) != answered || (asked.groups_skipped == 0) == answered)
        throw std::runtime_error(std::string(type) + ", " + name + ": " + got[0] + ", not " + want[0] + ", and " + std::to_string(asked.groups_skipped) + " row groups are not read");
    }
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

// --- Under a filter. A row group answers from the footer if the statistics prove the filter for all of its rows and name what the
// query asks for. So the scan reads only the row groups at the ends of a range. ---

constexpr size_t kFiltered = 240, kTwenty = 20;
Table FilteredRows() {
  // `holes` has NULLs in the third row group, and nothing else in the sixth one.
  return Make("SELECT i AS id, make_timestamp(2024, 1, 1, i // 60, i % 60, 0) AS ts, CAST(i * 7919 % 1801 - 900 AS DECIMAL(12, 2)) AS price, 'é' || lpad(CAST(i * 7919 % 99991 AS VARCHAR), 5, '0') AS text, "
              "CASE WHEN i // 20 = 5 OR (i // 20 = 2 AND i % 7 = 0) THEN NULL ELSE CAST(i * 37 % 1000 AS INTEGER) END AS holes, i * 7919 % 1000 / 1000.0 AS ratio FROM range(240) AS q(i) ORDER BY i");
}
// Row group 0 is ruled out, 1 and 10 are cut, 2 to 9 lie inside, and 11 is ruled out.
const std::string kRange = "id >= 28 AND id < 204";

void UnderAFilter() {
  const auto rows = FilteredRows();
  auto session = MakeSession();
  session.RegisterTable("memory", rows);
  const auto known = PagesOf(rows, {.statistics = true});
  const auto plain = MakeFile(known, {.group_rows = kTwenty, .exact = true}), bare = MakeFile(PagesOf(rows), {.group_rows = kTwenty});
  SetFiles(session, "plain", {plain});
  SetFiles(session, "indexed", {MakeFile(known, {.group_rows = kTwenty, .page_rows = 5, .exact = true, .index = true})});
  SetFiles(session, "bare", {bare});
  SetFiles(session, "mixed", {plain, bare});
  session.Execute("CREATE TABLE memory_twice AS SELECT * FROM memory UNION ALL SELECT * FROM memory");
  session.Execute("CREATE TABLE keys AS SELECT 3 * i AS k FROM range(80) AS q(i)");
  const auto groups_read = [](const Asked& asked) { return kFiltered / kTwenty - asked.groups_skipped; };
  // Besides `id`, so many columns are read in the two row groups at the ends.
  for (const auto& [values, columns] : {std::pair{"count(*) AS a", 0}, {"max(ts) AS a", 1}, {"min(id) AS a, max(id) AS b, count(*) AS c", 0},
                                        {"count(holes) AS a, count(*) AS b", 0},  // There the column has no NULL, so nobody has to read it for its count.
                                        {"min(price) AS a, max(price) AS b, min(text) AS c, max(text) AS d, min(holes) AS e, count(holes) AS f", 3}}) {
    const auto sql = std::string("SELECT ") + values + " FROM {} WHERE " + kRange;
    const auto asked = Ask(session, With(sql, "plain"));
    CHECK(Exact(asked.table) == Exact(session.Sql(With(sql, "memory")).Collect()) && asked.pages == static_cast<uint64_t>(2 * (1 + columns)) && groups_read(asked) == 2);
    CHECK(asked.rows_in == kFiltered);  // A profile counts the rows all the same.
  }
  for (const auto& [condition, groups] : {std::pair{"id >= 28 AND ts < TIMESTAMP '2024-01-01 03:22:00'", 2}, {"id >= 28 OR id < 2", 2}, {"NOT (id BETWEEN 4 AND 28)", 2},
                                          // A NULL does not pass a filter, so the row groups with one are read.
                                          {"holes >= 0", 1}, {"holes >= 0 AND id >= 28", 2}, {"holes IS NOT NULL", 1},
                                          // The statistics prove nothing about these.
                                          {"id % 2 = 0", 12}, {"id >= 28 AND ratio > 0.5", 11}, {"NOT false", 0}, {"1 < 2", 0}, {"1 > 2", 0}})
    for (const std::string values : {"count(*) AS n", "count(*) AS n, min(price) AS a, max(text) AS b, count(holes) AS c"}) {
      const auto sql = "SELECT " + values + " FROM {} WHERE " + condition;
      const auto expected = Exact(session.Sql(With(sql, "memory")).Collect());
      for (const std::string file : {"plain", "indexed", "bare"}) {
        const auto asked = Ask(session, With(sql, file));
        CHECK(Exact(asked.table) == expected);
        if (groups && groups_read(asked) != (file == "bare" ? 12u : static_cast<size_t>(groups))) {
          std::fprintf(stderr, "%s: %zu row groups\n", With(sql, file).c_str(), groups_read(asked));
          CHECK(false);
        }
      }
    }
  for (const std::string& query : {
           "SELECT CAST(sum(id) AS BIGINT) AS a, count(*) AS b FROM {} WHERE " + kRange, "SELECT max(ratio) AS a, count(*) AS b FROM {} WHERE " + kRange, "SELECT max(price + 1) AS a FROM {} WHERE " + kRange,
           "SELECT count(DISTINCT holes) AS a, max(id) AS b FROM {} WHERE " + kRange, "SELECT max(id) FILTER (WHERE holes > 500) AS a, count(*) AS b FROM {} WHERE " + kRange,
           "SELECT holes % 3 AS k, count(*) AS n, max(id) AS a FROM {} WHERE " + kRange + " GROUP BY 1 ORDER BY 1 NULLS LAST", "SELECT count(*) AS n, max(id) AS a FROM (SELECT * FROM {} WHERE " + kRange + " LIMIT 10000) AS q",
           "SELECT count(*) AS n, max(ts) AS a FROM {} JOIN keys ON id = k WHERE " + kRange, "SELECT count(*) AS n, max(ts) AS a FROM {} WHERE id IN (SELECT k FROM keys) AND " + kRange,
           "SELECT count(*) AS n, max(ts) AS a FROM {} WHERE " + kRange + " HAVING count(*) > 200", "SELECT id FROM {} WHERE ts = (SELECT max(ts) FROM {} WHERE " + kRange + ") ORDER BY id",
           "SELECT count(*) AS n, min(text) AS a, max(ts) AS b, count(holes) AS c FROM {} WHERE " + kRange, std::string("SELECT count(*) AS n, max(id) AS a, count(holes) AS b FROM {} WHERE id > 100000"),
           std::string("SELECT count(*) AS n, max(id) AS a FROM {} WHERE id >= 28 AND id < 24")})
    for (const auto& [file, memory] : {std::pair{"plain", "memory"}, {"indexed", "memory"}, {"mixed", "memory_twice"}})
      for (const size_t threads : {1, 4}) CHECK(Exact(session.Sql(With(query, file)).Collect({.max_contexts = threads})) == Exact(session.Sql(With(query, memory)).Collect()));
}

// The footer knows the extremes of some columns, and nothing proves those of `ratio`. So only this one is read, with one page for each
// of the 12 row groups. If all row groups know a column, its extremes are constants of the plan. So a file without statistics comes
// along, of which all columns are read, or there is a filter. The values of that file lie between those of the other one, and the
// extremes under the filter lie in row groups that it keeps whole. So they are right only if the scan tells what it has not read.
void OnlyOpenColumnsAreRead() {
  const auto rows = FilteredRows();
  const auto known = PagesOf(rows, {.statistics = true});
  auto session = MakeSession();
  session.RegisterTable("memory", rows);
  const auto inner = session.Sql("SELECT 100 + id // 10 AS id, TIMESTAMP '2024-01-01 02:00:00' + (id % 60) * INTERVAL 1 MINUTE AS ts, CAST(price / 2 AS DECIMAL(12, 2)) AS price, "
                                 "text, CAST(holes // 2 + 1 AS INTEGER) AS holes, ratio FROM memory ORDER BY memory.id").Collect();
  session.RegisterTable("inner_rows", inner);
  session.Execute("CREATE TABLE memory_twice AS SELECT * FROM memory UNION ALL SELECT * FROM inner_rows");
  const auto file = MakeFile(known, {.group_rows = kTwenty, .exact = true});
  SetFiles(session, "file", {file});
  SetFiles(session, "both", {file, MakeFile(PagesOf(inner), {.group_rows = kTwenty})});
  const auto check = [&](const std::string& name, const std::string& memory, const std::string& query, uint64_t pages) {
    for (const size_t threads : {1, 4}) {
      const auto asked = Ask(session, With("SELECT " + query, name), threads);
      const bool same = Exact(asked.table) == Exact(session.Sql(With("SELECT " + query, memory)).Collect());
      if (same && asked.pages - asked.pages_skipped == pages) continue;
      std::fprintf(stderr, "%s, %zu threads: %s rows, with %llu pages\n", query.c_str(), threads, same ? "the same" : "other", static_cast<unsigned long long>(asked.pages - asked.pages_skipped));
      CHECK(false);
    }
  };
  check("both", "memory_twice", "min(id) AS a, min(ts) AS b, min(price) AS c, max(price) AS d, max(ratio) AS e, count(*) AS f, max(ts) AS g FROM {}", 4 * 12 + 12);
  check("both", "memory_twice", "max(ratio) AS a, min(ratio) AS b, max(id) AS c, count(id) AS d, count(ratio) AS e FROM {}", 2 * 12 + 12);
  // `holes` is only NULL in one row group. There is nothing to tell then.
  check("both", "memory_twice", "max(holes) AS a, max(ratio) AS b FROM {}", 2 * 12 + 13);
  // It has NULLs in two row groups, and nobody else counts them.
  check("both", "memory_twice", "min(holes) AS a, count(holes) AS b, max(ratio) AS c FROM {}", 2 * 12 + 14);
  // No reader delivers a text that it has not read.
  check("both", "memory_twice", "max(text) AS a, max(ts) AS b, max(ratio) AS c FROM {}", 3 * 12 + 24);
  // The filter cuts two row groups. In the eight between them it holds for every row.
  check("file", "memory", "max(ts) AS a, max(ratio) AS b, count(*) AS c FROM {} WHERE " + kRange, 8 + 2 * 3);
  check("file", "memory", "min(price) AS a, max(price) AS b, max(ratio) AS c FROM {} WHERE " + kRange, 8 + 2 * 3);
  check("file", "memory", "min(id) AS a, max(ratio) AS b FROM {} WHERE " + kRange, 8 + 2 * 2);
  check("file", "memory", "max(id) AS a, min(ratio) AS b FROM {} WHERE ratio > 0.25", 24);
  // A list or a struct that is only counted has no extremes to tell, and with a NULL somewhere it has to be read.
  session.RegisterTable("nested", session.Sql("SELECT i AS id, i * 7919 % 1801 AS price, CASE WHEN i % 7 <> 3 THEN [i, i + 1] END AS list, CASE WHEN i % 5 <> 2 THEN {'a': i} END AS pair FROM range(240) AS q(i)").Collect());
  SetFiles(session, "nested_file", {Own(session, "SELECT * FROM nested ORDER BY id", {.row_group_rows = kTwenty, .page_rows = kTwenty})});
  for (const std::string query : {"min(price) AS a, max(price) AS b, count(list) AS c", "count(pair) AS a, count(list) AS b, max(id) AS c, count(*) AS d", "max(price) AS a, count(pair.a) AS b"})
    CHECK(Exact(Ask(session, With("SELECT " + query + " FROM {} WHERE " + kRange, "nested_file")).table) == Exact(session.Sql(With("SELECT " + query + " FROM {} WHERE " + kRange, "nested")).Collect()));
  // The dictionary of one column is a proof. That of the other one is not, because its last pages do not use it, and there is a NaN.
  PageColumn proven{PageType("a", format::Type::DOUBLE), {}, Coding::Dictionary, 0, true}, other{PageType("b", format::Type::DOUBLE), {}, Coding::EndsEarly, 0, true};
  for (int i = 0; i < 800; ++i) proven.values.push_back(Raw(i % 3 + 0.5)), other.values.push_back(Raw(i == 790 ? kNan : i % 4 + 0.25));
  auto bare = proven, bare_other = other;
  bare.statistics = bare_other.statistics = false;
  const PageLayout coded{.page_rows = 20, .exact = true, .page_counts = true};
  SetFiles(session, "nan", {MakeFile({proven, other}, coded), MakeFile({bare, bare_other}, coded)});
  for (const std::string query : {"max(a) AS a, max(b) AS b, min(b) AS c", "max(b) AS b, max(a) AS a, min(b) AS c"}) {
    const auto asked = Ask(session, "SELECT " + query + " FROM nan");
    CHECK(Rows(asked.table) == Lines{query[4] == 'a' ? "2.500000|nan|0.250000" : "nan|2.500000|0.250000"} && asked.pages == 3 * 40);
  }
  // Threads share one row group, and each of them reads its own rows.
  for (const uint32_t part_rows : {1, 7, 100}) {
    auto shared = MakeSession(8);
    const ScannedInParts scanned(shared, {MakeFile(known, {.page_rows = 10, .exact = true}), MakeFile(PagesOf(inner), {.page_rows = 10})}, part_rows);
    shared.RegisterQuery("file", scanned.query());
    shared.RegisterTable("half", rows);
    shared.RegisterTable("inner_half", inner);
    shared.Execute("CREATE TABLE memory AS SELECT * FROM half UNION ALL SELECT * FROM inner_half");
    const std::string query = "SELECT min(id) AS a, max(id) AS b, count(id) AS c, max(ts) AS d, max(holes) AS e, count(holes) AS f, max(ratio) AS g, count(*) AS h FROM ";
    CHECK(Exact(Ask(shared, query + "file", 8).table) == Exact(shared.Sql(query + "memory").Collect()));
  }
}

// `id >= 2` cuts through the first of three row groups and holds in the others.
void StatisticsThatSayTooLittle() {
  auto session = MakeSession();
  const Values texts{"b", "y", "a", "c", std::nullopt, "q", "d", "x", "e", std::nullopt, "w", "f"};
  const auto columns = [&](bool id, bool n, bool s) {
    std::vector out{Integers("id", {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}), Integers("n", {5, 1, 9, 4, 7, 3, 8, 2, 6, 0, 11, 10}), Texts("s", texts, Coding::Plain, true)};
    out[0].statistics = id, out[1].statistics = n, out[2].statistics = s;
    return out;
  };
  using Change = std::function<void(format::Statistics&)>;
  using Read = std::vector<std::pair<std::string, size_t>>;
  const auto check = [&](const std::vector<PageColumn>& made, size_t column, const Change& change, const Read& read) {
    SetFiles(session, "t", {WithFooter(*MakeFile(made, {.group_rows = 4, .exact = true}), [&](format::FileMetaData& footer) {
      for (auto& group : footer.row_groups) if (change) change(group.columns[column].meta_data.statistics);
    })});
    for (const auto& [value, groups] : read) {
      const auto asked = Ask(session, "SELECT " + value + " AS a FROM t WHERE id >= 2");
      const auto expected = value == "count(*)" ? "10" : value == "count(s)" ? "8" : value == "max(s)" ? "x" : "11";
      if (Rows(asked.table) == Lines{expected} && 3 - asked.groups_skipped == groups) continue;
      std::fprintf(stderr, "%s: %s from %zu row groups\n", value.c_str(), Rows(asked.table)[0].c_str(), 3 - static_cast<size_t>(asked.groups_skipped));
      CHECK(false);
    }
  };
  check(columns(true, true, true), 0, {}, {{"count(*)", 1}, {"max(s)", 1}, {"count(s)", 1}, {"max(n)", 1}});
  check(columns(true, false, false), 0, {}, {{"count(*)", 1}, {"max(s)", 3}, {"count(s)", 3}, {"max(n)", 3}});
  check(columns(true, true, false), 0, {}, {{"count(*)", 1}, {"max(s)", 3}, {"max(n)", 1}});
  check(columns(false, true, true), 0, {}, {{"count(*)", 3}, {"max(s)", 3}, {"max(n)", 3}});
  // Without the number of NULLs, or with one that cannot be, nobody knows how many texts there are.
  const Change unknown = [](format::Statistics& statistics) { statistics.__isset.null_count = false; };
  const Change many = [](format::Statistics& statistics) { statistics.__set_null_count(5); }, negative = [](format::Statistics& statistics) { statistics.__set_null_count(-1); };
  check(columns(true, true, true), 2, unknown, {{"count(*)", 1}, {"max(s)", 1}, {"count(s)", 3}});
  for (const auto& change : {many, negative}) check(columns(true, true, true), 2, change, {{"count(*)", 1}, {"count(s)", 3}});
  // A row whose `id` is NULL would not pass the filter.
  auto nullable = columns(true, true, true);
  nullable[0].type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
  for (const auto& change : {unknown, many}) check(nullable, 0, change, {{"count(*)", 3}, {"max(s)", 3}});
  // A writer may cut a long text, and then the largest value is only a limit.
  for (const bool marked : {false, true})
    check(columns(true, true, true), 2, [&](format::Statistics& statistics) {
      statistics.__set_max_value("zz");
      if (marked) statistics.__set_is_max_value_exact(false);
      else statistics.__isset.is_max_value_exact = false;
    }, {{"count(*)", 1}, {"max(s)", 3}, {"count(s)", 1}});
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
  RUN(ConvertedColumns());
  RUN(OnlyActualExtremesCount());
  RUN(OverlappingRowGroupsShow());
  RUN(OldBoundsOfUnsignedNumbersInAWiderColumn());
  RUN(FloatsNeedAProof());
  RUN(FloatsUnderAFilterAndInDamagedFiles());
  RUN(TextsNeedMarksAndCounts());
  RUN(LongTextsThatOurWriterCuts());
  RUN(FloatsThatOurWriterWrites());
  RUN(StatisticsLeaveTheMemoryToThePages());
  RUN(UnderAFilter());
  RUN(OnlyOpenColumnsAreRead());
  RUN(StatisticsThatSayTooLittle());
  RUN(NoRows());
}
