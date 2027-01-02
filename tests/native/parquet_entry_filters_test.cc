// SPDX-License-Identifier: MIT
// Filters that the scan answers once for each entry of a dictionary, and not for each row. Pages without a row that can pass are
// not read, and an entry that no row needs cannot fail.
#include "parquet_answers.h"
#include "parquet_kinds.h"
#include "run_test.h"

using namespace quixote;
using namespace quixote::test;

namespace {
PageColumn Nullable(const std::string& name, const std::vector<std::optional<int64_t>>& values, Coding coding = Coding::Dictionary) {
  PageColumn out{PageType(name, Physical::INT64, true), {}, coding};
  for (const auto& value : values) out.values.push_back(value ? std::optional(Raw(*value)) : std::nullopt);
  return out;
}
std::vector<int64_t> Ids(size_t count) {
  std::vector<int64_t> out(count);
  for (size_t i = 0; i < count; ++i) out[i] = static_cast<int64_t>(i);
  return out;
}

// --- Pages that no entry of the dictionary lets pass. ---

void Skipped(Session& session, const std::string& sql, size_t rows, size_t skipped, size_t pages) {
  const auto asked = Ask(session, sql, 1);
  if (asked.table.num_rows() == rows && asked.pages_skipped == skipped && asked.pages == pages) return;
  std::fprintf(stderr, "%s: %zu rows, and %zu of %zu pages skipped\n", sql.c_str(), static_cast<size_t>(asked.table.num_rows()), static_cast<size_t>(asked.pages_skipped), static_cast<size_t>(asked.pages));
  CHECK(false);
}

void PagesWithoutAMatch(bool version_2) {
  // Two row groups of four pages for each column. Only the second one has a 5.
  std::vector<std::optional<int64_t>> n;
  Values s;
  for (int i = 0; i < 128; ++i) {
    n.push_back(i % 4 == 1 || i == 127 ? std::optional<int64_t>(i == 125 ? 5 : 9) : i % 4 == 2 && (i < 64 || i == 126) ? std::nullopt : std::optional<int64_t>(i % 4 == 2 ? 9 : 0));
    s.push_back(n.back() ? std::optional("s" + std::to_string(*n.back())) : std::nullopt);
  }
  const auto file = MakeFile({Nullable("n", n), Texts("s", s, Coding::Dictionary, true), Integers("i", Ids(128))}, {.group_rows = 64, .page_rows = 16, .version_2 = version_2, .codec = Codec::ZSTD});
  // In memory, and as a file of the application, whose reads take a while.
  for (const auto& scanned : {InMemory(file), ParquetFile{.file = std::make_shared<Remote>(file)}}) {
    auto session = MakeSession(1);
    session.RegisterQuery("t", ScanParquet(session, {scanned}));
    Skipped(session, "SELECT n FROM t WHERE n = 5", 1, 4, 8);
    Skipped(session, "SELECT s FROM t WHERE s = 's5'", 1, 4, 8);
    Skipped(session, "SELECT n FROM t WHERE n = 4", 0, 8, 8);
    Skipped(session, "SELECT n FROM t WHERE n * 2 + 1 = 11", 1, 4, 8);
    // Rows with NULL pass, or an entry does.
    Skipped(session, "SELECT n FROM t WHERE coalesce(n, 5) = 5", 18, 0, 8);
    Skipped(session, "SELECT n FROM t WHERE n = 0", 63, 0, 8);
  }
}

// Of the other column, only the first page is loaded before n is known to reject all rows.
void PagesOfOtherColumns(bool indexed) {
  std::vector<std::optional<int64_t>> ones(128, 1), n;
  for (int i = 0; i < 128; ++i) n.emplace_back(i % 2 ? 5 : 3);
  auto rejects = Nullable("n", n);
  rejects.statistics = true;
  auto session = MakeSession(1);
  SetFiles(session, "t", {MakeFile({Nullable("m", ones), rejects, Integers("i", Ids(128))}, {.group_rows = 64, .page_rows = 16, .index = indexed})});
  for (const std::string other : {"i >= 0", "m = 1"}) Skipped(session, "SELECT n FROM t WHERE " + other + " AND n = 4", 0, 15, 16);
}

// One page of b spans two of a. To skip all rows of the first one at once would need more memory than the query has.
void LargePagesAreSkippedInBatches() {
  constexpr size_t kRows = 2'000'000, kPage = 1'300'000;
  std::vector<std::optional<int64_t>> a, b;
  for (size_t i = 0; i < kRows; ++i) a.emplace_back(i % 200), b.push_back(i % 100'000 == 5 ? std::nullopt : std::optional<int64_t>(2));
  auto many = Nullable("a", a), twos = Nullable("b", b);
  many.page_rows = kPage;
  Session session(MakeTestRuntime({.cpu_threads = 1}), 2 << 20);
  SetFiles(session, "t", {MakeFile({many, twos}, {.runs = true})});
  Skipped(session, "SELECT a FROM t WHERE a = 999", 0, 2, 2);
  Skipped(session, "SELECT b FROM t WHERE b = 999", 0, 1, 1);
  for (const auto& [condition, count] : {std::pair{"a = 999 AND b > 0", "0"}, {"a = 1 AND b > 0", "10000"}})
    CHECK(Rows(session.Sql(std::string("SELECT count(*) AS n FROM t WHERE ") + condition).Collect({.max_contexts = 1})) == Lines{count});
}

// --- The same rows as without a dictionary. ---

// Row groups with special values, only NULL, only NaN, and ordinary values.
void UnusualEntries() {
  const auto rows = Make("SELECT i, CASE WHEN i < 8 THEN CASE i % 4 WHEN 0 THEN CAST('NaN' AS DOUBLE) WHEN 1 THEN CAST('-0.0' AS DOUBLE) WHEN 2 THEN 1.5 END WHEN i < 16 THEN NULL WHEN i < 24 THEN CAST('NaN' AS DOUBLE) "
                         "WHEN i % 2 = 0 THEN 2.5 ELSE -1.0 END AS f FROM range(32) AS q(i) ORDER BY i");
  Lines queries;
  for (const std::string type : {"DOUBLE", "FLOAT"})
    for (const std::string condition : {"= 0", "= CAST('NaN' AS DOUBLE)", "> 1000", "< -0.5", "<> 1.5", "IN (0, 2.5)", ">= 2 IS NOT TRUE", "IS NULL", "= 7"}) {
      queries.push_back("SELECT i, f IS NULL AS n FROM {} WHERE f " + condition + " ORDER BY i");
      queries.push_back("SELECT i FROM {} JOIN (VALUES (2), (9), (18), (24), (26)) AS few(id) ON i = id WHERE f " + condition + " ORDER BY i");
      queries.push_back("SELECT a.i FROM {} AS a JOIN {} AS b ON a.i = b.i WHERE a.f " + condition + " ORDER BY a.i");
    }
  auto columns = PagesOf(rows, {.coding = Coding::Dictionary, .required = {"i"}});
  const Answers answers(rows, queries);
  for (const size_t threads : {1, 3}) answers.Check("DOUBLE", {MakeFile(columns, {.group_rows = 8})}, threads);
  // As FLOAT, each value is the same number.
  columns[1].type.__set_type(Physical::FLOAT);
  for (auto& value : columns[1].values) if (value) value = Raw(static_cast<float>(pages::As<double>(*value)));
  for (const size_t threads : {1, 3}) answers.Check("FLOAT", {MakeFile(columns, {.group_rows = 8})}, threads);
}

// In the first row groups each text is there once, so the scan may stop to test entries. Later ones repeat a few.
void EntriesThatRepeatOrNot() {
  const auto rows = Make("SELECT i, CASE WHEN i % 11 = 3 THEN NULL ELSE lpad(CAST(CASE WHEN i // 4000 % 6 < 3 THEN i * 7919 % 36000 ELSE i % 23 END AS VARCHAR), 6, '0') END AS s FROM range(36000) AS q(i) ORDER BY i");
  Lines queries;
  for (const std::string condition : {"substr(s, 5, 1) = '1'", "s <> '000012' AND substr(s, 6, 1) IN ('2', '7')", "i % 2 = 0 AND coalesce(substr(s, 6, 1), '2') = '2' AND length(s) IS NULL", "s IS NULL OR s LIKE '%3%'"})
    queries.push_back("SELECT i, s FROM {} WHERE " + condition + " ORDER BY i"), queries.push_back("SELECT s, i FROM {} WHERE " + condition);
  queries.push_back("SELECT i FROM {} JOIN (SELECT 9 * k AS id FROM range(4000) AS q(k)) AS few ON i = id WHERE substr(s, 5, 1) = '1' ORDER BY i");
  queries.push_back("SELECT a.i FROM {} AS a JOIN {} AS b ON a.i = b.i WHERE substr(a.s, 5, 1) = '1' AND substr(b.s, 6, 1) = '1' ORDER BY a.i");
  const Answers answers(rows, queries);
  for (const auto& [name, coding] : {std::pair{"dictionaries", Coding::Dictionary}, {"dictionaries that end early", Coding::EndsEarly}})
    for (const size_t threads : {1, 3}) answers.Check(name, {MakeFile(PagesOf(rows, {.coding = coding, .required = {"i"}}), {.group_rows = 4000, .page_rows = 400, .codec = Codec::SNAPPY})}, threads);
}

// Threads share a row group, and each has its own answers. The pages of v take several steps when they are compressed.
void ThreadsShareARowGroup(Codec codec) {
  const auto rows = Make("SELECT i, CASE WHEN i % 19 = 7 THEN NULL ELSE 'v' || lpad(CAST(i % 40 AS VARCHAR), 2, '0') END AS s, i // 5000 * 100 + i % 50 AS k, i * 7919 % 1000003 AS v FROM range(20000) AS q(i) ORDER BY i");
  const auto file = MakeFile(PagesOf(rows, {.coding = Coding::Dictionary, .required = {"i", "v"}}), {.group_rows = 10'000, .page_rows = 3'000, .codec = codec});
  Session session(MakeTestRuntime({.cpu_threads = 8, .io_threads = 2}));
  session.RegisterTable("memory", rows);
  const ScannedInParts parts(session, {file}, 700);
  session.RegisterQuery("t", parts.query());
  for (const std::string condition : {"coalesce(substr(s, 3, 1), '4') = '4'", "k = 7", "k = 149", "k = 349", "k = 57", "v >= 500000 AND k = 107", "v >= 500000 AND substr(s, 2, 1) = '1'"}) {
    const auto expected = Exact(session.Sql("SELECT i, s FROM memory WHERE " + condition).Collect({.max_contexts = 1}));
    const auto got = session.Sql("SELECT i, s FROM t WHERE " + condition).Collect({.max_contexts = 8, .profile = true});
    CHECK(Exact(got) == expected && ScannedInParts::Shared(*got.profile()));
  }
}

// The keys of a join reach the scan if the filter cannot fail.
void KeysOfAJoin() {
  const auto rows = Make("SELECT i, CASE WHEN i % 13 = 5 THEN NULL ELSE 'k-' || lpad(CAST(i * 7 % 45 AS VARCHAR), 2, '0') END AS s FROM range(1500) AS q(i) ORDER BY i");
  auto session = MakeSession(3);
  session.RegisterTable("memory", rows);
  SetFiles(session, "t", {MakeFile(PagesOf(rows, {.coding = Coding::Dictionary, .required = {"i"}}), {.group_rows = 400})});
  const std::string query = " JOIN (SELECT 9 * k AS id FROM range(167) AS q(k)) AS few ON i = id WHERE s IS NULL OR s LIKE '%3%' ORDER BY i";
  const auto got = session.Sql("SELECT i FROM t" + query).Collect({.profile = true});
  const auto profile = *got.profile();
  CHECK(Rows(got) == Rows(session.Sql("SELECT i FROM memory" + query).Collect()) && got.num_rows());
  CHECK(std::ranges::any_of(profile.operators, [](const auto& op) { return op.runtime_filter_rows_pruned > 0; }));
}

// --- Errors belong to rows. ---

void EntriesThatFail(Coding coding) {
  auto session = MakeSession();
  // 1000 does not fit a TINYINT, and "oops" is no number. A row with NULL follows, and a row group without any of them.
  SetFiles(session, "t", {MakeFile({Integers("i", Ids(8)), Nullable("n", {1000, 2, 3, 2, {}, 2, 2, 3}, coding), Texts("s", {"12", "7", "oops", "12", std::nullopt, "7", "30", "12"}, coding, true),
                                    Nullable("k", {1, 9, 9, 9, 9, 9, 9, 9}, coding), Texts("a", {"a", "z", "z", "z", "z", "z", "z", "z"}, coding)}, {.group_rows = 5})});
  const auto ids = [&](const std::string& condition) { return Rows(session.Sql("SELECT i FROM t WHERE " + condition + " ORDER BY i").Collect()); };
  const auto fails = [&](const std::string& condition) { return Fails(ErrorCode::Invalid, [&] { ids(condition); }); };
  CHECK(ids("i <> 0 AND CAST(n AS TINYINT) = 3") == (Lines{"2", "7"}) && ids("i <> 0 AND CAST(n AS TINYINT) = 4").empty());
  CHECK(ids("i <> 2 AND CAST(s AS INTEGER) = 12") == (Lines{"0", "3", "7"}) && ids("s <> 'oops' AND CAST(s AS INTEGER) < 13") == (Lines{"0", "1", "3", "5", "7"}));
  fails("CAST(n AS TINYINT) = 4");
  for (const std::string condition : {"CAST(s AS INTEGER) = 12", "i > 0 AND CAST(s AS INTEGER) = 12"}) CHECK(fails(condition).find("a string cannot be converted") != std::string::npos);
  // Another condition drops the row that fails, on either side of the one that does, or keeps it.
  const std::string cast = "CAST(n AS TINYINT) = 2";
  for (const std::string absent : {"k = 5", "a = 'm'"}) CHECK(ids(absent + " AND " + cast).empty() && ids(cast + " AND " + absent).empty());
  for (const std::string present : {"k = 1", "a = 'a'"}) fails(cast + " AND " + present);
}

// For NULL, these conditions ask for more text than there is memory, or than an offset can address.
void NullsThatFail() {
  const std::string number = "length(repeat('x', coalesce(n, 2000000000))) = ", text = "length(repeat('x', length(coalesce(s, repeat('y', 100000))) * 10000)) = 10000";
  Session session(MakeTestRuntime({.cpu_threads = 1}), 64 << 20);
  std::vector<std::optional<int64_t>> n;
  Values s, half;
  for (int i = 0; i < 100; ++i) n.emplace_back(3 + i % 2), s.push_back(i % 2 ? "bc" : "a"), half.push_back(i % 2 ? std::nullopt : std::optional<std::string>("a"));
  const auto rows = [&](const std::string& table, const std::string& condition) { return session.Sql("SELECT i FROM " + table + " WHERE " + condition).Collect().num_rows(); };
  for (const bool nullable : {false, true}) {
    auto numbers = Nullable("n", n);
    if (!nullable) numbers.type.__set_repetition_type(format::FieldRepetitionType::REQUIRED);
    SetFiles(session, "t", {MakeFile({Integers("i", Ids(100)), numbers, Texts("s", s, Coding::Dictionary, nullable)})});
    CHECK(rows("t", number + "3") == 50 && rows("t", number + "5") == 0 && rows("t", "n = 3") == 50 && rows("t", "n = 5") == 0);
    // Only a column that cannot have a NULL can go by its entries then.
    Skipped(session, "SELECT n FROM t WHERE " + number + "5", 0, !nullable, 1);
    CHECK(rows("t", text) == 50);
    // The first character of the NULL that is not there would look like an empty text.
    CHECK(rows("t", "length(repeat('x', CASE WHEN substr(s, 1, 1) = '' THEN 2000000000 ELSE 1 END)) = 1") == 100);
  }
  SetFiles(session, "nothing", {MakeFile({Integers("i", Ids(100)), Texts("s", Values(100), Coding::Dictionary, true)})});
  SetFiles(session, "some", {MakeFile({Integers("i", Ids(100)), Texts("s", half, Coding::Dictionary, true)})});
  // No row is left for the second condition, or none with NULL.
  CHECK(rows("nothing", "i % 200 = 150 AND " + text) == 0 && rows("some", "i % 2 = 0 AND " + text) == 50);
  // The first pages have all entries and no NULL, and the last one has only NULL.
  Values late(100);
  std::ranges::copy(s.begin(), s.begin() + 80, late.begin());
  SetFiles(session, "late", {MakeFile({Integers("i", Ids(100)), Texts("s", late, Coding::Dictionary, true)}, {.page_rows = 20})});
  CHECK(rows("late", "i < 80 AND " + text) == 40);
  for (const std::string table : {"nothing", "some", "late"}) Fails(ErrorCode::ResourceLimit, [&] { rows(table, text); });
}

// Three entries of 64 KiB stand for 256 MiB of text.
void LongEntriesNeedLittleMemory() {
  Values texts;
  for (int i = 0; i < 4096; ++i) texts.push_back(std::string(65536, static_cast<char>('a' + i % 3)));
  Session session(MakeTestRuntime({.cpu_threads = 2}), 16 << 20);
  SetFiles(session, "t", {MakeFile({Texts("s", texts, Coding::Dictionary, true)}, {.codec = Codec::ZSTD})});
  CHECK(Rows(session.Sql("SELECT count(*) AS n FROM t WHERE substr(s, 9, 2) = 'bb'").Collect()) == Lines{"1365"});
}
}  // namespace

int main() {
  RUN(PagesWithoutAMatch(false));
  RUN(PagesWithoutAMatch(true));
  RUN(PagesOfOtherColumns(false));
  RUN(PagesOfOtherColumns(true));
  RUN(LargePagesAreSkippedInBatches());
  RUN(UnusualEntries());
  RUN(EntriesThatRepeatOrNot());
  RUN(ThreadsShareARowGroup(Codec::UNCOMPRESSED));
  RUN(ThreadsShareARowGroup(Codec::ZSTD));
  RUN(KeysOfAJoin());
  RUN(EntriesThatFail(Coding::Dictionary));
  RUN(EntriesThatFail(Coding::Plain));
  RUN(NullsThatFail());
  RUN(LongEntriesNeedLittleMemory());
}
