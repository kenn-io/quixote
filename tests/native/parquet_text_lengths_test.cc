// SPDX-License-Identifier: MIT
// OCTET_LENGTH over texts in files, which a scan can answer without copying the texts. The same queries over the rows in memory
// take the texts themselves.
#include "parquet_answers.h"
#include "run_test.h"

using namespace quixote;
using namespace quixote::test;

namespace {
struct Layout {
  const char* name;
  Coding coding;
};
const Layout kLayouts[] = {{"a dictionary", Coding::Dictionary}, {"plain", Coding::Plain}, {"a dictionary that ends early", Coding::EndsEarly}, {"delta length", Coding::DeltaLength}, {"delta bytes", Coding::DeltaBytes}};

// Lengths count bytes, so some values have characters of two to four bytes. Few rows have the same text, and u has short ones.
Table Texts(bool nulls) {
  return Make(std::string("SELECT i, i % 3 AS k, 'tag' || i % 14 AS u, CASE WHEN ") + (nulls ? "i % 11 = 3 THEN NULL WHEN " : "") +
              "i % 6 = 0 THEN '' ELSE repeat('é', i % 5) || repeat('😀', i % 3) || repeat('x', i * 7 % 40) END AS s FROM range(1200) AS q(i) ORDER BY i");
}

void LengthsInEveryQuery(bool nulls) {
  Lines queries;
  for (const std::string where : {
           "true", "s <> ''", "s LIKE '%xxx%' AND i < 900", "i % 97 = 5", "i >= 480 AND i < 520", "i < 0", "s IS NULL", "s IS NOT NULL", "i IN (7, 107, 207, 499, 500, 1199)",
           // The scan cannot test these on encoded values, so it decodes them first.
           "length(s) > 20", "s LIKE '%xxx%' AND length(s) > 20",
           "i IN (SELECT 7 + 100 * j FROM range(12) AS few(j))"})
    for (const std::string& query : {"SELECT i, octet_length(s) AS n FROM {} WHERE " + where + " ORDER BY i",
                                    "SELECT count(octet_length(s)) AS a, sum(octet_length(s)) AS b, min(octet_length(s)) AS c, max(octet_length(s)) AS d, count(DISTINCT octet_length(s)) AS e, "
                                    "avg(octet_length(s)) AS f FROM {} WHERE " + where})
      queries.push_back(query);
  // Lengths beside the texts themselves, or together with another column.
  for (const std::string query : {
           "SELECT s, octet_length(s) AS n FROM {} WHERE s <> '' ORDER BY i", "SELECT s, sum(octet_length(s)) AS n FROM {} WHERE s <> '' GROUP BY s ORDER BY s",
           "SELECT k, sum(octet_length(s)) AS n, min(s) AS s FROM {} WHERE s <> '' GROUP BY k ORDER BY k", "SELECT k, sum(octet_length(s)) AS n, count(*) AS c FROM {} WHERE s <> '' GROUP BY k ORDER BY k",
           "SELECT k, arg_max(octet_length(s), s) AS a, first(octet_length(s) ORDER BY s DESC) AS f, median(octet_length(s)) AS m, "
           "round(covar_pop(octet_length(s), i) FILTER (WHERE s LIKE '%x%'), 6) AS c FROM {} WHERE s <> '' GROUP BY k ORDER BY k",
           "SELECT k, string_agg(CAST(octet_length(s) AS VARCHAR), ',' ORDER BY s) AS l FROM {} WHERE s <> '' GROUP BY k ORDER BY k",
           // Only lengths, by aggregates that take one operand and by those that take two.
           "SELECT median(octet_length(s)) AS m, max(octet_length(s)) AS a, arg_max(octet_length(s), i) AS l, round(corr(octet_length(s), octet_length(s)), 6) AS c FROM {} WHERE s <> ''",
           "SELECT i, k FROM {} WHERE s <> '' ORDER BY octet_length(s) DESC, i LIMIT 5", "SELECT i, k FROM {} WHERE s IS NOT NULL ORDER BY octet_length(s) DESC, i LIMIT 5",
           // The scan searches u after s, and both only for their lengths.
           "SELECT sum(octet_length(s)) AS s, sum(octet_length(u)) AS u, count(*) AS c FROM {} WHERE s LIKE '%xx%' AND u NOT LIKE '%1%'"})
    queries.push_back(query);
  const auto rows = Texts(nulls);
  const Answers answers(rows, queries);
  for (const auto& [name, coding] : kLayouts)
    for (const bool version_2 : {false, true})
      for (const size_t threads : {1, 3})
        answers.Check(std::string(name) + (version_2 ? ", version 2" : ", version 1"),
                      {MakeFile(PagesOf(rows, {.coding = coding, .required = {nulls ? "i" : "s"}}), {.group_rows = 500, .page_rows = version_2 ? size_t{70} : size_t{33}, .version_2 = version_2, .runs = version_2})}, threads);
}

// The scan reads the sort key first and leaves out rows that cannot win. The length of a row that is left still has to be its own.
void LengthsBesideTheBoundOfATopK() {
  const auto rows = Make("SELECT i AS id, CASE WHEN m % 31 = 0 THEN NULL ELSE m // 5 END AS k, CASE WHEN m % 17 = 0 THEN NULL ELSE repeat('é', m % 23) END AS s, 'u' || m % 90 AS u "
                         "FROM (SELECT i, i * 1237 % 2048 AS m FROM range(2048) AS q(i)) AS p ORDER BY i");
  Lines queries;
  for (const std::string where : {"", "WHERE s <> ''", "WHERE u LIKE '%7%'", "WHERE s LIKE '%é%' AND u NOT LIKE '%3%'", "WHERE length(s) > 9", "WHERE k > 9 AND s <> ''"})
    for (const std::string order : {"k, id", "k DESC, id", "k NULLS FIRST, id", "k, id DESC", "octet_length(s) DESC, id"}) queries.push_back("SELECT id, octet_length(s) AS n FROM {} " + where + " ORDER BY " + order + " LIMIT 9");
  const Answers answers(rows, queries);
  for (const auto& [name, coding] : std::span(kLayouts).first(3))
    for (const size_t threads : {1, 4}) answers.Check(name, {MakeFile(PagesOf(rows, {.coding = coding, .statistics = true}), {.group_rows = 256, .page_rows = 32})}, threads);
}

void LengthsInAStreamAndANewFile() {
  const auto rows = Texts(true);
  for (const auto& [name, coding] : kLayouts) {
    Session session(MakeTestRuntime({.cpu_threads = 2, .io_threads = 2}));
    session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile(PagesOf(rows, {.coding = coding}), {.group_rows = 500, .page_rows = 40}))}));
    session.RegisterTable("rows", rows);
    for (const std::string where : {"", " WHERE s <> ''"}) {
      const auto query = session.Sql("SELECT octet_length(s) AS n FROM t" + where);
      const auto expected = Rows(session.Sql("SELECT octet_length(s) AS n FROM rows" + where).Collect());
      Lines streamed;
      auto stream = query.Stream({.max_contexts = 1});
      while (const auto batch = stream.Next())
        for (uint64_t r = 0; r < batch->num_rows(); ++r) {
          const auto& column = detail::Columns(*batch)[0];
          const auto at = column.offset + r;
          int64_t value;
          std::memcpy(&value, column.values.data() + 8 * at, 8);
          streamed.push_back(column.validity.size() && !(std::to_integer<unsigned>(column.validity.data()[at / 8]) >> (at % 8) & 1) ? "null" : std::to_string(value));
        }
      CHECK(streamed == expected);
      // Straight from the scan into the new file, without a table between them.
      const auto folder = MakeTestDirectory("quixote-lengths");
      WriteParquet(query, (folder / "n.parquet").string(), {.row_group_rows = 300, .page_rows = 100});
      const auto written = Load(folder / "n.parquet");
      std::filesystem::remove_all(folder);
      CHECK(Rows(ScanParquet(session, {InMemory(written)}).Collect()) == expected);
    }
  }
}

// --- Little memory. ---

Lines Ask(const Session& session, const std::string& sql) { return Rows(session.Sql(sql).Collect()); }

// Three entries of 64 KiB stand for 256 MiB of text, far above the limit.
void LongTextsOfADictionary() {
  std::vector<int64_t> ids;
  std::vector<std::optional<std::string>> texts;
  for (int64_t i = 0; i < 4096; ++i) ids.push_back(i), texts.push_back(std::string(65536, "abc"[i % 3]));
  Session session(MakeTestRuntime({.cpu_threads = 2, .io_threads = 1}), 16 << 20);
  session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile({Integers("i", ids), test::Texts("s", texts, Coding::Dictionary)}, {.page_rows = 1000, .codec = Codec::ZSTD}))}));
  for (const auto& [where, rows] : {std::pair{"", 4096}, {"WHERE s <> ''", 4096}, {"WHERE s LIKE 'b%'", 1365}, {"WHERE i >= 96", 4000}})
    CHECK(Ask(session, std::string("SELECT CAST(sum(octet_length(s)) AS BIGINT) AS n FROM t ") + where) == Lines{std::to_string(int64_t{65536} * rows)});
  // A limit takes the rows before their other expressions, and still only the lengths.
  CHECK(Ask(session, "SELECT octet_length(s) AS n FROM t LIMIT 3 OFFSET 5") == Lines(3, "65536"));
  CHECK(Ask(session, "SELECT octet_length(s) AS n, i + 1 AS j, CAST(i AS VARCHAR) AS c FROM t LIMIT 3 OFFSET 5") == (Lines{"65536|6|5", "65536|7|6", "65536|8|7"}));
  CHECK(Ask(session, "SELECT octet_length(s) AS n, CAST(i AS VARCHAR) AS c FROM t WHERE i >= 96 LIMIT 3 OFFSET 5") == (Lines{"65536|101", "65536|102", "65536|103"}));
}

// One page holds 16 MiB of text. The limit has room for it once, but not twice.
void DeltaLengthsNeedNoCopyOfTheText() {
  std::vector<int64_t> ids;
  std::vector<std::optional<std::string>> texts;
  for (int64_t i = 0; i < 4096; ++i) ids.push_back(i), texts.push_back(std::string(4096, static_cast<char>('a' + i % 26)));
  Session session(MakeTestRuntime({.cpu_threads = 2, .io_threads = 1}), 24 << 20);
  session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile({Integers("i", ids), test::Texts("s", texts, Coding::DeltaLength)}, {.codec = Codec::ZSTD}))}));
  for (const auto& [where, rows] : {std::pair{"", 4096}, {"WHERE s <> ''", 4096}, {"WHERE s LIKE 'b%'", 158}, {"WHERE i >= 96", 4000}})
    CHECK(Ask(session, std::string("SELECT CAST(sum(octet_length(s)) AS BIGINT) AS n FROM t ") + where) == Lines{std::to_string(int64_t{4096} * rows)});
}

void SeveralThreadsShareARowGroup() {
  constexpr size_t kRows = 140'000;
  std::vector<int64_t> ids;
  std::vector<std::optional<std::string>> texts;
  int64_t bytes = 0;
  for (size_t i = 0; i < kRows; ++i) ids.push_back(static_cast<int64_t>(i)), texts.push_back(std::string(i % 13, 'x')), bytes += i < 100 ? 0 : static_cast<int64_t>(i % 13);
  for (const auto coding : {Coding::Plain, Coding::EndsEarly}) {
    Session session(MakeTestRuntime({.cpu_threads = 8, .io_threads = 2}));
    session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile({Integers("i", ids), test::Texts("s", texts, coding)}, {.group_rows = kRows / 2, .page_rows = 1100}))}));
    const auto table = session.Sql("SELECT CAST(sum(octet_length(s)) AS BIGINT) AS n FROM t WHERE i >= 100").Collect({.max_contexts = 8, .profile = true});
    CHECK(Rows(table) == Lines{std::to_string(bytes)});
    const auto profile = *table.profile();
    CHECK(std::ranges::any_of(profile.spans, [](const auto& span) { return span.name == "ParquetScan.RowRange"; }));
  }
}

// A length that is wrong is an error, whether anyone needs the text or not.
void DamagedLengths() {
  for (const auto coding : {Coding::Plain, Coding::Dictionary}) {
    const auto file = MakeFile({Integers("i", {1, 2, 3}), test::Texts("s", {"alpha", "gamma", "omega"}, coding)});
    for (const auto& [length, error] : {std::pair{9, "truncated PLAIN string"}, {3, "trailing PLAIN string data"}, {-1, "truncated PLAIN string"}}) {
      auto damaged = std::make_shared<Bytes>(*file);
      const std::string_view text(reinterpret_cast<const char*>(damaged->data()), damaged->size());
      const auto at = text.find("omega") - 4;
      const auto wrong = static_cast<int32_t>(length);
      std::memcpy(damaged->data() + at, &wrong, 4);
      Session session(MakeTestRuntime({.cpu_threads = 2}));
      session.RegisterQuery("t", ScanParquet(session, {InMemory(damaged)}));
      for (const std::string query : {"SELECT s FROM t", "SELECT sum(octet_length(s)) AS n FROM t", "SELECT sum(octet_length(s)) AS n FROM t WHERE s <> 'q'", "SELECT sum(octet_length(s)) AS n FROM t WHERE i > 0",
                                      // Conditions that no value meets.
                                      "SELECT i FROM t WHERE s LIKE '%missing%'", "SELECT i FROM t WHERE s = ''"})
        CHECK(Fails(ErrorCode::Invalid, [&] { session.Sql(query).Collect(); }).find(error) != std::string::npos);
    }
  }
}
// The same for lengths that stand apart from the texts: all texts together have to be as long as they say.
void DamagedDeltaLengths() {
  const auto type = test::Texts("s", {}, Coding::DeltaLength).type;
  const auto right = pages::Encode({"alpha", "", "omega"}, Coding::DeltaLength, type.type);
  for (const auto& [values, error] : {std::pair{right, ""}, {right + "x", "size mismatch"}, {right.substr(0, right.size() - 1), "size mismatch"}, {pages::Deltas({5, -5, 10}) + "alphaomega", "invalid delta string length"}}) {
    PageParts page;
    page.count = page.rows = 3;
    page.values = values;
    page.encoding = format::Encoding::DELTA_LENGTH_BYTE_ARRAY;
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    session.RegisterQuery("t", ScanParquet(session, {InMemory(OneColumn(type, 3, DataPage(page)))}));
    for (const std::string query : {"SELECT octet_length(s) AS n FROM t", "SELECT s FROM t", "SELECT s FROM t WHERE s <> 'q'"}) {
      if (!*error) CHECK(session.Sql(query).Collect().num_rows() == 3);
      else CHECK(Fails(ErrorCode::Invalid, [&] { session.Sql(query).Collect(); }).find(error) != std::string::npos);
    }
  }
}
}  // namespace

int main() {
  RUN(LengthsInEveryQuery(false));
  RUN(LengthsInEveryQuery(true));
  RUN(LengthsBesideTheBoundOfATopK());
  RUN(LengthsInAStreamAndANewFile());
  RUN(LongTextsOfADictionary());
  RUN(DeltaLengthsNeedNoCopyOfTheText());
  RUN(SeveralThreadsShareARowGroup());
  RUN(DamagedLengths());
  RUN(DamagedDeltaLengths());
}
