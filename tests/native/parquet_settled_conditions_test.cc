// SPDX-License-Identifier: MIT
// What the statistics of a file settle. A condition that holds for every row needs no look at its column, and one that no row of a
// row group meets skips the row group, also if it is about the first characters of a text. A column that a query only counts is not
// read where the statistics say that none of its rows is NULL.
#include "parquet_answers.h"
#include "parquet_field_ids.h"
#include "parquet_kinds.h"
#include "run_test.h"

using namespace quixote;
using namespace quixote::test;

namespace {
constexpr size_t kRows = 2000, kGroup = 250, kGroups = kRows / kGroup;

void Expect(bool right, const Asked& asked, const std::string& what) {
  if (right) return;
  std::fprintf(stderr, "%s: %s, %zu pages, %zu row groups skipped\n", what.c_str(), asked.table.num_rows() ? Rows(asked.table)[0].c_str() : "no rows", static_cast<size_t>(asked.pages), static_cast<size_t>(asked.groups_skipped));
  CHECK(false);
}
File WithStatistics(const File& file, const std::function<void(format::Statistics&)>& change) {
  return WithFooter(*file, [&](format::FileMetaData& footer) {
    for (auto& group : footer.row_groups) change(group.columns[0].meta_data.statistics);
  });
}

// "memory" and the file "t" have the same rows. The number of the row group is in `city`, `code` and `one`.
void AddTables(Session& session) {
  const auto rows = Make(
      "SELECT i AS id, 'Clerk#' || lpad(CAST(1 + i * 7919 % 999 AS VARCHAR), 9, '0') AS clerk, 'é😀' || i // 250 || '-' || chr(97 + i % 3) AS city, (10 + i // 250) || '-' || i * 37 % 100 AS code, "
      "'c' || i // 250 % 2 AS one, DATE '2020-01-01' + CAST(i // 10 AS INTEGER) AS day, CAST(100 + i * 7919 % 800 AS DECIMAL(9, 2)) AS price FROM range(2000) AS q(i) ORDER BY i");
  session.RegisterTable("memory", rows);
  SetFiles(session, "t", {MakeFile(PagesOf(rows, {.coding = Coding::Dictionary, .statistics = true, .required = {"id"}}), {.group_rows = kGroup})});
}

void ConditionsThatAlwaysHold() {
  auto session = MakeSession();
  AddTables(session);
  const auto plain = Ask(session, "SELECT sum(price) AS s FROM t").pages;
  CHECK(plain == kGroups);
  for (const std::string condition : {
           "substr(clerk, 7, 3) = '000'", "substr(clerk, 1, 5) = 'Clerk'", "substr(clerk, 1, 6) IN ('x', 'Clerk#')", "left(clerk, 5) = 'Clerk'", "left(clerk, 5) <> 'clerk'", "clerk LIKE 'Clerk#%'",
           "starts_with(clerk, 'Clerk')", "clerk >= 'Clerk'", "clerk BETWEEN 'A' AND 'D'", "substr(clerk, 3, 2) BETWEEN 'aa' AND 'zz'", "substr(city, 1, 2) = 'é😀'", "substr(city, 2, 1) = '😀'",
           "substring(clerk FROM 1 FOR 1) = 'C'", "clerk IS NOT NULL", "id >= 0", "id < 2000", "-1 < id", "id <> 5000", "NOT id = 5000", "id >= 0 AND clerk > 'A'", "id < 100 OR id >= 100 OR id < 9999",
           "one IN ('c0', 'c1', 'c2')", "day >= DATE '2020-01-01'", "day BETWEEN DATE '2020-01-01' AND DATE '2020-12-31'", "year(day) = 2020", "date_trunc('quarter', day) <= DATE '2020-07-01'", "price > 99.5", "price <> 1000", "NOT (id < 0)", "clerk NOT LIKE 'D%'",
           "substr(clerk, 1, 0) = ''", "left(clerk, 0) = ''"}) {
    const auto counted = Ask(session, "SELECT count(*) AS n FROM t WHERE " + condition), added = Ask(session, "SELECT sum(price) AS s FROM t WHERE " + condition);
    Expect(Rows(counted.table) == Lines{"2000"} && counted.pages == 0, counted, condition);
    Expect(added.pages == plain, added, condition);
  }
  // The other part of a condition is still tested.
  CHECK(Rows(session.Sql("SELECT count(*) AS n FROM t WHERE id >= 0 AND substr(clerk, 7, 3) = '000' AND id % 2 = 0").Collect()) == Lines{"1000"});
}

void ConditionsThatSkipRowGroups() {
  auto session = MakeSession();
  AddTables(session);
  for (const std::string condition : {"substr(clerk, 7, 3) = '001'", "left(clerk, 2) = 'cl'", "substr(clerk, 7, 3) IN ('1', '01')", "clerk NOT LIKE 'Clerk%'", "NOT starts_with(clerk, 'C')", "substr(city, 2, 1) = 'é'",
                                      "one NOT IN ('c0', 'c1')", "substr(clerk, 1, 5) < 'Clerk'", "left(code, 2) = '19'", "left(code, 1) > '1'",
                                      "year(day) = 2021", "date_trunc('month', day) = DATE '2020-03-02'"}) {
    const auto asked = Ask(session, "SELECT count(*) AS n FROM t WHERE " + condition);
    Expect(Rows(asked.table) == Lines{"0"} && asked.pages == 0 && asked.groups_skipped == kGroups, asked, condition);
  }
  // A sum needs the rows. The footer could answer count(*) for a row group in which the condition holds.
  for (const auto& [condition, skipped] : {std::pair{"left(code, 2) = '12'", kGroups - 1}, {"substr(code, 1, 2) IN ('11', '16')", kGroups - 2}, {"substr(code, 2, 1) = '3'", kGroups - 1}, {"date_trunc('month', day) = DATE '2020-03-01'", kGroups - 2}, {"date_trunc('week', day) < DATE '2020-01-13'", kGroups - 1}, {"one NOT IN ('c1')", kGroups / 2}}) {
    const auto asked = Ask(session, std::string("SELECT sum(id) AS n FROM t WHERE ") + condition);
    Expect(asked.groups_skipped == skipped && Exact(asked.table) == Exact(session.Sql(std::string("SELECT sum(id) AS n FROM memory WHERE ") + condition).Collect()), asked, condition);
  }
}

// A condition only has to hold in the row groups that the others leave.
void ConditionsTogether() {
  auto session = MakeSession();
  AddTables(session);
  const auto ask = [&](const std::string& condition) {
    auto asked = Ask(session, "SELECT sum(id) AS n FROM t WHERE " + condition);
    Expect(Exact(asked.table) == Exact(session.Sql("SELECT sum(id) AS n FROM memory WHERE " + condition).Collect()), asked, condition);
    return asked;
  };
  const auto one = ask("id >= 1750 AND id <> 1800").pages;
  CHECK(one > 0);
  // In the last row group all codes begin with 17, and in the others none does.
  for (const std::string condition : {"id >= 1750 AND left(code, 2) = '17' AND id <> 1800", "id >= 1750 AND substr(code, 1, 2) IN ('17', '18') AND id <> 1800"}) {
    const auto asked = ask(condition);
    Expect(asked.pages == one && asked.groups_skipped == kGroups - 1, asked, condition);
  }
  // One of two conditions that exclude the same row groups has to stay, and so has each of two that exclude different ones.
  CHECK(ask("id >= 1750 AND left(code, 2) = '17'").groups_skipped == kGroups - 1);
  for (const std::string condition : {"id >= 500 AND id < 1000", "left(code, 2) >= '12' AND id < 1000"}) CHECK(ask(condition).groups_skipped == kGroups - 2);
}

void FilesOfWhichOnlySomeSettleIt() {
  std::vector<File> files;
  for (int64_t i = 0; i < 3; ++i) {
    Values texts;
    for (int k = 0; k < 10; ++k) texts.push_back(i == 2 ? std::nullopt : std::optional<std::string>(k % 2 ? "az" : i ? "ay" : "ax"));
    auto s = Texts("s", texts, Coding::Dictionary, true), n = Integers("n", std::vector<int64_t>(10, i));
    s.statistics = n.statistics = true;
    files.push_back(MakeFile({s, n}));
  }
  auto session = MakeSession();
  SetFiles(session, "two", {files[0], files[1]});
  SetFiles(session, "three", files);
  for (const std::string condition : {"left(s, 1) = 'a'", "s LIKE 'a%'", "s >= 'a'", "s IS NOT NULL"})
    for (const auto& [table, pages] : {std::pair{"two", 2u}, {"three", 4u}}) {  // Those of n, and of s if it is read.
      const auto asked = Ask(session, std::string("SELECT count(n + 0) AS n FROM ") + table + " WHERE " + condition);
      Expect(Rows(asked.table) == Lines{"20"} && asked.pages == pages, asked, condition);
    }
}

void UnusualBoundsOfTexts() {
  struct Case {
    std::vector<std::string> values;
    std::string low, high;
    Lines settled, unsettled;
  };
  for (const auto& [values, low, high, settled, unsettled] : {
           // Bounds that a writer has cut. The last character of the upper one is then the next one.
           Case{{"Clerk 1", "Clerk 2"}, "Cle", "Clf", {"left(s, 2) = 'Cl'", "substr(s, 2, 1) = 'l'"}, {"left(s, 3) = 'Cle'", "substr(s, 3, 1) = 'e'", "substr(s, 3, 1) < 'f'", "substr(s, 7) = '1'"}},
           // The upper bound is no text, so its first character says nothing. The reader may have to report such a text.
           Case{{"a", "é"}, "a", "\xc3\xff", {}, {"left(s, 1) = 'é'", "left(s, 1) > 'b'", "left(s, 1) >= 'a'", "s >= 'a'"}},
           // Bounds in the wrong order mean nothing.
           Case{{"ab", "bc"}, "az", "aa", {}, {"left(s, 1) = 'a'", "left(s, 1) = 'b'", "substr(s, 2, 1) = 'b'", "s >= 'a'", "s LIKE 'a%'", "s NOT LIKE 'a%'", "left(s, 1) LIKE 'a%'", "left(s, 1) NOT LIKE 'a%'", "s < 'b'", "s <= 'az'"}}}) {
    auto s = Texts("s", {values[0], values[1]}, Coding::Plain, true);
    s.statistics = true;
    const auto right = MakeFile({s});
    auto session = MakeSession();
    SetFiles(session, "t", {WithStatistics(right, [&](format::Statistics& statistics) { statistics.__set_min_value(low), statistics.__set_max_value(high); })});
    SetFiles(session, "bare", {WithStatistics(right, [](format::Statistics& statistics) { statistics = {}; })});
    for (const auto* conditions : {&settled, &unsettled})
      for (const auto& condition : *conditions) {
        const auto asked = Ask(session, "SELECT count(*) AS n FROM t WHERE " + condition);
        Expect(Exact(asked.table) == Exact(session.Sql("SELECT count(*) AS n FROM bare WHERE " + condition).Collect()) && (asked.pages == 0) == (conditions == &settled), asked, condition);
      }
  }
}

// Such a file is damaged, and the reader reports it if the value itself is too large as well.
void BoundsThatNoValueCanHave() {
  const auto kind = [](const std::string& name) { return std::ranges::find(Kinds(), name, &Kind::name)->type; };
  for (const auto& [type, bound, fits] : {std::tuple{"TINYINT", 127, true}, {"TINYINT", 128, false}, {"USMALLINT", 65535, true}, {"USMALLINT", 65536, false}, {"INTEGER", 2147483647, true}}) {
    const auto file = MakeFile({{kind(type), {Raw(int32_t{1}), Raw(int32_t{2})}, Coding::Plain, 0, true}});
    auto session = MakeSession();
    SetFiles(session, "t", {WithStatistics(file, [&, bound = bound](format::Statistics& statistics) { statistics.__set_max_value(Raw(int32_t{bound})); })});
    const auto asked = Ask(session, std::string("SELECT count(*) AS n FROM t WHERE \"") + type + "\" >= 0");
    Expect(Rows(asked.table) == Lines{"2"} && (asked.pages == 0) == fits, asked, type + std::to_string(bound));
  }
}

void AnUnknownNumberOfNulls() {
  for (const bool nullable : {false, true}) {
    auto s = Texts("s", {"ab", nullable ? std::nullopt : std::optional<std::string>("aa"), "ac"}, Coding::Plain, nullable);
    s.statistics = true;
    auto session = MakeSession();
    SetFiles(session, "t", {WithStatistics(MakeFile({s}), [](format::Statistics& statistics) { statistics.__isset.null_count = false; })});
    const auto asked = Ask(session, "SELECT count(*) AS n FROM t WHERE left(s, 1) = 'a'");
    Expect(Rows(asked.table) == Lines{nullable ? "2" : "3"} && (asked.pages == 0) == !nullable, asked, nullable ? "nullable" : "required");
  }
}

// --- Columns that a query only counts. The first row group has no NULL, the second one has some, and the third one nothing else. ---

void CountedColumns(bool version_2) {
  constexpr size_t kThird = 60, kAll = 3 * kThird;
  const auto null = [](size_t i) { return i >= 2 * kThird || (i >= kThird && i % 4 == 0); };
  Random random(11);
  std::vector<int64_t> ids;
  std::vector<PageColumn> columns(1);
  std::string counts;
  for (size_t i = 0; i < kAll; ++i) ids.push_back(static_cast<int64_t>(i));
  columns[0] = Integers("i", ids);
  for (const auto& kind : Kinds()) {
    PageColumn column{kind.type, {}, Coding::Dictionary, 0, true};
    column.coding = CodingFor(kind.type, Coding::Dictionary);
    column.type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
    for (size_t i = 0; i < kAll; ++i) column.values.push_back(null(i) ? std::nullopt : std::optional(kind.any(random)));
    columns.push_back(std::move(column));
    counts += ", count(\"" + kind.name + "\") AS n" + std::to_string(columns.size());
  }
  std::vector<PagePlace> places;
  const auto file = MakeFile(columns, {.group_rows = kThird, .page_rows = 20, .version_2 = version_2}, &places);
  // Without the pages of the counted columns in some row groups.
  const auto damaged = [&](const auto& which) {
    auto out = std::make_shared<Bytes>(*file);
    for (const auto& page : places)
      if (page.column && which(page.group)) std::fill_n(out->begin() + static_cast<std::ptrdiff_t>(page.offset), std::min<size_t>(12, page.bytes), std::byte{0});
    return out;
  };
  auto session = MakeSession(2);
  SetFiles(session, "t", {damaged([](size_t group) { return group == 0; })});
  SetFiles(session, "other", {damaged([](size_t group) { return group == 1; })});
  SetFiles(session, "unknown", {WithFooter(*damaged([](size_t group) { return group == 0; }), [](format::FileMetaData& footer) {
    for (auto& group : footer.row_groups)
      for (auto& column : group.columns) column.meta_data.statistics.__isset.null_count = false;
  })});
  using Meets = bool (*)(size_t);
  for (const auto& [condition, meets] : {std::pair<const char*, Meets>{"true", [](size_t) { return true; }}, {"i % 7 = 3", [](size_t i) { return i % 7 == 3; }}, {"i BETWEEN 50 AND 70", [](size_t i) { return i >= 50 && i <= 70; }},
                                         {"i = 5 OR i = 65", [](size_t i) { return i == 5 || i == 65; }}}) {
    size_t rows[2] = {}, present[2] = {}, sums[2] = {};
    for (size_t i = 0; i < kAll; ++i)
      if (meets(i)) ++rows[i % 2], present[i % 2] += !null(i), sums[i % 2] += i;
    const auto line = [&](const std::string& begin, size_t count) {
      auto out = begin;
      for (size_t c = 1; c < columns.size(); ++c) out += "|" + std::to_string(count);
      return out;
    };
    Lines expected;
    for (size_t odd = 0; odd < 2; ++odd)
      if (rows[odd]) expected.push_back(line(std::to_string(odd) + "|" + std::to_string(sums[odd]), present[odd]));
    const auto where = std::string(" FROM t WHERE ") + condition;
    CHECK(Rows(session.Sql("SELECT i % 2 AS g, CAST(sum(i) AS BIGINT) AS s" + counts + where + " GROUP BY 1 ORDER BY 1").Collect()) == expected);
    CHECK(Rows(session.Sql("SELECT CAST(sum(i) AS BIGINT) AS s" + counts + where).Collect()) == Lines{line(std::to_string(sums[0] + sums[1]), present[0] + present[1])});
  }
  for (const auto& kind : Kinds()) {
    const auto name = "\"" + kind.name + "\"";
    const auto fails = [&](const std::string& sql) { Fails(ErrorCode::Invalid, [&] { session.Sql(sql).Collect(); }); };
    // The values are needed as well, there are NULLs in the row group, or nobody knows whether there are any.
    const std::string some = " WHERE i % 7 = 3";  // The footers do not say which rows these are.
    fails("SELECT sum(i) AS s, count(" + name + ") AS n, max(" + name + ") AS m FROM t" + some);
    fails("SELECT count(" + name + ") AS n, " + name + " AS k FROM t GROUP BY " + name);
    fails("SELECT sum(i) AS s, count(" + name + ") AS n FROM other" + some);
    // Of all rows they know how many are not NULL.
    CHECK(Rows(session.Sql("SELECT CAST(sum(i) AS BIGINT) AS s, count(" + name + ") AS n FROM other").Collect()) == Lines{"16110|105"});
    for (const std::string group : {"", " GROUP BY i % 2"}) fails("SELECT sum(i) AS s, count(" + name + ") AS n FROM unknown" + group);
  }
}
// The number of NULLs among the values of a list says nothing about the lists.
void CountedLists() {
  const auto rows = Make("SELECT i, CASE WHEN i >= 60 AND i % 4 = 0 THEN NULL WHEN i % 3 = 0 THEN CAST([] AS BIGINT[]) ELSE [i, i + 1] END AS l FROM range(120) AS q(i) ORDER BY i");
  auto session = MakeSession();
  session.RegisterTable("memory", rows);
  SetFiles(session, "t", {Indexed(rows, 60, 20)});
  for (const std::string query : {"SELECT count(l) AS n FROM ", "SELECT CAST(sum(i) AS BIGINT) AS s, count(l) AS n FROM ", "SELECT i % 2 AS g, count(l) AS n, count(i) AS m FROM "}) {
    const std::string group = query.find("AS g") == query.npos ? "" : " GROUP BY 1 ORDER BY 1";
    CHECK(Rows(session.Sql(query + "t" + group).Collect()) == Rows(session.Sql(query + "memory" + group).Collect()));
  }
}
}  // namespace

int main() {
  RUN(ConditionsThatAlwaysHold());
  RUN(ConditionsThatSkipRowGroups());
  RUN(ConditionsTogether());
  RUN(FilesOfWhichOnlySomeSettleIt());
  RUN(UnusualBoundsOfTexts());
  RUN(BoundsThatNoValueCanHave());
  RUN(AnUnknownNumberOfNulls());
  RUN(CountedColumns(false));
  RUN(CountedColumns(true));
  RUN(CountedLists());
}
