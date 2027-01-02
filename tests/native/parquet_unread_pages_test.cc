// SPDX-License-Identifier: MIT
// Pages that a query does not need are not read. The tests destroy these pages: a query that reads one of them fails, and one that
// leaves out a row has a wrong answer.
#include <filesystem>
#include <fstream>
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
using Places = std::vector<PagePlace>;

void Overwrite(Bytes& file, size_t at, size_t count, int value) { std::fill_n(file.begin() + static_cast<std::ptrdiff_t>(at), count, static_cast<std::byte>(value)); }
// Without the headers of some pages, so that nobody can read them.
File Destroy(const File& file, const Places& places, const std::function<bool(const PagePlace&)>& which, size_t* count = nullptr) {
  auto out = std::make_shared<Bytes>(*file);
  for (const auto& page : places)
    if (which(page)) {
      Overwrite(*out, page.offset, std::min<size_t>(12, page.bytes), 0);
      if (count) ++*count;
    }
  return out;
}
struct Counts {
  uint64_t groups = 0, groups_skipped = 0, pages = 0, pages_skipped = 0, bytes = 0;
};
Lines AskFiles(std::vector<ParquetFile> files, const std::string& sql, Counts* counts, size_t threads) {
  Session session(MakeTestRuntime({.cpu_threads = threads, .io_threads = 1}));
  session.RegisterQuery("t", ScanParquet(session, std::move(files)));
  const auto table = session.Sql(sql).Collect({.max_contexts = threads, .profile = true});
  const auto profile = *table.profile();
  if (counts)
    for (const auto& op : profile.operators)
      if (op.name == "ParquetScan")
        counts->groups += op.row_groups_total, counts->groups_skipped += op.row_groups_pruned, counts->pages += op.pages_total, counts->pages_skipped += op.pages_pruned, counts->bytes += op.io_bytes;
  return Rows(table);
}
// In memory and not as files of an application, whose small row groups are read as a whole and without their index.
Lines Ask(const std::vector<File>& files, const std::string& sql, Counts* counts = nullptr, size_t threads = 2) {
  std::vector<ParquetFile> scanned;
  for (const auto& file : files) scanned.push_back(InMemory(file));
  return AskFiles(std::move(scanned), sql, counts, threads);
}
void Same(const Lines& got, const Lines& expected, const std::string& what) {
  if (got == expected) return;
  std::fprintf(stderr, "%s: %zu rows, and %zu expected\n", what.c_str(), got.size(), expected.size());
  CHECK(false);
}
void CannotRead(const std::vector<File>& files, const std::string& sql) { Fails(ErrorCode::Invalid, [&] { Ask(files, sql); }); }

// --- Bounds of row groups and pages, for every type. ---

struct Condition {
  std::string text;
  std::function<bool(const std::optional<std::string>&)> meets;
  // Whether a value between these bounds could meet it, or NULL.
  std::function<bool(const std::string&, const std::string&)> possible;
  bool null_meets = false;
  bool uses_bounds = true;
};

void BoundsOf(const Kind& kind, bool indexed) {
  constexpr size_t kRows = 1200, kGroup = 300, kPage = 50;
  Random random(7);
  std::vector<std::string> sorted;
  while (sorted.size() < kRows)
    if (auto value = kind.any(random); !pages::IsNan(kind.type, value)) sorted.push_back(std::move(value));
  std::ranges::stable_sort(sorted, [&](const auto& a, const auto& b) { return Less(kind, a, b); });
  // The third row group has only NULL, and the second one has none. The page at row 200 is NULL as well.
  PageColumn x{kind.type, {}, Coding::Plain, 0, true};
  x.type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
  std::vector<int64_t> ids;
  Values texts;
  for (size_t i = 0; i < kRows; ++i) {
    x.values.push_back(i / kGroup == 2 || i / kPage == 4 || (i < kGroup && i % 7 == 3) ? std::nullopt : std::optional(sorted[i]));
    ids.push_back(static_cast<int64_t>(i));
    texts.push_back("row " + std::to_string(i % 37));
  }
  Places places;
  const auto file = MakeFile({x, Integers("id", ids), Texts("s", texts, Coding::Dictionary)}, {.group_rows = kGroup, .page_rows = kPage, .index = indexed}, &places);

  const auto less = [&](const std::string& a, const std::string& b) { return Less(kind, a, b); };
  const auto &low = sorted[140], &high = sorted[1010], &middle = sorted[430], &first = sorted[0];
  const auto name = "\"" + kind.name + "\"";
  const auto lit = [&](const std::string& value) { return kind.literal(value); };
  const auto within = [&](const std::string& value, const std::string& a, const std::string& b) { return !less(value, a) && !less(b, value); };
  std::vector<Condition> conditions{
      {name + " = " + lit(middle), [&](const auto& v) { return v && within(*v, middle, middle); }, [&](const auto& a, const auto& b) { return within(middle, a, b); }},
      {name + " IN (" + lit(low) + ", " + lit(high) + ")", [&](const auto& v) { return v && (within(*v, low, low) || within(*v, high, high)); },
       // For a list of these types, a scan does not look at the bounds yet.
       [&](const auto& a, const auto& b) { return within(low, a, b) || within(high, a, b); }, false, !kind.read.is_floating() && kind.read != Type::Boolean && kind.read.id() != TypeId::Decimal128},
      {name + " < " + lit(low), [&](const auto& v) { return v && less(*v, low); }, [&](const auto& a, const auto&) { return less(a, low); }},
      {name + " <= " + lit(first), [&](const auto& v) { return v && !less(first, *v); }, [&](const auto& a, const auto&) { return !less(first, a); }},
      // NaN is greater than any other number, and bounds do not tell whether there is one.
      {name + " > " + lit(high), [&](const auto& v) { return v && less(high, *v); }, [&](const auto&, const auto& b) { return kind.read.is_floating() || less(high, b); }},
      {name + " BETWEEN " + lit(low) + " AND " + lit(middle), [&](const auto& v) { return v && within(*v, low, middle); }, [&](const auto& a, const auto& b) { return !less(b, low) && !less(middle, a); }},
      {name + " IS NULL", [](const auto& v) { return !v; }, [](const auto&, const auto&) { return false; }, true},
      {name + " IS NOT NULL", [](const auto& v) { return v.has_value(); }, [](const auto&, const auto&) { return true; }}};
  // The bounds of INT96 can be any, because writers did not agree on its order. So a scan does not look at the index of the column
  // either, and only the number of NULLs in a row group counts.
  if (kind.type.type == Physical::INT96)
    for (auto& condition : conditions) condition.uses_bounds = condition.text.find(" NULL") != std::string::npos;
  if (kind.read == Type::Boolean) {
    conditions.push_back({name, [](const auto& v) { return v && (*v)[0]; }, [](const auto&, const auto& b) { return b[0] == 1; }});
    conditions.push_back({"NOT " + name, [](const auto& v) { return v && !(*v)[0]; }, [](const auto& a, const auto&) { return a[0] == 0; }});
  }
  for (const auto& [text, meets, possible, null_meets, uses_bounds] : conditions) {
    // Whether one of these rows could meet it, as far as their bounds tell.
    const auto may = [&](size_t begin, size_t count) {
      if (!uses_bounds) return true;
      const std::string *least = nullptr, *greatest = nullptr;
      bool null = false;
      for (size_t i = begin; i < begin + count; ++i) {
        const auto& value = x.values[i];
        if (!value) null = true;
        else least = least ? least : &*value, greatest = &*value;
      }
      return (null && null_meets) || (least && possible(*least, *greatest));
    };
    Lines expected;
    std::vector<bool> kept(kRows);
    for (size_t i = 0; i < kRows; ++i)
      if ((kept[i] = meets(x.values[i]))) expected.push_back(std::to_string(i) + "|row " + std::to_string(i % 37));
    const auto unneeded = [&](const PagePlace& page) {
      if (!may(page.group * kGroup, kGroup)) return true;
      if (!indexed) return false;
      const auto from = kept.begin() + static_cast<std::ptrdiff_t>(page.first_row);
      return page.column == 0 ? kind.type.type != Physical::INT96 && !may(page.first_row, page.rows) : std::find(from, from + static_cast<std::ptrdiff_t>(page.rows), true) == from + static_cast<std::ptrdiff_t>(page.rows);
    };
    const auto sql = "SELECT id, s FROM t WHERE " + text;
    size_t destroyed = 0;
    Same(Ask({file}, sql), expected, text);
    const auto damaged = Destroy(file, places, unneeded, &destroyed);
    try {
      Same(Ask({damaged}, sql), expected, text + ", destroyed");
    } catch (const EngineError& error) {
      std::fprintf(stderr, "%s, %s: %s\n", text.c_str(), indexed ? "indexed" : "row groups", error.what());
      CHECK(false);
    }
    CHECK(destroyed || !uses_bounds);
    // Without a page that has a row of the answer there is none.
    if (!expected.empty()) {
      const auto row = std::stoul(expected.back());
      CannotRead({Destroy(file, places, [&](const PagePlace& page) { return page.column == 1 && page.first_row <= row && row < page.first_row + page.rows; })}, sql);
    }
  }
}

// A constant with another type than the column still counts against the bounds: a time with other digits, also one that the unit does not
// reach, and a number of more than 64 bits. Two rows are in a row group.
void ConstantsOfAnotherType() {
  const int64_t start = 1'700'000'000;  // 2023-11-14 22:13:20
  std::vector<PageColumn> columns{Integers("i", {0, 1, 2, 3, 4, 5, 6, 7})};
  columns[0].statistics = true;
  const auto add = [&](const std::string& name, const Kind& kind, const std::vector<std::string>& values) {
    PageColumn column{kind.type, {values.begin(), values.end()}, Coding::Plain, 0, true};
    column.type.__set_name(name);
    columns.push_back(std::move(column));
  };
  for (const auto& [name, unit, second] : {std::tuple{"ms", TimeUnit::Milli, int64_t{1000}}, {"us", TimeUnit::Micro, int64_t{1'000'000}}, {"ns", TimeUnit::Nano, int64_t{1'000'000'000}}}) {
    std::vector<std::string> values;
    for (int64_t i = 0; i < 8; ++i) values.push_back(Raw((start + i) * second));
    add(name, Timestamp(unit), values);
  }
  const uint64_t half = uint64_t{1} << 63;
  add("u", Integer<uint64_t, int64_t>("UBIGINT", Type::UInt64, Converted::UINT_64), {Raw(uint64_t{1}), Raw(uint64_t{2}), Raw(half - 1), Raw(half - 1), Raw(half), Raw(half + 1), Raw(UINT64_MAX - 1), Raw(UINT64_MAX)});
  Values wide;
  for (const detail::Int128 value : {-(detail::Int128{1} << 65), detail::Int128{-7}, detail::Int128{0}, detail::Int128{1}, detail::Int128{2}, detail::Int128{3}, detail::Int128{4}, detail::Int128{1} << 65}) {
    auto stored = Raw(value * 10).substr(0, 11);  // One digit behind the point.
    std::ranges::reverse(stored);
    wide.push_back(stored);
  }
  columns.push_back({Decimal(26, false).type, wide, Coding::Plain, 0, true});
  columns.back().type.__set_name("d");
  Places places;
  const auto file = MakeFile(columns, {.group_rows = 2}, &places);
  std::vector<std::pair<std::string, std::vector<int>>> conditions{
      {"u = 18446744073709551615", {7}}, {"18446744073709551615 = u", {7}}, {"u >= 9223372036854775808", {4, 5, 6, 7}}, {"u IN (18446744073709551615, 9223372036854775808)", {4, 7}},
      {"u BETWEEN 9223372036854775808 AND 9223372036854775809", {4, 5}}, {"u < 2.5", {0, 1}}, {"d < -18446744073709551616", {0}}, {"d = 3", {5}}, {"d > 3.25", {6, 7}}, {"i = 3.0", {3}}, {"i < 0.5", {0}}};
  for (const std::string t : {"ms", "us", "ns"})
    for (const auto& [condition, rows] : std::vector<std::pair<std::string, std::vector<int>>>{
             {" < TIMESTAMP '2023-11-14 22:13:21.5'", {0, 1}}, {" >= TIMESTAMP '2023-11-14 22:13:26'", {6, 7}}, {" = TIMESTAMP_S '2023-11-14 22:13:23'", {3}}, {" = TIMESTAMP_NS '2023-11-14 22:13:23.000000001'", {}},
             {" BETWEEN TIMESTAMP '2023-11-14 22:13:22' AND TIMESTAMP '2023-11-14 22:13:23.5'", {2, 3}}, {" IN (TIMESTAMP '2023-11-14 22:13:20', TIMESTAMP '2023-11-14 22:13:27')", {0, 7}},
             {" IN ('2023-11-14 22:13:21', '2023-11-14 22:13:27')", {1, 7}}, {" < DATE '2023-11-14'", {}}, {" > DATE '2023-11-15'", {}}, {" < TIMESTAMP '9999-12-31'", {0, 1, 2, 3, 4, 5, 6, 7}}, {" > TIMESTAMP '9999-12-31'", {}}})
      conditions.emplace_back(t + condition, rows);
  bool wrong = false;
  for (const auto& [condition, rows] : conditions) {
    const auto damaged = Destroy(file, places, [&](const PagePlace& page) { return std::ranges::none_of(rows, [&](int row) { return static_cast<size_t>(row) / 2 == page.group; }); });
    Lines expected;
    for (const int row : rows) expected.push_back(std::to_string(row));
    try {
      Same(Ask({damaged}, "SELECT i FROM t WHERE " + condition + " ORDER BY i"), expected, condition);
    } catch (const EngineError& error) {
      wrong = true;
      std::fprintf(stderr, "%s: %s\n", condition.c_str(), error.what());
    }
  }
  CHECK(!wrong);
}

// --- Pages behind a filter on another column. ---

// Bounds of two columns and the rows of an index together say which pages of all columns to read, whatever these pages hold and
// however they are compressed. Pages of the columns end at different rows.
void PagesOfEveryKind(Codec codec, bool version_2) {
  constexpr size_t kRows = 4096;
  std::vector<int64_t> up;
  Values down, numbers, payload, sparse;
  for (size_t i = 0; i < kRows; ++i) {
    up.push_back(static_cast<int64_t>(i));
    down.push_back(std::to_string(10000 + kRows - i) + ":" + std::string(i % 37, 'z'));
    numbers.push_back(i % 11 == 0 ? std::nullopt : std::optional(Raw(static_cast<int32_t>(i))));
    std::string text;
    for (size_t k = 0; k < 1 + i % 16; ++k) text += std::to_string(i % 19);
    payload.push_back(text);
    sparse.push_back(Raw(static_cast<int32_t>(i == 2303 ? 1 : i % 2 * 2)));
  }
  for (const auto& [coding, texts] : {std::pair{Coding::Plain, Coding::Plain}, {Coding::Dictionary, Coding::Dictionary}, {Coding::Deltas, Coding::DeltaLength}, {Coding::Split, Coding::DeltaBytes}}) {
    PageColumn a = Integers("up", up), b = Texts("down", down, texts), n{PageType("n", Physical::INT32, true), numbers, coding, 100}, p = Texts("payload", payload, texts), k{PageType("k", Physical::INT32), sparse, Coding::Plain};
    a.statistics = b.statistics = true;
    a.coding = coding, a.page_rows = 128, b.page_rows = 77, p.page_rows = 51, k.page_rows = 256;
    Places places;
    const auto file = MakeFile({a, b, n, p, k}, {.version_2 = version_2, .codec = codec, .index = true}, &places);
    const auto row = [&](size_t i) { return (i % 11 ? std::to_string(i) : "null") + "|" + *payload[i]; };
    const auto rows_in = [](const PagePlace& page, size_t begin, size_t end) { return page.first_row < end && begin < page.first_row + page.rows; };
    // Rows from 2001 to 2102.
    const std::string both = "SELECT CAST(n AS BIGINT) AS n, payload FROM t WHERE up >= 2001 AND down >= '" + std::to_string(10000 + kRows - 2102) + ":'";
    const auto damaged = Destroy(file, places, [&](const PagePlace& page) { return page.column == 0 ? page.first_row + page.rows <= 2001 : page.column == 1 ? page.first_row > 2102 : !rows_in(page, 2001, 2103); });
    Lines expected;
    for (size_t i = 2001; i < 2103; ++i) expected.push_back(row(i));
    Same(Ask({damaged}, both), expected, "both bounds");
    expected.resize(3);
    Same(Ask({damaged}, both + " LIMIT 3"), expected, "both bounds and a limit");
    CannotRead({damaged}, "SELECT n FROM t");
    // Every page of k spans the 1, which a single row has. So one page of n and one of the texts are left to be read.
    const auto single = Destroy(file, places, [&](const PagePlace& page) { return page.column != 4 && !rows_in(page, 2303, 2304); });
    Counts counts;
    Same(Ask({single}, "SELECT CAST(n AS BIGINT) AS n, payload FROM t WHERE k = 1", &counts, 1), {row(2303)}, "one row");
    CHECK(counts.pages_skipped == (kRows + 99) / 100 + (kRows + 50) / 51 - 2);
  }
}

// Without an index, a page behind the filter still need not be decompressed if all of its rows are gone, and the pages of a row group
// need not be read at all if none of its rows is left.
void PagesWithoutAnIndex(bool version_2) {
  constexpr size_t kRows = 8000, kGroup = 4000;
  std::vector<int64_t> a, b;
  Values texts;
  for (size_t i = 0; i < kRows; ++i) {
    a.push_back(static_cast<int64_t>(i)), b.push_back(i % kGroup < kGroup - 3 || i < kGroup ? static_cast<int64_t>(kRows) : 0);
    texts.push_back(i % 47 ? std::optional("part name " + std::to_string(i)) : std::nullopt);
  }
  Places places;
  const auto file = MakeFile({Integers("a", a), Integers("b", b), Texts("s", texts, Coding::Plain, true)}, {.group_rows = kGroup, .page_rows = 100, .version_2 = version_2, .codec = Codec::ZSTD}, &places);
  auto damaged = std::make_shared<Bytes>(*Destroy(file, places, [](const PagePlace& page) { return page.column == 2 && page.group == 0; }));
  for (const auto& page : places)
    if (page.column == 2 && page.group == 1 && page.first_row + page.rows < kRows) Overwrite(*damaged, page.body, 4, 0xff);
  Same(Ask({damaged}, "SELECT s FROM t WHERE a > b"), {"part name 7997", "part name 7998", "part name 7999"}, "two columns");
  CannotRead({damaged}, "SELECT s FROM t WHERE a > 5000");
}

// Rows leave by several conditions together, although none of them rules out the first row group alone. Without statistics.
void SeveralConditionsTogether() {
  const auto integers = [](const std::string& name, std::vector<std::optional<int64_t>> values) {
    PageColumn out{PageType(name, Physical::INT64, true), {}};
    for (const auto& value : values) out.values.push_back(value ? std::optional(Raw(*value)) : std::nullopt);
    return out;
  };
  for (const auto coding : {Coding::Plain, Coding::Dictionary}) {
    Places places;
    const auto file = MakeFile({integers("key", {2, 4, 6, 9, 7, 4, {}, 7}), Texts("mode", {"AIR", "ROAD", "RAIL", "AIR", "AIR", "AIR", "AIR", "AIR"}, coding), Texts("flag", {"yes", "yes", "yes", "no", "yes", std::nullopt, "yes", "yes"}, coding, true),
                                integers("a", {3, 4, {}, 3, 2, 1, 1, 0}), integers("b", {0, 0, 3, 3, 3, 1, 0, 2}), Integers("payload", {0, 1, 2, 3, 4, 5, 6, 7})}, {.group_rows = 4}, &places);
    const auto damaged = Destroy(file, places, [](const PagePlace& page) { return page.group == 0 && page.column == 5; });
    for (const size_t threads : {1, 8}) {
      // Other rows have the keys of a join than the texts. SQL would exchange the sides of the join, because the file is so small.
      Session session(MakeTestRuntime({.cpu_threads = threads}));
      session.RegisterQuery("t", ScanParquet(session, {InMemory(damaged)}));
      const auto keys = session.Sql("SELECT 4 + 3 * i AS key FROM range(2) AS q(i)");
      Same(Rows(session.Sql("SELECT * FROM t WHERE mode LIKE 'A%' AND flag = 'yes'").Join(keys, {"key"}, {"key"}, JoinType::LeftSemi).Select({Col("payload")}).Collect()), {"4", "7"}, "texts and keys");
      Same(Ask({damaged}, "SELECT payload FROM t WHERE a < b OR (flag LIKE 'y%' AND key IS NULL)", nullptr, threads), {"4", "6", "7"}, "one of two");
    }
    CannotRead({damaged}, "SELECT payload FROM t WHERE mode LIKE 'A%'");
  }
  // One condition of an application, which SQL would have taken apart: the bounds of a part of it count if no other part can fail.
  Places places;
  auto ids = Integers("i", {0, 1, 2, 3, 4, 5});
  ids.statistics = true;
  const auto file = Destroy(MakeFile({ids, Integers("flags", {0, 1, 2, 5, 6, 7})}, {.group_rows = 3}, &places), places, [](const PagePlace& page) { return page.group == 0; });
  Session session(MakeTestRuntime({.cpu_threads = 1}));
  const auto rows = ScanParquet(session, {InMemory(file)});
  const auto i = Col("i"), flags = Col("flags");
  for (const auto& [part, expected] : std::vector<std::pair<Expr, Lines>>{{flags.BitwiseAnd(Lit(int64_t{1})).Equal(Lit(int64_t{1})), {"3", "5"}}, {flags.ShiftRight(Lit(int64_t{1})).Equal(Lit(int64_t{3})), {"4", "5"}},
                                                                           {flags.IsFinite(), {"3", "4", "5"}}, {flags.Sin().Greater(Lit(-2.0)), {"3", "4", "5"}}})
    Same(Rows(rows.Filter(i.Greater(Lit(int64_t{2})).And(part)).Select({i}).Collect()), expected, "a part with a function");
}
// A condition on a text leaves the bounds of another column in charge, and a prefix has a place among the bounds of texts.
void BoundsBesideTexts() {
  for (const bool indexed : {false, true}) {
    Places places;
    auto id = Integers("id", {0, 1, 2, 3});
    auto words = Texts("k", {"ant", "bee", std::nullopt, std::nullopt}, Coding::Plain, true);
    id.statistics = words.statistics = true;
    const auto file = MakeFile({id, Texts("s", {"ok", "no", "ok", "no"}, Coding::Plain), words}, {.group_rows = 2, .index = indexed}, &places);
    Same(Ask({Destroy(file, places, [](const PagePlace& page) { return page.group == 0; })}, "SELECT id FROM t WHERE id >= 2 AND NOT (s LIKE 'n%')"), {"2"}, "bounds and a text");
    const auto nothing = Destroy(file, places, [](const PagePlace&) { return true; });
    // What stands before the first wildcard has to be at the beginning, whatever follows, and without one it is the whole text.
    for (const std::string pattern : {"key-003%", "ab%", "ab%z", "key-00_-%", "c_", "b\xc3\xa4%r", "an", "bef"})
      Same(Ask({nothing}, "SELECT id FROM t WHERE k LIKE '" + pattern + "'"), {}, pattern);
    for (const std::string pattern : {"be%", "b%e", "be_", "an%x", "ant", "%z", "_ey-003", ""}) CannotRead({nothing}, "SELECT id FROM t WHERE k LIKE '" + pattern + "'");
    for (const std::string condition : {"k ILIKE 'B%E'", "k ILIKE 'KEY%3'", "NOT (k LIKE 'b%e')"}) CannotRead({nothing}, "SELECT id FROM t WHERE " + condition);
    Same(Ask({file}, "SELECT id FROM t WHERE k ILIKE 'B%E'"), {"1"}, "without regard to case");
    // With ESCAPE, and a regular expression from the beginning of the text on. The bounds of k are "ant" and "bee".
    const auto escaped = [](const std::string& pattern) { return "k LIKE '" + pattern + "' ESCAPE '!'"; };
    const auto regex = [](const std::string& pattern) { return "regexp_matches(k, '" + pattern + "')"; };
    for (const auto& condition : Lines{escaped("key!_%"), escaped("ab!%%z"), escaped("b\xc3\xa4!_%"), escaped("an"), escaped("a!!%"), "k ILIKE '1!_b%' ESCAPE '!'", "k ILIKE '1%' ESCAPE '!'",
                                         regex("^c"), regex("^bz+"), regex("^b\xc3\xa4+"), regex("^ab{2}"), regex("^(ab)"), regex("(^ab)c*"), regex("^a\\.n"), regex("^an$"), regex("^z|^y") + " AND id > 3",
                                         "(" + regex("e") + " AND id > 3) OR id = 9"})
      Same(Ask({nothing}, "SELECT id FROM t WHERE " + condition), {}, condition);
    for (const auto& condition : Lines{escaped("be%"), escaped("b_!_"), escaped("ant"), escaped("%!_"), escaped(""), "k ILIKE 'Z!_%' ESCAPE '!'", "NOT (" + escaped("z!_%") + ")",
                                         regex("^bz*"), regex("^bz?"), regex("^bz{0,2}"), regex("^b\xc3\xa4?"), regex("^z|b"), regex("^(z|b)"), regex("(^z)?b"), regex("(?i)^z"), regex("(?m)^z"), regex("z"), regex("^an"), regex("^an."), escaped("an%x"),
                                         regex("^[bz]"), regex("^$"), regex("^z") + " OR id = 1", "NOT " + regex("^z")})
      CannotRead({nothing}, "SELECT id FROM t WHERE " + condition);
    // The same in C++ and Python, which do not go by way of SQL.
    {
      Session session(MakeTestRuntime({.cpu_threads = 1}));
      const auto rows = ScanParquet(session, {InMemory(nothing)});
      const auto like = [&](const std::string& pattern) { return Rows(rows.Filter(Col("k").Like(LitUtf8(pattern), "!")).Select({Col("id")}).Collect()); };
      for (const std::string pattern : {"key!_%", "ab%", "an"}) Same(like(pattern), {}, pattern);
      for (const std::string pattern : {"be!e", "%!_", "be%"}) Fails(ErrorCode::Invalid, [&] { like(pattern); });
    }
    for (const auto& condition : Lines{escaped("b%e"), escaped("bee"), escaped("b!ee"), regex("^be+$"), regex("^(b|z)"), regex("^bee$")})
      Same(Ask({file}, "SELECT id FROM t WHERE " + condition), {"1"}, condition);
    Same(Ask({file}, "SELECT id FROM t WHERE NOT (k LIKE 'key%3')"), {"0", "1"}, "all but the NULLs");
  }
}

// How many bytes a query reads, in files that have no bounds. The first match of two opens a page of v, and the next one is far away.
void BytesThatAreRead() {
  constexpr size_t kRows = 32768;
  std::vector<int64_t> ids;
  Values keys;
  for (size_t i = 0; i < 2 * kRows; ++i) ids.push_back(static_cast<int64_t>(i)), keys.push_back(Raw(static_cast<int32_t>(i == 0 || i == kRows - 1 ? 1 : i % 2 * 2)));
  const std::vector columns{PageColumn{PageType("k", Physical::INT32), keys}, Integers("v", ids)};
  Places places;
  const auto folder = MakeTestDirectory("quixote-unread-pages");
  const auto ask = [&](const std::string& where, bool indexed) {
    const auto path = folder / (indexed ? "indexed.parquet" : "plain.parquet");
    const auto file = MakeFile(columns, {.group_rows = kRows, .page_rows = 256, .index = indexed}, &places);
    std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(file->data()), static_cast<std::streamsize>(file->size()));
    Counts counts;
    const auto rows = AskFiles({{.path = path.string()}}, "SELECT v FROM t WHERE " + where, &counts, 1);
    return std::pair(rows, counts);
  };
  const auto [first, without] = ask("k = 1", false);
  const auto [second, with] = ask("k = 1", true);
  uint64_t keys_bytes = 0;
  for (const auto& page : places) keys_bytes += page.column == 0 ? page.bytes : 0;
  CHECK(first == (Lines{"0", "32767"}) && second == first && with.pages_skipped == kRows / 256 - 2);
  CHECK(8 * (with.bytes - keys_bytes) < without.bytes - keys_bytes);
  // Nothing of v is read if no row is left.
  const auto [none, only] = ask("k = 1 AND k % 5 = 3", false);
  CHECK(none.empty() && only.bytes == keys_bytes);
  std::filesystem::remove_all(folder);
}

// --- Bounds that are wrong or say little. ---

File WithBounds(const File& file, const std::function<void(format::Statistics&, size_t)>& change) {
  return WithFooter(*file, [&](format::FileMetaData& footer) {
    for (size_t g = 0; g < footer.row_groups.size(); ++g) change(footer.row_groups[g].columns[0].meta_data.statistics, g);
  });
}
// A writer once cut texts so that the least one came after the greatest one. Such bounds say nothing, but the number of NULLs still does.
void BoundsInTheWrongOrder(bool text, bool indexed) {
  Values keys;
  std::vector<int64_t> ids;
  for (int i = 0; i < 256; ++i) keys.push_back("key-0" + std::to_string(100 + i)), ids.push_back(i);
  auto column = Texts("k", keys, Coding::Plain, true);
  if (!text) column.type.__isset.converted_type = false;
  column.statistics = true;
  Places places;
  const auto right = MakeFile({column, Integers("i", ids)}, {.page_rows = 32, .index = indexed}, &places);
  const auto wrong = WithBounds(right, [](format::Statistics& statistics, size_t) { statistics.__set_min_value("zzz-0100"); });
  const auto literal = [&](const std::string& value) { return text ? "'" + value + "'" : Blob(value); };
  Lines ten;
  for (int i = 30; i < 40; ++i) ten.push_back(std::to_string(i));
  for (const auto& file : {right, wrong}) {
    if (text)
      for (const std::string pattern : {"key-013%", "key-013_", "key-01%3_"}) Same(Ask({file}, "SELECT i FROM t WHERE k LIKE '" + pattern + "' AND i < 40"), ten, pattern);
    Same(Ask({file}, "SELECT i FROM t WHERE k = " + literal("key-0130")), {"30"}, "one key");
    Same(Ask({file}, "SELECT i FROM t WHERE k >= " + literal("key-0130") + " AND k <= " + literal("key-0139")), ten, "a range");
    Same(Ask({file}, "SELECT i FROM t WHERE k BETWEEN " + literal("key-0130") + " AND " + literal("key-0139")), ten, "BETWEEN");
    const auto damaged = Destroy(file, places, [](const PagePlace&) { return true; });
    Same(Ask({damaged}, "SELECT i FROM t WHERE k IS NULL"), {}, "NULL");
    CannotRead({damaged}, "SELECT i FROM t WHERE k = " + literal("key-0130"));
  }
  if (!indexed || !text) return;
  // The same in the index, for the second page.
  auto file = std::make_shared<Bytes>(*right);
  const std::string_view bytes(reinterpret_cast<const char*>(file->data()), file->size());
  const auto at = bytes.find("key-0132", places.back().offset + places.back().bytes);
  CHECK(at != bytes.npos);
  std::memcpy(file->data() + at, "zzz", 3);
  for (const std::string pattern : {"key-013%", "key-013_"}) Same(Ask({file}, "SELECT i FROM t WHERE k LIKE '" + pattern + "'"), ten, pattern + ", with a wrong index");
}
// The same for every type, and with each kind of condition.
void SwappedBounds() {
  for (const auto& kind : Kinds()) {
    if (kind.read == Type::Boolean || kind.read.is_floating()) continue;
    Random random(5);
    Values values;
    std::vector<int64_t> ids;
    for (int i = 0; i < 60; ++i) values.push_back(kind.any(random)), ids.push_back(i);
    const auto file = WithBounds(MakeFile({{kind.type, values, Coding::Plain, 0, true}, Integers("i", ids)}, {.group_rows = 20}), [](format::Statistics& statistics, size_t) { std::swap(statistics.min_value, statistics.max_value); });
    const auto name = "\"" + kind.name + "\"";
    const auto &a = *values[25], &b = *values[26], &low = Less(kind, a, b) ? a : b, &high = Less(kind, a, b) ? b : a;
    const auto check = [&](const std::string& condition, const auto& meets) {
      Lines expected;
      for (size_t i = 0; i < values.size(); ++i) if (meets(*values[i])) expected.push_back(std::to_string(i));
      Same(Ask({file}, "SELECT i FROM t WHERE " + name + condition), expected, name + condition);
    };
    check(" BETWEEN " + kind.literal(low) + " AND " + kind.literal(high), [&](const auto& v) { return !Less(kind, v, low) && !Less(kind, high, v); });
    check(" = " + kind.literal(low), [&](const auto& v) { return !Less(kind, v, low) && !Less(kind, low, v); });
    check(" > " + kind.literal(low), [&](const auto& v) { return Less(kind, low, v); });
    check(" <= " + kind.literal(low), [&](const auto& v) { return !Less(kind, low, v); });
    check(" IN (" + kind.literal(low) + ", " + kind.literal(high) + ")", [&](const auto& v) { return (!Less(kind, v, low) && !Less(kind, low, v)) || (!Less(kind, v, high) && !Less(kind, high, v)); });
  }
}
// An index can be wrong as well. Without usable bounds the pages are read, and a page with another number of rows is an error.
void WrongIndexes() {
  const auto ask = [](const std::function<void(format::ColumnIndex&, format::OffsetIndex&)>& change) {
    std::vector<int64_t> ids;
    for (int i = 0; i < 100; ++i) ids.push_back(i);
    std::vector columns{Integers("a", ids), Integers("b", ids)};
    columns[0].statistics = true;
    return Ask({MakeFile(columns, {.page_rows = 10, .index = true, .wrong_index = change})}, "SELECT b FROM t WHERE a = 34");
  };
  using Values = format::ColumnIndex;
  using Offsets = format::OffsetIndex;
  Same(ask({}), {"34"}, "a right index");
  Same(ask([](Values& values, Offsets&) { values.min_values[3] = std::string(1, '\x7f'); }), {"34"}, "a bound of one byte");
  Same(ask([](Values& values, Offsets&) { values.min_values.pop_back(); }), {"34"}, "a bound too few");
  Same(ask([](Values& values, Offsets&) { values.null_pages[3] = true; }), {"34"}, "a page of NULL that has bounds");
  Same(ask([](Values& values, Offsets&) { values.null_counts[3] = 11; }), {"34"}, "more NULL than rows");
  Same(ask([](Values&, Offsets& offsets) { offsets.page_locations[3].offset += 1; }), {"34"}, "a gap between pages");
  Same(ask([](Values&, Offsets& offsets) { offsets.page_locations[4].first_row_index = 30; }), {"34"}, "a page without rows");
  Fails(ErrorCode::Invalid, [&] { ask([](Values&, Offsets& offsets) { offsets.page_locations[4].first_row_index += 3; }); });
}
// Bounds of another size than the values say nothing about a number or a UUID. As bytes they still have a place in the order.
void BoundsOfAnotherSize() {
  for (const auto& kind : Kinds()) {
    if (kind.name != "BIGINT" && kind.name != "UUID" && kind.name != "BLOB of 3" && kind.name != "DECIMAL(21, 1)") continue;
    Random random(3);
    Values values;
    std::vector<int64_t> ids;
    for (int i = 0; i < 40; ++i) values.push_back(kind.any(random)), ids.push_back(i);
    const auto file = WithBounds(MakeFile({{kind.type, values, Coding::Plain, 0, true}, Integers("i", ids)}, {.group_rows = 10}), [](format::Statistics& statistics, size_t) {
      statistics.__set_min_value(std::string(1, '\0')), statistics.__set_max_value("\xff\xff");
    });
    Counts counts;
    const auto got = Ask({file}, "SELECT i FROM t WHERE \"" + kind.name + "\" = " + kind.literal(*values[25]), &counts);
    CHECK(std::ranges::find(got, "25") != got.end() && counts.groups_skipped == 0);
  }
}

// A small number in two bytes.
uint16_t HalfOf(double value) {
  if (std::isnan(value)) return 0x7e00;
  int exponent = -14;
  const double part = value == 0 ? 0.5 : std::frexp(std::abs(value), &exponent);
  return static_cast<uint16_t>(std::signbit(value) << 15 | (exponent + 14) << 10 | static_cast<int>((part * 2 - 1) * 1024));
}
// Bounds leave out NaN, which is greater than any other number and equal to itself.
void NanIsInNoBounds() {
  for (const auto& kind : Kinds()) {
    if (!kind.read.is_floating()) continue;
    PageColumn x{kind.type, {}, Coding::Plain, 0, true};
    x.type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
    const double nan = std::numeric_limits<double>::quiet_NaN();
    for (const std::optional<double> value : std::initializer_list<std::optional<double>>{-3., -1., 2., nan, 0., -0., nan, nan, {}, {}})
      x.values.push_back(!value ? std::nullopt : std::optional(kind.type.type == Physical::DOUBLE ? Raw(*value) : kind.type.type == Physical::FLOAT ? Raw(static_cast<float>(*value)) : Raw(HalfOf(*value))));
    // The rows that meet a condition, and the row groups that their bounds rule out.
    for (const auto& [condition, rows, skipped] : {std::tuple{"= 0", Lines{"4", "5"}, 3}, {"<> 0", {"0", "1", "2", "3", "6", "7"}, 1}, {"< 0", {"0", "1"}, 3}, {"<= 0", {"0", "1", "4", "5"}, 2},
                                                   {"> CAST('inf' AS DOUBLE)", {"3", "6", "7"}, 1}, {">= 2", {"2", "3", "6", "7"}, 1}, {"= CAST('NaN' AS DOUBLE)", {"3", "6", "7"}, 1},
                                                   {"<> CAST('NaN' AS DOUBLE)", {"0", "1", "2", "4", "5"}, 1}, {"IS NULL", {"8", "9"}, 4}, {"IS NOT NULL", {"0", "1", "2", "3", "4", "5", "6", "7"}, 1},
                                                   {"BETWEEN 1 AND 5", {"2"}, 3}, {"BETWEEN 1 AND CAST('NaN' AS DOUBLE)", {"2", "3", "6", "7"}, 1}, {"BETWEEN CAST('NaN' AS DOUBLE) AND 1", {}, 5},
                                                   {"BETWEEN SYMMETRIC CAST('NaN' AS DOUBLE) AND 1", {"2", "3", "6", "7"}, 1}}) {
      for (const bool indexed : {false, true}) {
        const auto file = MakeFile({x, Integers("i", {0, 1, 2, 3, 4, 5, 6, 7, 8, 9})}, {.group_rows = 2, .page_rows = 1, .index = indexed});
        Counts counts;
        Same(Ask({file}, "SELECT i FROM t WHERE \"" + kind.name + "\" " + condition, &counts), rows, condition);
CHECK(counts.groups_skipped == static_cast<uint64_t>(skipped));
      }
    }
  }
}

// These ranges are empty, so no page has to be read to know it. The file says nothing about its values.
void EmptyRanges() {
  Places places;
  const auto file = MakeFile({Integers("x", {-10, 10}), PageColumn{PageType("n", Physical::INT32), {Raw(int32_t{-10}), Raw(int32_t{10})}}}, {}, &places);
  const auto damaged = Destroy(file, places, [](const PagePlace&) { return true; });
  for (const std::string condition : {"x >= 2 AND x < 2", "x BETWEEN 10 AND 5", "x BETWEEN 5 AND 10 AND x > 12", "x BETWEEN 5 AND 10 AND x < 5", "x BETWEEN SYMMETRIC 10 AND 5 AND x > 12", "n BETWEEN 10 AND 5",
                                      "n BETWEEN 1 AND 5 AND n > 6", "x BETWEEN NULL AND 5", "x BETWEEN 5 AND NULL", "x BETWEEN SYMMETRIC NULL AND 5"})
    Same(Ask({damaged}, "SELECT x FROM t WHERE " + condition), {}, condition);
  CannotRead({damaged}, "SELECT x FROM t WHERE x BETWEEN 5 AND 10");
  // Who needs no column at all reads no page either.
  Same(Ask({damaged}, "SELECT count(*) AS n FROM t"), {"2"}, "the number of rows");
}

// Files can be left out as a whole, by a condition or by the keys of a join.
void SeveralFiles() {
  std::vector<File> files;
  for (const bool good : {false, true}) {
    Places places;
    auto id = Integers("id", good ? std::vector<int64_t>{2, 3} : std::vector<int64_t>{100, 101});
    id.statistics = true;
    const auto file = MakeFile({id, Texts("tag", {"b", "a"}, Coding::Dictionary)}, {}, &places);
    files.push_back(good ? file : Destroy(file, places, [](const PagePlace&) { return true; }));
  }
  CannotRead(files, "SELECT * FROM t");
  Same(Ask(files, "SELECT id, tag FROM t WHERE id < 10"), {"2|b", "3|a"}, "a condition");
  Same(Ask(files, "SELECT id, tag FROM t WHERE id IN (SELECT 3 + i FROM range(2) AS q(i))"), {"3|a"}, "keys");
  Same(Ask({files[1], files[0]}, "SELECT id FROM t LIMIT 1", nullptr, 1), {"2"}, "a limit");
}
}  // namespace

int main() {
  for (const auto& kind : Kinds())
    for (const bool indexed : {false, true}) {
      std::fprintf(stderr, "%s%s\n", kind.name.c_str(), indexed ? ", indexed" : "");
      BoundsOf(kind, indexed);
    }
  for (const auto codec : {Codec::UNCOMPRESSED, Codec::SNAPPY, Codec::GZIP, Codec::LZ4_RAW, Codec::ZSTD})
    for (const bool version_2 : {false, true}) RUN(PagesOfEveryKind(codec, version_2));
  for (const bool version_2 : {false, true}) RUN(PagesWithoutAnIndex(version_2));
  RUN(ConstantsOfAnotherType());
  RUN(SeveralConditionsTogether());
  RUN(BoundsBesideTexts());
  RUN(BytesThatAreRead());
  for (const bool text : {false, true})
    for (const bool indexed : {false, true}) RUN(BoundsInTheWrongOrder(text, indexed));
  RUN(SwappedBounds());
  RUN(WrongIndexes());
  RUN(BoundsOfAnotherSize());
  RUN(NanIsInNoBounds());
  RUN(EmptyRanges());
  RUN(SeveralFiles());
}
