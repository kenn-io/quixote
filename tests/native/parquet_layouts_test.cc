// SPDX-License-Identifier: MIT
// Queries over files in layouts that other writers make: decimals as byte arrays, dictionaries that end early, and texts that
// are long where nothing says so. The files are built here, and what a query has to answer is computed from their values.
#include <algorithm>
#include <map>
#include <random>
#include <set>
#include <tuple>

#include "parquet_field_ids.h"
#include "parquet_pages.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;
using detail::Int128;

namespace {
using Values = std::vector<std::optional<std::string>>;
using Lines = std::vector<std::string>;

Lines Run(const Session& session, const std::string& sql) { return Rows(session.Sql(sql).Collect()); }
Lines Sorted(Lines lines) {
  std::ranges::sort(lines);
  return lines;
}
void Same(const Lines& got, const Lines& expected, const std::string& what) {
  if (got == expected) return;
  const auto at = static_cast<size_t>(std::ranges::mismatch(got, expected).in1 - got.begin());
  std::fprintf(stderr, "%s\n  %zu rows, and %zu expected. Row %zu is \"%.200s\" and not \"%.200s\"\n", what.c_str(), got.size(), expected.size(), at,
               at < got.size() ? got[at].c_str() : "", at < expected.size() ? expected[at].c_str() : "");
  CHECK(false);
}
void SetFile(Session& session, const std::string& name, const std::shared_ptr<const Bytes>& file) {
  session.RegisterQuery(name, ScanParquet(session, {InMemory(file, name)}));
}

// --- Decimals as byte arrays, with the high byte first and as few bytes as the precision needs. ---

Int128 Power(int digits) {
  Int128 out = 1;
  while (digits--) out *= 10;
  return out;
}

// Numbers with one digit behind the point: the largest ones, those around each byte, and random ones.
std::vector<std::optional<Int128>> Decimals(int precision, size_t rows, bool few, bool nulls) {
  const Int128 most = Power(precision) - 1;
  std::mt19937_64 random(static_cast<uint64_t>(precision));
  const auto any = [&] {
    const auto size = static_cast<Int128>((static_cast<unsigned __int128>(random()) << 64 | random()) % (static_cast<unsigned __int128>(most) + 1));
    return random() % 2 ? size : -size;
  };
  std::vector<Int128> pool{0, 1, -1, most, -most};
  for (const int bits : {7, 8, 15, 16, 23, 24, 31, 32, 39, 40, 47, 48, 55, 56, 63, 64, 126})
    for (const Int128 sign : {1, -1})
      for (const Int128 step : {-1, 0, 1})
        if (const auto value = sign * (Int128{1} << bits) + step; value <= most && value >= -most) pool.push_back(value);
  for (int i = 0; i < 30; ++i) pool.push_back(any());
  std::vector<std::optional<Int128>> out;
  for (size_t i = 0; i < rows; ++i) {
    const auto value = few || i < pool.size() ? pool[random() % pool.size()] : any();
    out.push_back(nulls && random() % 5 == 0 ? std::nullopt : std::optional(value));
  }
  return out;
}

void DecimalsFromByteArrays(int precision) {
  constexpr size_t kRows = 3000;
  int bytes = 1;
  while (bytes < 16 && (Int128{1} << (8 * bytes - 1)) < Power(precision)) ++bytes;
  auto type = PageType("x", format::Type::FIXED_LEN_BYTE_ARRAY, true);
  type.__set_type_length(bytes);
  type.__set_converted_type(format::ConvertedType::DECIMAL);
  type.__set_precision(precision);
  type.__set_scale(1);
  std::vector<int64_t> ids(kRows);
  for (size_t i = 0; i < kRows; ++i) ids[i] = static_cast<int64_t>(i);
  const auto text = [](const std::optional<Int128>& value) { return value ? Digits(*value) : "null"; };
  const auto literal = [](Int128 value) {
    auto digits = Digits(value < 0 ? -value : value);
    return (value < 0 ? "-" : "") + (digits.size() > 1 ? digits.substr(0, digits.size() - 1) : "0") + "." + digits.back();
  };
  for (const auto coding : {Coding::Dictionary, Coding::Plain, Coding::EndsEarly}) {
    for (const bool nulls : {false, true}) {
      const auto x = Decimals(precision, kRows, coding != Coding::Plain, nulls);
      type.__set_repetition_type(nulls ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
      PageColumn column{type, {}, coding};
      for (const auto& value : x) {
        auto& cell = column.values.emplace_back();
        if (!value) continue;
        cell.emplace();
        for (int i = bytes; i-- > 0;) *cell += static_cast<char>(*value >> (8 * i));
      }
      const auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
      Session session(runtime);
      SetFile(session, "t", MakeFile({Integers("id", ids), column}, {.group_rows = 1700, .page_rows = 230}));
      std::set<Int128> some;
      std::map<std::optional<Int128>, int64_t> counts;
      Int128 sum = 0;
      for (const auto& value : x) {
        ++counts[value];
        if (value) some.insert(*value), sum += precision < 30 ? *value : 0;
      }
      const Int128 low = *std::next(some.begin(), static_cast<std::ptrdiff_t>(some.size() / 4)), high = *std::next(some.begin(), static_cast<std::ptrdiff_t>(some.size() * 3 / 4));
      // All rows, a few that a condition on another column picks, and conditions on the column itself.
      Lines all, picked, between, equal, groups;
      for (size_t i = 0; i < kRows; ++i) {
        all.push_back(std::to_string(i) + "|" + text(x[i]));
        if (i % 97 == 5) picked.push_back(all.back());
        if (x[i] && *x[i] >= low && *x[i] <= high) between.push_back(all.back());
      }
      const auto what = "DECIMAL(" + std::to_string(precision) + ", 1), coding " + std::to_string(static_cast<int>(coding)) + (nulls ? ", nulls: " : ": ");
      const auto check = [&](const std::string& sql, const Lines& expected) { Same(Run(session, sql), expected, what + sql); };
      check("SELECT id, x FROM t ORDER BY id", all);
      check("SELECT id, x FROM t WHERE id % 97 = 5 ORDER BY id", picked);
      check("SELECT id, x FROM t WHERE x BETWEEN " + literal(low) + " AND " + literal(high) + " ORDER BY id", between);
      check("SELECT count(*) AS n FROM t WHERE x = " + literal(high), {std::to_string(counts[high])});
      // A number with more digits than the column has.
      if (precision < 37) check("SELECT count(*) AS n FROM t WHERE x > " + literal(high) + "5", {std::to_string(std::ranges::count_if(x, [&](const auto& value) { return value && (*value > high || (high < 0 && *value == high)); }))});
      // No row has this one, and no entry of a dictionary, whose digits it has but one.
      const auto absent = [&] { for (Int128 value = 2;; ++value) if (!some.count(value)) return value; }();
      if (absent < Power(precision)) check("SELECT count(*) AS n FROM t WHERE x = " + literal(absent), {"0"});
      if (precision < 30)
        check("SELECT min(x) AS a, max(x) AS b, sum(x) AS s, count(x) AS n FROM t",
              {Digits(*some.begin()) + "|" + Digits(*some.rbegin()) + "|" + Digits(sum) + "|" + std::to_string(static_cast<int64_t>(kRows) - counts[std::nullopt])});
      for (const auto& [value, count] : counts)
        if (count) groups.push_back(text(value) + "|" + std::to_string(count));
      Same(Sorted(Run(session, "SELECT x, count(*) AS n FROM t GROUP BY x")), Sorted(groups), what + "groups");
      Lines top;
      for (auto value = some.rbegin(); value != some.rend() && top.size() < 50; ++value) top.insert(top.end(), std::min<size_t>(50 - top.size(), counts[*value]), Digits(*value));
      check("SELECT x FROM t WHERE x IS NOT NULL ORDER BY x DESC LIMIT 50", top);
    }
  }
}

// --- Dictionaries of texts. ---

// The type of a text column, and what a footer says about it.
struct Kind {
  const char* name;
  Type type;
};
const Kind kKinds[] = {{"texts", Type::Utf8}, {"texts with 64-bit offsets", Type::LargeUtf8()}, {"bytes", Type::Binary()}};

PageColumn OfKind(const Kind& kind, PageColumn column) {
  if (!kind.type.is_text()) column.type.__isset.converted_type = false;
  return column;
}
Schema SchemaOf(const std::vector<PageColumn>& columns, const Kind& kind) {
  Schema out;
  for (const auto& column : columns)
    out.fields.push_back({column.type.name, column.type.type == format::Type::BYTE_ARRAY ? kind.type : Type::Int64, column.type.repetition_type == format::FieldRepetitionType::OPTIONAL, {}});
  return out;
}

// A dictionary whose entries all have one width is expanded by the number of an entry, without a look at the offsets. The
// second row group of one column has entries of other widths.
void EntriesOfOneWidth(size_t width, bool version_2) {
  constexpr size_t kRows = 2400;
  std::vector<int64_t> k;
  Values fixed, nullable, mixed;
  Lines all;
  for (size_t i = 0; i < kRows; ++i) {
    auto label = std::to_string(i * 7 % (width == 1 ? 10 : 97));
    label.insert(0, width > label.size() ? width - label.size() : 0, '0');
    label.resize(width);
    k.push_back(static_cast<int64_t>(i));
    fixed.emplace_back(label);
    nullable.push_back(i % 11 ? std::optional(label) : std::nullopt);
    mixed.emplace_back(label + std::string(i < kRows / 2 ? 0 : i % 3, 'x'));
    all.push_back(std::to_string(i) + "|" + label + "|" + nullable.back().value_or("null") + "|" + *mixed.back());
  }
  for (const auto& kind : {kKinds[0], kKinds[1]}) {
    const std::vector columns{Integers("k", k), Texts("fixed", fixed, Coding::Dictionary), Texts("nullable", nullable, Coding::Dictionary, true),
                              Texts("mixed", mixed, Coding::Dictionary)};
    const auto file = MakeFile(columns, {.group_rows = kRows / 2, .page_rows = 170, .version_2 = version_2, .arrow = SchemaOf(columns, kind)});
    for (const size_t threads : {1, 4}) {
      const auto runtime = MakeTestRuntime({.cpu_threads = threads, .io_threads = 1});
      Session session(runtime);
      SetFile(session, "t", file);
      CHECK(session.Sql("SELECT fixed FROM t").schema().fields[0].type == kind.type);
      const auto check = [&](const std::string& condition, const auto& keep) {
        Lines expected;
        for (size_t i = 0; i < kRows; ++i) if (keep(i)) expected.push_back(all[i]);
        Same(Run(session, "SELECT * FROM t WHERE " + condition), expected, kind.name + (", width " + std::to_string(width)) + ": " + condition);
      };
      check("true", [](size_t) { return true; });
      check("k >= 100 AND k < 2300", [](size_t i) { return i >= 100 && i < 2300; });
      check("k IN (3, 1000, 1001, 1199, 1200, 2399)", [](size_t i) { return i == 3 || i == 1000 || i == 1001 || i == 1199 || i == 1200 || i == 2399; });
    }
  }
}

// A scan can hand over the entries of a dictionary in place of the texts, and often a column has rows of both kinds. The same
// query over the same rows in memory gives the expected groups.
void GroupsOfTexts(const Kind& kind) {
  constexpr size_t kRows = 6000;
  std::mt19937 random(1);
  const auto column = [&](size_t entries, unsigned nulls, const auto& text) {
    Values out;
    for (size_t i = 0; i < kRows; ++i) {
      const auto entry = random() % entries;
      out.push_back(random() % 100 < nulls ? std::nullopt : std::optional<std::string>(text(entry)));
    }
    return out;
  };
  const std::string few[] = {"", "a", "bb", "a long name", "Bb", "a "};
  std::vector<int64_t> n, x;
  Values late;
  for (size_t i = 0; i < kRows; ++i) {
    n.push_back(random() % 5), x.push_back(random() % 1000);
    late.emplace_back(i < kRows / 2 ? std::to_string(i % 4) : "row " + std::to_string(i));
  }
  auto narrow = PageType("n", format::Type::INT32);
  PageColumn numbers{narrow, {}};
  for (const auto value : n) numbers.values.emplace_back(std::string(reinterpret_cast<const char*>(&value), 4));
  const std::vector columns{
      OfKind(kind, Texts("few", column(6, 10, [&](size_t i) { return few[i]; }), Coding::Dictionary, true)),
      OfKind(kind, Texts("many", column(700, 2, [](size_t i) { return "customer " + std::to_string(i); }), Coding::Dictionary, true)),
      OfKind(kind, Texts("byte", column(3, 0, [](size_t i) { return std::string(1, "ANR"[i]); }), Coding::Dictionary)),
      OfKind(kind, Texts("flag", column(2, 0, [](size_t i) { return std::string(1, "FO"[i]); }), Coding::Dictionary)),
      OfKind(kind, Texts("late", late, Coding::Dictionary)), numbers, Integers("x", x)};
  auto schema = SchemaOf(columns, kind);
  schema.fields[5].type = Type::Int32;

  const std::string aggregates = "count(*) AS c, sum(x) AS s, min(x) AS a, avg(x) AS m", empty = kind.type.is_text() ? "''" : "CAST('' AS BLOB)";
  Lines queries;
  for (const std::string keys : {"few", "many", "late", "few, many", "n, few", "many, n, few", "byte, flag", "byte, few"})
    queries.push_back("SELECT " + (keys.find('n') == 0 ? "CAST(n AS BIGINT) AS n8, few" : keys == "many, n, few" ? "many, CAST(n AS BIGINT) AS n8, few" : keys) +
                      ", " + aggregates + " FROM t GROUP BY " + keys);
  for (const std::string query : {
           // The scan can filter on the entries, or on another column.
           "SELECT few, count(*) AS c FROM t WHERE few <> '' GROUP BY few",
           "SELECT few, count(*) AS c FROM t WHERE few IS NULL OR x < 100 GROUP BY few",
           "SELECT many, count(*) AS c FROM t WHERE x < 400 AND n = 2 GROUP BY many",
           "SELECT many, sum(x) AS s FROM t WHERE x = 7 GROUP BY many",
           "SELECT many, count(*) AS c FROM t WHERE x < 0 GROUP BY many",
           // These need the text for something else too.
           "SELECT few, min(few) AS a, count(few) AS c FROM t GROUP BY few",
           "SELECT few, count(DISTINCT many) AS d, count(DISTINCT n) AS e FROM t GROUP BY few",
           "SELECT few, arg_max(many, x * 100000 + rn) AS a FROM (SELECT *, row_number() OVER () AS rn FROM t) q GROUP BY few",
           "SELECT DISTINCT few, byte FROM t",
           "SELECT many, count(*) AS c FROM t GROUP BY many HAVING count(*) > 10",
           "SELECT many, count(*) AS c FROM t GROUP BY many ORDER BY c DESC, many LIMIT 9",
           "SELECT many, count(*) AS c FROM t GROUP BY many ORDER BY many LIMIT 5 OFFSET 3",
           "SELECT few, sum(c) AS s FROM (SELECT few, many, count(*) AS c FROM t GROUP BY few, many) AS q GROUP BY few"}) {
    queries.push_back(query);
    if (const auto at = query.find("''"); at != query.npos) queries.back().replace(at, 2, empty);
  }

  struct Layout {
    const char* name;
    Coding coding;
    PageLayout pages;
  };
  for (const auto& [name, coding, pages] : {Layout{"one dictionary", Coding::Dictionary, {}}, Layout{"a dictionary that ends early", Coding::EndsEarly, {.page_rows = 90}},
                                            Layout{"many row groups", Coding::Dictionary, {.group_rows = 450, .page_rows = 60}},
                                            Layout{"pages of version 2", Coding::EndsEarly, {.group_rows = 2500, .page_rows = 700, .version_2 = true}},
                                            Layout{"plain", Coding::Plain, {.page_rows = 1500}}}) {
    auto coded = columns;
    for (auto& each : coded)
      if (each.type.type == format::Type::BYTE_ARRAY) each.coding = coding;
    auto layout = pages;
    layout.arrow = schema;
    const auto file = MakeFile(coded, layout);
    for (const size_t threads : {1, 3}) {
      const auto runtime = MakeTestRuntime({.cpu_threads = threads, .io_threads = 1});
      Session over_file(runtime), over_memory(runtime);
      SetFile(over_file, "t", file);
      over_memory.RegisterTable("t", over_file.Sql("SELECT * FROM t").Collect());
      const auto what = std::string(kind.name) + ", " + name + ", " + std::to_string(threads) + " threads: ";
      Lines rows;
      for (size_t i = 0; i < kRows; ++i) {
        rows.emplace_back();
        for (size_t c = 0; c < 5; ++c) rows.back() += columns[c].values[i].value_or("null") + "|";
        rows.back() += std::to_string(x[i]);
      }
      Same(Run(over_memory, "SELECT few, many, byte, flag, late, x FROM t"), rows, what + "the rows");
      for (const auto& query : queries) {
        const auto order = [&](Lines lines) { return query.find("ORDER BY") == query.npos ? Sorted(std::move(lines)) : lines; };
        Same(order(Run(over_file, query)), order(Run(over_memory, query)), what + query);
      }
    }
  }
}
// --- Texts that are long where nothing says so. A stage takes fewer rows of them at a time. ---

constexpr size_t kLetters = 1024, kGroup = 4096;
std::string Long(size_t i) { return std::string(kLetters, static_cast<char>('a' + i % 26)); }
std::string Short(size_t i) { return "w" + std::to_string(i % 90); }

// Runs a query over i and s, whose rows have to be `expected(i)` for each i where that is not nothing, in this order. A third
// column of the result, if there is one, has to be s as it is. The file is read into the memory of the query, as one on a disk
// is.
using Expected = std::function<std::optional<std::string>(size_t)>;
void StreamOver(const PageColumn& texts, const PageLayout& layout, const std::string& sql, uint64_t limit, size_t threads, const Expected& expected) {
  const size_t rows = texts.values.size();
  std::vector<int64_t> ids;
  for (size_t i = 0; i < rows; ++i) ids.push_back(static_cast<int64_t>(i));
  const auto runtime = MakeTestRuntime({.cpu_threads = threads, .io_threads = 1});
  Session session(runtime);
  session.RegisterQuery("t", ScanParquet(session, {ParquetFile{.file = std::make_shared<Remote>(MakeFile({Integers("i", ids), texts}, layout))}}));
  std::fprintf(stderr, "  coding %d, %zu threads: %s\n", static_cast<int>(texts.coding), threads, sql.c_str());
  auto stream = session.Sql(sql).Stream({.memory_limit = limit});
  size_t next = 0;
  const auto skip = [&] { while (next < rows && !expected(next)) ++next; };
  while (auto batch = stream.Next()) {
    // A struct has the text in its first field.
    const auto& column = detail::Columns(*batch)[1];
    const auto& text = column.children ? column.children->columns[0] : column;
    CHECK(!column.children || column.offset == 0);
    const bool number = !column.children && !batch->schema().fields[1].type.has_byte_offsets();
    for (uint64_t r = 0; r < batch->num_rows(); ++r, ++next) {
      skip();
      int64_t i = 0, value = 0;
      std::memcpy(&i, detail::Columns(*batch)[0].values.data() + 8 * (detail::Columns(*batch)[0].offset + r), 8);
      if (number) std::memcpy(&value, column.values.data() + 8 * (column.offset + r), 8);
      const auto got = number ? std::to_string(value) : std::string(detail::StringAt(text, r).value_or("null"));
      const auto third = [&] { return detail::Columns(*batch).size() < 3 || detail::StringAt(detail::Columns(*batch)[2], r).value_or("null") == texts.values[next].value_or("null"); };
      if (next < rows && static_cast<size_t>(i) == next && got == *expected(next) && third()) continue;
      std::fprintf(stderr, "  row %lld is \"%.60s\", or its third column is wrong, and row %zu was expected\n", static_cast<long long>(i), got.c_str(), next);
      CHECK(false);
    }
  }
  skip();
  CHECK(next == rows);
}

// The page has 2 MiB of texts, all of them in 2,048 of its 32,768 rows. Nothing but the texts themselves tells where, also if
// the footer says how long they are together.
void LongTextsAtOneEndOfAPage(Coding coding, bool long_first) {
  constexpr size_t kRows = 32768;
  for (const bool nulls : {false, true}) {
    Values values;
    for (size_t i = 0; i < kRows; ++i)
      values.push_back(nulls && i % 5 == 2 ? std::nullopt : std::optional((long_first ? i : kRows - 1 - i) < 2048 ? Long(i) : Short(i)));
    for (const size_t threads : {1, 8})
      StreamOver(Texts("s", values, coding, nulls), {.version_2 = nulls != (threads > 1), .text_sizes = threads == 1}, "SELECT i, s || s AS x FROM t", 7 << 20, threads,
                 [&](size_t i) { return values[i] ? *values[i] + *values[i] : "null"; });
  }
}

// A dictionary is small, but a batch of its rows is not. All rows of a row group at once would need more than the limit,
// and so would one batch for each of the threads.
void LongEntries(size_t threads) {
  constexpr size_t kRows = 4 * kGroup;
  Values values;
  for (size_t i = 0; i < kRows; ++i) values.emplace_back(Long(i));
  const auto column = Texts("s", values, Coding::Dictionary);
  const auto number = [](size_t value) { return [value](size_t) { return std::optional(std::to_string(value)); }; };
  const std::tuple<std::string, std::string, Expected> stages[] = {
      {"s", "", [](size_t i) { return Long(i); }},
      {"concat(s, s)", "", [](size_t i) { return Long(i) + Long(i); }},
      {"length(concat(s, s, s, s))", "", number(4 * kLetters)},
      {"length(s)", "", number(kLetters)},
      {"concat(s, 'x')", " WHERE i % 4 <> 1", [](size_t i) { return i % 4 != 1 ? std::optional(Long(i) + "x") : std::nullopt; }},
      {"s", " WHERE i % 64 <> 1", [](size_t i) { return i % 64 != 1 ? std::optional(Long(i)) : std::nullopt; }},
      {"i", " WHERE length(concat(s, s, s)) > 5", [](size_t i) { return std::to_string(i); }},
      {"struct_pack(a := s, b := i)", "", [](size_t i) { return Long(i); }},
  };
  for (const auto& [value, condition, expected] : stages)
    for (const bool text_sizes : {false, true})
      StreamOver(column, {.group_rows = kGroup, .text_sizes = text_sizes}, "SELECT i, " + value + " AS x FROM t" + condition, 3 << 20, threads, expected);
}

// A page has 3.5 MiB of texts, and the last encoding is decoded as a whole. All of its rows would take 7 MiB more.
void LargePages(const Kind& kind) {
  Values values;
  for (size_t i = 0; i < 2 * kGroup; ++i) values.push_back(i % 7 == 3 ? std::nullopt : std::optional(Long(i)));
  for (const auto& [coding, limit] : {std::pair{Coding::Plain, 7}, {Coding::DeltaLength, 7}, {Coding::DeltaBytes, 11}}) {
    const auto column = OfKind(kind, Texts("s", values, coding, true));
    const std::vector columns{Integers("i", {}), column};
    StreamOver(column, {.group_rows = kGroup, .text_sizes = kind.type != Type::Utf8, .arrow = SchemaOf(columns, kind)}, "SELECT i, CASE WHEN i >= 0 THEN s END AS x, s FROM t",
               static_cast<uint64_t>(limit) << 20, 1, [&](size_t i) { return values[i].value_or("null"); });
  }
}

// --- Many columns. ---

// A query for the last two of 32,770 columns needs only their last page, which an index finds, also with little memory. The
// other pages of these columns are damaged.
void AWideFileWithAnIndex() {
  const auto file = [] {
    std::vector<int64_t> v, keep;
    for (int64_t i = 0; i < 32; ++i) v.push_back(100 + i), keep.push_back(i >= 24);
    const auto runtime = MakeTestRuntime({.cpu_threads = 2, .io_threads = 1});
    Session session(runtime);
    std::vector<Expr> columns;
    for (int i = 0; i < 32768; ++i) columns.push_back(LitNull(Type::Int32).Alias("unused" + std::to_string(i)));
    columns.push_back(Col("v"));
    columns.push_back(Col("keep").Equal(Lit(int64_t{1})).Alias("keep"));
    const auto folder = MakeTestDirectory("quixote-wide");
    WriteParquet(ScanParquet(session, {InMemory(MakeFile({Integers("v", v), Integers("keep", keep)}))}).Select(columns), (folder / "t.parquet").string(),
                 {.compression = ParquetCompression::Uncompressed, .page_rows = 8});
    auto bytes = *Load(folder / "t.parquet");
    std::filesystem::remove_all(folder);
    (void)WithFooter(bytes, [&](const format::FileMetaData& footer) {
      for (size_t c = 32768; c < 32770; ++c) {
        const auto& chunk = footer.row_groups.at(0).columns.at(c);
        CHECK(chunk.__isset.offset_index_offset && chunk.__isset.column_index_offset);
        std::memset(bytes.data() + chunk.meta_data.data_page_offset, 0, 12);
      }
    });
    return std::make_shared<const Bytes>(std::move(bytes));
  }();
  const auto runtime = MakeTestRuntime({.cpu_threads = 1, .io_threads = 1, .memory_limit = 128 << 20});
  Session session(runtime, 64 << 20);
  const auto kept = ScanParquet(session, {InMemory(file)}).Filter(Col("keep"));
  CHECK(Rows(kept.Select({CountRows()}).Collect()) == Lines{"8"});
  for (const std::optional<uint64_t> limit : {std::optional<uint64_t>(), std::optional<uint64_t>(96 << 10)})
    CHECK(Rows(kept.Select({CountRows(), Col("v").Sum()}).Collect({.memory_limit = limit})) == Lines{"8|1020"});
}
}  // namespace

int main() {
  for (const int precision : {1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 14, 15, 16, 18, 19, 21, 24, 28, 33, 38}) RUN(DecimalsFromByteArrays(precision));
  for (const size_t width : {1, 2, 3, 5, 8, 15, 16, 17, 36})
    for (const bool version_2 : {false, true}) RUN(EntriesOfOneWidth(width, version_2));
  for (const auto& kind : kKinds) RUN(GroupsOfTexts(kind));
  for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::DeltaLength, Coding::DeltaBytes})
    for (const bool long_first : {false, true}) RUN(LongTextsAtOneEndOfAPage(coding, long_first));
  for (const size_t threads : {1, 8}) RUN(LongEntries(threads));
  for (const auto& kind : kKinds) RUN(LargePages(kind));
  RUN(AWideFileWithAnIndex());
}
