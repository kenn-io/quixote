// SPDX-License-Identifier: MIT
// Every type in every encoding that its values can have, in pages of both versions and with each compression. The files are built
// here from random values, so what a query has to answer is known without a reader or a writer.
#include <filesystem>
#include <functional>

#include "parquet_answers.h"
#include "parquet_field_ids.h"
#include "parquet_kinds.h"
#include "run_test.h"

using namespace quixote;
using namespace quixote::test;

namespace {
const char* Name(Coding coding) {
  return std::array{"plain", "dictionary", "a dictionary that ends early", "delta length", "delta bytes", "deltas", "wide deltas", "split", "runs"}[static_cast<size_t>(coding)];
}

// A group has several pages of most columns, and more than 256 different values of some, so that the number of an entry needs nine bits.
constexpr size_t kRows = 1105, kGroup = 260;

using Keep = std::function<bool(size_t)>;
void CheckCells(const Cells& got, const Cells& all, const Keep& keep, const std::string& what) {
  size_t next = 0;
  for (size_t i = 0; i < kRows; ++i) {
    if (!keep(i)) continue;
    if (next < got.size() && got[next] == all[i]) { ++next; continue; }
    std::fprintf(stderr, "%s: row %zu is %s and not %s\n", what.c_str(), i, next == got.size() ? "missing" : got[next] ? Hex(*got[next]).c_str() : "null", all[i] ? Hex(*all[i]).c_str() : "null");
    CHECK(false);
  }
  CHECK(next == got.size());
}
// All columns, of the rows that a condition on the first one picks.
void CheckRows(Session& session, const KindRows& rows, const std::string& what, size_t threads) {
  const std::pair<std::string, Keep> picks[] = {{"true", [](size_t) { return true; }}, {"id % 97 = 5", [](size_t i) { return i % 97 == 5; }},
                                                {"id % 3 <> 1", [](size_t i) { return i % 3 != 1; }}, {"false", [](size_t) { return false; }}, {"id >= 410 AND id < 840", [](size_t i) { return i >= 410 && i < 840; }},
                                                {"id IN (0, 259, 260, 583, 584, 779, 1104)", [](size_t i) { return i == 0 || i == 259 || i == 260 || i == 583 || i == 584 || i == 779 || i == 1104; }}};
  for (const auto& [condition, keep] : std::span(picks).first(threads == 1 ? 2 : std::size(picks))) {
    const auto table = session.Sql("SELECT * FROM t WHERE " + condition).Collect({.max_contexts = threads});
    for (size_t c = 0; c < rows.cells.size(); ++c) {
      const auto& field = table.schema().fields[c];
      if (c) CHECK(field.type == rows.kinds[c - 1]->read);
      CHECK(field.nullable == (rows.columns[c].type.repetition_type == format::FieldRepetitionType::OPTIONAL));
      CheckCells(CellsOf(table, c), rows.cells[c], keep, what + ", " + field.name + " WHERE " + condition);
    }
  }
}

// Conditions on a column itself, its groups and its ends.
void CheckConditions(Session& session, const KindRows& rows, const std::string& what, Random& random) {
  for (size_t c = 1; c < rows.columns.size(); ++c) {
    const auto& kind = *rows.kinds[c - 1];
    const auto& values = rows.columns[c].values;
    const auto name = "\"" + kind.name + "\"";
    std::string some, other;
    for (auto* pick : {&some, &other})
      while (true)
        if (const auto& value = values[kGroup + random() % (kRows - kGroup)]) { *pick = *value; break; }
    if (Less(kind, other, some)) std::swap(some, other);
    // A comparison with an empty text looks only at the lengths.
    if (kind.type.type == Physical::BYTE_ARRAY && rows.columns[c].type.repetition_type == format::FieldRepetitionType::REQUIRED) some = "";
    const auto same = [&](const std::string& a, const std::string& b) { return a == b || (!Less(kind, a, b) && !Less(kind, b, a)); };
    const auto a = kind.literal(some), b = kind.literal(other);
    const std::pair<std::string, Keep> picks[] = {
        {name + " = " + a, [&](size_t i) { return values[i] && same(*values[i], some); }}, {name + " <> " + a, [&](size_t i) { return values[i] && !same(*values[i], some); }},
        {name + " > " + a, [&](size_t i) { return values[i] && Less(kind, some, *values[i]); }}, {name + " <= " + b, [&](size_t i) { return values[i] && !Less(kind, other, *values[i]); }},
        {name + " IN (" + a + ", " + b + ")", [&](size_t i) { return values[i] && (same(*values[i], some) || same(*values[i], other)); }},
        {name + " IS NULL", [&](size_t i) { return !values[i]; }}, {name + " IS NOT NULL AND id % 5 = 2", [&](size_t i) { return values[i] && i % 5 == 2; }}};
    for (const auto& [condition, keep] : picks) {
      CheckCells(CellsOf(session.Sql("SELECT id FROM t WHERE " + condition).Collect(), 0), rows.cells[0], keep, what + ": " + condition);
    }
    // Groups, which a scan can form from the entries of a dictionary. Two zeros or two NaN have different bytes, so numbers with a point are left out.
    if (kind.read.is_floating()) continue;
    std::map<std::optional<std::string>, int64_t> groups;
    for (const auto& cell : rows.cells[c]) ++groups[cell];
    const auto grouped = session.Sql("SELECT " + name + ", count(*) AS n FROM t GROUP BY " + name).Collect();
    const auto keys = CellsOf(grouped, 0), counts = CellsOf(grouped, 1);
    CHECK(keys.size() == groups.size());
    for (size_t i = 0; i < keys.size(); ++i) CHECK(groups.at(keys[i]) == Number(*counts[i]));
    if (kind.read == Type::Boolean) continue;
    const auto less = [&](const auto& x, const auto& y) { return x && (!y || Less(kind, *x, *y)); };  // NULL is no end.
    const auto low = std::ranges::min_element(values, less), high = std::ranges::max_element(values, [&](const auto& x, const auto& y) { return y && (!x || Less(kind, *x, *y)); });
    const auto ends = session.Sql("SELECT min(" + name + ") AS a, max(" + name + ") AS b, count(DISTINCT " + name + ") AS n FROM t").Collect();
    CHECK((Cells{CellsOf(ends, 0)[0], CellsOf(ends, 1)[0], CellsOf(ends, 2)[0]} == Cells{kind.result(**low), kind.result(**high), Raw(static_cast<int64_t>(groups.size() - groups.count(std::nullopt)))}));
  }
}

void EveryType(Coding coding, bool version_2) {
  std::fprintf(stderr, "  %s, version %d\n", Name(coding), 1 + version_2);
  Random random(static_cast<uint64_t>(coding) * 2 + version_2);
  for (const bool nulls : {false, true}) {
    auto rows = AnyRows(kRows, kGroup, nulls, random(), [&](const Kind& kind) { return CodingFor(kind.type, coding) == coding; });
    for (auto& column : std::span(rows.columns).subspan(1)) column.coding = coding;
    const bool runs = nulls != version_2;
    Session session(MakeTestRuntime({.cpu_threads = 3, .io_threads = 2}));
    session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile(rows.columns, {.group_rows = kGroup, .version_2 = version_2, .runs = runs}))}));
    const auto what = std::string(Name(coding)) + (version_2 ? ", version 2" : ", version 1") + (nulls ? ", nulls" : "") + (runs ? ", runs" : "");
    CheckRows(session, rows, what, 3);
    CheckConditions(session, rows, what, random);
  }
}

constexpr std::array kCodings{Coding::Plain, Coding::Dictionary, Coding::EndsEarly, Coding::DeltaLength, Coding::DeltaBytes, Coding::Deltas, Coding::WideDeltas, Coding::Split, Coding::Runs};

// The compression does not change what a page holds, so the rows are enough here, and they are the same for all. Each column of a file
// has another one of the encodings that its type can have. The file is read into the memory of the query.
void EveryCompression(Codec codec, const char* name, std::span<KindRows, 2> without_and_with_nulls) {
  std::fprintf(stderr, "  %s\n", name);
  for (const bool version_2 : {false, true}) {
    auto& rows = without_and_with_nulls[version_2];
    for (size_t turn = 0; turn < 3; ++turn) {
      for (size_t c = 1; c < rows.columns.size(); ++c) {
        std::vector<Coding> possible;
        std::ranges::copy_if(kCodings, std::back_inserter(possible), [&](Coding coding) { return CodingFor(rows.columns[c].type, coding) == coding; });
        rows.columns[c].coding = possible[(c + turn) % possible.size()];
      }
      Session session(MakeTestRuntime({.cpu_threads = 1, .io_threads = 1}));
      const auto file = MakeFile(rows.columns, {.group_rows = kGroup, .version_2 = version_2, .codec = codec, .runs = true});
      session.RegisterQuery("t", ScanParquet(session, {ParquetFile{.file = std::make_shared<Remote>(file)}}));
      CheckRows(session, rows, std::string(name) + (version_2 ? ", version 2, turn " : ", version 1, turn ") + std::to_string(turn), 1);
    }
  }
}

// The reader moves values to their rows in blocks of 64: without a NULL, with nothing else, and with some. So a page is longer here
// than several blocks, and it ends inside of one.
void NullsHereAndThere() {
  Random random(7);
  const std::pair<const char*, Keep> places[] = {{"few", [&](size_t) { return random() % 100 == 0; }}, {"half", [&](size_t) { return random() % 2 == 0; }},
                                                 {"most", [&](size_t) { return random() % 50 != 0; }}, {"in long stretches", [](size_t i) { return i / 130 % 2 == 1; }}};
  for (const auto& [name, is_null] : places) {
    for (size_t turn = 0; turn < 3; ++turn) {
      auto rows = AnyRows(kRows, kRows, false, random());
      for (size_t c = 1; c < rows.columns.size(); ++c) {
        auto& column = rows.columns[c];
        column.type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
        column.page_rows = 0;
        std::vector<Coding> possible;
        std::ranges::copy_if(kCodings, std::back_inserter(possible), [&](Coding coding) { return CodingFor(column.type, coding) == coding; });
        column.coding = possible[(c + turn) % possible.size()];
        for (size_t i = 0; i < kRows; ++i)
          if (is_null(i)) column.values[i] = rows.cells[c][i] = std::nullopt;
      }
      Session session(MakeTestRuntime({.cpu_threads = 3, .io_threads = 2}));
      session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile(rows.columns, {.version_2 = turn == 1, .runs = turn == 2}))}));
      CheckRows(session, rows, std::string("NULL: ") + name + ", turn " + std::to_string(turn), 3);
    }
  }
}

// Only a query that reads the column fails, and it says which compression it is.
void UnknownCompressions() {
  for (const auto& [codec, name] : {std::pair{3, "LZO"}, {5, "LZ4"}, {42, "42"}}) {
    const auto file = WithFooter(*MakeFile({Integers("x", {1, 2}), Integers("y", {3, 4})}), [codec = codec](format::FileMetaData& footer) {
      footer.row_groups[0].columns[1].meta_data.__set_codec(static_cast<Codec>(codec));
    });
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    session.RegisterQuery("t", ScanParquet(session, {InMemory(file)}));
    CHECK(Rows(session.Sql("SELECT x FROM t").Collect()) == (Lines{"1", "2"}));
    CHECK(Fails(ErrorCode::NotImplemented, [&] { session.Sql("SELECT * FROM t").Collect(); }) == std::string("unsupported Parquet compression codec ") + name);
  }
}

// Runs that end before, on and after each whole block of a kernel, inside a batch and across several. A run that covers a whole
// batch is a constant and no list of entries.
void RunsOfEveryLength() {
  std::vector<size_t> lengths;
  for (size_t n = 1; n < 72; ++n) lengths.push_back(n);
  lengths.insert(lengths.end(), {1023, 1024, 1025, 3000});
  Random random(5);
  std::vector<PageColumn> all;
  std::vector<Cells> cells;
  for (const auto& kind : Kinds()) {
    std::vector<std::string> pool;
    for (int i = 0; i < 9; ++i) pool.push_back(kind.any(random));
    auto& column = all.emplace_back(PageColumn{kind.type, {}, CodingFor(kind.type, Coding::Dictionary)});
    auto& expected = cells.emplace_back();
    for (const auto length : lengths)
      for (size_t i = 0; i < length; ++i) column.values.emplace_back(pool[length % pool.size()]), expected.push_back(kind.result(*column.values.back()));
  }
  const auto check = [&](const std::vector<PageColumn>& columns, const auto& want) {
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    const auto table = ScanParquet(session, {InMemory(MakeFile(columns, {.runs = true}))}).Collect();
    for (size_t c = 0; c < columns.size(); ++c) CHECK(CellsOf(table, c) == want(c));
  };
  check(all, [&](size_t c) { return cells[c]; });
  std::vector<size_t> whole{1023, 1031, 2049};
  for (size_t rows = 8; rows < 42; ++rows) whole.push_back(rows);
  for (const auto rows : whole) {
    std::vector<PageColumn> same;
    for (const auto& column : all) same.push_back({column.type, Values(rows, column.values[0]), column.coding});
    check(same, [&](size_t c) { return Cells(rows, cells[c][0]); });
  }
}

// Our writer has to keep every value as well. It chooses the encodings itself.
void OurWriter() {
  const auto folder = MakeTestDirectory("quixote-encodings");
  for (const bool nulls : {false, true}) {
    const auto rows = AnyRows(kRows, kGroup, nulls, 11);
    const auto file = MakeFile(rows.columns, {.group_rows = kGroup});
    for (const auto codec : {ParquetCompression::Uncompressed, ParquetCompression::Snappy, ParquetCompression::Gzip, ParquetCompression::Lz4Raw, ParquetCompression::Zstd}) {
      Session session(MakeTestRuntime({.cpu_threads = 1}));
      const auto path = (folder / (std::to_string(static_cast<int>(codec)) + (nulls ? "n" : "") + ".parquet")).string();
      WriteParquet(ScanParquet(session, {InMemory(file)}), path, {.compression = codec, .row_group_rows = kGroup, .page_rows = 90});
      RegisterParquet(session, "t", path);
      CheckRows(session, rows, "our writer", 1);
    }
  }
  std::filesystem::remove_all(folder);
}

// Decimals whose numbers are smaller than their type go through the scan and the writer in fewer bytes. From row 1500 on they need
// all of them, so a dictionary of small numbers is behind PLAIN pages of large ones. Our writer makes long pages of all rows, and pages of
// one or three rows of those around the first large number, in groups with small ones, with both and with large ones.
void SmallNumbersOfWideDecimals() {
  for (const bool nulls : {false, true}) {
    for (const bool short_pages : {false, true}) {
      // The numbers of j are all equally far apart.
      const auto rows = Make(std::string("SELECT i, CASE WHEN ") + (nulls ? "i % 5 = 2 THEN NULL WHEN " : "") + "i < 1500 THEN CAST(i % 7 - 3 AS DECIMAL(15, 2)) ELSE CAST(i * 3000000000 - 1 AS DECIMAL(15, 2)) END AS a, CASE WHEN " +
                             (nulls ? "i % 3 = 1 THEN NULL WHEN " : "") + "i < 1500 THEN CAST(i % 11 - 5 AS DECIMAL(9, 2)) ELSE CAST(i * 3000 AS DECIMAL(9, 2)) END AS b, CASE WHEN " + (nulls ? "i % 4 = 3 THEN NULL WHEN " : "") +
                             "i < 1500 THEN CAST(i % 13 - 6 AS DECIMAL(30, 2)) ELSE CAST(CAST(i AS DECIMAL(4, 0)) * 1000000000000000000 AS DECIMAL(30, 2)) END AS c, i * 7 AS j FROM range(" + (short_pages ? "1250, 1650" : "2000") + ") AS q(i) ORDER BY i");
      const Answers answers(rows, {"SELECT * FROM {}", "SELECT i, a, b, c, j FROM {} WHERE a < 2 ORDER BY i", "SELECT a, b, c, j FROM {} WHERE i % 97 = 5 OR i = 1499 ORDER BY i", "SELECT a, b, c, j FROM {} WHERE i IN (1234, 1333, 1610, 1845, 1999) ORDER BY i", "SELECT sum(a) AS a, sum(b) AS b, sum(c) AS c, max(a) AS d, min(b) AS e FROM {}"});
      for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::EndsEarly, Coding::Deltas, Coding::Split})
        for (const bool integers : {false, true}) {
          auto columns = PagesOf(rows, {.coding = coding, .decimals_as_integers = integers, .required = nulls ? Lines{"i"} : Lines{"i", "a", "b", "c", "j"}});
          // The rows of a condition on i are picked from the middle of long pages of the others.
          columns[0].page_rows = 100;
          const auto file = MakeFile(columns, {.group_rows = short_pages ? 350u : 1700u, .page_rows = integers ? 1700u : 130u});
          answers.Check(Name(coding), {file}, 2);
          // Our writer takes the columns as the scan gives them.
          Session session(MakeTestRuntime({.cpu_threads = 1}));
          session.RegisterQuery("t", ScanParquet(session, {InMemory(file)}));
          const auto folder = MakeTestDirectory("quixote-decimals");
          WriteParquet(session.Sql("SELECT * FROM t"), (folder / "t.parquet").string(), {.row_group_rows = short_pages ? 100u : 2000u, .page_rows = !short_pages ? 100u : coding == Coding::Plain ? 1u : 3u});
          answers.Check("our writer", {Load(folder / "t.parquet")}, 1);
          std::filesystem::remove_all(folder);
        }
    }
  }
}

// Without rows, or with nothing but NULL, there is nothing to decode.
void NoValues() {
  for (const size_t count : {0, 1, 100}) {
    for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::Deltas, Coding::DeltaBytes, Coding::Split}) {
      std::vector<PageColumn> columns;
      for (const auto& kind : Kinds()) {
        columns.push_back({kind.type, Values(count), CodingFor(kind.type, coding)});
        columns.back().type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
      }
      Session session(MakeTestRuntime({.cpu_threads = 1}));
      session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile(columns, {.group_rows = 60, .page_rows = 25, .version_2 = true, .codec = Codec::ZSTD}))}));
      const auto table = session.Sql("SELECT * FROM t").Collect();
      for (size_t c = 0; c < columns.size(); ++c) {
        CHECK(table.schema().fields[c].type == Kinds()[c].read);
        CHECK(CellsOf(table, c) == Cells(count));
      }
      CHECK(Rows(session.Sql("SELECT count(\"DATE\") AS a, count(*) AS b, sum(\"BIGINT\") AS c FROM t").Collect()) == std::vector<std::string>{"0|" + std::to_string(count) + "|null"});
    }
  }
}
}  // namespace

int main() {
  for (const auto coding : kCodings)
    for (const bool version_2 : {false, true}) RUN(EveryType(coding, version_2));
  std::array without_and_with_nulls{AnyRows(kRows, kGroup, false, 1), AnyRows(kRows, kGroup, true, 2)};
  for (const auto& [codec, name] : {std::pair{Codec::SNAPPY, "snappy"}, {Codec::GZIP, "gzip"}, {Codec::LZ4_RAW, "lz4"}, {Codec::ZSTD, "zstd"}, {Codec::BROTLI, "brotli"}}) RUN(EveryCompression(codec, name, without_and_with_nulls));
  RUN(NullsHereAndThere());
  RUN(UnknownCompressions());
  RUN(RunsOfEveryLength());
  RUN(OurWriter());
  RUN(SmallNumbersOfWideDecimals());
  RUN(NoValues());
}
