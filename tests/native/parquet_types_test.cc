// SPDX-License-Identifier: MIT
// What the schema of a file says about the type of a column: old and new annotations, units of time that differ between a file and
// a constant, timestamps in INT96, and numbers of two bytes.
#include "parquet_field_ids.h"
#include "parquet_kinds.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using File = std::shared_ptr<const Bytes>;
using Lines = std::vector<std::string>;

Table Read(const File& file, const std::string& sql = "SELECT * FROM t", size_t threads = 2) {
  Session session(MakeTestRuntime({.cpu_threads = threads}));
  session.RegisterQuery("t", ScanParquet(session, {InMemory(file, "t.parquet")}));
  return session.Sql(sql).Collect({.max_contexts = threads});
}

// --- Annotations. ---

struct Annotation {
  std::optional<Converted::type> old;
  std::optional<TimeUnit> unit;
  bool utc;
  Physical::type stored;
  std::optional<Type> read;  // Nothing if the annotations do not agree with each other or with the way to store it.
};
void Annotations(bool of_day) {
  using enum TimeUnit;
  const auto old_ms = of_day ? Converted::TIME_MILLIS : Converted::TIMESTAMP_MILLIS, old_us = of_day ? Converted::TIME_MICROS : Converted::TIMESTAMP_MICROS;
  const auto ms = of_day ? Physical::INT32 : Physical::INT64;
  // A time of day is the same with and without UTC. A timestamp is not, and the old annotation says UTC.
  const auto type = [&](TimeUnit unit, bool utc) { return of_day ? Type::Time(unit) : Type::Timestamp(unit, utc ? "UTC" : ""); };
  std::vector<Annotation> all{{old_ms, {}, true, ms, type(Milli, true)}, {old_us, {}, true, Physical::INT64, type(Micro, true)}};
  for (const bool utc : {false, true}) {
    all.insert(all.end(), {{old_ms, Milli, utc, ms, type(Milli, utc)}, {old_us, Micro, utc, Physical::INT64, type(Micro, utc)}, {{}, Milli, utc, ms, type(Milli, utc)}, {{}, Micro, utc, Physical::INT64, type(Micro, utc)},
                           {{}, Nano, utc, Physical::INT64, type(Nano, utc)}, {old_us, Nano, utc, Physical::INT64, {}}, {old_ms, Micro, utc, Physical::INT64, {}}, {old_us, Milli, utc, ms, {}},
                           {{}, Micro, utc, Physical::INT32, {}}, {{}, Nano, utc, Physical::INT32, {}}, {{}, Milli, utc, of_day ? Physical::INT64 : Physical::INT32, {}}});
  }
  all.push_back({old_us, {}, true, Physical::INT32, {}});
  for (const auto& [old, unit, utc, stored, read] : all) {
    auto column = PageType("t", stored, true);
    if (old) column.__set_converted_type(*old);
    if (unit && of_day) column.logicalType.__set_TIME(Unit<format::TimeType>(*unit, utc));
    if (unit && !of_day) column.logicalType.__set_TIMESTAMP(Unit<format::TimestampType>(*unit, utc));
    column.__isset.logicalType = unit.has_value();
    const auto raw = [&](int64_t value) { return stored == Physical::INT32 ? Raw(static_cast<int32_t>(value)) : Raw(value); };
    const Values values{raw(5), std::nullopt, raw(86'399'999), raw(0)};
    const auto file = MakeFile({{column, values}});
    if (read) {
      const auto table = Read(file);
      CHECK(table.schema().fields[0].type == *read && CellsOf(table, 0) == values);
    } else {
      const auto message = Fails(ErrorCode::NotImplemented, [&] { Read(file); });
      CHECK(message.find("cannot read the Parquet column 't'") != message.npos && message.find(of_day ? "TIME" : "TIMESTAMP") != message.npos);
    }
  }
}

// The old or the new annotation is enough. JSON and ENUM are text, and BSON is bytes, which need not be UTF-8.
void TextsAndBytes() {
  struct Case {
    Converted::type old;
    void (*set)(format::LogicalType&);
    Type read;
  };
  const Case cases[] = {{Converted::JSON, [](format::LogicalType& type) { type.__set_JSON({}); }, Type::Utf8}, {Converted::ENUM, [](format::LogicalType& type) { type.__set_ENUM({}); }, Type::Utf8},
                        {Converted::BSON, [](format::LogicalType& type) { type.__set_BSON({}); }, Type::Binary()}};
  const auto column = [](std::optional<Converted::type> old, void (*set)(format::LogicalType&), Values values) {
    auto type = PageType("x", Physical::BYTE_ARRAY, true);
    if (old) type.__set_converted_type(*old);
    if (set) set(type.logicalType), type.__isset.logicalType = true;
    return MakeFile({{type, std::move(values)}});
  };
  const Values values{std::string("\x05\0\0\0\0", 5), std::nullopt, "{\"a\": 1}"}, bytes{"\xff\xfe"};
  for (const auto& [old, set, read] : cases)
    for (const int which : {1, 2, 3}) {
      const auto old_one = which & 1 ? std::optional(old) : std::nullopt;
      const auto new_one = which & 2 ? set : nullptr;
      const auto table = Read(column(old_one, new_one, values));
      CHECK(table.schema().fields[0].type == read && CellsOf(table, 0) == values);
      if (read == Type::Binary()) CHECK(CellsOf(Read(column(old_one, new_one, bytes)), 0) == bytes);
      else CHECK(Fails(ErrorCode::Invalid, [&] { Read(column(old_one, new_one, bytes)); }).find("\"x\" has a string that is not valid UTF-8") != std::string::npos);
    }
  CHECK(Rows(Read(column(Converted::JSON, nullptr, values), "SELECT x FROM t WHERE x LIKE '{%'")) == Lines{"{\"a\": 1}"});
  // They have to agree.
  CHECK(Fails(ErrorCode::NotImplemented, [&] { Read(column(Converted::BSON, cases[0].set, values)); }).find("column 'x': the type BYTE_ARRAY") != std::string::npos);
}

void FilesOfOneTableNeedTheSameUnit() {
  Session session(MakeTestRuntime({}));
  Random random(1);
  for (const auto& kinds : {std::pair{Time(TimeUnit::Milli), Time(TimeUnit::Micro)}, {Timestamp(TimeUnit::Milli), Timestamp(TimeUnit::Nano)}, {Timestamp(TimeUnit::Micro), Timestamp(TimeUnit::Micro, true)}}) {
    std::vector<ParquetFile> files;
    for (auto kind : {kinds.first, kinds.second}) {
      kind.type.__set_name("t");
      files.push_back(InMemory(MakeFile({{kind.type, {kind.any(random)}}})));
    }
    CHECK(Fails(ErrorCode::Invalid, [&] { ScanParquet(session, files).Collect(); }).find("cannot read the column 't' of these Parquet files together") != std::string::npos);
  }
}

// --- Constants with other digits than the column. They are compared as if both had all of them. ---

void ConstantsOfAnotherUnit(const Kind& kind, bool of_day) {
  const auto second = TicksOf(kind.read.unit());
  const int64_t one = 1'000'000'000 / second;  // Nanoseconds in a tick.
  struct Constant { std::string text; int64_t nanoseconds; };
  std::vector<Constant> constants;
  const auto add = [&](const char* type, int64_t seconds, int64_t nanoseconds, int digits) {
    const auto total = seconds * 1'000'000'000 + nanoseconds;
    auto text = of_day ? Clock(total, 1'000'000'000) : Moment(total, 1'000'000'000);
    text.resize(text.size() - (digits ? 9 - static_cast<size_t>(digits) : 10));
    constants.push_back({std::string(type) + " '" + text + "'", total});
  };
  const auto* micros = of_day ? "TIME" : "TIMESTAMP";
  const auto* nanos = of_day ? "TIME_NS" : "TIMESTAMP_NS";
  const int64_t shift = of_day ? 0 : -86400 * 3;  // Before 1970, too.
  for (const int64_t hours : {0, 6, 11, 18, 23}) {
    add(micros, shift + hours * 3600, 0, 0);
    add(micros, shift + hours * 3600 + 3599, 999'500'000, 4);
    add(micros, shift + hours * 3600, 1000, 6);
    add(nanos, shift + hours * 3600 + 3599, 999'999'999, 9);
  }
  std::vector<int64_t> ticks;
  for (const auto& constant : constants) {
    const auto at = constant.nanoseconds / one - (constant.nanoseconds % one < 0);
    for (const int64_t step : {-1, 0, 1})
      if (!of_day || (at + step >= 0 && at + step < 86400 * second)) ticks.push_back(at + step);
  }
  std::ranges::sort(ticks);
  ticks.erase(std::unique(ticks.begin(), ticks.end()), ticks.end());
  auto type = kind.type;
  type.__set_name("t");
  type.__set_repetition_type(format::FieldRepetitionType::OPTIONAL);
  Values values;
  for (const auto tick : ticks) values.push_back(type.type == Physical::INT32 ? Raw(static_cast<int32_t>(tick)) : Raw(tick));
  values.emplace_back();
  std::vector<int64_t> ids;
  for (size_t i = 0; i < values.size(); ++i) ids.push_back(static_cast<int64_t>(i));
  Session session(MakeTestRuntime({.cpu_threads = 1}));
  session.RegisterQuery("file", ScanParquet(session, {InMemory(MakeFile({{type, values, Coding::Plain, 0, true}, Integers("i", ids)}, {.group_rows = 3}))}));
  session.RegisterTable("memory", session.Sql("SELECT * FROM file").Collect());
  const auto check = [&](const std::string& condition, const auto& meets) {
    Lines expected;
    for (size_t i = 0; i < ticks.size(); ++i) if (meets(ticks[i] * one)) expected.push_back(std::to_string(i));
    for (const std::string from : {"file", "memory"}) {
      if (Rows(session.Sql("SELECT i FROM " + from + " WHERE " + condition).Collect()) == expected) continue;
      std::fprintf(stderr, "%s from a %s\n", condition.c_str(), from.c_str());
      CHECK(false);
    }
  };
  for (const auto& [text, c] : constants) {
    check("t = " + text, [&](int64_t v) { return v == c; }), check(text + " <> t", [&](int64_t v) { return v != c; });
    check("t < " + text, [&](int64_t v) { return v < c; }), check(text + " < t", [&](int64_t v) { return v > c; });
    check("t >= " + text, [&](int64_t v) { return v >= c; }), check(text + " >= t", [&](int64_t v) { return v <= c; });
    check("NOT (t < " + text + ")", [&](int64_t v) { return v >= c; });
  }
  std::string list;
  std::set<int64_t> chosen;
  for (size_t i = 0; i < constants.size(); i += 2) list += (i ? ", " : "") + constants[i].text, chosen.insert(constants[i].nanoseconds);
  check("t IN (" + list + ")", [&](int64_t v) { return chosen.count(v) > 0; }), check("t NOT IN (" + list + ")", [&](int64_t v) { return !chosen.count(v); });
  check("t IN (" + constants[1].text + ", NULL)", [&](int64_t v) { return v == constants[1].nanoseconds; }), check("t NOT IN (" + constants[1].text + ", NULL)", [](int64_t) { return false; });
  for (const auto& [a, b] : {std::pair{constants[3], constants[9]}, {constants[14], constants[5]}, {constants[7], constants[7]}}) {
    const auto within = [low = a.nanoseconds, high = b.nanoseconds](int64_t v) { return low <= v && v <= high; };
    check("t BETWEEN " + a.text + " AND " + b.text, within), check("t NOT BETWEEN " + a.text + " AND " + b.text, [&](int64_t v) { return !within(v); });
    check("t BETWEEN SYMMETRIC " + a.text + " AND " + b.text, [low = std::min(a.nanoseconds, b.nanoseconds), high = std::max(a.nanoseconds, b.nanoseconds)](int64_t v) { return low <= v && v <= high; });
  }
}

// --- INT96. ---

std::string Day(int64_t nanoseconds, int32_t day) { return Raw(nanoseconds) + Raw(day); }
constexpr int64_t kDay = 86'400'000'000'000;
constexpr int32_t k1970 = 2'440'588;
File Stamps(const Values& values, Coding coding = Coding::Plain) {
  std::vector<int64_t> ids;
  for (size_t i = 0; i < values.size(); ++i) ids.push_back(static_cast<int64_t>(i));
  return MakeFile({{PageType("t", Physical::INT96, true), values, coding}, Integers("i", ids)});
}
// Files use the first and the last year for no beginning and no end. Nanoseconds in 64 bits have neither.
void DaysFarAway() {
  Values values;
  Lines expected;
  for (const auto& [day, text] : {std::pair{1'721'426, "0001-01-01"}, {2'299'160, "1582-10-14"}, {2'299'161, "1582-10-15"},  // When the calendar changed. Here it did not.
                                  {2'333'836, "1677-09-21"}, {2'333'837, "1677-09-22"}, {2'547'339, "2262-04-11"}, {2'547'340, "2262-04-12"}, {5'373'484, "9999-12-31"}}) {
    values.emplace_back(Day(0, day)), values.emplace_back(Day(kDay - 1, day));
    expected.push_back(std::string(text) + " 00:00:00"), expected.push_back(std::string(text) + " 23:59:59.999999");
  }
  for (const auto coding : {Coding::Plain, Coding::Dictionary}) {
    CHECK(Rows(Read(Stamps(values, coding), "SELECT CAST(t AS VARCHAR) AS t FROM t ORDER BY i")) == expected);
    CHECK(Rows(Read(Stamps(values, coding), "SELECT count(*) AS n FROM t WHERE t >= TIMESTAMP '9999-12-31'")) == Lines{"2"});
  }
}
// Some old writers did not normalize the time of a day.
void TimesOutsideOfTheirDay() {
  Values values;
  Cells expected;
  for (const auto& [nanoseconds, day] : {std::pair{int64_t{-1}, 0}, {kDay, 0}, {kDay + 5000, 0}, {-3 * kDay, 3}, {INT64_MAX, 0}, {int64_t{-1001}, 0}, {INT64_MIN, 7}}) {
    values.emplace_back(Day(nanoseconds, k1970 + day));
    const auto total = detail::Int128{nanoseconds} + detail::Int128{day} * kDay;
    expected.emplace_back(Raw(static_cast<int64_t>(total / 1000 - (total % 1000 < 0))));  // Further digits are cut off, also before 1970.
  }
  CHECK(CellsOf(Read(Stamps(values)), 0) == expected);
}
void DaysThatDoNotFit() {
  const auto of = [](detail::Int128 nanoseconds) {
    const auto day = nanoseconds / kDay - (nanoseconds % kDay < 0);
    return Day(static_cast<int64_t>(nanoseconds - day * kDay), static_cast<int32_t>(day + k1970));
  };
  const auto low = detail::Int128{INT64_MIN} * 1000, high = detail::Int128{INT64_MAX} * 1000 + 999;
  CHECK(CellsOf(Read(Stamps({of(low), of(high)})), 0) == (Cells{Raw(INT64_MIN), Raw(INT64_MAX)}));
  for (const auto coding : {Coding::Plain, Coding::Dictionary})
    for (const auto& bad : {of(low - 1), of(high + 1), Day(0, INT32_MAX), Day(0, INT32_MIN)}) {
      const auto file = Stamps({of(0), std::nullopt, bad}, coding);
      const auto message = Fails(ErrorCode::Invalid, [&] { Read(file, "SELECT max(t) AS t FROM t"); });
      CHECK(message.find("\"t\" has an INT96 timestamp outside of the range of its type timestamp(us), in file \"t.parquet\"") != message.npos);
      // Nobody reads the column here.
      CHECK(Rows(Read(file, "SELECT max(i) AS i FROM t")) == Lines{"2"});
    }
}
void DamagedStamps() {
  const auto type = PageType("t", Physical::INT96);
  for (const auto& [encoding, values, error] : {std::tuple{format::Encoding::PLAIN, (Day(5, k1970) + Day(6, k1970)).substr(1), "truncated Parquet PLAIN values"},
                                                {format::Encoding::DELTA_BINARY_PACKED, pages::Deltas({5, 6}), "delta encoding requires integer storage"}}) {
    PageParts page;
    page.count = page.rows = 2, page.values = values, page.encoding = encoding;
    CHECK(Fails(ErrorCode::Invalid, [&] { Read(OneColumn(type, 2, DataPage(page))); }).find(error) != std::string::npos);
  }
}

// --- Numbers of two bytes, and columns that only have NULL. ---

void EveryHalfFloat() {
  const auto kind = HalfFloat();
  Values values;
  Cells expected;
  for (uint32_t i = 0; i < 65536; ++i) {
    values.push_back(Raw(static_cast<uint16_t>(i * 40503)));  // So that far ones are side by side.
    expected.push_back(kind.result(*values.back()));
  }
  auto type = kind.type;
  for (const auto coding : {Coding::Plain, Coding::Split, Coding::Dictionary}) {
    const auto table = Read(MakeFile({{type, values, coding}}, {.group_rows = 20000, .page_rows = 3000}));
    CHECK(table.schema().fields[0].type == Type::Float32 && CellsOf(table, 0) == expected);
  }
}
void AColumnOfNulls() {
  auto type = PageType("n", Physical::INT32, true);
  type.logicalType.__set_UNKNOWN({});
  type.__isset.logicalType = true;
  std::vector<int64_t> ids;
  for (int i = 0; i < 5000; ++i) ids.push_back(i);
  const auto file = MakeFile({{type, Values(5000)}, Integers("i", ids)}, {.group_rows = 1500});
  CHECK(Read(file).schema().fields[0].type == Type::Int32);  // As an untyped NULL in SQL.
  CHECK(Rows(Read(file, "SELECT count(*) AS c, count(n) AS n, CAST(max(n) AS BIGINT) AS m, CAST(sum(coalesce(n, 2)) AS BIGINT) AS s FROM t WHERE n IS NULL AND i >= 1000")) == Lines{"4000|0|null|8000"});
  CHECK(Rows(Read(file, "SELECT count(*) AS c FROM t WHERE n = 1 OR n IS NOT NULL")) == Lines{"0"});
}
}  // namespace

int main() {
  for (const bool of_day : {true, false}) RUN(Annotations(of_day));
  RUN(TextsAndBytes());
  RUN(FilesOfOneTableNeedTheSameUnit());
  for (const auto unit : {TimeUnit::Milli, TimeUnit::Micro, TimeUnit::Nano}) {
    RUN(ConstantsOfAnotherUnit(Time(unit), true));
    RUN(ConstantsOfAnotherUnit(Timestamp(unit), false));
  }
  RUN(DaysFarAway());
  RUN(TimesOutsideOfTheirDay());
  RUN(DaysThatDoNotFit());
  RUN(DamagedStamps());
  RUN(EveryHalfFloat());
  RUN(AColumnOfNulls());
}
