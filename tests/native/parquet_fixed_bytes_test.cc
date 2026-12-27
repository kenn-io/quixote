// SPDX-License-Identifier: MIT
// Values of a fixed number of bytes: as bytes, and as a UUID, which a scan reads as text because SQL compares it with text. What
// a file says about their length can be wrong, in its schema or in its pages.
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

const Kind& KindOf(std::string_view name) { return *std::ranges::find(Kinds(), name, &Kind::name); }
PageColumn Column(const Kind& kind, const Values& values, bool nullable = true) {
  PageColumn out{kind.type, values};
  out.type.__set_name("x");
  out.type.__set_repetition_type(nullable ? format::FieldRepetitionType::OPTIONAL : format::FieldRepetitionType::REQUIRED);
  return out;
}
void SetFile(Session& session, const std::string& name, const File& file) { session.RegisterQuery(name, ScanParquet(session, {InMemory(file, name)})); }
Lines Ask(const Session& session, const std::string& sql) { return Rows(session.Sql(sql).Collect()); }
void Refused(const Session& session, const std::string& sql, ErrorCode code, const std::string& part) {
  const auto message = Fails(code, [&] { Ask(session, sql); });
  if (message.find(part) != message.npos) return;
  std::fprintf(stderr, "%s: \"%s\" and not \"%s\"\n", sql.c_str(), message.c_str(), part.c_str());
  CHECK(false);
}
// The same file with another type in the schema of its first column.
File WithType(const File& file, const std::function<void(format::SchemaElement&)>& change) {
  return WithFooter(*file, [&](format::FileMetaData& footer) { change(footer.schema[1]); });
}

void AUuidIsText() {
  const auto& uuid = KindOf("UUID");
  Values ids, names;
  for (int n = 1; n < 6; ++n) {
    std::string bytes;
    for (int i = 0; i < 16; ++i) bytes += static_cast<char>(n * 16 + i);
    ids.emplace_back(bytes);
  }
  const auto text = [&](size_t i) { return uuid.result(*ids[i]); };
  for (const size_t i : {1, 2, 3}) names.emplace_back(text(i));
  names.emplace_back("10111213-1415-1617-1819-1A1B1C1D1E1F");  // The first one in capital letters.
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  SetFile(session, "t", MakeFile({Column(uuid, ids), Integers("n", {0, 1, 2, 3, 4})}));
  SetFile(session, "names", MakeFile({Texts("x", names, Coding::Plain), Texts("name", {"b", "c", "d", "A"}, Coding::Plain)}));
  CHECK(text(0) == "10111213-1415-1617-1819-1a1b1c1d1e1f");
  CHECK(Ask(session, "SELECT n FROM t WHERE x = '" + text(2) + "'") == Lines{"2"} && Ask(session, "SELECT n FROM t WHERE x LIKE '10111213-1415-%'") == Lines{"0"});
  // The same IDs as text in another file, if they are written in the same way.
  CHECK(Ask(session, "SELECT name, n FROM t JOIN names USING (x) ORDER BY n") == (Lines{"b|1", "c|2", "d|3"}));
  CHECK(Ask(session, "SELECT name, n FROM t JOIN names ON t.x = lower(names.x) ORDER BY n") == (Lines{"A|0", "b|1", "c|2", "d|3"}));
  CHECK(Ask(session, "SELECT x, count(*) AS n FROM (SELECT x FROM t UNION ALL SELECT x FROM names) AS q GROUP BY x HAVING count(*) > 1 ORDER BY x") == (Lines{text(1) + "|2", text(2) + "|2", text(3) + "|2"}));
  // Bytes are an error, and not a comparison that finds nothing.
  for (const std::string& condition : {"x = " + Blob(*ids[2]), "x IN (" + Blob(*ids[2]) + ")", "x = from_hex('" + Hex(*ids[2]) + "')"}) Fails(ErrorCode::Type, [&] { Ask(session, "SELECT n FROM t WHERE " + condition); });
  Fails(ErrorCode::Type, [&] { Ask(session, "SELECT n FROM t JOIN (SELECT encode(x) AS x FROM t) AS u USING (x)"); });
}

// Bytes with and without a length of their own, in the files of one table.
void TwoWaysToStoreAColumn() {
  auto any = Texts("x", {"", "abc", std::nullopt, "xyz"}, Coding::Plain, true);
  any.type.__isset.converted_type = false;
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  session.RegisterQuery("t", ScanParquet(session, {InMemory(MakeFile({Column(KindOf("BLOB of 3"), {"abc", std::nullopt, "xyz"})})), InMemory(MakeFile({any}))}));
  CHECK(Ask(session, "SELECT x, count(*) AS n FROM t GROUP BY x ORDER BY x NULLS LAST") == (Lines{"|1", "abc|2", "xyz|2", "null|2"}));
}

void TypesThatNobodyReads() {
  for (const auto& [name, length] : {std::pair{"BLOB of 3", 0}, {"BLOB of 3", -1}, {"UUID", 0}, {"UUID", 15}, {"UUID", 17}, {"UUID", INT32_MAX}, {"BLOB of 16", 12}}) {
    const auto& kind = KindOf(name);
    const auto file = MakeFile({Column(kind, {std::string(static_cast<size_t>(kind.type.type_length), '\0')}), Integers("i", {1})});
    Session session(MakeTestRuntime({.cpu_threads = 1}));
    const auto changed = WithType(file, [&](format::SchemaElement& type) {
      type.__set_type_length(length);
      if (length == 12) type.__set_converted_type(format::ConvertedType::INTERVAL);
    });
    // Another column can be read all the same.
    CHECK(Rows(ScanParquet(session, {InMemory(changed)}, std::vector<std::string>{"i"}).Collect()) == Lines{"1"});
    const auto message = Fails(ErrorCode::NotImplemented, [&] { ScanParquet(session, {InMemory(changed)}, std::vector<std::string>{"x"}).Collect(); });
    CHECK(message.find("column 'x': the type FIXED_LEN_BYTE_ARRAY(" + std::to_string(length) + ")" + (length == 12 ? " with the annotation INTERVAL" : "")) != message.npos);
  }
}

// The schema has another length than the values. That is an error before anyone makes room for so many bytes.
void AnotherLengthThanTheValues() {
  const auto& kind = KindOf("BLOB of 3");
  for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::Split}) {
    for (const int length : {1, 2, 4, 1 << 20, INT32_MAX}) {
      const auto runtime = MakeTestRuntime({.cpu_threads = 2, .memory_limit = 8 << 20});
      Session session(runtime, 8 << 20);
      for (const bool values : {true, false}) {
        auto column = Column(kind, values ? Values{"abc", std::nullopt, "xyz"} : Values(3));
        column.coding = coding;
        SetFile(session, values ? "t" : "none", WithType(MakeFile({column}), [&](format::SchemaElement& type) { type.__set_type_length(length); }));
      }
      for (const std::string query : {"SELECT x FROM t", "SELECT count(DISTINCT x) AS n FROM t", "SELECT x FROM t WHERE x > X'61'"}) Refused(session, query, ErrorCode::Invalid, "do not fit its size");
      CHECK(Ask(session, "SELECT x FROM none") == Lines(3, "null"));
      const auto stats = runtime->stats();
      CHECK(stats.peak_working_bytes < 4 << 20 && stats.working_live_bytes == 0);
    }
  }
}

std::string TwoValues(const std::string& values, format::Encoding::type encoding) {
  PageParts page;
  page.count = page.rows = 2;
  page.definition = pages::Hybrid({1, 1}, 1);
  page.values = values;
  page.encoding = encoding;
  return DataPage(page);
}

void DamagedPages() {
  for (const auto* name : {"BLOB of 3", "UUID"}) {
    const auto& kind = KindOf(name);
    const auto size = static_cast<size_t>(kind.type.type_length);
    const auto runtime = MakeTestRuntime({.cpu_threads = 2, .memory_limit = 8 << 20});
    Session session(runtime, 8 << 20);
    const auto refused = [&](const std::string& bytes, const std::string& error) {
      SetFile(session, "t", OneColumn(Column(kind, {}).type, 2, bytes));
      Refused(session, "SELECT x FROM t", ErrorCode::Invalid, error);
    };
    // Entry 1 of the dictionary, two times.
    const std::string zeros(size, '\0'), ones(size, '\1'), entries = zeros + ones, data = TwoValues("\x01\x04\x01", format::Encoding::RLE_DICTIONARY);
    SetFile(session, "t", OneColumn(Column(kind, {}).type, 2, DictionaryPage(entries, 2) + data));
    CHECK(Ask(session, "SELECT x FROM t") == Lines(2, kind.result(ones)));
    for (const int32_t count : {-1, 0, 1, 3, 1 << 20, INT32_MAX}) refused(DictionaryPage(entries, count) + data, "");
    refused(DictionaryPage(entries.substr(1), 2) + data, "do not fit its size");
    for (const auto encoding : {format::Encoding::PLAIN, format::Encoding::BYTE_STREAM_SPLIT}) {
      SetFile(session, "t", OneColumn(Column(kind, {}).type, 2, TwoValues(zeros + zeros, encoding)));
      CHECK(Ask(session, "SELECT x FROM t") == Lines(2, kind.result(zeros)));
      for (const size_t bytes : {2 * size - 1, 2 * size + 1, 3 * size, size_t{0}}) refused(TwoValues(std::string(bytes, '\0'), encoding), "do not fit its size");
    }
    // The first of two is one byte too long, or the second one too short.
    for (const auto& values : {std::vector{zeros + "x", ones}, std::vector{zeros, ones.substr(1)}})
      refused(TwoValues(pages::Encode(values, Coding::DeltaBytes, Physical::BYTE_ARRAY), format::Encoding::DELTA_BYTE_ARRAY), "another length than its type");
    CHECK(runtime->stats().peak_working_bytes < 4 << 20);
  }
}
}  // namespace

int main() {
  RUN(AUuidIsText());
  RUN(TwoWaysToStoreAColumn());
  RUN(TypesThatNobodyReads());
  RUN(AnotherLengthThanTheValues());
  RUN(DamagedPages());
}
