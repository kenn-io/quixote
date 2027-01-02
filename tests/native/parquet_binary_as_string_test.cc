// SPDX-License-Identifier: MIT
// Texts in files that do not say so, as old writers left them. A scan reads them as bytes, or as text if it is asked to.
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

Lines Ask(const Session& session, const std::string& sql) { return Rows(session.Sql(sql).Collect()); }
bool Has(const std::string& text, std::string_view part) {
  if (text.find(part) != text.npos) return true;
  std::fprintf(stderr, "\"%s\" does not have \"%.*s\"\n", text.c_str(), static_cast<int>(part.size()), part.data());
  return false;
}
// A column of texts, with the annotation that says so or without it.
PageColumn Column(std::string name, Values values, bool annotated, Coding coding = Coding::Plain) {
  auto out = Texts(std::move(name), std::move(values), coding, true);
  out.type.__isset.converted_type = annotated;
  out.statistics = true;
  return out;
}
std::vector<Type> TypesOf(const Query& query) {
  std::vector<Type> types;
  for (const auto& field : query.schema().fields) types.push_back(field.type);
  return types;
}

// The files of a session that knows read_parquet.
struct Files : Directory {
  Session session{MakeTestRuntime({.cpu_threads = 2})};
  Files() { EnableParquetSql(session); }
  std::string Path(const std::string& name) const { return (dir / name).generic_string(); }
  std::string Put(const std::string& name, const File& file) const {
    Save(dir / name, *file);
    return Path(name);
  }
};

// Whatever the encoding, a query answers as if the file had the annotation.
void LikeTextsWithAnAnnotation() {
  Random random(7);
  Values values;
  const std::vector<std::string> words{"", "a", "Zürich", "a common start, then more", "😀", "b", "a common start"};
  for (int i = 0; i < 400; ++i) values.push_back(random() % 9 ? std::optional(words[random() % words.size()]) : std::nullopt);
  std::vector<int64_t> numbers(values.size());
  for (size_t i = 0; i < numbers.size(); ++i) numbers[i] = static_cast<int64_t>(i);
  for (const auto coding : {Coding::Plain, Coding::Dictionary, Coding::EndsEarly, Coding::DeltaLength, Coding::DeltaBytes}) {
    const auto file = [&](bool annotated) {
      return MakeFile({Column("x", values, annotated, coding), Integers("n", numbers)}, {.group_rows = 90, .page_rows = 20, .index = true});
    };
    Session session(MakeTestRuntime({.cpu_threads = 2}));
    session.RegisterQuery("texts", ScanParquet(session, {InMemory(file(true))}));
    session.RegisterQuery("bytes", ScanParquet(session, {InMemory(file(false))}, ParquetScanOptions{.binary_as_string = true}));
    CHECK(session.Sql("SELECT x FROM bytes").schema().fields[0].type == Type::Utf8);
    for (const std::string query : {"SELECT n, x FROM @ ORDER BY n", "SELECT x, count(*) AS n FROM @ GROUP BY x ORDER BY x", "SELECT count(*) AS n FROM @ WHERE x LIKE '%start%'",
                                    "SELECT n FROM @ WHERE x = 'Zürich' ORDER BY n", "SELECT n, length(x) AS l FROM @ WHERE x > 'a' ORDER BY n", "SELECT min(x) AS a, max(x) AS b, count(DISTINCT x) AS c FROM @",
                                    "SELECT x FROM @ ORDER BY x DESC NULLS LAST LIMIT 30", "SELECT n FROM @ WHERE x > 'zzz😀' ORDER BY n", "SELECT upper(x) AS u, n FROM @ WHERE x IS NOT NULL ORDER BY n"}) {
      const auto of = [&](const std::string& table) { return Ask(session, std::string(query).replace(query.find('@'), 1, table)); };
      CHECK(of("bytes") == of("texts"));
    }
  }
}

void WhatTheOptionChanges() {
  Files files;
  auto& session = files.session;
  const auto path = files.Path("t.parquet");
  // Our writer has an annotation for texts and none for bytes, also inside of other types.
  WriteParquet(session.Sql("SELECT 'text' AS s, encode('bytes') AS b, [encode('x'), NULL] AS l, {'p': encode('y')} AS r, 1 AS n"), path);
  const auto from = [&](const std::string& options) { return "FROM read_parquet('" + path + "'" + options + ")"; };
  const auto plain = TypesOf(session.Sql("SELECT s, b, l, r, n " + from("")));
  CHECK(plain[0] == Type::Utf8 && plain[1] == Type::Binary());
  for (const std::string yes : {", binary_as_string => true", ", binary_as_string := TRUE", ", binary_as_string = True", ", BINARY_AS_STRING=true"}) {
    const auto query = session.Sql("SELECT s, b, l[1] AS l1, l[2] AS l2, r.p AS p " + from(yes));
    CHECK(TypesOf(query) == std::vector<Type>(5, Type::Utf8));
    CHECK(Rows(query.Collect()) == Lines{"text|bytes|x|null|y"});
  }
  CHECK(TypesOf(session.Sql("SELECT s, b, l, r, n " + from(", binary_as_string => false"))) == plain);

  for (const auto& [options, error] : std::map<std::string, std::string>{
           {", binary_as_text => true", "read_parquet has no option 'binary_as_text', only: binary_as_string, filename, hive_partitioning, union_by_name"},
           {", binary_as_string => true, binary_as_string => true", "read_parquet gets 'binary_as_string' twice"},
           {", binary_as_string => 1", "binary_as_string is TRUE or FALSE"},
           {", binary_as_string => NULL", "binary_as_string is TRUE or FALSE"},
           {", binary_as_string => $1", "binary_as_string is TRUE or FALSE"},
           {", true", "requires 1 path"}})
    CHECK(Has(Fails(ErrorCode::Invalid, [&] { session.Sql("SELECT * " + from(options)); }), error));

  // A view keeps the option, and one statement can read a file in both ways. A table of the file has its own type.
  session.Execute("CREATE VIEW v AS SELECT b " + from(", binary_as_string = true"));
  RegisterParquet(session, "t", path);
  CHECK(Ask(session, "SELECT v.b AS a, octet_length(t.b) AS n, other.b AS c FROM v JOIN t ON v.b = decode(t.b) JOIN read_parquet('" + path +
                         "', binary_as_string = true) AS other ON v.b = other.b") == Lines{"bytes|5|bytes"});
  CHECK(session.Sql("SELECT b FROM t").schema().fields[0].type == Type::Binary());
}

// Bytes that are no text are an error for who reads them, as in any column of texts.
void BytesThatAreNoText() {
  Files files;
  auto& session = files.session;
  for (const auto coding : {Coding::Plain, Coding::Dictionary}) {
    const auto path = files.Put("bad.parquet", MakeFile({Column("x", {"good", "\xff\xfe"}, false, coding), Integers("n", {1, 2})}));
    const auto from = " FROM read_parquet('" + path + "', binary_as_string = true)";
    CHECK(Has(Fails(ErrorCode::Invalid, [&] { Ask(session, "SELECT x" + from); }), "not valid UTF-8"));
    CHECK(Ask(session, "SELECT n" + from) == (Lines{"1", "2"}));
    CHECK(Ask(session, "SELECT hex(x) AS h FROM read_parquet('" + path + "')") == (Lines{"676F6F64", "FFFE"}));
  }
}

void OnlyBytesWithoutAnAnnotation() {
  Files files;
  auto& session = files.session;
  auto bson = Column("bson", {"doc"}, false);
  bson.type.__set_converted_type(format::ConvertedType::BSON);
  auto fixed = PageColumn{PageType("fixed", format::Type::FIXED_LEN_BYTE_ARRAY), {"abcd"}};
  fixed.type.__set_type_length(4);
  const auto path = files.Put("kinds.parquet", MakeFile({bson, fixed}));
  const auto query = session.Sql("SELECT * FROM read_parquet('" + path + "', binary_as_string = true)");
  CHECK(TypesOf(query) == (std::vector<Type>{Type::Binary(), Type::Utf8}));
  CHECK(Rows(query.Collect()) == Lines{"doc|abcd"});
}

// Files of one table, of which only some have the annotation.
void SeveralFiles() {
  Files files;
  auto& session = files.session;
  files.Put("1.parquet", MakeFile({Column("x", {"a", "b"}, true)}));
  files.Put("2.parquet", MakeFile({Column("x", {"b", "c"}, false)}));
  const auto from = " FROM read_parquet('" + files.Path("*.parquet") + "'";
  Fails(ErrorCode::Invalid, [&] { Ask(session, "SELECT x" + from + ")"); });
  CHECK(Ask(session, "SELECT x, count(*) AS n" + from + ", binary_as_string = true) GROUP BY x ORDER BY x") == (Lines{"a|1", "b|2", "c|1"}));
}

// The columns of a table say which bytes are text.
void ColumnsOfATable() {
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  auto document = Column("document", {"e", "f"}, false);
  document.type.__set_converted_type(format::ConvertedType::BSON);
  const auto file = MakeFile({Column("x", {"a", "b"}, false), Column("y", {"c", "d"}, false), document});
  const auto scan = [&](bool binary_as_string) {
    return ScanParquet(session, {InMemory(file)}, {.columns = {{.name = "y", .type = Type::Binary()}, {.name = "x", .type = Type::Utf8}}, .binary_as_string = binary_as_string});
  };
  const auto query = scan(true);
  CHECK(TypesOf(query) == (std::vector<Type>{Type::Binary(), Type::Utf8}));
  CHECK(Rows(query.Collect()) == (Lines{"c|a", "d|b"}));
  Fails(ErrorCode::Invalid, [&] { scan(false); });
  // The file says that these bytes are something else.
  const auto documents = [&](Type type) { return ScanParquet(session, {InMemory(file)}, {.columns = {{.name = "document", .type = type}}, .binary_as_string = true}); };
  CHECK(Rows(documents(Type::Binary()).Collect()) == (Lines{"e", "f"}));
  CHECK(Has(Fails(ErrorCode::Invalid, [&] { documents(Type::Utf8); }), "the column 'document' of the table is utf8"));
}
}  // namespace

int main() {
  RUN(LikeTextsWithAnAnnotation());
  RUN(WhatTheOptionChanges());
  RUN(BytesThatAreNoText());
  RUN(OnlyBytesWithoutAnAnnotation());
  RUN(SeveralFiles());
  RUN(ColumnsOfATable());
}
