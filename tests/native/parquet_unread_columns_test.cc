// SPDX-License-Identifier: MIT
// A file can have columns of a type that Quixote cannot read, here a decimal of 32 bytes. That is an error only for a query that needs
// one, and then the error names the column. No star leaves it out without a word, and no other column of this name stands in for it.
#include <filesystem>
#include <string>
#include <utility>
#include <vector>
#if !defined(_WIN32)
#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

#include "parquet_field_ids.h"
#include "parquet_pages.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "sql/catalog.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using File = std::shared_ptr<const Bytes>;
using Lines = std::vector<std::string>;
using Repetition = format::FieldRepetitionType;
const std::string kUnread = "cannot read the Parquet column 'x'", kAmbiguous = "ambiguous column reference";

PageColumn Wide(const std::string& name = "x", bool nullable = true) {
  auto type = PageType(name, format::Type::FIXED_LEN_BYTE_ARRAY, nullable);
  type.__set_type_length(32);
  type.__set_converted_type(format::ConvertedType::DECIMAL);
  type.__set_precision(70);
  type.__set_scale(0);
  return {type, std::vector<std::optional<std::string>>(3, std::string(32, '\1'))};
}
PageColumn Numbers(const std::string& name, const std::vector<int64_t>& values) {
  auto out = Integers(name, values);
  out.type.__set_repetition_type(Repetition::OPTIONAL);
  return out;
}
// Three rows with a number i, the column x, a text s, and others.
File Made(PageColumn x = Wide(), std::vector<PageColumn> others = {}) {
  std::vector columns{Numbers("i", {1, 2, 3}), std::move(x), Texts("s", {"a", "b", std::nullopt}, Coding::Plain, true)};
  for (auto& other : others) columns.push_back(std::move(other));
  return MakeFile(columns);
}

enum class Inside { Nothing, List, Struct, Map };
// The same with x inside of something else. Nobody reads its pages, so only the footer has to say so.
File MadeInside(Inside inside) {
  if (inside == Inside::Nothing) return Made();
  const auto group = [](const std::string& name, Repetition::type repetition, int children) {
    format::SchemaElement out;
    out.__set_name(name);
    out.__set_repetition_type(repetition);
    out.__set_num_children(children);
    return out;
  };
  // A struct has a field a as well, and a map has keys.
  const bool list = inside == Inside::List;
  return WithFooter(*Made(Wide(), list ? std::vector<PageColumn>{} : std::vector{Numbers("a", {1, 2, 3})}), [&](format::FileMetaData& footer) {
    auto& schema = footer.schema;  // The root, i, x, s and perhaps a.
    auto wide = schema[2], other = schema.back();
    auto& columns = footer.row_groups[0].columns;
    std::vector<format::SchemaElement> made;
    if (list) {
      made = {group("x", Repetition::OPTIONAL, 1), group("list", Repetition::REPEATED, 1), wide};
      made[0].__set_converted_type(format::ConvertedType::LIST);
      made[2].__set_name("element");
      columns[1].meta_data.__set_path_in_schema({"x", "list", "element"});
      schema.erase(schema.begin() + 2);
      schema.insert(schema.begin() + 2, made.begin(), made.end());
      return;
    }
    // The column a goes in front of the wide one: as a field, or as the key.
    const bool map = inside == Inside::Map;
    made = {group("x", Repetition::OPTIONAL, map ? 1 : 2)};
    if (map) made[0].__set_converted_type(format::ConvertedType::MAP), made.push_back(group("key_value", Repetition::REPEATED, 2));
    other.__set_name(map ? "key" : "a"), wide.__set_name(map ? "value" : "b");
    if (map) other.__set_repetition_type(Repetition::REQUIRED);
    made.push_back(other), made.push_back(wide);
    schema = {schema[0], schema[1], schema[3]};
    schema.insert(schema.begin() + 2, made.begin(), made.end());
    schema[0].__set_num_children(3);
    auto first = columns[3], second = columns[1];
    first.meta_data.__set_path_in_schema(map ? Lines{"x", "key_value", "key"} : Lines{"x", "a"});
    second.meta_data.__set_path_in_schema(map ? Lines{"x", "key_value", "value"} : Lines{"x", "b"});
    columns = {columns[0], first, second, columns[2]};
  });
}

class Tables : public Directory {
 public:
  explicit Tables(const File& file = Made()) {
    EnableParquetSql(session);
    Put("t", file);
    session.Execute("CREATE TABLE u AS SELECT CAST(1 AS BIGINT) AS i, CAST(7 AS BIGINT) AS x");
  }
  // A table that reads this file.
  void Put(const std::string& name, const File& file) {
    Save(dir / name, *file);
    RegisterParquet(session, name, Path(name));
  }
  std::string Path(const std::string& name) const { return (dir / name).generic_string(); }
  void Is(const std::string& sql, const Lines& rows) const {
    const auto got = Rows(session.Sql(sql).Collect());
    if (got != rows) std::fprintf(stderr, "%s: %zu rows, the first is \"%s\"\n", sql.c_str(), got.size(), got.empty() ? "" : got[0].c_str());
    CHECK(got == rows);
  }
  void Refuses(const std::string& sql, const std::string& message, ErrorCode code) {
    std::string got = "nothing";
    try { session.Execute(sql); }
    catch (const EngineError& error) { if (error.code() == code) got = error.what(); else got = std::string("another kind: ") + error.what(); }
    if (got.find(message) == got.npos) std::fprintf(stderr, "%s: %s\n", sql.c_str(), got.c_str());
    CHECK(got.find(message) != got.npos);
  }
  void Unread(const std::string& sql) { Refuses(sql, kUnread, ErrorCode::NotImplemented); }
  Session session = Session(MakeTestRuntime({.cpu_threads = 2}));
};

void OtherColumnsCanBeRead(Inside inside) {
  Tables tables(MadeInside(inside));
  for (const auto& table : {std::string("t"), "read_parquet('" + tables.Path("t") + "')"}) {
    tables.Is("SELECT sum(i) AS n, count(*) AS c FROM " + table, {"6|3"});
    tables.Is("SELECT s FROM " + table + " WHERE i > 1 AND s IS NOT NULL", {"b"});
    tables.Is("SELECT * EXCLUDE (x) FROM " + table + " LIMIT 1", {"1|a"});
    for (const std::string query : {"SELECT x FROM ", "SELECT i, X IS NULL AS n FROM ", "SELECT * FROM ", "SELECT count(x) AS n FROM "})
      tables.Refuses(query + table, kUnread + ": ", ErrorCode::NotImplemented);
  }
  const auto message = [&](const std::optional<Lines>& columns) { return Fails(ErrorCode::NotImplemented, [&] { ScanParquet(tables.session, tables.Path("t"), columns); }); };
  CHECK(Rows(ScanParquet(tables.session, tables.Path("t"), Lines{"s", "i"}).Collect()) == (Lines{"a|1", "b|2", "null|3"}));
  CHECK(message(Lines{"i", "x"}).find(kUnread) != std::string::npos);
  // Here is no name to wait for.
  const auto all = message({});
  CHECK(all.find(kUnread) != all.npos && all.find("byte widths above 16") != all.npos && all.find("Choose the columns to read") != all.npos);
}

void AFileWithoutAnyColumnThatCanBeRead() {
  Tables tables;
  Save(tables.dir / "none", *MakeFile({Wide()}));
  tables.Unread("SELECT count(*) AS n FROM read_parquet('" + tables.Path("none") + "')");
}

void NoStarLeavesItOut() {
  Tables tables;
  for (const std::string query :
       {"SELECT * FROM t", "SELECT t.* FROM t", "SELECT * FROM t AS a JOIN u USING (i)", "SELECT a.* FROM t AS a, u", "SELECT * EXCLUDE (i) FROM t", "WITH c AS (SELECT * FROM t) SELECT count(*) AS n FROM c",
        "SELECT count(*) AS n FROM (SELECT * FROM t) AS q", "TABLE t", "SELECT i, x AS a, 'b' AS b FROM u UNION ALL SELECT * FROM t", "SELECT * REPLACE (0 AS i) FROM t", "SELECT * FROM t AS a(p, q)",
        "SELECT q FROM t AS a(p, q)", "SELECT * EXCLUDE (a.x) FROM t AS a, t AS b", "CREATE TABLE c AS SELECT * FROM t", "CREATE VIEW c AS SELECT * FROM t", "INSERT INTO u SELECT * FROM t"})
    tables.Unread(query);
  const auto described = Rows(*tables.session.Execute("DESCRIBE t").table);
  CHECK(described.size() == 3);
  const std::string columns[] = {"i|int64|YES|", "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|YES|", "s|utf8|YES|"};
  for (size_t i = 0; i < 3; ++i) CHECK(described[i] == columns[i]);
  tables.Is("SELECT column_name, CAST(ordinal_position AS BIGINT), data_type, is_nullable "
            "FROM information_schema.columns WHERE table_name = 't' ORDER BY ordinal_position",
            {"i|1|int64|YES",
             "x|2|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|YES",
             "s|3|utf8|YES"});
  // A required (non-nullable) unread Parquet column reports is_nullable = 'NO' in both DESCRIBE and information_schema.
  {
    Tables required(Made(Wide("x", false)));
    CHECK(Rows(*required.session.Execute("DESCRIBE t").table)[1] ==
          "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|NO|");
    required.Is("SELECT column_name, CAST(ordinal_position AS BIGINT), is_nullable "
                "FROM information_schema.columns WHERE table_name = 't' ORDER BY ordinal_position",
                {"i|1|YES", "x|2|NO", "s|3|YES"});
  }
  tables.Is("SELECT u.* FROM t JOIN u USING (i)", {"1|7"});
  tables.Is("SELECT * EXCLUDE (t.x, s) FROM t JOIN u USING (i)", {"1|7"});
  tables.Is("SELECT * EXCLUDE (a.x, b.x, s) FROM t AS a, t AS b WHERE a.i + b.i = 6", {"3|3"});
}

void WhatAQueryMakesOfTheFileHasItsOwnColumns() {
  Tables tables;
  for (const std::string query : {"SELECT * FROM (SELECT i FROM t) AS q", "WITH q AS (SELECT i FROM t) SELECT * FROM q", "SELECT * FROM (SELECT i FROM t GROUP BY i) AS q",
                                  "SELECT * FROM (SELECT i FROM t UNION SELECT i FROM t) AS q", "SELECT * FROM (SELECT DISTINCT i FROM t) AS q", "SELECT * FROM (SELECT i FROM t ORDER BY i LIMIT 9) AS q"})
    tables.Is("SELECT * FROM (" + query + ") AS o ORDER BY i", {"1", "2", "3"});
  tables.session.Execute("CREATE VIEW v AS SELECT i, s FROM t");
  tables.Is("SELECT * FROM v WHERE i = 1", {"1|a"});
  tables.Refuses("SELECT x FROM (SELECT i FROM t) AS q", "unknown column: x", ErrorCode::Invalid);
  // An alias is not the column of the file.
  tables.Is("SELECT -i AS x FROM t ORDER BY x LIMIT 1", {"-3"});
}

void NoOtherColumnStandsInForIt() {
  Tables tables;
  for (const std::string query : {"SELECT x FROM u JOIN t ON u.i = t.i", "SELECT t.i FROM u, t WHERE x = 7", "SELECT u.i FROM u JOIN t ON x = 7 AND t.i = 1"})
    tables.Refuses(query, kAmbiguous + ": x", ErrorCode::Invalid);
  tables.Is("SELECT u.x FROM u JOIN t ON u.i = t.i", {"7"});
  // It has a place, so names by position mean the same columns as if it could be read.
  tables.Is("SELECT p, r FROM t AS a(p, q, r) WHERE p = 2", {"2|b"});
  tables.Is("SELECT * REPLACE ('no' AS x) FROM t WHERE i = 2", {"2|no|b"});
  for (const std::string query :
       {"SELECT i FROM u WHERE i IN (SELECT x FROM t)", "SELECT (SELECT max(x) FROM t) AS m FROM u", "SELECT i AS x FROM t WHERE x = 1", "SELECT i AS x FROM t GROUP BY x", "SELECT x.* FROM t",
        "SELECT i FROM u WHERE i = (SELECT count(*) FROM t WHERE t.x IS NULL)", "SELECT i FROM u WHERE EXISTS (SELECT 1 FROM t WHERE x = 7)", "SELECT u.i FROM u JOIN t USING (x)",
        "SELECT i FROM u NATURAL JOIN t", "SELECT i FROM t NATURAL JOIN u", "SELECT a.i FROM t AS a NATURAL JOIN t AS b"})
    tables.Unread(query);
}

// A name with a dot can mean a field of it, also if another table has a struct of this name that can be read.
void AStructThatCannotBeRead() {
  for (const auto& [inside, type] : {std::pair{Inside::Struct, "struct"}, {Inside::List, "list"}, {Inside::Map, "map"}})
    CHECK(Rows(*Tables(MadeInside(inside)).session.Execute("DESCRIBE t").table)[1].starts_with("x|" + std::string(type) + " (cannot be read)|"));
  Tables tables(MadeInside(Inside::Struct));
  tables.session.Execute("CREATE TABLE w AS SELECT CAST(1 AS BIGINT) AS i, {'a': CAST(7 AS BIGINT)} AS x");
  for (const std::string query : {"SELECT x.a FROM t", "SELECT x.* FROM t", "SELECT t.i FROM t WHERE x.a = 1", "SELECT i FROM w WHERE EXISTS (SELECT 1 FROM t WHERE x.a = 7)"}) tables.Unread(query);
  for (const std::string query : {"SELECT x.a FROM t, w", "SELECT t.i FROM t, w WHERE x.a = 7", "SELECT t.i FROM w JOIN t ON x.a = 7"}) tables.Refuses(query, kAmbiguous, ErrorCode::Invalid);
  tables.Is("SELECT w.x.a AS a FROM t JOIN w USING (i)", {"7"});
}

void NamesThatDifferOnlyInCase() {
  Tables tables(Made(Wide(), {Numbers("X", {4, 5, 6})}));
  for (const std::string query : {"SELECT x FROM t", "SELECT X FROM t", "SELECT t.X FROM t", "SELECT i FROM t WHERE t.x = 4"}) tables.Refuses(query, kAmbiguous, ErrorCode::Invalid);
  tables.Is("SELECT sum(i) AS n FROM t", {"6"});
}

void ASubqueryThatReadsTheOuterQuery() {
  Tables tables;
  // The x of the subquery is that of u, and nobody reads the other one.
  tables.Is("SELECT i FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.i = t.i AND x = 7)", {"1"});
  tables.Is("SELECT CAST((SELECT sum(x) FROM u WHERE u.i = t.i) AS BIGINT) AS n FROM t ORDER BY i LIMIT 1", {"7"});
  tables.Unread("SELECT i FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.i = u.i AND x IS NULL)");
}

// These carry all columns of the file through several steps.
void NobodyReadsItForNothing() {
  Tables tables;
  tables.Is("SELECT i, row_number() OVER (PARTITION BY s ORDER BY i) AS n FROM t ORDER BY i LIMIT 1", {"1|1"});
  tables.Is("SELECT i, (SELECT count(*) FROM t) AS n FROM t WHERE i = 3", {"3|3"});
  tables.Is("SELECT a.i FROM t AS a FULL JOIN t AS b USING (i) WHERE b.s = 'b'", {"2"});
  tables.Is("SELECT i FROM t WHERE i IN (SELECT i + 1 FROM t) ORDER BY i DESC LIMIT 1", {"3"});
  tables.Is("SELECT DISTINCT ON (s) i FROM t WHERE s = 'a'", {"1"});
}

// Also those that cannot be read.
void AllFilesHaveTheSameColumns() {
  Tables tables;
  tables.Put("same", Made());
  tables.Put("without", MakeFile({Numbers("i", {1, 2, 3}), Texts("s", {"a", "b", std::nullopt}, Coding::Plain, true)}));
  tables.Put("another", Made(Numbers("x", {1, 2, 3})));
  tables.Put("more", Made(Wide(), {Wide("y")}));
  const auto both = [&](const std::string& a, const std::string& b) { return " FROM read_parquet(['" + tables.Path(a) + "', '" + tables.Path(b) + "'])"; };
  tables.Is("SELECT sum(i) AS n" + both("t", "same"), {"12"});
  tables.Unread("SELECT x" + both("t", "same"));
  // A column that one of them does not have, or that only one can be read in, matters as little until a query reads it.
  for (const auto& [a, b] : {std::pair{"t", "without"}, {"without", "t"}, {"t", "more"}, {"more", "t"}, {"another", "t"}, {"t", "another"}}) {
    tables.Is("SELECT sum(i) AS n" + both(a, b), {"12"});
    tables.Unread("SELECT x" + both(a, b));
    tables.Unread("SELECT *" + both(a, b));
  }
}

void ARegisteredFileThatChanges() {
  Tables tables;
  const std::string info_sql =
      "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
      "WHERE table_name = 't' ORDER BY ordinal_position";
  const Lines before = {
      "i|int64|YES",
      "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|YES",
      "s|utf8|YES",
  };
  for (int i = 0; i < 2; ++i) {
    tables.Is("SELECT sum(i) AS n FROM t", {"6"});
    tables.Unread("SELECT * FROM t");
    tables.Is(info_sql, before);
  }
  Save(tables.dir / "t", *Made(Numbers("x", {4, 5, 6})));
  tables.Is("SELECT * FROM t WHERE i = 2", {"2|5|b"});
  const Lines after = {
      "i|int64|YES",
      "x|int64|YES",
      "s|utf8|YES",
  };
  CHECK(Rows(*tables.session.Execute("DESCRIBE t").table) ==
        Lines({"i|int64|YES|", "x|int64|YES|", "s|utf8|YES|"}));
  tables.Is(info_sql, after);
  // If the file disappears after registration, information_schema falls back to registration metadata.
  std::filesystem::remove(tables.dir / "t");
  tables.Is(info_sql, before);
}

void MultiFileUnreadNullability() {
  Tables tables;
  tables.Put("req", Made(Wide("x", false)));
  tables.Put("opt", Made(Wide("x", true)));
  RegisterParquet(tables.session, "req_opt", {tables.Path("req"), tables.Path("opt")});
  RegisterParquet(tables.session, "opt_req", {tables.Path("opt"), tables.Path("req")});
  RegisterParquet(tables.session, "req_req", {tables.Path("req"), tables.Path("req")});
  for (const std::string name : {"req_opt", "opt_req"}) {
    CHECK(Rows(*tables.session.Execute("DESCRIBE " + name).table) ==
          Lines({"i|int64|YES|", "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|YES|", "s|utf8|YES|"}));
    tables.Is("SELECT column_name, data_type, is_nullable FROM information_schema.columns "
              "WHERE table_name = '" + name + "' ORDER BY ordinal_position",
              {"i|int64|YES", "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|YES", "s|utf8|YES"});
  }
  CHECK(Rows(*tables.session.Execute("DESCRIBE req_req").table) ==
        Lines({"i|int64|YES|", "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|NO|", "s|utf8|YES|"}));
  tables.Is("SELECT column_name, data_type, is_nullable FROM information_schema.columns "
            "WHERE table_name = 'req_req' ORDER BY ordinal_position",
            {"i|int64|YES", "x|FIXED_LEN_BYTE_ARRAY(32) with the annotation DECIMAL (cannot be read)|NO", "s|utf8|YES"});
}

void ViewAndTableShareInformationSchemaMetadata() {
  const auto int_file = Made(Numbers("x", {1, 2, 3}));
  const auto text_file = Made(Texts("x", {"p", "q", "r"}, Coding::Plain, true));
  Tables tables(int_file);
  tables.session.Execute("CREATE VIEW a_view AS SELECT * FROM t");
  tables.session.Execute("CREATE VIEW z_view AS SELECT * FROM t");
  // Now replace `t` so `x` changes type from int64 to utf8; both views (before and after `t`
  // in catalog order) must agree with `t` in the same information_schema.columns query.
  Save(tables.dir / "t", *text_file);
  const Lines expected = {
      "a_view|i|int64", "a_view|x|utf8", "a_view|s|utf8",
      "t|i|int64", "t|x|utf8", "t|s|utf8",
      "z_view|i|int64", "z_view|x|utf8", "z_view|s|utf8",
  };
  tables.Is("SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_name IN ('a_view', 't', 'z_view') "
            "ORDER BY table_name, ordinal_position",
            expected);
  // Also verify agreement when the same statement reads `t` directly alongside information_schema.columns.
  tables.Is("SELECT c.table_name, c.column_name, c.data_type "
            "FROM information_schema.columns c "
            "WHERE c.table_name IN ('a_view', 't', 'z_view') "
            "  AND EXISTS (SELECT 1 FROM t WHERE t.x = 'p') "
            "ORDER BY c.table_name, c.ordinal_position",
            expected);

  // Now wrap the real Parquet scan hook so `t` is replaced on disk immediately after the first
  // metadata inspection. Within one statement, a_view, t, and z_view must all keep the first
  // inspected int64 schema from the shared statement metadata cache.
  const auto original_hooks = detail::CatalogAccess::Get(tables.session)->GetFormatHooks("parquet");
  struct HookGuard {
    Session& session;
    detail::FileFormatSqlHooks hooks;
    ~HookGuard() { detail::CatalogAccess::SetFormatHooks(session, "parquet", std::move(hooks)); }
  } hook_guard{tables.session, original_hooks};

  int scan_calls = 0;
  bool swap_after_first = false;
  detail::FileFormatSqlHooks wrapped = original_hooks;
  wrapped.scan = [&](const Session& s, const std::vector<std::string>& paths,
                     const detail::FileScanOptions& opts) -> Query {
    Query q = original_hooks.scan(s, paths, opts);
    if (paths.size() == 1 && paths[0] == tables.Path("t")) {
      ++scan_calls;
      if (swap_after_first && scan_calls == 1) Save(tables.dir / "t", *text_file);
    }
    return q;
  };
  detail::CatalogAccess::SetFormatHooks(tables.session, "parquet", std::move(wrapped));

  Save(tables.dir / "t", *int_file);
  scan_calls = 0;
  swap_after_first = true;
  const Lines int_expected = {
      "a_view|i|int64", "a_view|x|int64", "a_view|s|utf8",
      "t|i|int64", "t|x|int64", "t|s|utf8",
      "z_view|i|int64", "z_view|x|int64", "z_view|s|utf8",
  };
  tables.Is("SELECT table_name, column_name, data_type FROM information_schema.columns "
            "WHERE table_name IN ('a_view', 't', 'z_view') "
            "ORDER BY table_name, ordinal_position",
            int_expected);
  CHECK(scan_calls == 1);

  // If `t` is replaced between metadata inspection and planning a real scan of `t` in the same
  // statement, planning must reject the schema mismatch instead of mixing old metadata with new rows.
  Save(tables.dir / "t", *int_file);
  scan_calls = 0;
  swap_after_first = true;
  tables.Refuses("SELECT c.table_name, c.column_name, c.data_type "
                 "FROM information_schema.columns c "
                 "WHERE c.table_name = 't' AND EXISTS (SELECT 1 FROM t WHERE t.i > 0)",
                 "schema changed during statement planning", ErrorCode::IO);
  CHECK(scan_calls == 2);

  // If `t` is unavailable on the first inspection and reappears with a different schema later in
  // the same statement, repeated metadata lookups stay consistent on fallback metadata (without
  // re-probing the file) and a real scan rejects the schema mismatch.
  bool restore_text_after_failure = false;
  detail::FileFormatSqlHooks fail_hooks = original_hooks;
  fail_hooks.scan = [&](const Session& s, const std::vector<std::string>& paths,
                        const detail::FileScanOptions& opts) -> Query {
    if (paths.size() == 1 && paths[0] == tables.Path("t")) {
      ++scan_calls;
      if (restore_text_after_failure && scan_calls == 1) {
        Save(tables.dir / "t", *text_file);
        throw EngineError(ErrorCode::IO, "transiently unavailable");
      }
    }
    return original_hooks.scan(s, paths, opts);
  };
  detail::CatalogAccess::SetFormatHooks(tables.session, "parquet", std::move(fail_hooks));

  Save(tables.dir / "t", *int_file);
  scan_calls = 0;
  restore_text_after_failure = true;
  tables.Is("SELECT c1.table_name, c1.column_name, c1.data_type "
            "FROM information_schema.columns c1 "
            "JOIN information_schema.columns c2 "
            "  ON c1.table_name = c2.table_name AND c1.column_name = c2.column_name "
            "  AND c1.data_type = c2.data_type "
            "WHERE c1.table_name IN ('a_view', 't', 'z_view') "
            "ORDER BY c1.table_name, c1.ordinal_position",
            int_expected);
  CHECK(scan_calls == 1);

  Save(tables.dir / "t", *int_file);
  scan_calls = 0;
  restore_text_after_failure = true;
  tables.Refuses("SELECT c.table_name, c.column_name, c.data_type "
                 "FROM information_schema.columns c "
                 "WHERE c.table_name = 't' AND EXISTS (SELECT 1 FROM t WHERE t.i > 0)",
                 "schema changed during statement planning", ErrorCode::IO);
  CHECK(scan_calls == 2);

  // Also cover direct table inspection failing first (no view preceding the table in catalog order).
  tables.session.Execute("DROP VIEW a_view");
  tables.session.Execute("DROP VIEW z_view");
  Save(tables.dir / "t", *int_file);
  scan_calls = 0;
  restore_text_after_failure = true;
  tables.Is("SELECT c1.table_name, c1.column_name, c1.data_type "
            "FROM information_schema.columns c1 "
            "JOIN information_schema.columns c2 "
            "  ON c1.table_name = c2.table_name AND c1.column_name = c2.column_name "
            "  AND c1.data_type = c2.data_type "
            "WHERE c1.table_name = 't' "
            "ORDER BY c1.ordinal_position",
            {"t|i|int64", "t|x|int64", "t|s|utf8"});
  CHECK(scan_calls == 1);

  Save(tables.dir / "t", *int_file);
  scan_calls = 0;
  restore_text_after_failure = true;
  tables.Refuses("SELECT c.table_name, c.column_name, c.data_type "
                 "FROM information_schema.columns c "
                 "WHERE c.table_name = 't' AND EXISTS (SELECT 1 FROM t WHERE t.i > 0)",
                 "schema changed during statement planning", ErrorCode::IO);
  CHECK(scan_calls == 2);
}

void PrimaryKeySpellingFollowsInspectedParquetSchema() {
  Tables tables;
  const auto initial = MakeFile({Numbers("OrderId", {1, 2, 3}), Numbers("SubKey", {10, 20, 30}),
                                 Texts("v", {"a", "b", "c"}, Coding::Plain, true)});
  const auto recased = MakeFile({Numbers("ORDERID", {1, 2, 3}), Numbers("subkey", {10, 20, 30}),
                                 Texts("v", {"a", "b", "c"}, Coding::Plain, true)});
  tables.Put("orders", initial);
  tables.session.DeclarePrimaryKey("orders", {"OrderId", "SubKey"});

  // Rewrite the file with different letter case; key_column_usage must follow the inspected spelling
  // and join cleanly against information_schema.columns.
  Save(tables.dir / "orders", *recased);
  tables.Is("SELECT column_name, CAST(ordinal_position AS BIGINT) FROM information_schema.key_column_usage "
            "WHERE table_name = 'orders' ORDER BY ordinal_position",
            {"ORDERID|1", "subkey|2"});
  tables.Is("SELECT k.column_name, c.data_type, CAST(k.ordinal_position AS BIGINT) "
            "FROM information_schema.key_column_usage k "
            "JOIN information_schema.columns c "
            "  ON k.table_name = c.table_name AND k.column_name = c.column_name "
            "WHERE k.table_name = 'orders' ORDER BY k.ordinal_position",
            {"ORDERID|int64|1", "subkey|int64|2"});

  // When a rewritten file contains case-ambiguous duplicates (both ORDERID and orderid),
  // key_column_usage must deterministically preserve the declared key name regardless of column order.
  const auto ambig_upper_first = MakeFile({Numbers("ORDERID", {1, 2, 3}), Numbers("orderid", {4, 5, 6}),
                                           Numbers("subkey", {10, 20, 30})});
  const auto ambig_lower_first = MakeFile({Numbers("orderid", {4, 5, 6}), Numbers("ORDERID", {1, 2, 3}),
                                           Numbers("subkey", {10, 20, 30})});
  Save(tables.dir / "orders", *ambig_upper_first);
  tables.Is("SELECT column_name, CAST(ordinal_position AS BIGINT) FROM information_schema.key_column_usage "
            "WHERE table_name = 'orders' ORDER BY ordinal_position",
            {"OrderId|1", "subkey|2"});
  Save(tables.dir / "orders", *ambig_lower_first);
  tables.Is("SELECT column_name, CAST(ordinal_position AS BIGINT) FROM information_schema.key_column_usage "
            "WHERE table_name = 'orders' ORDER BY ordinal_position",
            {"OrderId|1", "subkey|2"});

  // When inspection fails (file removed), key_column_usage falls back to the registered spelling.
  std::filesystem::remove(tables.dir / "orders");
  tables.Is("SELECT column_name, CAST(ordinal_position AS BIGINT) FROM information_schema.key_column_usage "
            "WHERE table_name = 'orders' ORDER BY ordinal_position",
            {"OrderId|1", "SubKey|2"});
}

void ManyRegisteredParquetFilesBoundOpenHandles() {
  Tables tables;
  const auto initial_file = Made(Numbers("x", {1, 2, 3}));
  const auto updated_file = Made(Texts("x", {"u", "v", "w"}, Coding::Plain, true));
  constexpr int kFiles = 40;
  for (int i = 0; i < kFiles; ++i) {
    const std::string name = "many_" + std::string(i < 10 ? "0" : "") + std::to_string(i);
    Save(tables.dir / name, *initial_file);
    RegisterParquet(tables.session, name, {(tables.dir / name).string()});
  }
  for (int i = 0; i < kFiles; ++i) {
    const std::string name = "many_" + std::string(i < 10 ? "0" : "") + std::to_string(i);
    Save(tables.dir / name, *updated_file);
  }
#if !defined(_WIN32)
  struct NofileGuard {
    bool active = false;
    rlimit saved{};
    ~NofileGuard() {
      if (active) ::setrlimit(RLIMIT_NOFILE, &saved);
    }
  } guard;
  rlimit cur{};
  if (::getrlimit(RLIMIT_NOFILE, &cur) == 0) {
    int probe = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    int max_fd = probe >= 0 ? probe : 16;
    if (probe >= 0) ::close(probe);
    const rlim_t tight = static_cast<rlim_t>(max_fd + 16);
    if (tight < cur.rlim_cur && tight <= cur.rlim_max) {
      rlimit next = cur;
      next.rlim_cur = tight;
      if (::setrlimit(RLIMIT_NOFILE, &next) == 0) {
        guard.saved = cur;
        guard.active = true;
      }
    }
  }
#endif
  // All 40 replaced files must be inspected as utf8 without exhausting file handles.
  tables.Is("SELECT count(*) FROM information_schema.columns "
            "WHERE table_name LIKE 'many_%' AND column_name = 'x' AND data_type = 'utf8'",
            {std::to_string(kFiles)});
}
}  // namespace

int main() {
  for (const auto inside : {Inside::Nothing, Inside::List, Inside::Struct, Inside::Map}) RUN(OtherColumnsCanBeRead(inside));
  RUN(AFileWithoutAnyColumnThatCanBeRead());
  RUN(NoStarLeavesItOut());
  RUN(WhatAQueryMakesOfTheFileHasItsOwnColumns());
  RUN(NoOtherColumnStandsInForIt());
  RUN(AStructThatCannotBeRead());
  RUN(NamesThatDifferOnlyInCase());
  RUN(ASubqueryThatReadsTheOuterQuery());
  RUN(NobodyReadsItForNothing());
  RUN(AllFilesHaveTheSameColumns());
  RUN(ARegisteredFileThatChanges());
  RUN(MultiFileUnreadNullability());
  RUN(ViewAndTableShareInformationSchemaMetadata());
  RUN(PrimaryKeySpellingFollowsInspectedParquetSchema());
  RUN(ManyRegisteredParquetFilesBoundOpenHandles());
}
