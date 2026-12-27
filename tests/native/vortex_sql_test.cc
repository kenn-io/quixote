// SPDX-License-Identifier: MIT
// SQL entry points for Vortex: read_vortex, COPY ... (FORMAT VORTEX) and
// RegisterVortex, alongside unchanged Parquet SQL support.
#include "quixote/sql.h"
#include "quixote/vortex.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "vortex_fixture.h"
#include <algorithm>
#include <iostream>

namespace {
using namespace quixote;
using namespace vortex_test;

std::string Quote(const std::string& path) { return "'" + path + "'"; }

void ReadVortexFileAndList(Session& s, const TempDir& dir) {
  const auto a = dir.File("a.vortex"), b = dir.File("b.vortex");
  WriteVortex(Ids(s, 4), a);         // 0..3
  WriteVortex(Ids(s, 3, 10), b);     // 10..12
  const auto one = s.Sql("SELECT count(*) AS n, sum(id) AS total FROM read_vortex(" + Quote(a) + ")").Collect();
  CHECK(Int64s(one, 0) == (std::vector<Cell>{4}));
  CHECK(Int64s(one, 1) == (std::vector<Cell>{6}));
  const auto both = s.Sql("SELECT id FROM read_vortex([" + Quote(a) + ", " + Quote(b) + "]) ORDER BY id").Collect();
  CHECK(Int64s(both, 0) == (std::vector<Cell>{0, 1, 2, 3, 10, 11, 12}));
}

void DenseGroups(Session& s, const TempDir& dir) {
  const auto a = dir.File("dense-a.vortex"), b = dir.File("dense-b.vortex");
  const auto id = Col("id");
  for (int64_t start : {0, 8}) {
    WriteVortex(Ids(s, 8, start).Select({
        id, IfElse(id.Modulo(Lit(int64_t{2})).Equal(Lit(int64_t{0})), LitUtf8("E"), LitUtf8("O")).Alias("flag"),
        NullEveryTenth(id, Type::Int64).Cast(Type::Decimal128(15, 2)).Alias("price")}), start ? b : a);
  }
  RegisterVortex(s, "dense_items", std::vector<std::string>{a, b});
  // Drop 3 and 11. Only the even group has null prices (0 and 10).
  for (const std::string filter : {"id % 8 <> 3", "id <> 3 AND id <> 11"}) {
    const auto result = s.Sql("SELECT flag, count(*), count(price), sum(price), sum(price * 0.25) "
                              "FROM dense_items WHERE " + filter + " GROUP BY flag ORDER BY flag").Collect();
    CHECK(Strings(result, 0) == (std::vector<std::optional<std::string>>{"E", "O"}));
    CHECK(Int64s(result, 1) == (std::vector<Cell>{8, 6}));
    CHECK(Int64s(result, 2) == (std::vector<Cell>{6, 6}));
    CHECK(Values(result, 3) == (std::vector<Cell>{4600, 5000}));
    CHECK(Values(result, 4) == (std::vector<Cell>{115000, 125000}));
  }
}

void SelectiveFilters(Session& s, const TempDir& dir) {
  const auto path = dir.File("selective.vortex");
  const auto id = Col("id");
  // Each row after the first fails just one term. Pushing only some terms
  // would return extra rows to the engine even if the final answer matched.
  auto value = [&](int64_t row, int64_t good, int64_t bad) {
    return IfElse(id.Equal(Lit(row)), Lit(bad), Lit(good));
  };
  WriteVortex(Ids(s, 8).Select({
      id, value(1, 2, 3).Cast(Type::Int32).Alias("counter"), Day(value(2, 2, 5)).Alias("event_day"),
      value(3, -1, 0).Cast(Type::Int16).Alias("source"), value(4, 1, 0).Cast(Type::UInt32).Alias("flag"),
      value(5, 3594120000172545465, 3594120000172545466).Alias("hash_value"),
      value(6, 0, 1).Cast(Type::Int8).Alias("refresh"), value(7, 0, 1).Cast(Type::UInt8).Alias("hidden"),
  }), path);
  const auto result = s.Sql("SELECT id FROM read_vortex(" + Quote(path) + ") "
      "WHERE counter = 2 AND event_day BETWEEN DATE '1970-01-02' AND DATE '1970-01-05' "
      "AND source IN (-1, 6) AND flag <> 0 AND hash_value = 3594120000172545465 "
      "AND refresh = 0 AND hidden = 0")
      .Collect({.profile = true});
  CHECK(Int64s(result, 0) == (std::vector<Cell>{0}));
  const auto profile = result.profile();
  CHECK(profile.has_value());
  const auto filter = std::ranges::find(profile->operators, "Filter", &OperatorProfile::name);
  CHECK(filter != profile->operators.end() && filter->rows_in == 8 && filter->rows_out == 1);
  CHECK(std::ranges::any_of(profile->spans, [](const auto& span) {
    return span.name == "VortexScan.PushedRead" && span.rows == 1;
  }));
}

void DeferredStringSearch(Session& s, const TempDir& dir) {
  const auto path = dir.File("search.vortex");
  const auto data = s.Sql(
      "SELECT * FROM (VALUES (1, 'x', 'find it', 'ok'), (2, '', 'find', 'ok'), "
      "(3, NULL, 'find', 'ok'), (4, 'y', NULL, 'ok'), (5, 'y', 'absent', 'ok'), "
      "(6, 'y', 'find', 'skip'), (7, 'z', 'find', NULL), (8, 'z', 'find', 'yes')) "
      "AS t(id, phrase, title, url)");
  WriteVortex(data, path);
  const auto result = s.Sql("SELECT CAST(id AS BIGINT), url, title, phrase FROM read_vortex(" + Quote(path) + ") "
      "WHERE title LIKE '%find%' AND url NOT LIKE '%skip%' AND phrase <> ''").Collect({.profile = true});
  CHECK(Int64s(result, 0) == (std::vector<Cell>{1, 8}));
  CHECK(Strings(result, 1) == (std::vector<std::optional<std::string>>{"ok", "yes"}));
  CHECK(Strings(result, 2) == (std::vector<std::optional<std::string>>{"find it", "find"}));
  CHECK(Strings(result, 3) == (std::vector<std::optional<std::string>>{"x", "z"}));
  const auto profile = result.profile();
  CHECK(profile.has_value());
  uint64_t input = 0, titles = 0, payload = 0;
  for (const auto& span : profile->spans) {
    if (span.name == "VortexScan.Predicate") input += span.rows;
    if (span.name == "VortexScan.PushedRead") titles += span.rows;
    if (span.name == "VortexScan.DeferredPayload") payload += span.rows;
  }
  CHECK(input == 8 && titles == 6 && payload == 4);
}

void DeferredSearchCandidatesWithByteLengths(Session& s, const TempDir& dir) {
  const auto path = dir.File("search_lengths.vortex");
  const auto id = Col("id");
  const auto source = Ids(s, 200).Select({
      id,
      IfElse(id.Modulo(Lit(int64_t{20})).Equal(Lit(int64_t{0})), LitUtf8(""),
             IfElse(id.Modulo(Lit(int64_t{2})).Equal(Lit(int64_t{0})), LitUtf8("g0"), LitUtf8("g1")))
          .Alias("tag"),
      IfElse(id.Modulo(Lit(int64_t{10})).Equal(Lit(int64_t{0})), LitUtf8("miss"), LitUtf8("find_me"))
          .Alias("title"),
      IfElse(id.Modulo(Lit(int64_t{15})).Equal(Lit(int64_t{0})), LitUtf8("skip_this"), LitUtf8("ok_url"))
          .Alias("url"),
      NullEveryTenth(
          IfElse(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{0})), LitUtf8("x"),
                 IfElse(id.Modulo(Lit(int64_t{3})).Equal(Lit(int64_t{1})), LitUtf8("ab"), LitUtf8("caf\xC3\xA9"))),
          Type::Utf8)
          .Alias("payload"),
  });
  WriteVortex(source, path);
  s.RegisterTable("search_lengths_ref", source.Collect());
  const auto table = "read_vortex(" + Quote(path) + ")";
  for (const std::string& query : {
           "SELECT id, octet_length(payload) AS n FROM {} "
           "WHERE tag <> '' AND title LIKE '%find%' AND url NOT LIKE '%skip%'",
           "SELECT tag, avg(octet_length(payload)) AS avg_n, sum(octet_length(payload)) AS sum_n, count(*) AS c "
           "FROM {} WHERE tag <> '' AND title LIKE '%find%' AND url NOT LIKE '%skip%' GROUP BY tag",
           "SELECT tag, sum(octet_length(title)) AS sum_n, count(*) AS c FROM {} "
           "WHERE tag = 'g1' AND title LIKE '%find%' AND url NOT LIKE '%skip%' GROUP BY tag",
       }) {
    auto with = [&](const std::string& name) {
      auto sql = query;
      sql.replace(sql.find("{}"), 2, name);
      return s.Sql(sql).Collect({.profile = true});
    };
    const auto got = with(table), ref = with("search_lengths_ref");
    CHECK(got.num_rows() == ref.num_rows() && got.num_rows() > 0);
    CHECK(SameRows(s.FromTable(got), s.FromTable(ref)));
    const auto profile = got.profile();
    CHECK(profile.has_value());
    CHECK(std::ranges::none_of(profile->spans, [](const auto& span) {
      return span.name == "VortexScan.DeferredPayload";
    }));
  }
}

void ReadVortexDirectorySorted(Session& s, const TempDir& dir) {
  const auto folder = dir.path() / "folder";
  std::filesystem::create_directories(folder);
  WriteVortex(Ids(s, 2, 100), (folder / "b.vortex").string());
  WriteVortex(Ids(s, 2, 50), (folder / "a.vortex").string());
  std::filesystem::copy_file(dir.File("a.vortex"), folder / "c.parquet");  // Not a Vortex file; ignored.
  // No ORDER BY: files are read in sorted name order, rows in file order.
  const auto rows = s.Sql("SELECT id FROM read_vortex(" + Quote(folder.string()) + ")").Collect();
  CHECK(Int64s(rows, 0) == (std::vector<Cell>{50, 51, 100, 101}));
}

void CopyFormatVortexRoundTrip(Session& s, const TempDir& dir) {
  const auto path = dir.File("copied.vortex");
  s.RegisterTable("src", Ids(s, 5).Collect());
  s.Execute("COPY (SELECT id, id * 2 AS twice FROM src ORDER BY id) TO " + Quote(path) + " (FORMAT VORTEX)");
  const auto rows = s.Sql("SELECT twice FROM read_vortex(" + Quote(path) + ")").Collect();
  CHECK(Int64s(rows, 0) == (std::vector<Cell>{0, 2, 4, 6, 8}));
  ExpectThrows([&] { s.Execute("COPY (SELECT id FROM src) TO " + Quote(dir.File("z.vortex")) +
                               " (FORMAT VORTEX, COMPRESSION 'zstd')"); },
               ErrorCode::Invalid, "Vortex");
  CHECK(!std::filesystem::exists(dir.File("z.vortex")));
}

void RegisterVortexTable(Session& s, const TempDir& dir) {
  const auto folder = dir.path() / "registered";
  std::filesystem::create_directories(folder);
  WriteVortex(Ids(s, 3, 20), (folder / "1.vortex").string());
  WriteVortex(Ids(s, 2, 5), (folder / "2.vortex").string());
  RegisterVortex(s, "t", folder.string());
  const auto rows = s.Sql("SELECT id FROM t WHERE id > 5 ORDER BY id").Collect();
  CHECK(Int64s(rows, 0) == (std::vector<Cell>{6, 20, 21, 22}));
  // List overload must also expand directories of .vortex files.
  const auto extra = dir.File("extra.vortex");
  WriteVortex(Ids(s, 1, 99), extra);
  RegisterVortex(s, "t_list", std::vector<std::string>{folder.string(), extra});
  const auto list_rows = s.Sql("SELECT id FROM t_list ORDER BY id").Collect();
  CHECK(Int64s(list_rows, 0) == (std::vector<Cell>{5, 6, 20, 21, 22, 99}));
}

void NotEnabledMessage(const std::shared_ptr<Runtime>& runtime, const TempDir& dir) {
  Session plain(runtime, 16 << 20);
  ExpectThrows([&] { (void)plain.Sql("SELECT * FROM read_vortex(" + Quote(dir.File("a.vortex")) + ")"); },
               ErrorCode::NotImplemented, "Vortex SQL support is not enabled; call EnableVortexSql(session)");
  plain.RegisterTable("src", Ids(plain, 1).Collect());
  ExpectThrows([&] { plain.Execute("COPY (SELECT id FROM src) TO " + Quote(dir.File("n.vortex")) + " (FORMAT VORTEX)"); },
               ErrorCode::NotImplemented, "Vortex SQL support is not enabled; call EnableVortexSql(session)");
  ExpectThrows([&] { (void)plain.Sql("SELECT * FROM read_orc('x.orc')"); }, ErrorCode::NotImplemented,
               "unknown table function: read_orc");
}

void PathWithSpacesAndUnicode(Session& s, const TempDir& dir) {
  const auto folder = dir.path() / "dir with space";
  std::filesystem::create_directories(folder);
  const auto path = (folder / "donn\xC3\xA9" "es.vortex").string();
  WriteVortex(Ids(s, 2, 7), path);
  const auto rows = s.Sql("SELECT id FROM read_vortex(" + Quote(path) + ")").Collect();
  CHECK(Int64s(rows, 0) == (std::vector<Cell>{7, 8}));
}

void JoinAfterGroupedMembership(Session& s, const TempDir& dir) {
  auto table = [&](std::string name, const Query& query) {
    const auto path = dir.File(name + ".vortex");
    WriteVortex(query, path);
    RegisterVortex(s, name, path);
  };
  const auto id = Col("id");
  table("clients", Ids(s, 2).Select({id.Alias("client")}));
  table("purchases", Ids(s, 20).Select({id.Alias("purchase"), id.Modulo(Lit(int64_t{2})).Alias("buyer")}));
  table("items", Ids(s, 23).Select({
      IfElse(id.Less(Lit(int64_t{4})), Lit(int64_t{0}), id.Subtract(Lit(int64_t{3}))).Alias("ref"),
      LitDecimal("10.50").Alias("qty")}));
  auto run = [&](std::string from, std::string predicate) {
    return s.Sql("SELECT client, purchase FROM " + from + " WHERE client = buyer AND purchase IN "
                 "(SELECT ref FROM items GROUP BY ref HAVING sum(qty) " + predicate + ") ORDER BY purchase")
        .Collect({.profile = true});
  };
  auto builds = [](const Table& table) {
    const auto profile = table.profile();
    CHECK(profile.has_value());
    std::vector<uint64_t> rows;
    for (const auto& op : profile->operators)
      if (op.name == "HashJoin") rows.push_back(op.build_rows);
    return rows;
  };
  for (auto from : {"clients, purchases", "purchases, clients"}) {
    const auto selective = run(from, "> 40");
    CHECK(Int64s(selective, 0) == (std::vector<Cell>{0}));
    CHECK(Int64s(selective, 1) == (std::vector<Cell>{0}));
    CHECK(builds(selective) == (std::vector<uint64_t>{1, 1}));
  }
  const auto all = run("clients, purchases", "> 0");
  CHECK(all.num_rows() == 20);
  CHECK(builds(all) == (std::vector<uint64_t>{20, 2}));
}

void SqlLateTopK(Session& s, const TempDir& dir) {
  const auto path = dir.File("sql_late_topk.vortex");
  WriteVortex(Ids(s, 4000).Select({
      Col("id").Modulo(Lit(int64_t{31})).Alias("k"),
      Col("id"),
      Col("id").Cast(Type::Utf8).Alias("payload"),
  }), path);
  s.RegisterTable("eager_v", ScanVortex(s, path).Collect());
  for (const std::string& sql : {
           "SELECT id, payload FROM read_vortex(" + Quote(path) + ") ORDER BY k DESC, id DESC LIMIT 12",
           "SELECT k, id, payload FROM read_vortex(" + Quote(path) + ") ORDER BY k DESC LIMIT 12 OFFSET 3",
       }) {
    const auto got = s.Sql(sql).Collect({.profile = true});
    const auto ref_sql = std::string(sql).replace(
        sql.find("read_vortex("), sql.find(")") - sql.find("read_vortex(") + 1, "eager_v");
    const auto ref = s.Sql(ref_sql).Collect();
    const auto prof = got.profile();
    CHECK(prof.has_value());
    bool has_fetch = false, has_gather = false;
    for (const auto& op : prof->operators) {
      if (op.name == "Fetch") has_fetch = true;
      if (op.name == "RankGather") has_gather = true;
    }
    CHECK(has_fetch && has_gather);
    CHECK(SameRows(s.FromTable(got), s.FromTable(ref)));
    // `id` is unique, so its order is the result's row order.
    const std::size_t id_col = got.schema().fields[0].name == "id" ? 0 : 1;
    CHECK(got.schema().fields[id_col].name == "id");
    CHECK(Int64s(got, id_col) == Int64s(ref, id_col));
  }
}
// Vortex exports decimals as Decimal128; the scan keeps those of at most 18
// digits in eight bytes and hands filtered rows on compacted. Results must
// match the same queries over the rows held in memory.
void SqlDecimalsAndStringsMatchTable(Session& s, const TempDir& dir) {
  const auto path = dir.File("sql_decimals.vortex");
  const auto source = Ids(s, 6000).Select({
      Col("id"),
      Col("id").Modulo(Lit(int64_t{7})).Alias("g"),
      NullEveryTenth(Col("id").Subtract(Lit(int64_t{3000})).Cast(Type::Decimal128(12, 2)), Type::Decimal128(12, 2))
          .Alias("small"),
      Col("id").Multiply(Lit(int64_t{100000000000000})).Subtract(Lit(int64_t{300000000000000000}))
          .Cast(Type::Decimal128(18, 0)).Alias("big"),
      Col("id").Cast(Type::Decimal128(30, 4)).Alias("wide"),
      NullEveryTenth(Col("id").Cast(Type::Utf8), Type::Utf8).Alias("text"),
  });
  WriteVortex(source, path);
  s.RegisterTable("decimals_ref", source.Collect());
  const auto table = "read_vortex(" + Quote(path) + ")";
  for (const std::string& query : {
           "SELECT g, sum(small) AS s, sum(big) AS b, sum(wide) AS w, sum(small * (1 - small)) AS p, "
           "count(text) AS n, min(text) AS t FROM {} WHERE id % 3 <> 0 GROUP BY g",
           "SELECT id, small, big, wide, text FROM {} WHERE id % 5 = 1",
           "SELECT g, avg(octet_length(text)) AS n, count(*) AS c FROM {} WHERE text <> '' GROUP BY g",
           "SELECT text, max(octet_length(text)) AS n FROM {} WHERE text LIKE '1%2' GROUP BY text",
           "SELECT id, octet_length(text) AS n FROM {}",
           "SELECT id, text FROM {} WHERE text LIKE '%2%' AND (text IS NULL OR lower(text) <> '2')",
           "SELECT sum(small * big) AS p, max(big) AS m FROM {} WHERE small > 0",
           "SELECT small, big, text FROM {}",
       }) {
    auto with = [&](const std::string& name) {
      auto sql = query;
      sql.replace(sql.find("{}"), 2, name);
      return s.Sql(sql).Collect();
    };
    const auto got = with(table), ref = with("decimals_ref");
    CHECK(got.num_rows() == ref.num_rows() && got.num_rows() > 0);
    CHECK(SameRows(s.FromTable(got), s.FromTable(ref)));
  }
}
}  // namespace

int main() {
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 64 << 20);
  EnableVortexSql(session);
  TempDir dir;
  RUN(ReadVortexFileAndList(session, dir));
  RUN(DenseGroups(session, dir));
  RUN(SelectiveFilters(session, dir));
  RUN(DeferredStringSearch(session, dir));
  RUN(DeferredSearchCandidatesWithByteLengths(session, dir));
  RUN(ReadVortexDirectorySorted(session, dir));
  RUN(CopyFormatVortexRoundTrip(session, dir));
  RUN(RegisterVortexTable(session, dir));
  RUN(NotEnabledMessage(runtime, dir));
  RUN(PathWithSpacesAndUnicode(session, dir));
  RUN(JoinAfterGroupedMembership(session, dir));
  RUN(SqlLateTopK(session, dir));
  RUN(SqlDecimalsAndStringsMatchTable(session, dir));
  std::cout << "vortex sql tests passed\n";
}
