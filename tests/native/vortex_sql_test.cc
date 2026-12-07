// SPDX-License-Identifier: MIT
// SQL entry points for Vortex: read_vortex, COPY ... (FORMAT VORTEX) and
// RegisterVortex, alongside unchanged Parquet SQL support.
#include "quixote/sql.h"
#include "quixote/vortex.h"
#include "runtime_factory.h"
#include "vortex_fixture.h"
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
}  // namespace

int main() {
  auto runtime = MakeTestRuntime({2, 1, 256 << 20});
  Session session(runtime, 64 << 20);
  EnableVortexSql(session);
  TempDir dir;
  ReadVortexFileAndList(session, dir);
  ReadVortexDirectorySorted(session, dir);
  CopyFormatVortexRoundTrip(session, dir);
  RegisterVortexTable(session, dir);
  NotEnabledMessage(runtime, dir);
  PathWithSpacesAndUnicode(session, dir);
  SqlLateTopK(session, dir);
  std::cout << "vortex sql tests passed\n";
}
