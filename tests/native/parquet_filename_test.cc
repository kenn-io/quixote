// SPDX-License-Identifier: MIT
// read_parquet(..., filename => true): a last column with the path of the file that has the row.
#include <filesystem>
#include <map>
#include "parquet/file.h"
#include "parquet_files.h"
#include "path_text.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;
using namespace quixote::test;

namespace {
using Lines = std::vector<std::string>;

struct Files : Directory {
  Session session{MakeTestRuntime({.cpu_threads = 2})};
  Files() { EnableParquetSql(session); }
  // As a pattern gives it, so with the separators of the system.
  std::string Path(const std::string& name) const { return detail::PathText((dir / name).make_preferred()); }
  std::string Put(const std::string& name, const std::string& sql) const {
    WriteParquet(session.Sql(sql), Path(name));
    return Path(name);
  }
  Lines Ask(const std::string& sql) const { return Rows(session.Sql(sql).Collect()); }
  std::string Refused(const std::string& sql) const { return Fails(ErrorCode::Invalid, [&] { session.Sql(sql).Collect(); }); }
};
bool Has(const std::string& text, const std::string& part) {
  if (text.find(part) != text.npos) return true;
  std::fprintf(stderr, "\"%s\" does not have \"%s\"\n", text.c_str(), part.c_str());
  return false;
}
Lines Names(const Query& query) {
  Lines names;
  for (const auto& field : query.schema().fields) names.push_back(field.name);
  return names;
}

void EachRowHasThePathOfItsFile() {
  Files files;
  const auto a = files.Put("a.parquet", "SELECT 1 AS x, 'one' AS s UNION ALL SELECT 2, NULL");
  const auto b = files.Put("b.parquet", "SELECT 3 AS x, 'three' AS s");
  const auto all = "read_parquet('" + files.Path("*.parquet") + "', filename => true)";
  const auto query = files.session.Sql("SELECT * FROM " + all + " ORDER BY x");
  CHECK(Names(query) == (Lines{"x", "s", "filename"}));
  CHECK(query.schema().fields[2].type == Type::Utf8);
  CHECK(Rows(query.Collect()) == (Lines{"1|one|" + a, "2|null|" + a, "3|three|" + b}));
  CHECK(files.Ask("SELECT filename, count(*) AS n, sum(x) AS s FROM " + all + " GROUP BY filename ORDER BY filename") == (Lines{a + "|2|3", b + "|1|3"}));
  CHECK(files.Ask("SELECT DISTINCT filename FROM " + all + " ORDER BY 1") == (Lines{a, b}));
  CHECK(files.Ask("SELECT x FROM " + all + " WHERE filename LIKE '%b.parquet'") == Lines{"3"});
  // One file, a list with the same file twice, another name, and none.
  CHECK(files.Ask("SELECT * FROM read_parquet('" + b + "', filename = true)") == Lines{"3|three|" + b});
  CHECK(files.Ask("SELECT x, filename FROM read_parquet(['" + b + "', '" + b + "'], filename := TRUE)") == (Lines{"3|" + b, "3|" + b}));
  CHECK(Names(files.session.Sql("SELECT * FROM read_parquet('" + b + "', filename => 'From')")) == (Lines{"x", "s", "From"}));
  CHECK(Names(files.session.Sql("SELECT * FROM read_parquet('" + b + "', filename => false)")) == (Lines{"x", "s"}));
  // A statement that reads the same files with and without it.
  CHECK(files.Ask("SELECT n.filename, p.* FROM " + all + " AS n JOIN read_parquet('" + files.Path("*.parquet") + "') AS p ON n.x = p.x WHERE p.s = 'one'") == Lines{a + "|1|one"});
}

// The paths are as the query has them, also if they are relative.
void ARelativePathStaysOne() {
  Files files;
  files.Put("a.parquet", "SELECT 1 AS x");
  const auto before = std::filesystem::current_path();
  std::filesystem::current_path(files.dir);
  const auto one = files.Ask("SELECT filename FROM read_parquet('a.parquet', filename => true)");
  const auto two = files.Ask("SELECT filename FROM read_parquet(['a.parquet', 'a.parquet'], filename => true)");
  std::filesystem::current_path(before);
  CHECK(one == Lines{"a.parquet"});
  CHECK(two == (Lines{"a.parquet", "a.parquet"}));
}

void AFilterSkipsTheOtherFiles() {
  Files files;
  for (int i = 0; i < 4; ++i) files.Put(std::to_string(i) + ".parquet", "SELECT range + " + std::to_string(10 * i) + " AS x FROM range(10)");
  const auto query = files.session.Sql("SELECT sum(x) AS s FROM read_parquet('" + files.Path("*.parquet") + "', filename => true) WHERE filename = '" +
                                       files.Path("2.parquet") + "'");
  const auto result = query.Collect({.profile = true});
  CHECK(Rows(result) == Lines{"245"});
  uint64_t total = 0, pruned = 0;
  for (const auto& op : result.profile()->operators) total += op.row_groups_total, pruned += op.row_groups_pruned;
  const auto counts = std::to_string(pruned) + " of " + std::to_string(total);
  if (counts != "3 of 4") std::fprintf(stderr, "skipped %s\n%s\n%s\n", counts.c_str(), query.Explain().c_str(), result.profile()->Summary().c_str());
  CHECK(counts == "3 of 4");
}

// Together with union_by_name it comes after the columns of all files.
void FilesWithOtherColumns() {
  Files files;
  const auto a = files.Put("a.parquet", "SELECT 1::INTEGER AS x, 2 AS y");
  const auto b = files.Put("b.parquet", "SELECT 2.5::DOUBLE AS x, 'three' AS z");
  const auto query = files.session.Sql("SELECT * FROM read_parquet('" + files.Path("*.parquet") + "', union_by_name => true, filename => true) ORDER BY filename");
  CHECK(Names(query) == (Lines{"x", "y", "z", "filename"}));
  CHECK(files.Ask("SELECT x, y, z, filename FROM read_parquet('" + files.Path("*.parquet") + "', filename => true, union_by_name => true) ORDER BY filename") ==
        (Lines{"1.000000|2|null|" + a, "2.500000|null|three|" + b}));
  // Without it, the columns that differ cannot be read, and the others can.
  std::filesystem::create_directory(files.dir / "more");
  const auto c = files.Put("more/c.parquet", "SELECT 1 AS x, 2 AS y"), d = files.Put("more/d.parquet", "SELECT 'text' AS x, 4 AS y");
  CHECK(files.Ask("SELECT y, filename FROM read_parquet('" + files.Path("more") + "', filename => true) ORDER BY y") == (Lines{"2|" + c, "4|" + d}));
}

void WhatIsRefused() {
  Files files;
  const auto path = files.Put("a.parquet", "SELECT 1 AS x, 'mine' AS \"Filename\"");
  const auto from = [&](const std::string& options) { return "SELECT x FROM read_parquet('" + path + "', " + options + ")"; };
  CHECK(Has(files.Refused(from("filename => true")), "because the files have a column 'Filename'. Give it another name"));
  CHECK(Has(files.Refused(from("filename => 'X'")), "because the files have a column 'x'"));
  CHECK(files.Ask("SELECT filename, source FROM read_parquet('" + path + "', filename => 'source')") == Lines{"mine|" + path});
  for (const std::string bad : {"''", "1", "NULL", "$1"})
    CHECK(Has(files.Refused(from("filename => " + bad)), "filename is TRUE, FALSE or the name of the column in quotes"));
  CHECK(Has(files.Refused(from("filename => true, filename => 'b'")), "read_parquet gets 'filename' twice"));
}

// A session keeps the footers of files for its next statements. They must not mix up the options.
void KeptFooters() {
  detail::parquet_scan::footer_clock_ahead = std::chrono::hours(1);
  Files files;
  const auto a = files.Put("a.parquet", "SELECT 1 AS x"), b = files.Put("b.parquet", "SELECT 2 AS x");
  for (const auto& [paths, rows] : std::map<std::string, Lines>{{"'" + a + "'", {"1|" + a}}, {"['" + a + "', '" + b + "']", {"1|" + a, "2|" + b}}})
    for (int again = 0; again < 3; ++again) {
      CHECK(files.Ask("SELECT * FROM read_parquet(" + paths + ", filename => true) ORDER BY x") == rows);
      CHECK(Names(files.session.Sql("SELECT * FROM read_parquet(" + paths + ", filename => 'f')")) == (Lines{"x", "f"}));
      CHECK(Names(files.session.Sql("SELECT * FROM read_parquet(" + paths + ")")) == Lines{"x"});
    }
  // A file that has changed is read anew.
  std::filesystem::remove(a);
  files.Put("a.parquet", "SELECT 7 AS x UNION ALL SELECT 8");
  CHECK(files.Ask("SELECT * FROM read_parquet('" + a + "', filename => true) ORDER BY x") == (Lines{"7|" + a, "8|" + a}));
}
}  // namespace

int main() {
  RUN(EachRowHasThePathOfItsFile());
  RUN(ARelativePathStaysOne());
  RUN(AFilterSkipsTheOtherFiles());
  RUN(FilesWithOtherColumns());
  RUN(WhatIsRefused());
  RUN(KeptFooters());
}
