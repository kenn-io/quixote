// SPDX-License-Identifier: MIT
// Scans tables that Lance's own writer made (tests/fixtures/lance). Needs libquixote_lance, see QUIXOTE_LANCE_LIBRARY.
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <iostream>

#include "array_fixture.h"
#include "check.h"
#include "file_error.h"
#include "lance/scan_plan.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/lance.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime_factory.h"

using namespace quixote;
using detail::lance::ScanSizes;

// The cache of Lance frees its entries later, on whichever thread comes by, and at the end of a process some are left.
extern "C" const char* __lsan_default_suppressions() { return "leak:libquixote_lance"; }

namespace {
std::filesystem::path fixtures;

struct Engine {
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({4, 2, 64 << 20});
  Session session{runtime, 32 << 20};
  Query Scan(const std::string& name, std::optional<std::vector<std::string>> columns = {}, std::optional<uint64_t> version = {},
             const ScanSizes& sizes = {}) {
    auto scan = detail::lance::MakeLanceScan((fixtures / name).string(), columns, version, sizes);
    return detail::QueryAccess::Make(session, std::make_shared<detail::Input>(std::move(scan)));
  }
};

// The ids that a version of the table still has, in order.
std::vector<int64_t> Ids(uint64_t version) {
  std::vector<int64_t> ids;
  const auto keep = [&](int64_t id) {
    if (version == 1 || id >= 900) return true;
    const auto row = id % 300;
    return id / 300 != 1 && row % 10 != 3 && !(id / 300 == 2 && row >= 50 && row < 110);
  };
  for (int64_t id = 0; id < (version < 3 ? 900 : 1050); ++id)
    if (keep(id)) ids.push_back(id);
  return ids;
}

// What the README says about the rows of `history`, as SQL over their ids.
std::string Expected(uint64_t version) {
  std::string values;
  for (const auto id : Ids(version)) values += (values.empty() ? "(" : ",(") + std::to_string(id) + ")";
  return "SELECT CAST(id AS BIGINT) AS id, CASE WHEN id % 13 <> 0 THEN CAST(id * 7919 % 1000 AS INTEGER) END AS k, "
         "CASE WHEN id % 11 <> 0 THEN 'name ' || CAST(id % 700 AS VARCHAR) END AS name, "
         "CAST(CAST(id * 25 - 1000 AS DECIMAL(18, 0)) / 100 AS DECIMAL(12, 2)) AS price, "
         "'" + std::string(version == 4 ? "new " : "old ") + "' || CAST(id AS VARCHAR) AS note FROM (VALUES " + values + ") t(id)";
}

void Same(const Query& got, const Query& wanted, const std::string& what) {
  const auto rows = got.Collect().num_rows(), expected = wanted.Collect().num_rows();
  const auto extra = got.Except(wanted, true).Collect().num_rows();
  if (rows != expected || extra) {
    std::cerr << what << ": " << rows << " rows instead of " << expected << ", " << extra << " wrong\n";
    std::exit(1);
  }
}

const std::vector<std::string> kTables{"history-2.2.lance", "history-2.3.lance"};
const std::vector<std::string> kPlain{"id", "k", "name", "price", "note"};
// Sizes at which each claim, batch and fetch is only a few rows.
constexpr ScanSizes kSmall{.cache_bytes = 1 << 20, .claim_bytes = 4096, .batch_bytes = 512, .min_rows = 16, .max_rows = 64, .sample_rows = 32};

void EveryVersion() {
  Engine e;
  for (const auto& name : kTables)
    for (uint64_t version = 1; version <= 4; ++version)
      for (const auto& sizes : {ScanSizes{}, kSmall}) {
        const auto wanted = e.session.Sql(Expected(version));
        Same(e.Scan(name, kPlain, version, sizes), wanted, name + " version " + std::to_string(version));
        if (version == 4) Same(e.Scan(name, kPlain, {}, sizes), wanted, name + " latest");
      }
}

// Rows come in the order of the table, without the deleted ones, also when many contexts read small pieces.
void Order() {
  Engine e;
  for (const auto& name : kTables) {
    const auto table = e.Scan(name, {{"id"}}, {}, kSmall).Collect();
    const auto ids = Ids(4);
    CHECK(Values(table) == std::vector<Cell>(ids.begin(), ids.end()));
  }
}

void ListsAndVectors() {
  Engine e;
  for (const auto& name : kTables) {
    const auto scan = e.Scan(name, {{"id", "v", "tags"}}, {}, kSmall);
    CHECK(scan.schema().fields[1].type == Type::List(Field{"item", Type::Float32}));
    const auto table = scan.Select({Col("id"), Col("v").ListLength().Alias("n"), Col("v").ListElement(2).Cast(Type::Int64).Alias("third"),
                                    Col("v").ListElement(1).IsNull().Cast(Type::Int64).Alias("second_is_null"),
                                    Col("tags").ListLength().Alias("tags"), Col("tags").ListElement(2).Alias("last_tag")}).Collect();
    const auto id = Values(table, 0), n = Values(table, 1), third = Values(table, 2), null = Values(table, 3),
               tags = Values(table, 4), last = Values(table, 5);
    CHECK(id.size() == Ids(4).size());
    for (size_t i = 0; i < id.size(); ++i) {
      const auto row = *id[i];
      CHECK(n[i] == (row % 17 ? Cell{4} : Cell{}) && third[i] == (row % 17 ? Cell{-row} : Cell{}) && null[i] == Cell{1});
      CHECK(tags[i] == (row % 7 ? Cell{row % 4} : Cell{}) && last[i] == (row % 7 && row % 4 == 3 ? Cell{row + 2} : Cell{}));
    }
  }
}

// Each query must answer like the same one over the rows in memory, whichever way the scan reads.
void Queries() {
  Engine e;
  const std::vector<std::string> queries{
      "SELECT * FROM t WHERE id < 0", "SELECT * FROM t WHERE id = 777", "SELECT * FROM t WHERE k < 40",
      "SELECT * FROM t WHERE k < 330", "SELECT * FROM t WHERE k > 100", "SELECT * FROM t WHERE id > 850",
      "SELECT * FROM t WHERE k IS NULL", "SELECT * FROM t WHERE name LIKE 'name 1%'", "SELECT * FROM t WHERE price > 200.5",
      "SELECT * FROM t WHERE k < 500 AND name IS NOT NULL AND note LIKE '%1'",
      "SELECT note, price FROM t WHERE k < 100", "SELECT k FROM t WHERE k < 100", "SELECT note, k + 1 AS x FROM t WHERE 1000 / (k + 1) > 20",
      "SELECT * FROM t ORDER BY k, id LIMIT 20", "SELECT * FROM t WHERE k > 500 ORDER BY price DESC LIMIT 7",
      "SELECT * FROM t ORDER BY id LIMIT 30 OFFSET 200", "SELECT k, sum(price) AS s, max(id) AS m FROM t GROUP BY k",
      "SELECT name, sum(price) AS s FROM t WHERE id > 600 GROUP BY name", "SELECT sum(price) AS s, min(k) AS m, count(name) AS c FROM t",
      "SELECT sum(price) AS s FROM t WHERE k < 50", "SELECT DISTINCT name FROM t", "SELECT count(*) AS n FROM t WHERE name = 'name 5'",
      "SELECT a.id, b.note FROM t a JOIN t b ON a.k = b.id WHERE b.price < 50",
      "SELECT id, row_number() OVER (ORDER BY id) AS r FROM t WHERE k < 300",
  };
  for (const auto& name : kTables)
    for (const uint64_t version : {1, 4}) {
      const auto memory = e.session.FromTable(e.session.Sql(Expected(version)).Collect());
      for (const auto& sizes : {ScanSizes{}, kSmall})
        for (const auto& query : queries)
          Same(e.session.Sql(query, {{"t", e.Scan(name, kPlain, version, sizes)}}), e.session.Sql(query, {{"t", memory}}),
               name + " version " + std::to_string(version) + ": " + query);
    }
}

void CountWithoutReading() {
  Engine e;
  // The files of the data are not needed for the number of rows.
  const auto copy = std::filesystem::path(std::getenv("TMPDIR") ? std::getenv("TMPDIR") : "/tmp") / ("lance-count-" + std::to_string(getpid()));
  std::filesystem::copy(fixtures / kTables[0], copy, std::filesystem::copy_options::recursive);
  std::filesystem::remove_all(copy / "data");
  const auto scan = ScanLance(e.session, copy.string());
  const auto count = scan.Select({Lit(int64_t{1}).Count().Alias("n")}).Collect();
  CHECK(Values(count) == std::vector<Cell>{static_cast<int64_t>(Ids(4).size())});
  // Reading a value does need them, and the error names the table.
  std::string error;
  try {
    (void)scan.Collect();
  } catch (const EngineError& caught) {
    CHECK(caught.code() == ErrorCode::IO);
    error = caught.what();
  }
  std::filesystem::remove_all(copy);
  CHECK(error.find(copy.string()) != std::string::npos);
}

template <class F>
std::string Fails(ErrorCode code, F&& call, int line = __builtin_LINE()) {
  try {
    call();
  } catch (const EngineError& error) {
    if (error.code() != code) std::cerr << "other code: " << error.what() << "\n";
    CHECK(error.code() == code);
    return error.what();
  }
  std::cerr << "no error in line " << line << "\n";
  std::exit(1);
}

// The columns that a condition does not name are read only for the rows that pass. So it does not matter that the files of
// one are gone until a row passes.
void OnlyPassingRowsAreFetched() {
  Engine e;
  const auto copy = std::filesystem::path(std::getenv("TMPDIR") ? std::getenv("TMPDIR") : "/tmp") / ("lance-fetch-" + std::to_string(getpid()));
  std::filesystem::copy(fixtures / kTables[0], copy, std::filesystem::copy_options::recursive);
  const auto run = [&](const std::string& query) { return e.session.Sql(query, {{"t", ScanLance(e.session, copy.string())}}).Collect().num_rows(); };
  // In the last version `note` has files of its own. They are those without which `id` can still be read.
  std::vector<std::filesystem::path> files;
  for (const auto& file : std::filesystem::directory_iterator(copy / "data")) files.push_back(file.path());
  for (const auto& file : files) {
    const auto aside = copy / "aside";
    std::filesystem::rename(file, aside);
    try {
      (void)run("SELECT id FROM t");
      std::filesystem::remove(aside);
    } catch (const EngineError&) {
      std::filesystem::rename(aside, file);
    }
  }
  CHECK(run("SELECT id, note FROM t WHERE id < 0") == 0);
  CHECK(run("SELECT * FROM t WHERE k > 5000") == 0);
  Fails(ErrorCode::IO, [&] { run("SELECT id, note FROM t WHERE id = 10"); });
  std::filesystem::remove_all(copy);
}

void EmptyTable() {
  Engine e;
  const auto scan = e.Scan("empty.lance");
  CHECK(scan.schema().fields.size() == 8);
  CHECK(scan.Collect().num_rows() == 0);
  CHECK(scan.Filter(Col("id").Greater(Lit(int64_t{1}))).Collect().num_rows() == 0);
  CHECK(Values(scan.Select({Lit(int64_t{1}).Count().Alias("n")}).Collect()) == std::vector<Cell>{0});
}

void Refusals() {
  Engine e;
  const auto path = [](const char* name) { return (fixtures / name).string(); };
  const auto has = [](const std::string& text, std::string_view part) {
    if (text.find(part) == std::string::npos) std::cerr << text << "\n";
    return text.find(part) != std::string::npos;
  };
  for (const char* column : {"wide", "picture"})
    CHECK(has(Fails(ErrorCode::NotImplemented, [&] { ScanLance(e.session, path("unsupported.lance"), {{column}}); }), column));
  Fails(ErrorCode::NotImplemented, [&] { ScanLance(e.session, path("unsupported.lance")); });
  // The columns beside them can be read.
  const auto beside = ScanLance(e.session, path("unsupported.lance"), {{"id", "lasted"}});
  CHECK(beside.schema().fields[1].type == Type::Duration(TimeUnit::Second));
  CHECK(Values(beside.Collect(), 1) == (std::vector<Cell>{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}));
  CHECK(has(Fails(ErrorCode::Invalid, [&] { ScanLance(e.session, path("history-2.2.lance"), {{"nope"}}); }), "nope"));
  CHECK(has(Fails(ErrorCode::Invalid, [&] { ScanLance(e.session, path("history-2.2.lance"), {{"id", "id"}}); }), "duplicate"));
  Fails(ErrorCode::IO, [&] { ScanLance(e.session, path("history-2.2.lance"), {}, {.version = 5}); });
  Fails(ErrorCode::Invalid, [&] { ScanLance(e.session, path("history-2.2.lance"), {}, {.version = 0}); });
  CHECK(has(Fails(ErrorCode::IO, [&] { ScanLance(e.session, path("nothing.lance")); }), "nothing.lance"));
  CHECK(has(Fails(ErrorCode::IO, [&] { ScanLance(e.session, path("README.md")); }), "directory"));
  // A directory without a table in it.
  CHECK(has(Fails(ErrorCode::IO, [&] { ScanLance(e.session, fixtures.string()); }), fixtures.filename().string()));
  Fails(ErrorCode::NotImplemented, [&] { ScanLance(e.session, "s3://bucket/table.lance"); });
}

// Characters that mean something in a URL are parts of a name here.
void NamesOfDirectories() {
  Engine e;
  const auto root = std::filesystem::path(std::getenv("TMPDIR") ? std::getenv("TMPDIR") : "/tmp") / ("lance-names-" + std::to_string(getpid()));
  std::filesystem::create_directories(root);
  for (const char* name : {"with space.lance", "100%25.lance", "a#b?c.lance", "[x]*.lance", "größe.lance", "no-suffix"}) {
    std::filesystem::copy(fixtures / kTables[0], root / name, std::filesystem::copy_options::recursive);
    CHECK(ScanLance(e.session, (root / name).string() + "/", {{"id"}}).Collect().num_rows() == Ids(4).size());
  }
  // A ".." behind a link goes up from where the link leads to.
  std::filesystem::create_directories(root / "far" / "inner");
  std::filesystem::create_directory_symlink(root / "far" / "inner", root / "link");
  std::filesystem::copy(fixtures / kTables[0], root / "t.lance", std::filesystem::copy_options::recursive);
  std::filesystem::copy(fixtures / "empty.lance", root / "far" / "t.lance", std::filesystem::copy_options::recursive);
  CHECK(ScanLance(e.session, (root / "link" / ".." / "t.lance").string()).Collect().num_rows() == 0);
  CHECK(ScanLance(e.session, (root / "far" / ".." / "t.lance").string(), {{"id"}}).Collect().num_rows() == Ids(4).size());
  std::filesystem::remove_all(root);
}

// A damaged file fails the query that reads it, and the next query over a good one works.
void DamagedFiles() {
  Engine e;
  const auto root = std::filesystem::path(std::getenv("TMPDIR") ? std::getenv("TMPDIR") : "/tmp") / ("lance-damage-" + std::to_string(getpid()));
  for (const auto& name : kTables)
    for (const bool cut : {false, true}) {
      std::filesystem::remove_all(root);
      std::filesystem::copy(fixtures / name, root, std::filesystem::copy_options::recursive);
      for (const auto& file : std::filesystem::directory_iterator(root / "data")) {
        const auto size = std::filesystem::file_size(file.path());
        if (cut) {
          std::filesystem::resize_file(file.path(), size / 2);
        } else {
          std::fstream out(file.path(), std::ios::in | std::ios::out | std::ios::binary);
          out.seekp(static_cast<std::streamoff>(size - 8));
          out.write("\xff\xff\xff\xff\xff\xff\xff\xff", 8);
        }
      }
      std::string failure;
      try {
        (void)ScanLance(e.session, root.string()).Collect();
      } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::IO || error.code() == ErrorCode::Internal || error.code() == ErrorCode::NotImplemented);
        failure = error.what();
      }
      CHECK(failure.find(root.string()) != std::string::npos && failure.find(".rs:") == std::string::npos);
      // Only files that say 2.3 can be from the preview.
      CHECK((failure.find("before 16") != std::string::npos) == (name == "history-2.3.lance"));
      CHECK(e.Scan(name, {{"id"}}).Collect().num_rows() == Ids(4).size());
    }
  std::filesystem::remove_all(root);
}

void SqlNames() {
  Engine e;
  const auto table = (fixtures / kTables[1]).string();
  const auto count = "SELECT count(*) AS n FROM read_lance('" + table + "')";
  Fails(ErrorCode::NotImplemented, [&] { e.session.Sql(count); });
  EnableLanceSql(e.session);
  const std::vector<Cell> all{static_cast<int64_t>(Ids(4).size())};
  CHECK(Values(e.session.Sql(count).Collect()) == all);
  Fails(ErrorCode::NotImplemented, [&] { e.session.Sql("SELECT * FROM read_lance(['" + table + "', '" + table + "'])"); });
  Fails(ErrorCode::NotImplemented, [&] { e.session.Execute("COPY (SELECT 1 AS x) TO 'x.lance' (FORMAT LANCE)"); });
  CHECK(!std::filesystem::exists("x.lance"));

  // A registered table is the latest version at each statement.
  const auto copy = std::filesystem::path(std::getenv("TMPDIR") ? std::getenv("TMPDIR") : "/tmp") / ("lance-sql-" + std::to_string(getpid()));
  std::filesystem::copy(table, copy, std::filesystem::copy_options::recursive);
  const auto last = copy / "_versions" / "18446744073709551611.manifest", hidden = copy / "hidden";
  CHECK(std::filesystem::exists(last));
  std::filesystem::rename(last, hidden);
  std::filesystem::remove(copy / "_versions" / "latest_version_hint.json");
  RegisterLance(e.session, "h", copy.string());
  const auto old = "SELECT count(*) AS n FROM h WHERE note LIKE 'old %'";
  CHECK(Values(e.session.Sql(old).Collect()) == all);
  std::filesystem::rename(hidden, last);
  CHECK(Values(e.session.Sql(old).Collect()) == std::vector<Cell>{0});
  std::filesystem::remove_all(copy);
}

// With a small limit a query answers or fails with that error, and all of its memory comes back.
void SmallMemory() {
  auto runtime = MakeTestRuntime({4, 2, 64 << 20});
  int answered = 0, refused = 0;
  for (const uint64_t kilobytes : {16, 64, 256, 1024, 8192}) {
    Session session(runtime, kilobytes << 10);
    try {
      const auto rows = session.Sql("SELECT * FROM t WHERE k < 300", {{"t", ScanLance(session, (fixtures / kTables[0]).string())}}).Collect().num_rows();
      size_t wanted = 0;
      for (const auto id : Ids(4)) wanted += id % 13 && id * 7919 % 1000 < 300;
      CHECK(rows == wanted);
      ++answered;
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::ResourceLimit);
      ++refused;
    }
  }
  CHECK(answered && refused);
}
}  // namespace

int main(int argc, char** argv) {
  CHECK(argc == 2);
  fixtures = argv[1];
  EveryVersion();
  Order();
  ListsAndVectors();
  Queries();
  CountWithoutReading();
  OnlyPassingRowsAreFetched();
  EmptyTable();
  Refusals();
  NamesOfDirectories();
  DamagedFiles();
  SqlNames();
  SmallMemory();
  std::cout << "lance scan tests passed\n";
}
