// SPDX-License-Identifier: MIT
// What the planner learns from a few rows of Parquet files: how many rows a condition leaves, if the footers do not tell. Seen in which side
// of a join is kept and in the estimates. The answers of joins are in tests/sql.
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <map>
#include <memory>
#include <random>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "parquet_files.h"
#include "plans.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "run_test.h"
#include "sql/cardinality.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::test;
using namespace plans;

namespace {
// Trips of twelve months, a file for each. One in a thousand is a refund, with a negative total. One in a hundred is long, and a single one
// is so long that the bounds of a file say nothing about the others. Each trip with rate 2 costs 52. Only the later months have surcharges.
constexpr double kTrips = 120'000;
const std::string kMade =
    "SELECT i AS id, i % 250 AS place, CASE WHEN i * 7919 % 1000 = 7 THEN -1 ELSE 1 END * (5 + i % 40)::DOUBLE AS total, "
    "CASE WHEN i % 10000 = 77 THEN 1000000 WHEN i * 7907 % 100 = 3 THEN 25 ELSE 1 + i % 9 END::DOUBLE AS miles, "
    "CASE WHEN i * 7901 % 30 = 4 THEN 2 ELSE 1 END::DOUBLE AS rate, CASE WHEN i * 7901 % 30 = 4 THEN 52 ELSE 6 + i % 90 END::DOUBLE AS fare, "
    "CASE WHEN i >= 60000 AND i % 10 = 3 THEN 2.5 ELSE 0 END::DOUBLE AS surcharge, "
    "CASE WHEN i * 7919 % 1000 = 7 THEN 'trip ' || i || ' is void' ELSE 'trip ' || i END AS note, i::DOUBLE AS sorted FROM range(120000) AS r(i)";

struct Trips {
  Trips() {
    Session session(Runtime::Make({4, 2, uint64_t{1} << 30}), 512 << 20);
    session.Execute("CREATE TABLE trips AS " + kMade);
    for (int month = 0; month < 12; ++month)
      WriteParquet(session.Sql("SELECT * FROM trips WHERE id BETWEEN " + std::to_string(month * 10000) + " AND " + std::to_string(month * 10000 + 9999)),
                   File(month), {.row_group_rows = 5000, .page_rows = 1000});
    std::filesystem::create_directory(folder.dir / "one");
    WriteParquet(session.Sql("SELECT * FROM trips"), (folder.dir / "one" / "all.parquet").string(), {.row_group_rows = 60000, .page_rows = 1000});
  }
  std::string File(int month) const {
    std::filesystem::create_directories(folder.dir / "months");
    return (folder.dir / "months" / ((month < 10 ? "0" : "") + std::to_string(month) + ".parquet")).string();
  }
  void Open(Session& session, const std::string& of) const {
    EnableParquetSql(session);
    session.Execute("CREATE VIEW trips AS SELECT * FROM read_parquet('" + (folder.dir / of / "*.parquet").generic_string() + "')");
  }
  Directory folder;
};

struct FewRowsMatter {
  FewRowsMatter() { sql::RowsWorthAFileLook() = 6000; }
  ~FewRowsMatter() { sql::RowsWorthAFileLook() = rows, sql::MemoryOfFileLook() = memory; }
  const uint64_t rows = sql::RowsWorthAFileLook(), memory = sql::MemoryOfFileLook();
};

double Guess(const Query& query, bool files = true) {
  sql::FileLooks looks;
  return sql::EstimateQueryStats(query, {}, true, files ? &looks : nullptr).rows;
}
double Guess(Session& session, const std::string& sql, bool files = true) { return Guess(session.Sql(sql), files); }

// Each refund has one trip. A join that expects as many of both can keep any of them, so it is tried both ways round.
void TheFewAreKept(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  for (const std::string of : {"months", "one"}) {
    Session session(runtime, 256 << 20);
    trips.Open(session, of);
    for (const std::string from : {"trips AS a JOIN trips AS b", "trips AS b JOIN trips AS a"})
      for (const std::string few : {"a.total < 0 AND b.total > 0", "a.note LIKE '%void%' AND b.note LIKE 'trip%'", "a.miles > 20 AND b.miles < 20"}) {
        const auto sql = "SELECT count(*) AS n FROM " + from + " ON a.id = b.id + 1 AND a.place = b.place + 1 WHERE " + few;
        const auto rows = few[2] == 'm' ? 1212u : 120u;
        Check(session, {{.sql = sql, .built = std::vector<uint64_t>{rows}}});
      }
  }
}

void HowManyPass(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  for (const std::string of : {"months", "one"}) {
    Session session(runtime, 256 << 20);
    trips.Open(session, of);
    for (const auto& [condition, rows, off] : std::vector<std::tuple<std::string, double, double>>{
             {"total < 0", 120, 3}, {"total > 0", 119'880, 1.01}, {"miles > 20", 1'212, 2}, {"note LIKE '%void%'", 120, 3},
             // Two conditions that say nearly the same. Alone, each leaves a thirtieth.
             {"rate = 2.0 AND fare = 52.0", 4'000, 1.5},
             // The first half of the files has none.
             {"surcharge > 0", 6'000, 2},
             // In a sorted file, all rows of a place pass or none. The footers rule out the other row groups, and the look goes to eight places in
             // those that are left. So it is right to about an eighth of them.
             {"sorted < 9000.5 AND total > 0", 8'991, 1.5}, {"sorted BETWEEN 60000 AND 79999.5 AND total > 0", 19'980, 1.5}})
      if (const auto guess = Guess(session, "SELECT * FROM trips WHERE " + condition); guess > rows * off || guess < rows / off)
        throw std::runtime_error(of + ", " + condition + ": " + std::to_string(guess) + " rows in place of " + std::to_string(rows));
    // No row has this number, and the footers do not know that. The planner has seen about 8,000, so there can be some.
    const auto none = Guess(session, "SELECT * FROM trips WHERE total = 5.5");
    CHECK(none > kTrips / 8192 && none < 12 * kTrips / 8192);
    // It takes the same for a range that lies between two places of a sorted file. There it is too little, but such a part is small as well.
    const auto between = Guess(session, "SELECT * FROM trips WHERE sorted BETWEEN 62000 AND 62999 AND total > 0");
    CHECK(between > 1 && between < 2 * 999);
    const auto all = Guess(session, "SELECT * FROM trips WHERE total <> 5.5");
    CHECK(all < kTrips && all > 0.99 * kTrips);
    // The bounds of a whole number tell enough, and so nothing is read.
    CHECK(Guess(session, "SELECT * FROM trips WHERE id < 1200") == Guess(session, "SELECT * FROM trips WHERE id < 1200", false));
  }
}

// Each part of the rows counts for as much as it has. Nearly all rows of the largest file pass, and hardly one of the others. A few do otherwise
// in each, so the footers say nothing.
void LargeAndSmallFiles(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  EnableParquetSql(session);
  const auto folder = trips.folder.dir / "sizes";
  std::filesystem::create_directory(folder);
  int first = 0;
  for (const int rows : {12'000, 90'000, 12'000, 6'000}) {
    const std::string usual = rows == 90'000 ? "1.5" : "3.5", other = rows == 90'000 ? "3.5" : "1.5";
    WriteParquet(session.Sql("SELECT i AS id, CASE WHEN i % 5000 = 4000 THEN " + other + " ELSE " + usual + " END::DOUBLE AS price FROM range(" + std::to_string(rows) + ") AS r(i)"),
                 (folder / (std::to_string(first++) + ".parquet")).string(), {.row_group_rows = 90'000, .page_rows = 1000});
  }
  session.Execute("CREATE VIEW prices AS SELECT * FROM read_parquet('" + (folder / "*.parquet").generic_string() + "')");
  const auto guess = Guess(session, "SELECT * FROM prices WHERE price < 2");
  CHECK(guess > 0.65 * kTrips && guess < 0.9 * kTrips);
}

// Where all places lie in one packed page, there is only its beginning to see. The same rows again say nothing new, and alone they are too few.
void OnePage(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  trips.Open(session, "one");
  for (const uint32_t group : {120'000u, 60'000u}) {
    const auto path = (trips.folder.dir / ("pages-of-" + std::to_string(group) + ".parquet")).string();
    WriteParquet(session.Sql("SELECT id, total FROM trips"), path, {.compression = ParquetCompression::Zstd, .row_group_rows = group, .page_rows = group});
    Session reader(runtime, 256 << 20);
    RegisterParquet(reader, "page", path);
    const std::string few = "SELECT * FROM page WHERE total < 0", none = "SELECT * FROM page WHERE total = 5.5";
    if (group == 120'000u) CHECK(Guess(reader, few) == Guess(reader, few, false));
    else CHECK(Guess(reader, few) < 500 && Guess(reader, none) == 3 * kTrips / 2048);
  }
}

// The planner unpacks only the beginning of a page. What it reads there is the same for each way to pack and to write the values, with and
// without NULLs. Texts can be longer there than in the rest of the page. Then it does not go by that place.
void BeginningsOfPages(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  session.Execute("CREATE TABLE made AS SELECT id, total, miles, CASE WHEN id % 3 > 0 THEN total END AS some, total::DECIMAL(9, 2) AS price, "
                  "CASE WHEN id % 5000 < 1500 THEN repeat('long ', 40) ELSE '' END || note AS note, CASE WHEN id % 3 > 0 THEN note END AS notes FROM (" + kMade + ") AS t");
  const auto folder = trips.folder.dir / "packed";
  std::filesystem::create_directory(folder);
  std::map<std::string, double> first;
  for (const auto compression : {ParquetCompression::Uncompressed, ParquetCompression::Snappy, ParquetCompression::Zstd, ParquetCompression::Lz4Raw,
                                 ParquetCompression::Gzip}) {
    const auto path = (folder / (std::to_string(static_cast<int>(compression)) + ".parquet")).string();
    WriteParquet(session.Sql("SELECT * FROM made"), path, {.compression = compression, .row_group_rows = 20000, .page_rows = 5000});
    Session reader(runtime, 256 << 20);
    RegisterParquet(reader, "made", path);
    for (const auto& [condition, rows] : std::vector<std::pair<std::string, double>>{
             {"total < 0", 120}, {"some < 0", 80}, {"price < 0", 120}, {"miles > 20 AND total > 0", 1210}, {"note LIKE '%void%'", 120}, {"notes LIKE '%void%'", 80},
             {"note LIKE '%void%' AND total < 0", 120}, {"some > 0 AND notes LIKE 'trip%'", 79'920}}) {
      const auto guess = Guess(reader, "SELECT * FROM made WHERE " + condition);
      const auto known = first.emplace(condition, guess).first->second;
      if (guess != known || guess > 4 * rows || guess < rows / 4)
        throw std::runtime_error(path + ", " + condition + ": " + std::to_string(guess) + " rows, and first " + std::to_string(known) + ", in place of " + std::to_string(rows));
    }
  }
}

// A query over the same files has the same plan each time.
void TheSameEachTime(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  trips.Open(session, "months");
  for (const std::string condition : {"total < 0", "miles > 20 AND fare > 50", "note LIKE '%7%'"}) {
    const auto first = Guess(session, "SELECT * FROM trips WHERE " + condition);
    CHECK(first != Guess(session, "SELECT * FROM trips WHERE " + condition, false));
    for (int i = 0; i < 20; ++i) CHECK(Guess(session, "SELECT * FROM trips WHERE " + condition) == first);
  }
}

// Whatever goes wrong while the planner looks, the query is planned as if it had not. If it meets the same trouble, it fails by itself.
void NothingFailsWhilePlanning(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  trips.Open(session, "months");
  const std::string sql = "SELECT * FROM trips WHERE total < 0";
  const auto usual = Guess(session, sql, false), seen = Guess(session, sql);
  CHECK(seen < usual / 10);
  const auto planned = session.Sql(sql);
  const auto guess = [&] { return Guess(planned); };

  // A page does not fit into the memory that a look may take.
  sql::MemoryOfFileLook() = 1000;
  CHECK(guess() == usual);
  sql::MemoryOfFileLook() = 64 << 20;
  CHECK(guess() == seen);

  // A condition that can fail is not tried, also not where another one leaves no row to fail on.
  CHECK(Guess(session, "SELECT * FROM trips WHERE 10 // (place - 7) > 1 AND total < 0") < usual / 10);
  CHECK(session.Sql("SELECT count(*) AS n FROM trips WHERE place <> 7 AND 10 // (place - 7) > 1 AND total < 0").Collect().num_rows() == 1);

  // The file was written again, is shorter, or is gone since the query was planned. One of the eight places is in the seventh month.
  const auto path = trips.File(6);
  const auto whole = Load(path);
  Save(path, *whole);
  CHECK(guess() == usual);
  Save(path, std::span(*whole).first(whole->size() / 2));
  CHECK(guess() == usual);
  std::filesystem::remove(path);
  CHECK(guess() == usual);
  // A single file stays open, and is asked as well.
  {
    Session other(runtime, 256 << 20);
    trips.Open(other, "one");
    const auto one = other.Sql(sql);
    const auto before = Guess(one);
    CHECK(before < usual / 10);
    const auto all = trips.folder.dir / "one" / "all.parquet";
    const auto bytes = Load(all);
    auto changed = *bytes;
    changed[changed.size() / 2] ^= std::byte{1};
    Save(all, std::span(changed).first(changed.size() - 1));
    CHECK(Guess(one) == usual);
    Save(all, *bytes);
  }
  // Its pages are damaged, and its footer is not.
  auto damaged = *whole;
  std::fill(damaged.begin() + 4, damaged.begin() + static_cast<std::ptrdiff_t>(damaged.size() * 3 / 4), std::byte{0xa5});
  Save(path, damaged);
  CHECK(Guess(session, sql) == usual);
  const auto broken = session.Sql("SELECT count(*) AS n FROM trips AS a JOIN trips AS b ON a.id = b.id + 1 WHERE a.total < 0 AND b.total > 0");
  bool failed = false;
  try { (void)broken.Collect(); }
  catch (const EngineError&) { failed = true; }
  CHECK(failed);
  Save(path, *whole);
  CHECK(Guess(session, sql) == seen);
}

// Some bytes of a file are wrong. Whatever the planner makes of its pages, it plans the query, and stays in its memory.
void DamagedPages(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  std::mt19937 random(7);
  const auto folder = trips.folder.dir / "packed";
  for (const auto& file : std::filesystem::directory_iterator(folder)) {
    const auto whole = Load(file.path());
    // The footer and its length are at the end.
    uint32_t footer;
    std::memcpy(&footer, whole->data() + whole->size() - 8, sizeof(footer));
    const auto pages = whole->size() - 8 - footer;
    const auto path = trips.folder.dir / "damaged.parquet";
    for (int i = 0; i < 60; ++i) {
      auto damaged = *whole;
      for (int n = 1 + static_cast<int>(random() % 200); n > 0; --n) damaged[4 + random() % (pages - 4)] = static_cast<std::byte>(random());
      Save(path, damaged);
      Session session(runtime, 256 << 20);
      RegisterParquet(session, "made", path.string());
      for (const std::string condition : {"total < 0 AND note LIKE '%void%'", "some > 0", "notes LIKE 'trip%' AND price > 0"}) {
        const auto guess = Guess(session, "SELECT * FROM made WHERE " + condition);
        CHECK(guess > 0 && guess <= kTrips);
      }
    }
  }
}

// Only the application knows how long it takes to read from its files. The planner reads their footers and nothing else.
void FilesOfTheApplication(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  const auto bytes = Load(trips.folder.dir / "one" / "all.parquet");
  std::atomic<int> reads{0};
  Session session(runtime, 256 << 20);
  const auto scan = ScanParquet(session, std::vector<ParquetFile>{{.file = std::make_shared<Remote>(bytes, [&](const CancelToken&) { ++reads; })}});
  session.RegisterQuery("trips", scan);
  const auto before = reads.load();
  CHECK(Guess(session, "SELECT * FROM trips WHERE total < 0") == Guess(session, "SELECT * FROM trips WHERE total < 0", false));
  CHECK(reads == before);
}

// The planner looks at most eight times for a statement, and not again for the same conditions on the same scan.
void OneLookForEach(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  trips.Open(session, "months");
  const auto query = session.Sql("SELECT * FROM trips WHERE total < 0"), other = session.Sql("SELECT * FROM trips WHERE miles > 20");
  sql::FileLooks looks;
  const auto first = sql::EstimateQueryStats(query, {}, true, &looks).rows;
  CHECK(looks.done.size() == 1 && sql::EstimateQueryStats(query, {}, true, &looks).rows == first && looks.done.size() == 1);
  (void)sql::EstimateQueryStats(other, {}, true, &looks);
  CHECK(looks.done.size() == 2);
  while (looks.done.size() < sql::FileLooks::kMost) looks.done.push_back({});
  CHECK(sql::EstimateQueryStats(query, {}, true, &looks).rows == first);
  CHECK(sql::EstimateQueryStats(session.Sql("SELECT * FROM trips WHERE fare > 90"), {}, true, &looks).rows == Guess(session, "SELECT * FROM trips WHERE fare > 90", false));
  // Ten tables. Their conditions differ, so eight are looked at.
  std::string from = "trips AS t0", where = "t0.total > 0";
  for (int i = 1; i < 10; ++i) {
    const auto name = "t" + std::to_string(i);
    from += " JOIN trips AS " + name + " ON t0.id = " + name + ".id", where += " AND " + name + ".total > " + std::to_string(i);
  }
  CHECK(Count(session.Sql("SELECT count(*) AS n FROM " + from + " WHERE " + where).Explain(), " rows that the planner has seen passed)") == 8);
}

// A plan says which numbers come from rows that the planner has seen.
void PlansSayIt(const std::shared_ptr<Runtime>& runtime, const Trips& trips) {
  Session session(runtime, 256 << 20);
  trips.Open(session, "months");
  const auto join = session.Sql("SELECT count(*) AS n FROM trips AS a JOIN trips AS b ON a.id = b.id + 1 WHERE a.total < 0 AND b.total > 0").Explain();
  CHECK(Count(join, " -> filter (") == 2 && Count(join, " rows that the planner has seen passed)") == 2);
  // The footers leave too few rows of one table, so the query is short.
  CHECK(Count(session.Sql("SELECT count(*) AS n FROM trips AS a JOIN trips AS b ON a.id = b.id WHERE a.total < 0 AND b.total > 0 AND b.id BETWEEN 5 AND 70").Explain(), "the planner") == 0);
  // A single large table gives no choice, and a join of a small one neither.
  CHECK(Count(session.Sql("SELECT count(*) AS n FROM trips WHERE total < 0").Explain(), "the planner") == 0);
  session.Execute("CREATE TABLE places AS SELECT range AS place, 'place ' || range AS name FROM range(250)");
  CHECK(Count(session.Sql("SELECT count(*) AS n FROM trips JOIN places ON trips.place = places.place WHERE total < 0 AND name = 'place 7'").Explain(), "the planner") == 0);
}
}  // namespace

int main() {
  const auto runtime = Runtime::Make({.cpu_threads = 4, .io_threads = 2, .memory_limit = uint64_t{1} << 30});
  const Trips trips;
  const FewRowsMatter guard;
  RUN(HowManyPass(runtime, trips));
  RUN(LargeAndSmallFiles(runtime, trips));
  RUN(OnePage(runtime, trips));
  RUN(BeginningsOfPages(runtime, trips));
  RUN(TheFewAreKept(runtime, trips));
  RUN(TheSameEachTime(runtime, trips));
  RUN(NothingFailsWhilePlanning(runtime, trips));
  RUN(DamagedPages(runtime, trips));
  RUN(FilesOfTheApplication(runtime, trips));
  RUN(OneLookForEach(runtime, trips));
  RUN(PlansSayIt(runtime, trips));
  CHECK(wrong == 0);
  return 0;
}
