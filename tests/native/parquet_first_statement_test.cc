// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "check.h"
#include "failing_new.h"
#include "nobody_asks.h"
#include "parquet/file.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "sql/catalog.h"
#include "test_platform.h"
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>
#if defined(__linux__)
#include <fcntl.h>
#include <unistd.h>
#endif

// A session keeps the footers of the files that its statements have read, or registering them, for the next statements.
using namespace quixote;
namespace fs = std::filesystem;

namespace {
// A file counts as settled some time after it was written. The tests move the clock of this thread instead of waiting.
struct ClockAhead {
  explicit ClockAhead(std::chrono::seconds by) { detail::parquet_scan::footer_clock_ahead = by; }
  ~ClockAhead() { detail::parquet_scan::footer_clock_ahead = before; }
  const std::chrono::seconds before = detail::parquet_scan::footer_clock_ahead;
};

struct Fixture {
  const ClockAhead later{std::chrono::hours(1)};
  fs::path dir = MakeTestDirectory("quixote-first-statement");
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({2, 1, 64 << 20});
  std::optional<Session> session;
  uint64_t before = 0;
  Fixture() { Restart(); }
  void Restart() {
    session.emplace(runtime, 32 << 20);
    EnableParquetSql(*session);
    before = held();
  }
  ~Fixture() {
    session.reset();
    fs::remove_all(dir);
  }
  uint64_t held() const { return runtime->stats().metadata_logical_bytes; }
  std::string Path(const std::string& name) const { return (dir / name).string(); }
  // `rows` numbers from `start` on. Numbers of one length give files of one size. Small row groups
  // make a long footer with few rows.
  void Write(const std::string& path, int64_t start, uint32_t rows = 300, uint32_t group_rows = 100) {
    const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
    std::vector<Cell> values;
    for (uint32_t i = 0; i < rows; ++i) values.emplace_back(start + i);
    WriteParquet(session->FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), path,
                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = group_rows, .page_rows = group_rows, .overwrite = true});
  }
  int64_t Smallest(const std::string& table) { return *Values(session->Sql("SELECT min(v) FROM " + table).Collect())[0]; }
  // Old statistics would exclude new rows.
  int64_t Below(int64_t bound) {
    return *Values(session->Sql("SELECT count(*) FROM t WHERE v < " + std::to_string(bound)).Collect())[0];
  }
};

// Stays in the folder of the test only as long as the test needs it.
struct WorkingDirectory {
  explicit WorkingDirectory(const fs::path& path) { fs::current_path(path); }
  ~WorkingDirectory() { fs::current_path(before); }
  fs::path before = fs::current_path();
};

// What this process has read from files so far, where the system tells.
std::optional<uint64_t> BytesRead() {
  std::ifstream in("/proc/self/io");
  std::string name;
  uint64_t value;
  if (in >> name >> value && name == "rchar:") return value;
  return {};
}

// The length of a file's footer, from its last bytes.
uint64_t FooterBytes(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  in.seekg(-8, std::ios::end);
  uint64_t length = 0;
  for (int i = 0; i < 4; ++i) length |= uint64_t(uint8_t(in.get())) << (8 * i);
  return length;
}

// How many files this process has open, where the system tells.
size_t OpenFiles() {
  std::error_code error;
  size_t count = 0;
  for (fs::directory_iterator it("/proc/self/fd", error), end; !error && it != end; it.increment(error)) ++count;
  return count;
}

std::vector<std::string> Files(const Fixture& f, size_t count) {
  std::vector<std::string> paths;
  for (size_t i = 0; i < count; ++i) paths.push_back(f.Path("part" + std::to_string(i) + ".parquet"));
  return paths;
}

void ReadsFootersOnce(size_t count) {
  Fixture f;
  const auto paths = Files(f, count);
  uint64_t footers = 0;
  std::string list;
  for (size_t i = 0; i < count; ++i) {
    f.Write(paths[i], 1000 + 1000 * i, 30, 2);
    footers += FooterBytes(paths[i]);
    list += (i ? ", '" : "'") + fs::path(paths[i]).generic_string() + "'";
  }
  CHECK(footers > 1000);  // Looking at what was read reads about 100 bytes itself.
  const std::string file = "read_parquet([" + list + "])";
  const auto reads = [&](const auto& what, bool footers_too) {
    const auto start = BytesRead();
    what();
    const auto end = BytesRead();
    if (start && end) CHECK(footers_too ? *end - *start >= footers && *end - *start < 2 * footers : *end - *start < 500);
  };
  const auto open = OpenFiles();
  for (const std::string how : {"registered", "view", "statement"}) {
    f.Restart();
    const std::string from = how == "statement" ? file : how == "view" ? "seen" : "t";
    reads([&] {
      if (how == "registered") RegisterParquet(*f.session, "t", paths);
      else if (how == "view") f.session->Execute("CREATE VIEW seen AS SELECT v FROM " + file);
      else (void)f.session->Sql("SELECT v FROM " + file);
    }, true);
    CHECK(f.held() > f.before && OpenFiles() == open);
    for (int again = 0; again < 3; ++again) {
      std::optional<Query> query;
      reads([&] { query = f.session->Sql("SELECT min(v), max(v), count(*) FROM " + from + " WHERE v >= " + std::to_string(again)); }, false);
      const auto result = query->Collect();
      CHECK(Values(result, 0)[0] == 1000 && Values(result, 1)[0] == int64_t(1000 * count + 29) && Values(result, 2)[0] == int64_t(30 * count));
      // A statement that fails takes nothing away.
      bool failed = false;
      try { f.session->Sql("SELECT missing FROM " + from); } catch (const EngineError&) { failed = true; }
      CHECK(failed);
    }
    CHECK(f.held() > f.before && OpenFiles() == open);
  }
}

// The last file changes before the first statement, or after some.
void SeesNewFiles(size_t count) {
  enum Change { Rewritten, Replaced, Shorter, Deleted };
  for (const auto change : {Rewritten, Replaced, Shorter, Deleted}) for (const int statements : {0, 2}) {
    Fixture f;
    const auto paths = Files(f, count);
    for (const auto& path : paths) f.Write(path, 5000);
    RegisterParquet(*f.session, "t", paths);
    for (int i = 0; i < statements; ++i) CHECK(f.Below(2000) == 0);
    const auto& last = paths.back();
    const auto other = f.Path("other");
    f.Write(other, 1000, change == Shorter ? 100 : 300);
    if (change == Rewritten || change == Shorter) {
      CHECK((fs::file_size(other) == fs::file_size(last)) == (change == Rewritten));
      std::ifstream in(other, std::ios::binary);
      const std::string bytes{std::istreambuf_iterator<char>(in), {}};
      // Clocks of files go in steps. Write until this one has moved.
      const auto time = fs::last_write_time(last);
      do std::ofstream(last, std::ios::binary | std::ios::trunc) << bytes;
      while (fs::last_write_time(last) == time);
    } else if (change == Replaced) {
      fs::rename(other, last);
    } else {
      fs::remove(last);
    }
    if (change == Deleted) {
      bool failed = false;
      try { f.Below(2000); } catch (const EngineError& error) { failed = error.code() == ErrorCode::IO; }
      CHECK(failed);
    } else {
      for (int again = 0; again < 2; ++again) CHECK(f.Below(2000) == (change == Shorter ? 100 : 300));
    }
  }
}

// A file that was just written can change again without a new time.
void LeavesNewFilesAlone(size_t count) {
  Fixture f;
  const auto paths = Files(f, count);
  for (const auto& path : paths) f.Write(path, 1000);
  f.before = f.held();
  {
    const ClockAhead fresh{-std::chrono::hours(1)};
    RegisterParquet(*f.session, "t", paths);
    CHECK(f.Below(2000) == int64_t(300 * count) && f.held() == f.before);
  }
  CHECK(f.Below(2000) == int64_t(300 * count) && f.held() > f.before);
  // What was kept before is out of date.
  const ClockAhead fresh{-std::chrono::hours(1)};
  RegisterParquet(*f.session, "t", paths);
  CHECK(f.held() == f.before && f.Below(2000) == int64_t(300 * count));
}

// The pattern is looked up for each statement. So a file that comes or goes is seen, also if all others are the same.
void SeesFilesThatComeAndGo() {
  Fixture f;
  fs::create_directory(f.dir / "all");
  const auto path = [&](const char* name) { return f.Path("all/" + std::string(name) + ".parquet"); };
  const auto folder = fs::path(f.dir / "all").generic_string();
  f.Write(path("b"), 1000);
  f.Write(path("c"), 2000);
  const auto rows = [&](const std::string& from) { return *Values(f.session->Sql("SELECT count(*) FROM " + from + " WHERE v >= 0").Collect())[0]; };
  const std::string pattern = "read_parquet('" + folder + "/*.parquet')";
  f.session->Execute("CREATE VIEW seen AS SELECT * FROM " + pattern);
  for (const auto& from : {pattern, std::string("seen"), "'" + folder + "/*.parquet'"}) {
    for (int again = 0; again < 2; ++again) CHECK(rows(from) == 600);
    f.Write(path("a"), 3000, 50);
    for (int again = 0; again < 2; ++again) CHECK(rows(from) == 650);
    fs::rename(path("a"), path("d"));
    for (int again = 0; again < 2; ++again) CHECK(rows(from) == 650);
    fs::remove(path("d"));
    for (int again = 0; again < 2; ++again) CHECK(rows(from) == 600);
  }
}

// A file is replaced or written over after the query was planned. What the query does then is the same whether it was planned with kept
// footers or with new ones.
void ChangesDuringAQuery(size_t count) {
  for (const bool replaced : {true, false}) {
#if defined(_WIN32)
    if (replaced && count == 1) continue;  // There nobody can replace a file that is open, and only a query over one file keeps it open.
#endif
    std::vector<std::optional<int64_t>> answers;
    for (const bool kept : {false, true}) {
      Fixture f;
      const auto paths = Files(f, count);
      for (const auto& path : paths) f.Write(path, 5000);
      const auto other = f.Path("other");
      f.Write(other, 1000);
      const ClockAhead clock{kept ? std::chrono::hours(1) : -std::chrono::hours(1)};
      RegisterParquet(*f.session, "t", paths);
      CHECK(f.Below(9000) == int64_t(300 * count));
      const auto query = f.session->Sql("SELECT count(*) FROM t WHERE v >= 5000");
      if (replaced) fs::rename(other, paths.back());
      else {
        std::ifstream in(other, std::ios::binary);
        const std::string bytes{std::istreambuf_iterator<char>(in), {}};
        const auto time = fs::last_write_time(paths.back());
        do std::ofstream(paths.back(), std::ios::binary | std::ios::trunc) << bytes;
        while (fs::last_write_time(paths.back()) == time);
      }
      try { answers.push_back(*Values(query.Collect())[0]); } catch (const EngineError& error) {
        CHECK(error.code() == ErrorCode::IO || error.code() == ErrorCode::Invalid);
        answers.emplace_back();
      }
      CHECK(!answers.back() || *answers.back() == int64_t(300 * count));  // The old rows, or an error.
      CHECK(f.Below(2000) == 300);  // The next query sees the new file.
    }
    CHECK(answers[0] == answers[1]);
  }
}

void KeepsSeveralTables() {
  Fixture f;
  f.Write(f.Path("a"), 1000);
  f.Write(f.Path("b"), 2000);
  f.before = f.held();
  const auto put = [&](const char* name) { RegisterParquet(*f.session, name, f.Path(name)); };
  put("a");
  const auto one = f.held();
  put("b");
  const auto both = f.held();
  // A statement that reads one of them leaves the other.
  CHECK(one > f.before && both > one && f.Smallest("b") == 2000 && f.held() >= both && f.Smallest("a") == 1000);
  // Registering again takes the place of what was there.
  f.Restart();
  for (int again = 0; again < 3; ++again) {
    put("a");
    CHECK(f.held() == one);
  }
  f.session->Close();
  CHECK(f.held() == f.before);
}

// What a column is can depend on the options. So the same files with other options are read anew.
void OptionsReadTheFilesAnew() {
  Fixture f;
  const auto path = f.Path("t");
  WriteParquet(f.session->Sql("SELECT ('text ' || range)::BLOB AS v FROM range(20)"), path);
  const auto file = "read_parquet('" + fs::path(path).generic_string() + "'";
  const auto is_text = [&](const std::string& options) { return f.session->Sql("SELECT v FROM " + file + options + ")").schema().fields[0].type == Type::Utf8; };
  for (int again = 0; again < 2; ++again) {
    CHECK(!is_text("") && is_text(", binary_as_string = true") && !is_text(", union_by_name = true"));
    CHECK(Values(f.session->Sql("SELECT count(*) FROM " + file + ", binary_as_string = true) WHERE v = 'text 7'").Collect())[0] == 1);
  }
}

// Files come, go, are written over, replaced and exchanged by chance, and each statement has to answer as the files are at that moment.
void FollowsRandomChanges(unsigned seed) {
  Fixture f;
  std::mt19937 random(seed);
  const auto pick = [&](int count) { return int(random() % count); };
  fs::create_directory(f.dir / "all");
  const auto path = [&](int file) { return f.Path("all/" + std::to_string(file) + ".parquet"); };
  const auto folder = fs::path(f.dir / "all").generic_string();
  constexpr int kFiles = 6;
  std::map<int, int64_t> first;  // The smallest number of each file that is there. It has 20 from there on.
  const auto write = [&](int file) {
    const auto start = 1000 + 20 * int64_t(pick(400));  // All files have one size.
    if (!first.contains(file) || pick(2)) {
      f.Write(f.Path("new"), start, 20, 5);
      fs::rename(f.Path("new"), path(file));
    } else {
      f.Write(f.Path("new"), start, 20, 5);
      std::ifstream in(f.Path("new"), std::ios::binary);
      const std::string bytes{std::istreambuf_iterator<char>(in), {}};
      const auto time = fs::last_write_time(path(file));
      do std::ofstream(path(file), std::ios::binary | std::ios::trunc) << bytes;
      while (fs::last_write_time(path(file)) == time);
    }
    first[file] = start;
  };
  for (int file = 0; file < 3; ++file) write(file);
  f.session->Execute("CREATE VIEW seen AS SELECT * FROM read_parquet('" + folder + "/*.parquet')");
  for (int step = 0; step < 150; ++step) {
    const int file = pick(kFiles), other = pick(kFiles);
    switch (pick(6)) {
      case 0: case 1: write(file); break;
      case 2:
        if (first.size() > 1 && first.erase(file)) fs::remove(path(file));
        break;
      case 3:
        if (file == other || !first.contains(file) || !first.contains(other)) break;
        fs::rename(path(file), f.Path("aside"));
        fs::rename(path(other), path(file));
        fs::rename(f.Path("aside"), path(other));
        std::swap(first[file], first[other]);
        break;
      default: break;  // Nothing changes.
    }
    const auto from = 1000 + 20 * int64_t(pick(400)), to = from + pick(4000);
    int64_t rows = 0, least = INT64_MAX;
    for (const auto& [_, start] : first)
      for (auto v = start; v < start + 20; ++v)
        if (v >= from && v <= to) ++rows, least = std::min(least, v);
    const std::string where = " WHERE v BETWEEN " + std::to_string(from) + " AND " + std::to_string(to);
    const auto result = f.session->Sql("SELECT count(*), min(v) FROM seen" + where).Collect();
    CHECK(Values(result, 0)[0] == rows && Values(result, 1)[0] == (rows ? Cell(least) : Cell{}));
    if (!first.contains(file)) continue;
    CHECK(Values(f.session->Sql("SELECT min(v) FROM '" + fs::path(path(file)).generic_string() + "'").Collect())[0] == first[file]);
  }
}

// Statements of several threads find the footers of the same files, while another one registers these files again and again. Every second
// time the files are too new to keep them, and so the footers go. Then the readers keep them again, or not.
// With a tight limit there is no room for both tables. Then what one thread decodes drives out what another one decodes more of.
void SeveralThreadsAtOnce(bool tight) {
  Fixture f;
  const auto paths = Files(f, 3);
  for (const auto& path : paths) f.Write(path, 5000);
  RegisterParquet(*f.session, "t", paths);
  RegisterParquet(*f.session, "u", paths.front());
  if (tight) detail::CatalogAccess::Get(*f.session)->most_kept_bytes = f.held() - f.before + 100;
  constexpr int kReaders = 4;
  std::atomic<int> wrong{0}, reading{0};
  std::atomic<bool> done{false};
  std::vector<std::thread> threads;
  for (int t = 0; t < kReaders; ++t)
    threads.emplace_back([&, t] {
      const ClockAhead clock{t % 2 ? std::chrono::hours(1) : -std::chrono::hours(1)};
      for (bool first = true; !done; first = false) {
        if (*Values(f.session->Sql("SELECT count(*) FROM t WHERE v < 5100").Collect())[0] != 300) ++wrong;
        if (*Values(f.session->Sql("SELECT count(*) FROM u WHERE v < 5100").Collect())[0] != 100) ++wrong;
        if (f.Smallest("t") != 5000 || f.Smallest("u") != 5000) ++wrong;  // Decodes more of the footers, and these stay.
        if (first && ++reading == kReaders) reading.notify_all();
      }
    });
  for (int seen = reading; seen < kReaders; seen = reading) reading.wait(seen);
  auto& catalog = *detail::CatalogAccess::Get(*f.session);
  int removed = 0, replaced = 0;
  for (int i = 0; i < 100; ++i) {
    const auto before = catalog.FindOpened("parquet", paths, {});
    const ClockAhead clock{i % 2 ? std::chrono::hours(1) : -std::chrono::hours(1)};
    RegisterParquet(*f.session, "t", paths);
    RegisterParquet(*f.session, "u", paths.front());
    const auto after = catalog.FindOpened("parquet", paths, {});
    removed += before && !after;
    replaced += after && after != before;
  }
  done = true;
  for (auto& thread : threads) thread.join();
  CHECK(!wrong && removed + replaced > 50);
  // Nothing is left that nobody can find, and nothing counts twice.
  const auto most = catalog.most_kept_bytes;
  catalog.most_kept_bytes = 0;
  CHECK(!catalog.FindOpened("parquet", {"none"}, {}) && f.held() == f.before);
  catalog.most_kept_bytes = most;
  CHECK(f.Smallest("t") == 5000 && f.Smallest("u") == 5000 && f.held() > f.before);
}

// A file that is gone or damaged gives an error with the name that the user wrote, and the session forgets its footers at once.
void ForgetsFilesThatFail(size_t count) {
  for (const bool gone : {true, false}) {
    Fixture f;
    const WorkingDirectory here(f.dir);
    std::vector<std::string> names;
    for (size_t i = 0; i < count; ++i) f.Write(names.emplace_back("part" + std::to_string(i)), 1000);
    std::string list;
    for (const auto& name : names) list += (list.empty() ? "'" : ", '") + name + "'";
    const auto sql = "SELECT min(v) FROM read_parquet([" + list + "])";
    f.before = f.held();
    CHECK(*Values(f.session->Sql(sql).Collect())[0] == 1000 && f.held() > f.before);
    fs::remove(names.back());
    if (!gone) std::ofstream(names.back()) << "This is no Parquet file, but it is long enough to be one.";
    for (int again = 0; again < 2; ++again) {
      std::string message;
      try { (void)f.session->Sql(sql).Collect(); } catch (const std::exception& error) { message = error.what(); }
      CHECK(message.find(names.back()) != std::string::npos && (!gone || message.find(f.dir.string()) == std::string::npos));
      CHECK(f.held() == f.before);
    }
    f.Write(names.back(), 500);
    CHECK(*Values(f.session->Sql(sql).Collect())[0] == 500 && f.held() > f.before);
  }
}

// The same relative path means another file in another folder.
void FollowsTheWorkingDirectory(size_t count) {
  Fixture f;
  std::vector<std::string> names;
  for (size_t i = 0; i < count; ++i) names.push_back("part" + std::to_string(i));
  for (const char* folder : {"one", "two"}) {
    fs::create_directory(f.dir / folder);
    for (const auto& name : names) f.Write((f.dir / folder / name).string(), folder[0] == 'o' ? 5000 : 1000);
  }
  const WorkingDirectory one(f.dir / "one");
  RegisterParquet(*f.session, "t", names);
  const WorkingDirectory two(f.dir / "two");
  CHECK(f.Below(2000) == int64_t(300 * count));
}

#if !defined(_WIN32)
// The files are the same, but not where they were.
void FollowsAFolderThatMoves(size_t count) {
  Fixture f;
  std::vector<std::string> names;
  for (size_t i = 0; i < count; ++i) names.push_back("part" + std::to_string(i));
  fs::create_directory(f.dir / "one");
  for (const auto& name : names) f.Write((f.dir / "one" / name).string(), 1000);
  const WorkingDirectory one(f.dir / "one");
  RegisterParquet(*f.session, "t", names);
  fs::rename(f.dir / "one", f.dir / "two");
  CHECK(f.Below(2000) == int64_t(300 * count));
}
#endif

// What the session counts for its limit is what the files really take, also after statements have decoded more of the footers.
void CountsAllThatItKeeps() {
  for (const size_t count : {1, 3}) {
    Fixture f;
    const auto paths = Files(f, count);
    for (const auto& path : paths)
      WriteParquet(f.session->Sql("SELECT range % 200 * 2 AS v FROM range(12000)"), path,
                   {.compression = ParquetCompression::Uncompressed, .row_group_rows = 4000, .page_rows = 1000, .overwrite = true, .bloom_filter_columns = {"v"}});
    f.before = f.held();
    RegisterParquet(*f.session, "t", paths);
    const auto kept = detail::CatalogAccess::Get(*f.session)->FindOpened("parquet", paths, {});
    CHECK(kept && kept->held->bytes() >= count * FooterBytes(paths.front()) && kept->held->bytes() == f.held() - f.before);
    uint64_t last = 0;
    // The first one decodes more of the footers. The second one reads Bloom filters, and these stay too.
    for (const std::string sql : {"SELECT min(v) FROM t", "SELECT count(*) FROM t WHERE v = 101"}) {
      (void)f.session->Sql(sql).Collect();
      CHECK(kept->held->bytes() == f.held() - f.before && kept->held->bytes() > last);
      last = kept->held->bytes();
    }
  }
  // Files with different columns. The session keeps one NULL for each column that some do not have, for all files together.
  Fixture f;
  auto paths = Files(f, 5);
  std::string list;
  for (size_t i = 0; i < paths.size(); ++i) {
    paths[i] = fs::path(paths[i]).generic_string();  // The session finds its footers by the paths as the statement writes them.
    WriteParquet(f.session->Sql(i % 2 ? "SELECT range AS v, 'x' AS odd FROM range(10)" : "SELECT CAST(range AS INTEGER) AS v, range AS even, range AS more FROM range(10)"), paths[i]);
    list += (i ? ", '" : "'") + paths[i] + "'";
  }
  f.before = f.held();
  (void)f.session->Sql("SELECT min(v), count(odd) FROM read_parquet([" + list + "], union_by_name = true)").Collect();
  const auto kept = detail::CatalogAccess::Get(*f.session)->FindOpened("parquet", paths, {.union_by_name = true});
  CHECK(kept && kept->held->bytes() == f.held() - f.before);
}

// A statement makes what is kept of its files grow beyond the limit. The next one makes room, although it reads other files and never
// asks for these again. Who still uses them has them as long as it needs them, and that does not count any more.
void GrowthCountsWithoutAsking() {
  Fixture f;
  auto& catalog = *detail::CatalogAccess::Get(*f.session);
  const auto large = f.Path("large"), small = f.Path("small");
  f.Write(large, 1000, 2000, 1);
  f.Write(small, 9000);
  f.before = f.held();
  RegisterParquet(*f.session, "large", large);
  RegisterParquet(*f.session, "small", small);
  const auto both = f.held() - f.before;
  constexpr uint64_t spare = 10'000;  // The statements over the small file take less, and the one over the large file far more.
  catalog.most_kept_bytes = both + spare;
  const auto kept = catalog.FindOpened("parquet", {large}, {});
  CHECK(kept && f.Smallest("small") == 9000 && catalog.FindOpened("parquet", {large}, {}) == kept);
  const auto running = f.session->Sql("SELECT sum(v) FROM large WHERE v < 1003");
  CHECK(f.Smallest("large") == 1000 && f.held() - f.before > both + spare);
  CHECK(f.Smallest("small") == 9000);
  CHECK(!catalog.FindOpened("parquet", {large}, {}) && catalog.FindOpened("parquet", {small}, {}));
  kept->held->Add(1 << 20);
  CHECK(*Values(running.Collect())[0] == 3003 && f.Smallest("small") == 9000);
  CHECK(catalog.FindOpened("parquet", {small}, {}));
  CHECK(f.Smallest("large") == 1000);  // It reads the footer again.
}

// Without memory at any point, the name reads either the old files or the new ones, as the
// registration says.
void FailsBeforeTheNameChanges() {
  Fixture f;
  f.Write(f.Path("old"), 5000);
  f.Write(f.Path("new"), 1000);
  bool failed = true;
  for (int n = 0; failed && n < 5000; ++n) {
    RegisterParquet(*f.session, "t", {f.Path("old")});
    failed = false;
    FailNewAfter(n);
    try { RegisterParquet(*f.session, "t", {f.Path("new")}); }
    catch (const std::exception&) { failed = true; }
    FailNewAfter(-1);
    CHECK(f.Below(2000) == (failed ? 0 : 300));
  }
  CHECK(!failed);
}

// Linux keeps a file in memory that was just written. The first one that is not there makes the
// registration open the next ones ahead. macOS always does. Linux forgets only what is on the disk,
// and writing it there can take long on a busy one, so the test does that once.
void Forget([[maybe_unused]] const std::string& path, [[maybe_unused]] bool write) {
#if defined(__linux__)
  const int file = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  CHECK(file >= 0 && (!write || ::fsync(file) == 0));
  CHECK(::posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED) == 0);
  ::close(file);
#endif
}

// Memory is short for a moment, at any point. Then either the registration fails, or it has all files.
void NoFileIsLeftOut() {
  Fixture f;
  const auto paths = Files(f, 12);
  for (size_t i = 0; i < paths.size(); ++i) f.Write(paths[i], 1000 << i, 1, 1);
  bool short_of_memory = true;
  size_t succeeded = 0;
  for (int n = 0; short_of_memory && n < 5000; ++n) {
    Forget(paths.front(), n == 0);
    const auto before = FailedNewCount();
    bool failed = false;
    FailOneNewAfter(n);
    try { RegisterParquet(*f.session, "t", paths); }
    catch (const std::exception&) { failed = true; }
    FailNewAfter(-1);
    short_of_memory = FailedNewCount() != before;
    if (failed) continue;
    ++succeeded;
    CHECK(*Values(f.session->Sql("SELECT sum(v) FROM t").Collect())[0] == 1000 * ((1 << paths.size()) - 1));
  }
  CHECK(!short_of_memory);
#if defined(__linux__) || defined(__APPLE__)
  CHECK(succeeded > 1);  // Without memory to open a file ahead, it is opened when it is its turn.
#endif
}

// A runtime with little memory keeps less. What is kept does not count toward its limit, so it must not be large beside it.
void KeepsLessWithLittleMemory() {
  for (const auto& [limit, most] : {std::pair<uint64_t, uint64_t>{0, 64 << 20}, {64 << 20, 8 << 20}, {uint64_t{4} << 30, 64 << 20}}) {
    auto ledger = std::make_shared<detail::MemoryLedger>();
    ledger->memory_limit = limit;
    detail::SessionCatalog catalog({}, ledger);
    for (const uint64_t bytes : {most, most + 1}) {
      const auto files = std::make_shared<detail::OpenedFiles>();
      files->held->Add(bytes);
      catalog.KeepOpened("parquet", {"a"}, {}, files);
      CHECK((catalog.FindOpened("parquet", {"a"}, {}) == files) == (bytes == most));
    }
  }
}

// One limit for all files of the session. Those go first that no statement has used for the longest time.
void KeepsToTheLimit() {
  struct Fake final : detail::OpenedFiles {
    Fake(uint64_t size, int& alive) : alive(alive) { held->Add(size), ++alive; }
    ~Fake() override { --alive; }
    int& alive;
  };
  int alive = 0;
  detail::SessionCatalog catalog;
  const auto most = catalog.most_kept_bytes;
  const auto keep = [&](const char* path, uint64_t size, detail::FileScanOptions options = {}) {
    const auto files = std::make_shared<Fake>(size, alive);
    catalog.KeepOpened("parquet", {path}, options, files);
    return files;
  };
  const auto has = [&](const char* path, detail::FileScanOptions options = {}) { return catalog.FindOpened("parquet", {path}, options) != nullptr; };
  keep("a", most / 2);
  keep("b", most / 4);
  keep("c", most / 4);
  CHECK(alive == 3 && has("a"));  // All fit. Now "b" is the oldest.
  keep("d", most / 4);
  CHECK(alive == 3 && !has("b") && has("c") && has("a") && has("d"));
  keep("e", most / 2);  // "c" and "a" have to go.
  CHECK(alive == 2 && !has("c") && !has("a") && has("d") && has("e"));
  // The same path with other options is another one, and so is another list of paths or another format.
  keep("e", 1, {.binary_as_string = true});
  CHECK(alive == 3 && has("e") && has("e", {.binary_as_string = true}) && !has("e", {.union_by_name = true}));
  CHECK(!catalog.FindOpened("vortex", {"e"}, {}) && !catalog.FindOpened("parquet", {"e", "e"}, {}) && !catalog.FindOpened("parquet", {}, {}));
  // Too large alone: it takes nobody's place, but the old one is gone.
  keep("e", most + 1);
  CHECK(alive == 2 && !has("e") && has("d"));
  catalog.KeepOpened("parquet", {"d"}, {}, nullptr);
  CHECK(alive == 1 && !has("d"));
  // Files that grow while statements use them push out others, and themselves in the end.
  const auto grows = keep("g", most / 2);
  keep("h", most / 2 - 1);
  CHECK(alive == 3 && has("h"));  // With the one byte of "e", that is exactly the limit.
  grows->held->Add(most - most / 2);
  CHECK(has("g") && !has("h"));
  grows->held->Add(1);
  CHECK(has("g") && !has("g"));  // Who has found it can use it.
  keep("i", most);
  grows->held->Add(1);  // The cache does not hold it any more.
  CHECK(has("i"));
  catalog.Close();
  keep("j", 1);
  CHECK(!has("i") && !has("j") && alive == 1);  // `grows`
}
// All references to one file in a statement share its footer.
void ReferencesShareOneFooter() {
  Fixture f;
  const ClockAhead fresh{-std::chrono::hours(1)};  // The session keeps nothing, so this shows what each statement holds.
  const auto path = fs::path(f.Path("t.parquet")).generic_string();
  // One row in a row group makes the footer far larger than a planned query. Columns that no query names make it larger
  // than what is decoded of the others.
  std::vector<Field> fields;
  std::vector<std::vector<Cell>> columns;
  for (int c = 0; c < 15; ++c) {
    fields.push_back({c == 0 ? "k" : c == 1 ? "g" : c == 2 ? "v" : "unused" + std::to_string(c), Type::Int64, false, {}});
    auto& column = columns.emplace_back();
    for (int64_t i = 0; i < 400; ++i) column.emplace_back(c == 1 ? i % 4 : i);
  }
  const Schema schema{fields, {}};
  WriteParquet(f.session->FromTable(Table::FromBatches(schema, {FixtureBatch(schema, columns)})), path, {.row_group_rows = 1, .page_rows = 1});
  std::ifstream in(path, std::ios::binary);
  uint32_t footer = 0;
  in.seekg(-8, std::ios::end);
  in.read(reinterpret_cast<char*>(&footer), 4);
  RegisterParquet(*f.session, "t", {path});
  f.session->Execute("CREATE VIEW by_group AS SELECT g, sum(v) AS total FROM t GROUP BY g");
  const std::string file = "read_parquet('" + path + "')";
  const std::pair<std::string, int64_t> statements[] = {
      {"SELECT count(*) FROM t AS a JOIN t AS b ON a.k = b.v WHERE a.g = 1 AND b.g < 3", 100},
      {"SELECT count(*) FROM t WHERE v > (SELECT avg(v) FROM t)", 200},
      {"SELECT count(*) FROM t AS a WHERE a.k < 10 AND NOT EXISTS (SELECT 1 FROM t AS b WHERE b.g = a.g AND b.k <> a.k AND b.v < 3)", 5},
      {"SELECT count(*) FROM t WHERE g IN (SELECT g FROM t GROUP BY g HAVING sum(v) > 19900)", 200},
      {"SELECT CAST(sum(v) AS BIGINT) FROM (SELECT v FROM t WHERE k < 2 UNION ALL SELECT g AS v FROM t WHERE k > 397)", 6},
      {"SELECT count(*) FROM t JOIN by_group ON t.g = by_group.g WHERE t.v < 8 AND total > 19900", 4},
      {"SELECT count(*) FROM " + file + " AS a JOIN " + file + " AS b ON a.k = b.k WHERE b.v < 5", 5},
      {"SELECT count(*) FROM t JOIN " + file + " AS b ON t.k = b.k WHERE b.v < 5", 5},
  };
  const auto before = f.held();
  const auto one = [&] {
    const auto query = f.session->Sql("SELECT k, g, v FROM t");
    return f.held() - before;
  }();
  CHECK(one >= footer);
  for (const auto& [sql, expected] : statements) {
    const auto query = f.session->Sql(sql);
    const auto held = f.held() - before;
    if (held > one + footer / 4 * 3) std::fprintf(stderr, "%s\n  holds %zu bytes, and one reference %zu\n", sql.c_str(), static_cast<size_t>(held), static_cast<size_t>(one));
    CHECK(held >= footer && held <= one + footer / 4 * 3);  // Each reference keeps what it needs of the statistics.
    CHECK(Values(query.Collect()) == std::vector<Cell>{expected});
  }
}
}  // namespace

int main() {
  const NobodyAsksTheSystem quiet;
  for (const size_t count : {1, 3}) {
    RUN(ReadsFootersOnce(count));
    RUN(SeesNewFiles(count));
    RUN(LeavesNewFilesAlone(count));
    RUN(ChangesDuringAQuery(count));
    RUN(ForgetsFilesThatFail(count));
    RUN(FollowsTheWorkingDirectory(count));
#if !defined(_WIN32)
    RUN(FollowsAFolderThatMoves(count));
#endif
  }
  RUN(ReferencesShareOneFooter());
  RUN(SeesFilesThatComeAndGo());
  RUN(KeepsSeveralTables());
  RUN(OptionsReadTheFilesAnew());
  for (const bool tight : {false, true}) RUN(SeveralThreadsAtOnce(tight));
  for (const unsigned seed : {1, 2, 3}) RUN(FollowsRandomChanges(seed));
  RUN(CountsAllThatItKeeps());
  RUN(GrowthCountsWithoutAsking());
  RUN(FailsBeforeTheNameChanges());
  RUN(NoFileIsLeftOut());
  RUN(KeepsLessWithLittleMemory());
  RUN(KeepsToTheLimit());
}
