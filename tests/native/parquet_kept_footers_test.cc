// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "check.h"
#include "failing_new.h"
#include "memory.h"
#include "parquet/file.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "sql/catalog.h"
#include "test_platform.h"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <vector>
#if defined(__linux__)
#include <fcntl.h>
#include <unistd.h>
#endif

// Statements use the footers that a registered table has kept from its registration or an earlier statement.
using namespace quixote;
namespace fs = std::filesystem;

namespace {
using detail::KeptFiles;

// The files of the tests were just written. Their footers are kept all the same, or not at all.
void KeepNewFiles(bool keep) { detail::parquet_scan::SettleTime() = std::chrono::hours(keep ? -1 : 1); }

struct Fixture {
  fs::path dir = MakeTestDirectory("quixote-kept-footers");
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({2, 1, 64 << 20});
  std::optional<Session> session{std::in_place, runtime, 32 << 20};
  uint64_t before = held();
  ~Fixture() {
    session.reset();
    fs::remove_all(dir);
  }
  uint64_t held() const { return runtime->stats().metadata_logical_bytes; }
  uint64_t kept() const { return detail::RuntimeAccess::Ledger(detail::RuntimeAccess::Bind(*session))->kept_files.bytes(); }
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
  for (size_t i = 0; i < count; ++i) {
    f.Write(paths[i], 1000 + 1000 * i, 30, 2);
    footers += FooterBytes(paths[i]);
  }
  CHECK(footers > 1000);  // Looking at what was read reads about 100 bytes itself.
  f.before = f.held();
  const auto open = OpenFiles();
  const auto unread = BytesRead();
  RegisterParquet(*f.session, "t", paths);
  if (const auto end = BytesRead(); unread && end) CHECK(*end - *unread >= footers && *end - *unread < 2 * footers);
  CHECK(f.held() > f.before && OpenFiles() == open);
  for (int statement = 0; statement < 3; ++statement) {
    const auto start = BytesRead();
    const auto query = f.session->Sql("SELECT min(v), max(v) FROM t");
    if (const auto end = BytesRead(); start && end) CHECK(*end - *start < 500);
    const auto result = query.Collect();
    CHECK(Values(result, 0)[0] == 1000 && Values(result, 1)[0] == int64_t(1000 * count + 29));
  }
  CHECK(OpenFiles() == open);
  CHECK(f.session->Unregister("t") && f.held() == f.before);
}

// The last file changes between two statements.
void SeesNewFiles(size_t count) {
  // With `OldTime`, the new file has the size and the time of writing of the old one, as after `touch -r`.
  enum Change { Rewritten, RewrittenOldTime, Replaced, ReplacedOldTime, Shorter, Deleted };
  for (const auto change : {Rewritten, RewrittenOldTime, Replaced, ReplacedOldTime, Shorter, Deleted}) {
    Fixture f;
    const auto paths = Files(f, count);
    for (const auto& path : paths) f.Write(path, 5000);
    f.before = f.held();
    RegisterParquet(*f.session, "t", paths);
    CHECK(f.Below(2000) == 0 && f.kept() > 0);
    const auto& last = paths.back();
    const auto other = f.Path("other");
    f.Write(other, 1000, change == Shorter ? 100 : 300);
    const auto time = fs::last_write_time(last);
    CHECK((fs::file_size(other) == fs::file_size(last)) == (change != Shorter));
    if (change == Rewritten || change == RewrittenOldTime || change == Shorter) {
      std::ifstream in(other, std::ios::binary);
      const std::string bytes{std::istreambuf_iterator<char>(in), {}};
      // Clocks of files go in steps. Write until this one has moved.
      do std::ofstream(last, std::ios::binary | std::ios::trunc) << bytes;
      while (fs::last_write_time(last) == time);
      if (change == RewrittenOldTime) fs::last_write_time(last, time);
    } else if (change == Replaced || change == ReplacedOldTime) {
      if (change == ReplacedOldTime) fs::last_write_time(other, time);
      fs::rename(other, last);
    } else {
      fs::remove(last);
    }
    if (change == Deleted) {
      bool failed = false;
      try { f.Below(2000); } catch (const EngineError& error) { failed = error.code() == ErrorCode::IO; }
      CHECK(failed);
    } else {
      CHECK(f.Below(2000) == (change == Shorter ? 100 : 300));
      // The new footers have taken the place of the old ones.
      const auto kept = f.kept();
      const auto start = BytesRead();
      const auto query = f.session->Sql("SELECT min(v) FROM t");
      if (const auto end = BytesRead(); start && end) CHECK(*end - *start < 500);
      CHECK(*Values(query.Collect())[0] == 1000 && kept > 0);
    }
    f.session->Unregister("t");
    CHECK(f.held() == f.before);
  }
}

// A file that was just written can change again without a new time.
void LeavesNewFilesAlone(size_t count) {
  Fixture f;
  const auto paths = Files(f, count);
  for (const auto& path : paths) f.Write(path, 1000);
  f.before = f.held();
  KeepNewFiles(false);
  RegisterParquet(*f.session, "t", paths);
  CHECK(f.held() == f.before && f.Below(2000) == int64_t(300 * count) && f.held() == f.before);
  // Later, a statement that reads the footers leaves them for the next ones.
  KeepNewFiles(true);
  CHECK(f.Below(2000) == int64_t(300 * count) && f.kept() > 0);
}

void GoesWithTheTable() {
  Fixture f;
  f.Write(f.Path("a"), 1000);
  f.Write(f.Path("b"), 2000);
  f.before = f.held();
  const auto put = [&](const char* name) { RegisterParquet(*f.session, name, f.Path(name)); };
  put("a");
  const auto one = f.held();
  put("b");
  CHECK(f.held() > one && f.Smallest("b") == 2000 && f.Smallest("a") == 1000);
  CHECK(f.session->Unregister("b") && f.held() == one);
  put("a");
  CHECK(f.held() == one);
  bool failed = false;
  try { f.session->Sql("SELECT missing FROM a"); } catch (const EngineError&) { failed = true; }
  CHECK(failed && f.held() == one);
  // A file that nobody has registered leaves nothing.
  CHECK(*Values(f.session->Sql("SELECT min(v) FROM read_parquet('" + f.Path("b") + "')").Collect())[0] == 2000);
  CHECK(f.held() == one);
  // A query keeps what it has begun with.
  const auto query = f.session->Sql("SELECT min(v) FROM a");
  CHECK(f.session->Unregister("a") && f.kept() == 0 && *Values(query.Collect())[0] == 1000);
  put("a");
  f.session->Close();
  CHECK(f.runtime->stats().metadata_logical_bytes <= one);
}

// The connections of one database read its tables, and what one has read serves the others.
void SessionsShareATable() {
  Fixture f;
  f.Write(f.Path("t"), 1000, 30, 2);
  const auto database = std::make_shared<detail::DatabaseCatalog>();
  auto first = detail::CatalogAccess::NewSession(f.runtime, 32 << 20, database);
  auto second = detail::CatalogAccess::NewSession(f.runtime, 32 << 20, database);
  EnableParquetSql(*second);
  KeepNewFiles(false);
  RegisterParquet(*first, "t", f.Path("t"));
  KeepNewFiles(true);
  CHECK(f.kept() == 0 && *Values(first->Sql("SELECT min(v) FROM t").Collect())[0] == 1000 && f.kept() > 0);
  first.reset();
  const auto start = BytesRead();
  const auto query = second->Sql("SELECT min(v) FROM t");
  if (const auto end = BytesRead(); start && end) CHECK(*end - *start < 500);
  CHECK(*Values(query.Collect())[0] == 1000);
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
// No file changes, but the last path leads to another one, of the same size and time.
void FollowsALinkThatChanges(size_t count) {
  Fixture f;
  auto paths = Files(f, count);
  for (const auto& path : paths) f.Write(path, 5000);
  const auto other = f.Path("other"), link = f.Path("link");
  f.Write(other, 1000);
  fs::last_write_time(other, fs::last_write_time(paths.back()));
  fs::create_symlink(paths.back(), link);
  paths.back() = link;
  RegisterParquet(*f.session, "t", paths);
  CHECK(f.Below(2000) == 0 && f.kept() > 0);
  fs::remove(link);
  fs::create_symlink(other, link);
  CHECK(f.Below(2000) == 300 && f.Below(2000) == 300);
}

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

// To plan a join, the scan unpacks the bounds of a filtered column for all row groups. They stay, too.
void CountsWhatItUnpacks() {
  Fixture f;
  const auto paths = Files(f, 3);
  for (const auto& path : paths) f.Write(path, 1000, 300, 1);
  f.before = f.held();
  RegisterParquet(*f.session, "t", paths);
  const auto footers = f.kept();
  CHECK(footers >= 3 * FooterBytes(paths.front()) && footers == f.held() - f.before);
  const char* join = "SELECT count(*) FROM t AS a JOIN t AS b ON a.v = b.v WHERE a.v < 1100";
  CHECK(*Values(f.session->Sql(join).Collect())[0] == 100 * 3 * 3 && f.held() - f.before > footers);
  f.session->Sql("SELECT v FROM t");  // The next statement looks at the size again.
  CHECK(f.kept() == f.held() - f.before);
}

// Without memory at any point, the name reads either the old files or the new ones, as the
// registration says.
void FailsBeforeTheNameChanges() {
  Fixture f;
  f.Write(f.Path("old"), 5000);
  f.Write(f.Path("new"), 1000);
  bool failed = true;
  for (int n = 0; failed && n < 5000; ++n) {
    RegisterParquet(*f.session, "t", f.Path("old"));
    failed = false;
    FailNewAfter(n);
    try { RegisterParquet(*f.session, "t", f.Path("new")); }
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

struct Fake final : detail::OpenedFiles {
  explicit Fake(uint64_t size) : size(size) {}
  uint64_t bytes() const override { return size; }
  uint64_t size;
};

void DropsTheLeastRecentlyUsed() {
  constexpr auto most = KeptFiles::kMostBytes;
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  KeptFiles::Place a(ledger), b(ledger);
  std::optional<KeptFiles::Place> c(std::in_place, ledger);
  const auto put = [](KeptFiles::Place& place, uint64_t size) { place.Put(std::make_shared<Fake>(size)); };
  put(a, most / 2);
  put(b, most / 2);
  CHECK(a.Get() && ledger->kept_files.bytes() == most);
  put(*c, 1);
  CHECK(a.Get() && !b.Get() && c->Get() && ledger->kept_files.bytes() == most / 2 + 1);
  // What is too large itself takes nobody's place, and what was there before is out of date.
  put(a, most + 1);
  CHECK(!a.Get() && c->Get() && ledger->kept_files.bytes() == 1);
  // Files that grow count again when they are used.
  const auto growing = std::make_shared<Fake>(1);
  b.Put(growing);
  growing->size = most;
  CHECK(b.Get() == growing && !c->Get() && ledger->kept_files.bytes() == most);
  b.Put({});
  put(*c, 5);
  c.reset();
  CHECK(!b.Get() && ledger->kept_files.bytes() == 0);
}

void MakesRoomForOthers() {
  const auto ledger = std::make_shared<detail::MemoryLedger>();
  ledger->memory_limit = 100;
  KeptFiles::Place a(ledger), b(ledger);
  a.Put(std::make_shared<Fake>(30));
  b.Put(std::make_shared<Fake>(30));
  ledger->MakeRoom(40);
  CHECK(ledger->kept_files.bytes() == 60);
  ledger->held = 10;
  ledger->MakeRoom(40);
  CHECK(!a.Get() && b.Get() && ledger->kept_files.bytes() == 30);
  ledger->working_live = 80;
  a.Put(std::make_shared<Fake>(11));
  CHECK(!a.Get());
  a.Put(std::make_shared<Fake>(10));
  CHECK(a.Get() && !b.Get());
  ledger->MakeRoom(200);
  CHECK(ledger->kept_files.bytes() == 0);
  ledger->held = 0;
  ledger->working_live = 0;
}
}  // namespace

int main() {
  KeepNewFiles(true);
  for (const size_t count : {1, 3}) {
    ReadsFootersOnce(count);
    SeesNewFiles(count);
    LeavesNewFilesAlone(count);
    FollowsTheWorkingDirectory(count);
#if !defined(_WIN32)
    FollowsALinkThatChanges(count);
    FollowsAFolderThatMoves(count);
#endif
  }
  GoesWithTheTable();
  SessionsShareATable();
  CountsWhatItUnpacks();
  FailsBeforeTheNameChanges();
  NoFileIsLeftOut();
  DropsTheLeastRecentlyUsed();
  MakesRoomForOthers();
}
