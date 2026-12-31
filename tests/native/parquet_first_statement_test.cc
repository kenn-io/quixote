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
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <optional>
#include <string>
#include <vector>
#if defined(__linux__)
#include <fcntl.h>
#include <unistd.h>
#endif

// The first statement after RegisterParquet uses the footers that the registration read.
using namespace quixote;
namespace fs = std::filesystem;

namespace {
using Clock = std::chrono::system_clock;
using detail::parquet_scan::RegisterParquetAt;

// A file counts as settled some time after it was written. The tests move the clock instead of waiting.
Clock::time_point Later() { return Clock::now() + std::chrono::hours(1); }

struct Fixture {
  fs::path dir = MakeTestDirectory("quixote-first-statement");
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({2, 1, 64 << 20});
  std::optional<Session> session{std::in_place, runtime, 32 << 20};
  uint64_t before = held();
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
  for (size_t i = 0; i < count; ++i) {
    f.Write(paths[i], 1000 + 1000 * i, 30, 2);
    footers += FooterBytes(paths[i]);
  }
  CHECK(footers > 1000);  // Looking at what was read reads about 100 bytes itself.
  f.before = f.held();
  const auto open = OpenFiles();
  const auto unread = BytesRead();
  RegisterParquetAt(*f.session, "t", paths, Later());
  if (const auto end = BytesRead(); unread && end) CHECK(*end - *unread >= footers && *end - *unread < 2 * footers);
  CHECK(f.held() > f.before && OpenFiles() == open);
  const auto start = BytesRead();
  {
    const auto query = f.session->Sql("SELECT min(v), max(v) FROM t");
    if (const auto end = BytesRead(); start && end) CHECK(*end - *start < 500);
    const auto result = query.Collect();
    CHECK(Values(result, 0)[0] == 1000 && Values(result, 1)[0] == int64_t(1000 * count + 29));
  }
  CHECK(f.held() == f.before);
  // From then on every statement reads them itself.
  const auto again = BytesRead();
  {
    const auto query = f.session->Sql("SELECT min(v) FROM t");
    if (const auto end = BytesRead(); again && end) CHECK(*end - *again >= footers && *end - *again < 2 * footers);
    CHECK(Values(query.Collect())[0] == 1000);
  }
  CHECK(f.held() == f.before);
}

// The last file changes between the registration and the first statement.
void SeesNewFiles(size_t count) {
  enum Change { Rewritten, Replaced, Shorter, Deleted };
  for (const auto change : {Rewritten, Replaced, Shorter, Deleted}) {
    Fixture f;
    const auto paths = Files(f, count);
    for (const auto& path : paths) f.Write(path, 5000);
    f.before = f.held();
    RegisterParquetAt(*f.session, "t", paths, Later());
    CHECK(f.held() > f.before);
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
      CHECK(f.Below(2000) == (change == Shorter ? 100 : 300));
    }
    CHECK(f.held() == f.before);
  }
}

// A file that was just written can change again without a new time.
void LeavesNewFilesAlone(size_t count) {
  Fixture f;
  const auto paths = Files(f, count);
  const auto start = Clock::now();
  for (const auto& path : paths) f.Write(path, 1000);
  f.before = f.held();
  const auto second = start + std::chrono::seconds(1);  // No file is older than this by two seconds.
  RegisterParquetAt(*f.session, "t", paths, second);
  CHECK(f.held() == f.before);
  // What an earlier registration has left is out of date.
  RegisterParquetAt(*f.session, "t", paths, Later());
  CHECK(f.held() > f.before);
  RegisterParquetAt(*f.session, "t", paths, second);
  CHECK(f.held() == f.before && f.Below(2000) == int64_t(300 * count));
}

void NothingStays() {
  Fixture f;
  f.Write(f.Path("a"), 1000);
  f.Write(f.Path("b"), 2000);
  f.before = f.held();
  const auto put = [&](const char* name) { RegisterParquetAt(*f.session, name, {f.Path(name)}, Later()); };
  // The first statement drops what it does not read.
  put("a");
  const auto one = f.held();
  put("b");
  CHECK(f.held() > one && f.Smallest("b") == 2000 && f.held() == f.before && f.Smallest("a") == 1000);
  // Registering again replaces what was there.
  put("a");
  CHECK(f.held() == one);
  put("a");
  CHECK(f.held() == one);
  // A statement that fails has taken it as well.
  bool failed = false;
  try { f.session->Sql("SELECT missing FROM a"); } catch (const EngineError&) { failed = true; }
  CHECK(failed && f.held() == f.before);
  put("a");
  f.session->Close();
  CHECK(f.held() == f.before);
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
  RegisterParquetAt(*f.session, "t", names, Later());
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
  RegisterParquetAt(*f.session, "t", names, Later());
  fs::rename(f.dir / "one", f.dir / "two");
  CHECK(f.Below(2000) == int64_t(300 * count));
}
#endif

// Takes a look while a statement reads its rows.
class Watching final : public BatchSource {
 public:
  Watching(Schema schema, std::function<void()> look) : schema_(std::move(schema)), look_(std::move(look)) {}
  const Schema& schema() const override { return schema_; }
  std::optional<Batch> Next() override { look_(); return {}; }
  void RequestCancel() noexcept override {}
 private:
  Schema schema_;
  std::function<void()> look_;
};

// Statements that plan and run in one step must not hold what they do not read while they run.
void LongStatementsDropTheRest() {
  Fixture f;
  f.Write(f.Path("read"), 1000);
  f.Write(f.Path("unread"), 1000);
  f.session->Execute("CREATE TABLE copied (v BIGINT)");
  const auto catalog = detail::CatalogAccess::Get(*f.session);
  const std::string rows = "SELECT v FROM read UNION ALL SELECT v FROM watching";
  for (const auto& statement : std::vector<std::string>{"CREATE TABLE made AS " + rows, "INSERT INTO copied " + rows,
                                                        "COPY (" + rows + ") TO '" + f.Path("out") + "' (FORMAT PARQUET)"}) {
    for (const char* name : {"read", "unread"}) RegisterParquetAt(*f.session, name, {f.Path(name)}, Later());
    // Look at what the session holds, and put it back.
    std::weak_ptr<const detail::OpenedFiles> unread;
    const auto left = catalog->TakeOpened();
    for (auto& [key, files] : *left) {
      if (key.second.front() == f.Path("unread")) unread = files;
      catalog->LeaveOpened(key.first, key.second, std::move(files));
    }
    CHECK(!unread.expired());
    bool ran = false;
    const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
    const auto look = [&] { ran = unread.expired(); };
    f.session->Execute(statement, {{"watching", f.session->FromSource(std::make_shared<Watching>(schema, look))}});
    CHECK(ran);
  }
}

// INSERT plans a SELECT * once to count its columns, and then again. Both plans use the files that the first one opened.
void PlansTwiceReadsOnce() {
  Fixture f;
  f.Write(f.Path("t"), 1000, 30, 2);
  f.session->Execute("CREATE TABLE copied (v BIGINT)");
  f.before = f.held();
  RegisterParquetAt(*f.session, "t", {f.Path("t")}, Later());
  const auto footer = FooterBytes(f.Path("t"));
  const auto run = [&] {
    const auto start = BytesRead();
    CHECK(f.session->Execute("INSERT INTO copied SELECT * FROM t").rows_affected == 30);
    const auto end = BytesRead();
    return start && end ? std::optional(*end - *start) : std::nullopt;
  };
  const auto first = run(), second = run();
  // Registering the file has read the footer for the first INSERT.
  if (first && second) CHECK(*second - *first >= footer && *second - *first < 2 * footer);
}

void CountsItsFooters() {
  Fixture f;
  const auto paths = Files(f, 3);
  for (const auto& path : paths) f.Write(path, 1000);
  f.before = f.held();
  for (const auto& given : {paths, {paths.front()}}) {
    RegisterParquetAt(*f.session, "t", given, Later());
    const auto held = f.held() - f.before;
    auto left = detail::CatalogAccess::Get(*f.session)->TakeOpened();
    CHECK(left && left->size() == 1);
    const auto bytes = left->begin()->second->bytes();
    CHECK(bytes == given.size() * FooterBytes(paths.front()) && bytes <= held);
    left.reset();
    CHECK(f.held() == f.before);
  }
}

bool Empty(const std::unique_ptr<detail::OpenedFilesMap>& files) { return !files || files->empty(); }

// Without memory at any point, the name reads either the old files or the new ones, as the
// registration says.
void FailsBeforeTheNameChanges() {
  Fixture f;
  f.Write(f.Path("old"), 5000);
  f.Write(f.Path("new"), 1000);
  bool failed = true;
  for (int n = 0; failed && n < 5000; ++n) {
    RegisterParquetAt(*f.session, "t", {f.Path("old")}, Later());
    failed = false;
    FailNewAfter(n);
    try { RegisterParquetAt(*f.session, "t", {f.Path("new")}, Later()); }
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
    try { RegisterParquetAt(*f.session, "t", paths, Later()); }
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

void KeepsToTheLimit() {
  struct Fake final : detail::OpenedFiles {
    explicit Fake(uint64_t size) : size(size) {}
    uint64_t bytes() const override { return size; }
    uint64_t size;
  };
  constexpr auto most = detail::SessionCatalog::kMostOpenedBytes;
  detail::SessionCatalog catalog;
  const auto leave = [&](const char* path, uint64_t size) { catalog.LeaveOpened("parquet", {path}, std::make_shared<Fake>(size)); };
  leave("a", most / 2);
  leave("b", most / 2 + 1);  // Too much together with the first.
  leave("c", most / 2);
  auto taken = catalog.TakeOpened();
  CHECK(taken && taken->size() == 2 && taken->contains({"parquet", {"a"}}) && taken->contains({"parquet", {"c"}}));
  CHECK(Empty(catalog.TakeOpened()));
  leave("a", most);
  CHECK(catalog.TakeOpened()->size() == 1);
  leave("a", most);
  leave("a", most + 1);  // Replaces the first, and is too large itself.
  CHECK(Empty(catalog.TakeOpened()));
  catalog.Close();
  leave("a", 1);
  CHECK(Empty(catalog.TakeOpened()));
}
// All references to one file in a statement share its footer.
void ReferencesShareOneFooter() {
  Fixture f;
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
    RUN(FollowsTheWorkingDirectory(count));
#if !defined(_WIN32)
    RUN(FollowsAFolderThatMoves(count));
#endif
  }
  RUN(ReferencesShareOneFooter());
  RUN(NothingStays());
  RUN(LongStatementsDropTheRest());
  RUN(PlansTwiceReadsOnce());
  RUN(CountsItsFooters());
  RUN(FailsBeforeTheNameChanges());
  RUN(NoFileIsLeftOut());
  RUN(KeepsToTheLimit());
}
