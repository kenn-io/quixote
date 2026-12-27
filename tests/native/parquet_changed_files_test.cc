// SPDX-License-Identifier: MIT
// A plan holds the footers of its files, so it must not read a file that has changed since. The tests change real files between
// planning and running, and while a stream reads them.
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <numeric>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "file_error.h"
#include "parquet_pages.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#if !defined(_WIN32)
#include <sys/stat.h>
#endif
#if defined(__linux__)
#include <sys/syscall.h>
#include <sys/uio.h>
#include <unistd.h>

// Stands in for that of the system, so that a read which must not wait can get nothing, as on Linux 5.9 and 5.10.
namespace { std::atomic<unsigned> nothing_each = 0, no_wait_reads = 0; }  // 1: each read gets nothing. 3: each third one. 0: none.
extern "C" ssize_t preadv2(int file, const iovec* ranges, int count, off_t offset, int flags) {
  if (nothing_each && ++no_wait_reads % nothing_each == 0) return 0;
  return syscall(SYS_preadv2, file, ranges, count, offset, 0, flags);
}
#endif

using namespace quixote;
using namespace quixote::test;
namespace fs = std::filesystem;

namespace {
using Paths = std::vector<fs::path>;
#if defined(_WIN32)
constexpr bool kWindows = true;
#else
constexpr bool kWindows = false;
#endif
constexpr int64_t kRows = 4000, kFar = 1'000'000;

Paths Names(const Directory& folder, size_t count) {
  Paths out;
  for (size_t i = 0; i < count; ++i) out.push_back(folder.dir / (std::to_string(i) + ".parquet"));
  return out;
}
// Rows that count up from `first` in one column. Such files have the same size and layout for every `first`.
Bytes Numbers(int64_t first, int64_t rows = kRows, size_t group_rows = 500, bool statistics = true) {
  std::vector<int64_t> values(static_cast<size_t>(rows));
  std::iota(values.begin(), values.end(), first);
  auto column = Integers("a", values);
  column.statistics = statistics;
  return *MakeFile({std::move(column)}, {.group_rows = group_rows});
}
// Writes over the bytes that are there, so the file is never shorter in between.
void WriteOver(const fs::path& path, const Bytes& bytes) {
  std::fstream out(path, std::ios::binary | std::ios::in | std::ios::out);
  out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
  out.close();
  CHECK(out);
}
Paths Files(const Directory& folder, size_t count) {
  auto out = Names(folder, count);
  for (size_t i = 0; i < count; ++i) Save(out[i], Numbers(static_cast<int64_t>(i) * kRows));
  return out;
}

// Some systems count the times of files in steps of milliseconds. This goes on until a file that is written now gets a later one.
void LetTimePass(const fs::path& path) {
  const auto probe = path.parent_path() / "probe";
  do { Save(probe, Bytes(1)); } while (fs::last_write_time(probe) <= fs::last_write_time(path));
}
void WriteInPlace(const fs::path& path) {
  LetTimePass(path);
  const auto size = fs::file_size(path);
  WriteOver(path, Numbers(kFar));
  CHECK(fs::file_size(path) == size);
}
// What `change` does, but the file says that it was last written when it was before.
void WithItsOldTime(const fs::path& path, const std::function<void()>& change) {
  const auto before = fs::last_write_time(path);
  LetTimePass(path);
  change();
  fs::last_write_time(path, before);
  CHECK(fs::last_write_time(path) == before);
}
void Replace(const fs::path& path, const Bytes& bytes) {
  const auto other = path.parent_path() / "other";
  Save(other, bytes);
  fs::rename(other, path);
}

template <class F>
void FailsAsChanged(const fs::path& path, F run) {
  const auto message = Fails(ErrorCode::IO, run);
  CHECK(message.find("Parquet file changed since planning") != message.npos && message.find(path.filename().string()) != message.npos);
}

Query Scan(const Session& session, const Paths& paths) {
  std::vector<std::string> names;
  for (const auto& path : paths) names.push_back(path.string());
  return names.size() == 1 ? ScanParquet(session, names[0]) : ScanParquet(session, names);
}
std::string Listed(const Paths& paths) {
  std::string out;
  for (const auto& path : paths) out += (out.empty() ? "read_parquet(['" : ", '") + path.string() + "'";
  return out + "])";
}
std::string One(const Query& query) {
  const auto rows = Rows(query.Collect());
  CHECK(rows.size() == 1);
  return rows[0];
}
struct Engine {
  Engine() { EnableParquetSql(session); }
  // A query that failed has given everything back.
  void CheckIdle() const { CHECK(runtime->stats().working_live_bytes == 0); }
  std::shared_ptr<Runtime> runtime = MakeTestRuntime({.cpu_threads = 2});
  Session session = Session(runtime);
};

// What a query needs of a file: its values, only its statistics, or only its number of rows.
struct Need {
  std::string sql;
  std::function<int64_t(size_t files)> answer;
};
const std::vector<Need> kNeeds{
    {"SELECT max(a + 0) AS x FROM t", [](size_t files) { return static_cast<int64_t>(files) * kRows - 1; }},
    {"SELECT max(a) AS x FROM t", [](size_t files) { return static_cast<int64_t>(files) * kRows - 1; }},
    {"SELECT count(a) AS x FROM t WHERE a >= 1000000", [](size_t) { return int64_t{0}; }},
    {"SELECT count(*) AS x FROM t", [](size_t files) { return static_cast<int64_t>(files) * kRows; }}};

struct Planned {
  Planned(const Session& session, size_t files) {
    for (const auto& need : kNeeds) queries.push_back(session.Sql(need.sql)), answers.push_back(std::to_string(need.answer(files)));
    Check();
  }
  void Check() const {
    for (size_t q = 0; q < queries.size(); ++q) CHECK(One(queries[q]) == answers[q]);
  }
  std::vector<Query> queries;
  std::vector<std::string> answers;
};

// --- Between planning and running. ---

void AnotherFileFailsTheQuery() {
  enum Change { InPlace, WithOldTime, DamagedEnd, RenamedOver, Shorter, Deleted, kChanges };
  for (const size_t count : {1, 3})
    for (int change = 0; change < kChanges; ++change) {
      // Windows does not let anybody replace an open file, and keeps a deleted one until it is closed. Only a scan of one file
      // holds it open after planning.
      if (kWindows && count == 1 && (change == RenamedOver || change == Deleted)) continue;
      const Directory folder;
      const auto paths = Files(folder, count);
      const auto& path = paths.back();
      Engine engine;
      engine.session.RegisterQuery("t", Scan(engine.session, paths));
      const Planned before(engine.session, count);
      switch (change) {
        case InPlace: WriteInPlace(path); break;
        case WithOldTime: WithItsOldTime(path, [&] { WriteInPlace(path); }); break;  // The time of change and the footer still tell.
        case DamagedEnd: WithItsOldTime(path, [&] {
          auto bytes = *Load(path);
          std::memcpy(bytes.data() + bytes.size() - 4, "none", 4);
          WriteOver(path, bytes);
        }); break;
        case RenamedOver: Replace(path, Numbers(kFar)); break;
        case Shorter: Save(path, Numbers(kFar, 600)); break;  // The size alone tells, whatever the time is.
        case Deleted: fs::remove(path); break;
        default: break;
      }
      for (size_t q = 0; q < kNeeds.size(); ++q) {
        // The query from before the change, and a new one over the scan that is still there.
        for (const auto& query : {before.queries[q], engine.session.Sql(kNeeds[q].sql)}) {
          if (change != Deleted) { FailsAsChanged(path, [&] { query.Collect(); }); continue; }
          try {
            query.Collect();
            CHECK(false);
          } catch (const detail::FileError& error) {
            CHECK(error.error() == std::errc::no_such_file_or_directory);
          }
        }
      }
      engine.CheckIdle();
    }
}

// Without statistics, files with other rows have the same footer. Then only the time of writing tells, or that it is another file.
void OtherRowsUnderTheSameFooter() {
  for (const size_t count : {1, 3})
    for (const bool replace : {false, true}) {
      if (kWindows && count == 1 && replace) continue;
      const Directory folder;
      const auto paths = Names(folder, count);
      for (const auto& path : paths) Save(path, Numbers(0, kRows, 500, false));
      const auto other = Numbers(kFar, kRows, 500, false);
      Engine engine;
      engine.session.RegisterQuery("t", Scan(engine.session, paths));
      const auto query = engine.session.Sql("SELECT max(a) AS x FROM t");
      CHECK(One(query) == std::to_string(kRows - 1));
      const auto& path = paths.back();
      if (replace) WithItsOldTime(path, [&] { Replace(path, other); });
      else LetTimePass(path), WriteOver(path, other);
      FailsAsChanged(path, [&] { query.Collect(); });
    }
}

// Both move the time of change, but the file is the same.
void Link(const fs::path& path) {
  LetTimePass(path);
  fs::create_hard_link(path, path.string() + ".link");
}
void ChangeMode(const fs::path& path) {
  LetTimePass(path);
  fs::permissions(path, fs::perms::owner_read | fs::perms::owner_write);
}
void AnotherNameOrModeDoesNot() {
  for (const size_t count : {1, 3})
    for (const auto& change : {Link, ChangeMode}) {
      const Directory folder;
      auto paths = Files(folder, count);
      if (count > 1) Save(paths.emplace_back(folder.dir / "empty"), Numbers(0, 0));
      Engine engine;
      engine.session.RegisterQuery("t", Scan(engine.session, paths));
      const Planned before(engine.session, count);
      for (const auto& path : paths) change(path);
      before.Check();
      // The new time of change does not hide what happens later.
      WriteInPlace(paths[0]);
      for (const auto& query : before.queries) FailsAsChanged(paths[0], [&] { query.Collect(); });
    }
}

#if !defined(_WIN32)
// So it goes on when nobody may open the file any more, but it still sees that there are other rows in it. For root, who may open
// every file, this says less.
void AScanOfOneFileKeepsItOpen() {
  const Directory folder;
  const auto path = Files(folder, 1)[0];
  Engine engine;
  engine.session.RegisterQuery("t", Scan(engine.session, {path}));
  const Planned before(engine.session, 1);
  LetTimePass(path);
  fs::permissions(path, fs::perms::none);
  before.Check();
  fs::permissions(path, fs::perms::owner_read | fs::perms::owner_write);
  WithItsOldTime(path, [&] { WriteInPlace(path); });
  fs::permissions(path, fs::perms::none);
  for (const auto& query : before.queries) FailsAsChanged(path, [&] { query.Collect(); });
}

// Opening it would wait for somebody who writes to it.
void APipeInPlaceOfTheFileIsNotOpened() {
  const Directory folder;
  for (const size_t count : {1, 2}) {
    const auto paths = Files(folder, count);
    Engine engine;
    engine.session.RegisterQuery("t", Scan(engine.session, paths));
    const Planned before(engine.session, count);
    fs::remove(paths.back());
    CHECK(::mkfifo(paths.back().c_str(), 0600) == 0);
    for (const auto& query : before.queries) FailsAsChanged(paths.back(), [&] { query.Collect(); });
    fs::remove(paths.back());
  }
}
#endif

// A long footer is compared in pieces. The files differ in one value, whose statistics are far from both ends of the footer.
void TheWholeOfALongFooterCounts() {
  const Directory folder;
  const auto path = folder.dir / "a";
  std::vector<int64_t> values(3000);
  const auto file = [&] {
    auto column = Integers("a", values);
    column.statistics = true;
    return *MakeFile({std::move(column)}, {.group_rows = 1});
  };
  const auto first = file();
  uint32_t footer;
  std::memcpy(&footer, first.data() + first.size() - 8, 4);
  CHECK(footer > 150'000);
  Save(path, first);
  Engine engine;
  const auto query = Scan(engine.session, {path});
  Link(path);
  CHECK(query.Collect().num_rows() == values.size());
  for (const size_t other : {size_t{0}, size_t{1500}, values.size() - 1}) {
    values.assign(values.size(), 0);
    values[other] = 1;
    const auto changed = file();
    CHECK(changed.size() == first.size());
    WithItsOldTime(path, [&] { WriteOver(path, changed); });
    FailsAsChanged(path, [&] { query.Collect(); });
  }
  // With the old bytes it is the old file.
  WithItsOldTime(path, [&] { WriteOver(path, first); });
  CHECK(query.Collect().num_rows() == values.size());
}

void ANewStatementReadsTheFileThatIsThere() {
  for (const size_t count : {1, 3}) {
    const Directory folder;
    const auto paths = Files(folder, count);
    Engine engine;
    const auto later = "SELECT count(a) AS x FROM " + Listed(paths) + " WHERE a >= 1000000", most = "SELECT max(a + 0) AS x FROM " + Listed(paths);
    CHECK(One(engine.session.Sql(later)) == "0");
    WriteInPlace(paths.back());
    CHECK(One(engine.session.Sql(later)) == std::to_string(kRows));
    Replace(paths.back(), Numbers(2 * kFar));
    CHECK(One(engine.session.Sql(most)) == std::to_string(2 * kFar + kRows - 1));
  }
}

void ARelativePathSurvivesAChangeOfFolder() {
  const Directory folder;
  const auto paths = Files(folder, 2);
  const auto before = fs::current_path();
  Engine engine;
  fs::current_path(folder.dir);
  const auto one = Scan(engine.session, {paths[0].filename()}), both = Scan(engine.session, {paths[0].filename(), paths[1].filename()});
  fs::current_path(before);
  CHECK(one.Collect().num_rows() == kRows && both.Collect().num_rows() == 2 * kRows);
}

// --- Files that a query does not need. ---

void AnEmptyFileThatGotRows() {
  const Directory folder;
  auto paths = Files(folder, 2);
  Save(paths[1], Numbers(0, 0));
  Engine engine;
  engine.session.RegisterQuery("t", Scan(engine.session, paths));
  const auto count = engine.session.Sql("SELECT count(*) AS x FROM t");
  CHECK(One(count) == std::to_string(kRows));
  Save(paths[1], Numbers(0));
  FailsAsChanged(paths[1], [&] { count.Collect(); });
}

// The second and the last file were empty and have got rows since. A limit needs the files before its last row, and none behind it.
void ALimitNeedsTheFilesBeforeItsLastRow() {
  // One reader, four that do not read ahead because they have too little memory for it, and four that do.
  const ExecutionOptions readers[] = {{.max_contexts = 1}, {.memory_limit = 64 << 20, .max_contexts = 4}, {.memory_limit = 512 << 20, .max_contexts = 4}};
  for (const size_t group_rows : {size_t{500}, size_t{kRows}}) {
    const Directory folder;
    const auto paths = Names(folder, 4);
    for (size_t i = 0; i < 4; ++i) Save(paths[i], Numbers(0, i % 2 ? 0 : kRows, group_rows));
    const auto runtime = MakeTestRuntime({.cpu_threads = 2, .memory_limit = 1 << 30});
    const Session session(runtime, 1 << 30);
    const auto two = Scan(session, {paths[0], paths[1]}), all = Scan(session, paths);
    for (const auto& path : {paths[1], paths[3]}) Save(path, Numbers(0));
    for (const auto& options : readers)
      for (const auto& scan : {two, all}) {
        for (const uint64_t limit : {uint64_t{1}, uint64_t{kRows}}) CHECK(scan.Limit(limit).Collect(options).num_rows() == limit);
        FailsAsChanged(paths[1], [&] { scan.Limit(kRows + 1).Collect(options); });
      }
  }
}

void AConditionThatNothingMeetsNeedsNoFile() {
  for (const bool empty : {false, true}) {
    const Directory folder;
    const auto paths = Files(folder, empty ? 2 : 1);
    if (empty) Save(paths[0], Numbers(0, 0));
    Engine engine;
    engine.session.RegisterQuery("t", Scan(engine.session, paths));
    const auto query = engine.session.Sql("SELECT a FROM t WHERE a > 10 AND a < 5");
    for (const auto& path : paths) Save(path, Numbers(kFar));
    CHECK(query.Collect().num_rows() == 0);
  }
}

// --- While a stream reads. ---

constexpr int64_t kGroups = 200;
// A context holds a few batches ahead of the stream, and each row group is a batch of its own. So after the first one, nearly all
// of these small groups are still to be read.
Bytes ManyGroups(int64_t value) {
  return *MakeFile({Integers("a", std::vector<int64_t>(kGroups, value))}, {.group_rows = 1});
}
int64_t First(const Batch& batch) {
  const auto& column = detail::Columns(batch)[0];
  int64_t out;
  std::memcpy(&out, column.values.data() + 8 * column.offset, 8);
  return out;
}

// Without a filter the stream would deliver the new rows. With one it would drop them, and with two files go on to the next one.
void AFileWrittenWhileItIsRead() {
  for (const auto& [count, where] : {std::pair<size_t, std::string>{1, ""}, {1, " WHERE a = 1"}, {2, " WHERE a = 1"}}) {
    const Directory folder;
    const auto paths = Names(folder, count);
    for (const auto& path : paths) Save(path, ManyGroups(1));
    Engine engine;
    auto stream = engine.session.Sql("SELECT a FROM " + Listed(paths) + where).Stream({.max_contexts = 1});
    CHECK(First(*stream.Next()) == 1);
    LetTimePass(paths[0]);
    WriteOver(paths[0], ManyGroups(2));
    FailsAsChanged(paths[0], [&] {
      // Windows may set the time of a write only when the writer closes the file.
      while (const auto batch = stream.Next()) CHECK(First(*batch) == 1 || kWindows);
    });
    stream.Close();
    engine.CheckIdle();
  }
}

void AnotherNameOrModeWhileItIsRead() {
  for (const auto& change : {Link, ChangeMode}) {
    const Directory folder;
    const auto paths = Names(folder, 3);
    for (const auto& path : paths) Save(path, ManyGroups(1));
    Engine engine;
    auto stream = Scan(engine.session, paths).Stream({.max_contexts = 1});
    auto rows = stream.Next()->num_rows();
    CHECK(rows < kGroups);  // So the other two are still to be opened.
    for (const auto& path : paths) change(path);
    while (const auto batch = stream.Next()) rows += batch->num_rows();
    CHECK(rows == 3 * kGroups);
  }
}

#if !defined(_WIN32)
void AFileReplacedWhileItIsReadKeepsItsRows() {
  const Directory folder;
  const auto path = folder.dir / "a";
  Save(path, ManyGroups(1));
  Engine engine;
  auto stream = engine.session.Sql("SELECT a FROM '" + path.string() + "'").Stream({.max_contexts = 1});
  auto rows = stream.Next()->num_rows();
  CHECK(rows < kGroups / 2);
  LetTimePass(path);
  Replace(path, ManyGroups(2));
  while (const auto batch = stream.Next()) {
    CHECK(First(*batch) == 1);
    rows += batch->num_rows();
  }
  CHECK(rows == kGroups);
}
#endif

#if defined(__linux__)
// 0 is not the end of the file then. A file that has really become shorter is still an error.
void AReadThatMustNotWaitGetsNothing() {
  for (const unsigned each : {1, 2, 3}) {
    nothing_each = each;
    no_wait_reads = 0;
    const Directory folder;
    const auto paths = Files(folder, 3);
    Engine engine;
    engine.session.RegisterQuery("t", Scan(engine.session, paths));
    const Planned planned(engine.session, paths.size());
    CHECK(no_wait_reads >= each);
    const auto path = folder.dir / "shorter";
    Save(path, ManyGroups(1));
    auto stream = Scan(engine.session, {path}).Stream({.max_contexts = 1});
    CHECK(First(*stream.Next()) == 1);
    fs::resize_file(path, fs::file_size(path) / 2);
    (void)Fails(ErrorCode::IO, [&] { while (stream.Next()) {} });
  }
  nothing_each = 0;
}
#endif
}  // namespace

int main() {
  RUN(AnotherFileFailsTheQuery());
  RUN(OtherRowsUnderTheSameFooter());
  RUN(AnotherNameOrModeDoesNot());
  RUN(TheWholeOfALongFooterCounts());
  RUN(ANewStatementReadsTheFileThatIsThere());
  RUN(ARelativePathSurvivesAChangeOfFolder());
  RUN(AnEmptyFileThatGotRows());
  RUN(ALimitNeedsTheFilesBeforeItsLastRow());
  RUN(AConditionThatNothingMeetsNeedsNoFile());
  RUN(AFileWrittenWhileItIsRead());
  RUN(AnotherNameOrModeWhileItIsRead());
#if !defined(_WIN32)
  RUN(AScanOfOneFileKeepsItOpen());
  RUN(APipeInPlaceOfTheFileIsNotOpened());
  RUN(AFileReplacedWhileItIsReadKeepsItsRows());
#endif
#if defined(__linux__)
  RUN(AReadThatMustNotWaitGetsNothing());
#endif
}
