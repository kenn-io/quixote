// SPDX-License-Identifier: MIT
// A process may only have so many files open at the same time. Queries that run together have to get along with that, as none of them knows how many
// the others need.
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <deque>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <utility>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "batch.h"
#include "open_files.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "test_platform.h"

using namespace quixote;

namespace {
// Only so many more files than now can be open until it goes.
class Room {
 public:
  explicit Room(int files) {
    ::getrlimit(RLIMIT_NOFILE, &before_);
    const int next = ::dup(STDERR_FILENO);  // The lowest number that is free, and the limit is on the numbers.
    ::close(next);
    auto less = before_;
    less.rlim_cur = static_cast<rlim_t>(next + files);
    if (::setrlimit(RLIMIT_NOFILE, &less) != 0) throw std::runtime_error("no limit on open files");
  }
  ~Room() { ::setrlimit(RLIMIT_NOFILE, &before_); }

 private:
  rlimit before_;
};

// Closes all files that nobody reads at the moment.
void CloseAll() {
  bool failed = false;
  ::close(detail::SharedDescriptor::Open([&] { return std::exchange(failed, true) ? ::dup(STDERR_FILENO) : (errno = EMFILE, -1); }));
}

constexpr int kQueries = 24;  // More than files can be open.
constexpr uint64_t kRows = 1000;
// Two files with the numbers from `first` on. Each row has a long text, so a query cannot prepare all of them before somebody takes the first ones.
std::string WriteFolder(Session& session, const std::filesystem::path& folder, uint64_t first) {
  std::filesystem::create_directory(folder);
  for (int file = 0; file < 2; ++file)
    WriteParquet(session.Sql("SELECT range AS id, repeat('text ' || range, 400) AS note FROM range(" + std::to_string(first + file * kRows) + ", " + std::to_string(first + (file + 1) * kRows) + ")"),
                 (folder / (std::to_string(file) + ".parquet")).generic_string(), {.row_group_rows = 100, .page_rows = 100});
  return (folder / "*.parquet").generic_string();
}
// For each query a folder of its own with such files. They are copies, as it takes longer to write them. Every other query has the numbers from kOther on.
constexpr uint64_t kOther = 1000;
std::vector<Query> ScanFolders(Session& session, const std::filesystem::path& folder) {
  std::filesystem::create_directory(folder);
  (void)WriteFolder(session, folder / "even", 0), (void)WriteFolder(session, folder / "odd", kOther);
  std::vector<Query> queries;
  for (int i = 0; i < kQueries; ++i) {
    std::filesystem::copy(folder / (i % 2 ? "odd" : "even"), folder / std::to_string(i));
    queries.push_back(session.Sql("SELECT * FROM read_parquet('" + (folder / std::to_string(i) / "*.parquet").generic_string() + "')"));
  }
  return queries;
}

// A query of which the application takes one batch after the other. In between it keeps its place in the file.
struct Reader {
  ResultStream stream;
  uint64_t rows = 0, sum = 0;
  explicit Reader(const Query& query) : stream(query.Stream()) {}
  bool Next() {
    const auto batch = stream.Next();
    if (!batch) return false;
    const auto& ids = detail::Columns(*batch).front();
    const auto* values = reinterpret_cast<const int64_t*>(ids.values.data()) + ids.offset;
    rows += batch->num_rows();
    for (uint64_t row = 0; row < batch->num_rows(); ++row) sum += static_cast<uint64_t>(values[row]);
    return true;
  }
  void Finish(uint64_t first) {
    while (Next()) {}
    const auto all = 2 * kRows;
    if (rows != all || sum != all * first + all * (all - 1) / 2) throw std::runtime_error("other rows: " + std::to_string(rows));
  }
};

// As the engine does it.
int Open(const std::string& path) {
  const int fd = detail::SharedDescriptor::Open([&] { return ::open(path.c_str(), O_RDONLY | O_CLOEXEC); });
  if (fd < 0) throw std::runtime_error("cannot open a file");
  return fd;
}

// Threads read twenty files of which most are closed, and others put new ones in their place meanwhile. Each read has to come from its own file.
void AReadFindsItsFile(const std::filesystem::path& folder) {
  constexpr int kFiles = 20, kThreads = 4, kSteps = 2000;
  std::vector<std::string> paths;
  for (int i = 0; i < kFiles; ++i) {
    paths.push_back((folder / ("number" + std::to_string(i))).string());
    std::ofstream(paths.back(), std::ios::binary).write(reinterpret_cast<const char*>(&i), sizeof i);
  }
  const auto open = [&](int i) { return Open(paths[i]); };
  struct Place {
    std::mutex mutex;
    std::shared_ptr<detail::SharedDescriptor> file;
  };
  std::vector<Place> places(kFiles);
  std::atomic<int> opened{0}, wrong{0}, failed{0};
  const Room room(40);  // The files take a quarter, and while the threads open and close some, there can be twice as many for a moment.
  std::vector<std::jthread> threads;
  for (int t = 0; t < kThreads; ++t)
    threads.emplace_back([&, t] {
      std::mt19937 random(t);
      for (int step = 0; step < kSteps; ++step) try {
        const int i = static_cast<int>(random() % kFiles);
        std::shared_ptr<detail::SharedDescriptor> file;
        {
          std::lock_guard lock(places[i].mutex);
          if (!places[i].file || random() % 50 == 0) {
            detail::SharedDescriptor::MakeRoom();
            places[i].file = std::make_shared<detail::SharedDescriptor>(open(i), [&, i] { return ++opened, open(i); });
          }
          file = places[i].file;
        }
        // It holds the file for a while, so that a file that is closed too early is gone when it reads.
        const detail::SharedDescriptor::Use use(*file);
        for (int again = 0; again < 3; ++again) {
          int got = -1;
          if (::pread(use, &got, sizeof got, 0) != sizeof got || got != i) ++wrong;
          std::this_thread::yield();
        }
      } catch (const std::exception&) { ++failed; }
    });
  threads.clear();
  if (wrong || failed || !opened) throw std::runtime_error(std::to_string(wrong) + " wrong and " + std::to_string(failed) + " failed reads, and " + std::to_string(opened) + " files opened again");
}

// A reader comes while somebody is about to close the file, and then a second one. The first one must not read from a number that is closed: the next file
// that anybody opens gets that number, and its bytes would come without an error.
void AReaderComesWhileItsFileIsClosed(const std::filesystem::path& folder) {
  const auto mine = (folder / "mine").string(), other = (folder / "other").string();
  std::ofstream(mine) << "mine.";
  std::ofstream(other) << "other";
  const auto open = [](const std::string& path) { return ::open(path.c_str(), O_RDONLY | O_CLOEXEC); };
  const detail::SharedDescriptor file(open(mine), [&] { return open(mine); });
  std::optional<detail::SharedDescriptor::Use> first, second;
  detail::SharedDescriptor::before_taking = [&] { (first ? second : first).emplace(file); };
  CloseAll();
  detail::SharedDescriptor::before_taking = nullptr;
  if (!first) throw std::runtime_error("nobody wanted to close the file");
  if (!second) second.emplace(file);
  const int next = open(other);
  for (const auto* reader : {&first, &second}) {
    char bytes[5] = {};
    if (::pread(**reader, bytes, 5, 0) != 5 || std::string(bytes, 5) != "mine.") throw std::runtime_error("a reader got '" + std::string(bytes, 5) + "'");
  }
  ::close(next);
}

// Who may not wait gets no file that is closed, and does not open it again.
void SomeDoNotOpen(const std::filesystem::path& folder) {
  const auto path = (folder / "closed").string();
  std::ofstream(path) << "closed";
  int opened = 0;
  const detail::SharedDescriptor file(Open(path), [&] { return ++opened, Open(path); });
  using Use = detail::SharedDescriptor::Use;
  if (Use(file, false) < 0) throw std::runtime_error("an open file counts as closed");
  CloseAll();
  if (Use(file, false) >= 0 || opened) throw std::runtime_error("somebody who may not wait has opened a file");
  if (const Use use(file); use < 0 || opened != 1 || Use(file, false) != use) throw std::runtime_error("the file is not open again");
  CloseAll();
  if (Use(file, false) >= 0) throw std::runtime_error("somebody still counts as a user");
}

// The process forks while a thread of it has the list of all files locked. That thread is not there in the child, which runs queries of its own and lets go
// of what it has got from its parent.
void AChildHasItsOwnFiles(Session& session, const std::filesystem::path& folder) {
  const auto pattern = WriteFolder(session, folder / "fork", 5);
  const auto path = (folder / "fork" / "0.parquet").string();
  auto inherited = std::make_unique<detail::SharedDescriptor>(Open(path), [&] { return Open(path); });
  pid_t child = -1;
  detail::SharedDescriptor::before_taking = [&] {
    if (child != -1) return;
    child = ::fork();
    if (child) return;
    ::alarm(10);  // Only a child that waits for ever gets there.
    int outcome = 1;
    try {
      inherited.reset();
      Session own(Runtime::Make({1, 1, 1 << 30}), 4 << 20);
      EnableParquetSql(own);
      Reader(own.Sql("SELECT * FROM read_parquet('" + pattern + "')")).Finish(5);
      outcome = 0;
    } catch (const std::exception& error) { std::fprintf(stderr, "in the child: %s\n", error.what()); }
    ::_exit(outcome);
  };
  CloseAll();
  detail::SharedDescriptor::before_taking = nullptr;
  int status = 1;
  while (::waitpid(child, &status, 0) != child) {}
  if (child < 0 || status) throw std::runtime_error("the child has not ended well: " + std::to_string(status));
}

// The process has no number left. Two threads want to open a file, and the first one is about to close those that nobody reads. There is enough for both.
void TwoMakeRoomAtOnce(const std::filesystem::path& folder) {
  const auto path = (folder / "idle").string();
  std::ofstream(path) << "idle";
  std::vector<std::unique_ptr<detail::SharedDescriptor>> idle;
  for (int i = 0; i < 4; ++i) idle.push_back(std::make_unique<detail::SharedDescriptor>(Open(path), [&] { return Open(path); }));
  const Room room(0);
  std::vector<int> others;
  for (int fd; (fd = ::dup(STDERR_FILENO)) >= 0;) others.push_back(fd);
  std::atomic<int> failed{0};
  std::atomic<bool> tried{false};
  std::jthread second;
  const auto open = [&](std::atomic<bool>* tries) {
    const int fd = detail::SharedDescriptor::Open([&] {
      const int got = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
      const int error = errno;
      if (tries) tries->store(true), tries->notify_all();
      return errno = error, got;
    });
    fd < 0 ? void(++failed) : void(::close(fd));
  };
  detail::SharedDescriptor::before_taking = [&] {
    if (second.joinable()) return;
    second = std::jthread([&] { open(&tried); });
    tried.wait(false);  // It has found no number either.
  };
  open(nullptr);
  second.join();
  detail::SharedDescriptor::before_taking = nullptr;
  for (const int fd : others) ::close(fd);
  if (failed) throw std::runtime_error(std::to_string(failed) + " of two could not open a file");
}

// Many queries are planned at the same time. Each of them opens some files ahead if their ends are not in memory, and together they have to leave enough.
void ManyPlansAtOnce(const std::filesystem::path& folder) {
  const auto runtime = Runtime::Make({2, 1, 1 << 30});
  std::deque<Session> sessions;
  for (int i = 0; i < 8; ++i) sessions.emplace_back(runtime, 4 << 20), EnableParquetSql(sessions.back());
  std::filesystem::create_directory(folder / "plans");
  const auto path = folder / "plans" / "0.parquet";
  WriteParquet(sessions.front().Sql("SELECT range AS id FROM range(3)"), path.string());
  for (int i = 1; i < 30; ++i) std::filesystem::copy_file(path, folder / "plans" / (std::to_string(i) + ".parquet"));
  const auto sql = "SELECT count(*) AS n FROM read_parquet('" + (folder / "plans" / "*.parquet").generic_string() + "')";
  const Room room(30);
  std::atomic<int> failed{0};
  std::vector<std::jthread> threads;
  for (auto& session : sessions)
    threads.emplace_back([&] {
      for (int round = 0; round < 10; ++round) try { (void)session.Sql(sql); } catch (const std::exception&) { ++failed; }
    });
  threads.clear();
  if (failed) throw std::runtime_error(std::to_string(failed) + " of 80 plans failed");
}

// How often this file is open.
int TimesOpen(const std::filesystem::path& path) {
  struct stat wanted, other;
  ::stat(path.c_str(), &wanted);
  int times = 0;
  for (int fd = 0; fd < 1024; ++fd) times += ::fstat(fd, &other) == 0 && other.st_dev == wanted.st_dev && other.st_ino == wanted.st_ino;
  return times;
}

// Many queries stand in the same two files.
void QueriesShareTheirFiles(Session& session, const std::filesystem::path& folder) {
  const auto query = session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / "same", 7) + "')");
  const Room room(20);
  std::vector<Reader> readers;
  for (int i = 0; i < kQueries; ++i) readers.emplace_back(query), readers.back().Next();
  const auto first = TimesOpen(folder / "same" / "0.parquet"), second = TimesOpen(folder / "same" / "1.parquet");
  // Each of the three threads can have opened one for a moment, to see if it is still the same.
  if (first > 4 || second > 4 || first + second == 0) throw std::runtime_error("the files are open " + std::to_string(first) + " and " + std::to_string(second) + " times");
  for (auto& reader : readers) reader.Finish(7);
}

// Two queries of different runtimes share a file. Once the first one and all around it are gone, nothing of it stays, although the other one goes on reading.
void AFileKeepsNothingOfAQuery(const std::filesystem::path& folder) {
  const auto make = [] { return Runtime::Make({1, 1, 1 << 30}); };
  const auto first = make(), second = make();
  std::optional<Session> one(std::in_place, first, 4 << 20);
  Session other(second, 4 << 20);
  for (auto* each : {&*one, &other}) EnableParquetSql(*each);
  const auto sql = "SELECT * FROM read_parquet('" + WriteFolder(*one, folder / "gone", 0) + "')";
  const auto before = first->stats().metadata_logical_bytes;
  std::optional<Reader> reader(std::in_place, one->Sql(sql));
  reader->Next();
  Reader stays(other.Sql(sql));
  stays.Next();
  if (first->stats().metadata_logical_bytes <= before) throw std::runtime_error("the first query has no metadata");
  reader.reset(), one.reset();
  const auto after = first->stats().metadata_logical_bytes;
  if (after > before) throw std::runtime_error(std::to_string(after - before) + " bytes of a query stay after it");
  CloseAll();
  stays.Finish(0);
}

// Two queries know the same files by different names. One of these names goes while the files are closed, and the other query does not need it.
void ANameOfAnotherQueryGoes(Session& session, const std::filesystem::path& folder) {
  (void)WriteFolder(session, folder / "named", 3);
  std::filesystem::create_directory(folder / "alias");
  for (const char* name : {"0.parquet", "1.parquet"}) std::filesystem::create_hard_link(folder / "named" / name, folder / "alias" / name);
  const auto scan = [&](const char* name) { return session.Sql("SELECT * FROM read_parquet('" + (folder / name / "*.parquet").generic_string() + "')"); };
  std::vector<Reader> readers;
  for (const char* name : {"alias", "named"}) readers.emplace_back(scan(name)), readers.back().Next();
  CloseAll();
  std::filesystem::remove_all(folder / "alias");
  readers.back().Finish(3);
}

// Somebody writes a file again in its place while it is closed: with another content, but as long as before, and with the old time. A new plan would see
// that by the end of the file, and so does the query. New permissions alone are no reason to fail.
void AFileIsWrittenInItsPlace(Session& session, const std::filesystem::path& folder) {
  for (const bool other : {false, true}) {
    const auto name = std::string(other ? "over" : "mode");
    const auto path = folder / name / "0.parquet";
    Reader reader(session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / name, 0) + "')"));
    reader.Next();
    const auto before = std::filesystem::last_write_time(path);
    CloseAll();
    if (other) {
      std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
      file.seekp(-9, std::ios::end);  // The last byte of the metadata.
      file.put('\x7f');
    } else std::filesystem::permissions(path, std::filesystem::perms::owner_read);
    std::filesystem::last_write_time(path, before);
    std::string error;
    try { reader.Finish(0); } catch (const EngineError& failed) { error = failed.what(); }
    if (error.starts_with("Parquet file changed since planning") != other || (!other && !error.empty())) throw std::runtime_error(name + ": '" + error + "'");
  }
}

// Many queries stand in two files each. No one may wait until another is done with its own, as the application could read them in any order.
void EachQueryHasItsOwnFiles(Session& session, const std::filesystem::path& folder) {
  const auto queries = ScanFolders(session, folder / "own");
  const Room room(20);
  std::vector<Reader> readers;
  for (const auto& query : queries) readers.emplace_back(query), readers.back().Next();
  for (int round = 0; round < 3; ++round) for (auto& reader : readers) reader.Next();
  for (size_t i = readers.size(); i-- > 0;) readers[i].Finish(i % 2 * kOther);
}

// While a file is closed, somebody puts another one in its place. Its query then has the right rows, if the file was still open, or it fails.
void AnotherFileInItsPlaceIsNoticed(Session& session, const std::filesystem::path& folder) {
  const auto queries = ScanFolders(session, folder / "old");
  const Room room(20);
  std::vector<Reader> readers;
  for (const auto& query : queries) readers.emplace_back(query), readers.back().Next();
  for (int i = 0; i < kQueries; ++i) {
    // It has the same size and time, so only the look at the file itself tells.
    const auto path = folder / "old" / std::to_string(i) / "0.parquet", other = path.parent_path() / "other";
    std::filesystem::copy_file(path, other);
    std::filesystem::last_write_time(other, std::filesystem::last_write_time(path));
    std::filesystem::rename(other, path);
  }
  int noticed = 0;
  for (size_t i = 0; i < readers.size(); ++i) {
    try {
      readers[i].Finish(i % 2 * kOther);
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::IO || !std::string(error.what()).starts_with("Parquet file changed since planning")) throw;
      ++noticed;
    }
  }
  // Only half of them could stay open.
  if (noticed < kQueries / 4) throw std::runtime_error("only " + std::to_string(noticed) + " queries have noticed it");
}
}  // namespace

int main() {
  // Whoever has started this program can have left files open. The limits here would be larger with them.
  for (int fd = STDERR_FILENO + 1; fd < 1024; ++fd) ::close(fd);
  const auto folder = MakeTestDirectory("quixote-open-files");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{folder};
  Session session(Runtime::Make({2, 1, 1 << 30}), 4 << 20), one_thread(Runtime::Make({1, 1, 1 << 30}), 4 << 20);
  for (auto* each : {&session, &one_thread}) EnableParquetSql(*each);
  RUN(AReaderComesWhileItsFileIsClosed(folder));
  RUN(AReadFindsItsFile(folder));
  RUN(SomeDoNotOpen(folder));
  RUN(AChildHasItsOwnFiles(session, folder));
  RUN(TwoMakeRoomAtOnce(folder));
  RUN(ManyPlansAtOnce(folder));
  RUN(QueriesShareTheirFiles(session, folder));
  // With a second thread a file can be opened for the first time at any moment, and that is another case.
  RUN(ANameOfAnotherQueryGoes(one_thread, folder));
  RUN(AFileKeepsNothingOfAQuery(folder));
  RUN(AFileIsWrittenInItsPlace(one_thread, folder));
  RUN(EachQueryHasItsOwnFiles(session, folder));
  RUN(AnotherFileInItsPlaceIsNoticed(session, folder));
}
