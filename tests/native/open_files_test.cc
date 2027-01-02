// SPDX-License-Identifier: MIT
// A process may only have so many files open at the same time. Queries that run together have to get along with that, as none of them knows how many
// the others need.
#include <atomic>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <sys/resource.h>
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

constexpr int kQueries = 24;  // More than files can be open.
constexpr uint64_t kRows = 2000;
// Two files with the numbers from `first` on. Each row has a long text, so a query cannot prepare all of them before somebody takes the first ones.
std::string WriteFolder(Session& session, const std::filesystem::path& folder, uint64_t first) {
  std::filesystem::create_directory(folder);
  for (int file = 0; file < 2; ++file)
    WriteParquet(session.Sql("SELECT range AS id, repeat('text ' || range, 400) AS note FROM range(" + std::to_string(first + file * kRows) + ", " + std::to_string(first + (file + 1) * kRows) + ")"),
                 (folder / (std::to_string(file) + ".parquet")).generic_string(), {.row_group_rows = 250, .page_rows = 250});
  return (folder / "*.parquet").generic_string();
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

// Threads read twenty files of which most are closed, and others put new ones in their place meanwhile. Each read has to come from its own file.
void AReadFindsItsFile(const std::filesystem::path& folder) {
  constexpr int kFiles = 20, kThreads = 4, kSteps = 2000;
  std::vector<std::string> paths;
  for (int i = 0; i < kFiles; ++i) {
    paths.push_back((folder / ("number" + std::to_string(i))).string());
    std::ofstream(paths.back(), std::ios::binary).write(reinterpret_cast<const char*>(&i), sizeof i);
  }
  const auto open = [&](int i) {
    const auto once = [&] { return ::open(paths[i].c_str(), O_RDONLY | O_CLOEXEC); };
    int fd = once();
    if (fd < 0 && detail::SharedDescriptor::MakeRoomAfter(errno)) fd = once();
    if (fd < 0) throw std::runtime_error("cannot open a file");
    return fd;
  };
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
  (void)detail::SharedDescriptor::MakeRoomAfter(EMFILE);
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

// Many queries stand in the same two files.
void QueriesShareTheirFiles(Session& session, const std::filesystem::path& folder) {
  const auto query = session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / "same", 7) + "')");
  const Room room(20);
  std::vector<Reader> readers;
  for (int i = 0; i < kQueries; ++i) readers.emplace_back(query), readers.back().Next();
  for (auto& reader : readers) reader.Finish(7);
}

// Many queries stand in two files each. No one may wait until another is done with its own, as the application could read them in any order.
void EachQueryHasItsOwnFiles(Session& session, const std::filesystem::path& folder) {
  std::vector<Query> queries;
  for (int i = 0; i < kQueries; ++i) queries.push_back(session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / std::to_string(i), uint64_t(i) * 1000) + "')"));
  const Room room(20);
  std::vector<Reader> readers;
  for (const auto& query : queries) readers.emplace_back(query), readers.back().Next();
  for (int round = 0; round < 3; ++round) for (auto& reader : readers) reader.Next();
  for (size_t i = readers.size(); i-- > 0;) readers[i].Finish(i * 1000);
}

// While a file is closed, somebody puts another one in its place. Its query then has the right rows, if the file was still open, or it fails.
void AnotherFileInItsPlaceIsNoticed(Session& session, const std::filesystem::path& folder) {
  std::vector<Query> queries;
  for (int i = 0; i < kQueries; ++i) queries.push_back(session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / ("old" + std::to_string(i)), 0) + "')"));
  WriteFolder(session, folder / "new", 1000);
  const Room room(20);
  std::vector<Reader> readers;
  for (const auto& query : queries) readers.emplace_back(query), readers.back().Next();
  for (int i = 0; i < kQueries; ++i) {
    const auto other = folder / ("old" + std::to_string(i)) / "other";
    std::filesystem::copy_file(folder / "new" / "0.parquet", other);
    std::filesystem::rename(other, folder / ("old" + std::to_string(i)) / "0.parquet");
  }
  int noticed = 0;
  for (auto& reader : readers) {
    try {
      reader.Finish(0);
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
  Session session(Runtime::Make({2, 1, 1 << 30}), 8 << 20);
  EnableParquetSql(session);
  RUN(AReaderComesWhileItsFileIsClosed(folder));
  RUN(AReadFindsItsFile(folder));
  RUN(QueriesShareTheirFiles(session, folder));
  RUN(EachQueryHasItsOwnFiles(session, folder));
  RUN(AnotherFileInItsPlaceIsNoticed(session, folder));
}
