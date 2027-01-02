// SPDX-License-Identifier: MIT
// A process may only have so many files open at the same time. Queries that run together have to get along with that, as none of them knows how many
// the others need.
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include <sys/resource.h>

#include "batch.h"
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

constexpr uint64_t kRows = 20'000;
// Two files with the numbers from `first` on.
std::string WriteFolder(Session& session, const std::filesystem::path& folder, uint64_t first) {
  std::filesystem::create_directory(folder);
  for (int file = 0; file < 2; ++file)
    WriteParquet(session.Sql("SELECT range AS id, 'text ' || range AS note FROM range(" + std::to_string(first + file * kRows) + ", " + std::to_string(first + (file + 1) * kRows) + ")"),
                 (folder / (std::to_string(file) + ".parquet")).generic_string(), {.row_group_rows = 4000, .page_rows = 1000});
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

// Forty queries stand in the same two files.
void QueriesShareTheirFiles(Session& session, const std::filesystem::path& folder) {
  const auto query = session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / "same", 7) + "')");
  const Room room(20);
  std::vector<Reader> readers;
  for (int i = 0; i < 40; ++i) readers.emplace_back(query), readers.back().Next();
  for (auto& reader : readers) reader.Finish(7);
}

// Forty queries stand in two files each. No one may wait until another is done with its own, as the application could read them in any order.
void EachQueryHasItsOwnFiles(Session& session, const std::filesystem::path& folder) {
  std::vector<Query> queries;
  for (uint64_t i = 0; i < 40; ++i) queries.push_back(session.Sql("SELECT * FROM read_parquet('" + WriteFolder(session, folder / std::to_string(i), i * 1000) + "')"));
  const Room room(20);
  std::vector<Reader> readers;
  for (const auto& query : queries) readers.emplace_back(query), readers.back().Next();
  for (int round = 0; round < 3; ++round) for (auto& reader : readers) reader.Next();
  for (size_t i = readers.size(); i-- > 0;) readers[i].Finish(i * 1000);
}
}  // namespace

int main() {
  const auto folder = MakeTestDirectory("quixote-open-files");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{folder};
  Session session(Runtime::Make({2, 1, 256 << 20}), 64 << 20);
  EnableParquetSql(session);
  RUN(QueriesShareTheirFiles(session, folder));
  RUN(EachQueryHasItsOwnFiles(session, folder));
}
