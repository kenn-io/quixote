// SPDX-License-Identifier: MIT
// A disk that is full or broken while a query writes to it, reads back or makes a file. The query says so and leaves nothing behind,
// and the next one works.
#include <dlfcn.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdarg>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "nobody_asks.h"
#include "quixote/error.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "run_writer.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "sort.h"
#include "test_platform.h"

namespace {
enum class Fault { None, Full, Broken, End, Short, Interrupted };
constexpr const char* kFaults[]{"none", "disk full", "broken", "end of file", "short", "interrupted"};
// What happens to one of the calls below, from the call with the number `from` on.
struct Call {
  std::atomic<Fault> fault{Fault::None};
  std::atomic<int64_t> from{0}, count{0};
  void Set(Fault what, int64_t first) { fault = Fault::None; count = 0; from = first; fault = what; }
  // Only one call is interrupted, as the engine tries such a one again.
  Fault Next() {
    const auto number = count++;
    const auto what = fault.load();
    return what == Fault::Short || (what == Fault::Interrupted ? number == from : number >= from) ? what : Fault::None;
  }
} writes, reads, creates;

// The files of a query have no name, as the engine takes it away at once.
bool Spills(int file) {
  struct stat status;
  return !fstat(file, &status) && S_ISREG(status.st_mode) && !status.st_nlink;
}
template <class Real>
ssize_t Transfer(Call& call, int file, size_t size, Real&& real) {
  switch (Spills(file) ? call.Next() : Fault::None) {
    case Fault::None: return real(size);
    case Fault::Full: return errno = ENOSPC, -1;
    case Fault::Broken: return errno = EIO, -1;
    case Fault::End: return 0;
    case Fault::Short: return real(std::min<size_t>(size, 1000));
    case Fault::Interrupted: return errno = EINTR, -1;
  }
  return -1;
}
}  // namespace

// These stand in for those of the system.
#define REAL(name) reinterpret_cast<decltype(&name)>(dlsym(RTLD_NEXT, #name))
extern "C" {
ssize_t pwrite(int file, const void* data, size_t bytes, off_t offset) {
  static const auto real = REAL(pwrite);
  return Transfer(writes, file, bytes, [&](size_t size) { return real(file, data, size, offset); });
}
ssize_t pread(int file, void* data, size_t bytes, off_t offset) {
  static const auto real = REAL(pread);
  return Transfer(reads, file, bytes, [&](size_t size) { return real(file, data, size, offset); });
}
int openat(int directory, const char* path, int flags, ...) {
  static const auto real = REAL(openat);
  va_list more;
  va_start(more, flags);
  const auto mode = flags & O_CREAT ? va_arg(more, int) : 0;
  va_end(more);
  if ((flags & O_CREAT) && std::string_view(path).starts_with("quixote-") && creates.Next() != Fault::None) return errno = ENOSPC, -1;
  return real(directory, path, flags, mode);
}
}

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Directory {
  std::filesystem::path path = MakeTestDirectory("quixote-spill-errors");
  ~Directory() { std::filesystem::remove_all(path); }
};
int OpenFiles() {
  int open = 0;
  for (int file = 0; file < 1024; ++file) open += fcntl(file, F_GETFD) >= 0;
  return open;
}

std::string Text(int error) { return std::generic_category().message(error); }

struct Shape {
  std::string sql;
  uint64_t kib;
  // Its rows can stay in memory if the disk is full. Each further thread needs some memory of its own for that.
  bool optional = false;
  uint64_t kib_per_thread = 0;
};
// Texts of 360 KB, in no order.
constexpr auto kTable = "CREATE TABLE t AS SELECT i AS x, lpad((i * 7919 % 6000)::VARCHAR, 60, 'x') AS s FROM range(6000) AS r(i)";
const std::vector<Shape> kShapes{
    {"SELECT x, s FROM t ORDER BY s DESC", 600},
    {"SELECT s, count(*) AS n FROM t GROUP BY s", 600},
    {"SELECT count(DISTINCT s) AS a, count(DISTINCT x) AS b FROM t", 600},
    {"SELECT a.x, b.x AS y FROM t AS a JOIN t AS b ON a.s = b.s", 600},
    {"SELECT x, row_number() OVER (PARTITION BY x % 3 ORDER BY s) AS r FROM t", 600},
    {"WITH p AS (SELECT x, s FROM t LIMIT 6000) SELECT (SELECT sum(x) FROM p) AS a, (SELECT max(s) FROM p) AS b", 700, true, 200}};

struct Engine {
  explicit Engine(unsigned threads, uint64_t disk = 64 << 20)
      : threads(threads), runtime(MakeTestRuntime({.cpu_threads = threads, .io_threads = threads, .memory_limit = 64 << 20, .spill_directory = directory.path, .max_spill_bytes = disk})), session(runtime, 32 << 20) { session.Execute(kTable); }
  std::vector<std::string> Rows(const Shape& shape) {
    std::vector<std::string> rows;
    auto stream = session.Sql(shape.sql).Stream({.memory_limit = (shape.kib + shape.kib_per_thread * (threads - 1)) << 10});
    while (const auto batch = stream.Next())
      for (uint64_t row = 0; row < batch->num_rows(); ++row) {
        rows.emplace_back();
        for (size_t c = 0; c < batch->schema().fields.size(); ++c) rows.back() += Show(Columns(*batch)[c], batch->schema().fields[c].type, row) + " ";
      }
    if (shape.sql.find("ORDER BY s DESC") == std::string::npos) std::ranges::sort(rows);
    return rows;
  }
  // The error, or nothing if the rows are right.
  std::string Error(const Shape& shape, const std::vector<std::string>& want) {
    try { CHECK(Rows(shape) == want); }
    catch (const EngineError& error) {
      if (error.code() == ErrorCode::IO) return error.what();
      throw std::runtime_error("an error with code " + std::to_string(int(error.code())) + " and not of the disk: " + error.what());
    }
    return {};
  }
  void NothingIsLeft(int files) const {
    const auto stats = runtime->stats();
    CHECK(!stats.spilled_bytes && !stats.working_live_bytes && !stats.active_reserved_bytes);
    CHECK(OpenFiles() == files && std::filesystem::is_empty(directory.path));
  }
  unsigned threads;
  Directory directory;
  std::shared_ptr<Runtime> runtime;
  Session session;
};

std::string step;  // what the check that fails is about

void EachCallThatFails(unsigned threads) try {
  Engine engine(threads);
  for (const auto& shape : kShapes) {
    step = shape.sql;
    for (auto* call : {&writes, &reads, &creates}) call->Set(Fault::None, 0);
    const auto want = engine.Rows(shape);
    const int64_t calls[]{writes.count, reads.count, creates.count};
    // The single file for all is there from the start.
    const bool one_file = std::getenv("QUIXOTE_TEST_ONE_SPILL_FILE");
    CHECK(calls[0] > 2 && calls[1] > 2 && (calls[2] > 0) != one_file);
    const auto files = OpenFiles();
    const auto run = [&](Call& call, Fault fault, int64_t from) {
      step = shape.sql + "\n  " + (&call == &writes ? "write " : &call == &reads ? "read " : "create ") + std::to_string(from) + ": " + kFaults[int(fault)];
      call.Set(fault, from);
      const auto error = engine.Error(shape, want);
      step += error.empty() ? "\n  gave the right rows" : "\n  said: " + error;
      const bool reached = call.count > from;
      call.Set(Fault::None, 0);
      engine.NothingIsLeft(files);
      // With several threads another run can need fewer calls.
      return std::pair{reached, error};
    };
    const auto fails = [&](Call& call, Fault fault, int64_t all, const std::string& message) {
      for (const auto from : {int64_t{0}, int64_t{1}, all / 2, all - 1}) {
        if (from >= all) continue;  // A sort can do with a single file.
        const auto [reached, error] = run(call, fault, from);
        CHECK(reached ? error.find(message) != error.npos : error.empty());
        CHECK(reached || threads > 1);
      }
      step = shape.sql + "\n  after the last fault";
      CHECK(engine.Error(shape, want).empty());
    };
    fails(writes, Fault::Broken, calls[0], "spill write: " + Text(EIO));
    fails(reads, Fault::Broken, calls[1], "spill read: " + Text(EIO));
    fails(reads, Fault::End, calls[1], "truncated spill file");
    if (shape.optional) {
      CHECK(run(writes, Fault::Full, 0).second.empty() && run(writes, Fault::Full, calls[0] / 2).second.empty() && run(creates, Fault::Full, 0).second.empty());
    } else {
      fails(writes, Fault::Full, calls[0], "spill write: " + Text(ENOSPC));
      if (!one_file) fails(creates, Fault::Full, calls[2], "spill create: " + Text(ENOSPC));
    }
    // The rest of a short transfer and an interrupted one follow in the next call.
    for (auto* call : {&writes, &reads})
      for (const auto fault : {Fault::Short, Fault::Interrupted}) CHECK(run(*call, fault, 1).second.empty());
  }
} catch (const std::exception& error) {
  throw std::runtime_error(std::string(error.what()) + "\n  " + step);
}

// What a failed write had asked for does not count against the limit of the disk any more.
void ManyFailuresTakeNoRoom() {
  Engine engine(1, 2 << 20);
  const auto& sort = kShapes.front();
  const auto want = engine.Rows(sort);
  for (int i = 0; i < 300; ++i) {
    writes.Set(Fault::Broken, 0);
    CHECK(!engine.Error(sort, want).empty());
  }
  writes.Set(Fault::None, 0);
  CHECK(engine.Error(sort, want).empty() && writes.count > 2);
}

// The message names the file that is in the way, and does not call it a link.
void ADirectoryThatCannotBe() {
  const Directory directory;
  std::ofstream(directory.path / "file") << "x";
  std::string message;
  try { MakeTestRuntime({.cpu_threads = 1, .spill_directory = directory.path / "file" / "spill"}); }
  catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); message = error.what(); }
  CHECK(message.find(Text(ENOTDIR)) != message.npos && message.find("file") != message.npos && message.find("link") == message.npos);
}
}  // namespace

int main() {
  const NobodyAsksTheSystem quiet;
  RUN(EachCallThatFails(1));
  RUN(EachCallThatFails(4));
  // With such short blocks, several threads write a run of a sort to the same file at once.
  sort_step_rows.piece = 4 << 10;
  RUN(EachCallThatFails(4));
  std::cout << "  " << RunWriter::Shared() << " runs written by several threads" << std::endl;
  CHECK(RunWriter::Shared() > 20);
  RUN(ManyFailuresTakeNoRoom());
  RUN(ADirectoryThatCannotBe());
}
