// SPDX-License-Identifier: MIT
// Files that are not in memory are opened a few ahead. Nobody may notice that but by the time it takes: the error is always that of
// the first bad file, and one free file handle is enough.
#include <cstring>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

#include "parquet_pages.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#if !defined(_WIN32)
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

using namespace quixote;
using namespace quixote::test;
namespace fs = std::filesystem;

namespace {
constexpr size_t kFiles = 30;

// Two rows, a and a + 100, with a text of `length` bytes that the footer has as well.
Bytes File(int64_t a, size_t length = 1) {
  auto numbers = Integers("a", {a, a + 100});
  auto texts = Texts("s", {std::string(length, 'x'), std::string(length, 'x')}, Coding::Plain);
  numbers.statistics = texts.statistics = true;
  return *MakeFile({std::move(numbers), std::move(texts)}, {});
}

struct Files : Directory {
  explicit Files(const std::vector<size_t>& lengths = {1}) {
    for (size_t f = 0; f < kFiles; ++f) {
      paths.push_back((dir / ("part" + std::to_string(f) + ".parquet")).string());
      bytes.push_back(File(static_cast<int64_t>(f), lengths[f % lengths.size()]));
      Restore(f);
    }
  }
  void Restore(size_t f) const {
    fs::remove(paths[f]);
    Save(paths[f], bytes[f]);
  }
  std::vector<std::string> paths;
  std::vector<Bytes> bytes;
};

// The files were just written, so they are in memory. Linux can drop one once it is on the disk, but not in a file system that has no
// disk. From the first file on that is not in memory, the next ones are opened ahead. macOS always does that.
void Forget(const std::vector<std::string>& paths) {
#if defined(__linux__)
  for (const auto& path : paths) {
    if (!fs::is_regular_file(path)) continue;
    const int file = ::open(path.c_str(), O_RDWR);
    CHECK(file >= 0 && ::fsync(file) == 0);
    ::posix_fadvise(file, 0, 0, POSIX_FADV_DONTNEED);
    ::close(file);
    return;
  }
#endif
}

// --- What is wrong with a file. ---

using Damage = std::function<void(const std::string& path, const Bytes& bytes)>;
void Remove(const std::string& path, const Bytes&) { fs::remove(path); }
void Cut(const std::string& path, const Bytes& bytes) { Save(path, std::span(bytes).first(bytes.size() - 20)); }
void Shorten(const std::string& path, const Bytes& bytes) { Save(path, std::span(bytes).first(4)); }
void NearlyEmpty(const std::string& path, const Bytes& bytes) { Save(path, std::span(bytes).first(10)); }
void ZeroTheFooter(const std::string& path, const Bytes& bytes) {
  auto damaged = bytes;
  uint32_t length;
  std::memcpy(&length, damaged.data() + damaged.size() - 8, 4);
  std::memset(damaged.data() + damaged.size() - 8 - length, 0, length);
  Save(path, damaged);
}
void OtherType(const std::string& path, const Bytes&) { Save(path, *MakeFile({Texts("a", {"text"}, Coding::Plain), Texts("s", {"x"}, Coding::Plain)}, {})); }
#if !defined(_WIN32)
// Without a writer, opening it would wait forever.
void Pipe(const std::string& path, const Bytes&) {
  fs::remove(path);
  CHECK(::mkfifo(path.c_str(), 0600) == 0);
}
#endif

// The code and the text of the error.
std::string ErrorOf(const Session& session, const Files& files) {
  Forget(files.paths);
  try { ScanParquet(session, files.paths); }
  catch (const EngineError& error) { return std::to_string(static_cast<int>(error.code())) + " " + error.what(); }
  throw std::runtime_error("expected an error");
}
bool Has(const std::string& text, const std::string& part) { return text.find(part) != text.npos; }

void TheFirstBadFileIsReported() {
  const Files files;
  const Session session(MakeTestRuntime());
  const std::pair<Damage, std::string> firsts[] = {{Remove, ""}, {Cut, "invalid Parquet magic"}, {Shorten, "Parquet file is too short"}, {NearlyEmpty, "Parquet file is too short"}};
  std::vector<Damage> seconds{Remove, Cut, Shorten, ZeroTheFooter};
#if !defined(_WIN32)
  seconds.push_back(Pipe);
#endif
  for (const size_t place : {0, 12})
    for (const auto& [first, text] : firsts) {
      first(files.paths[place], files.bytes[place]);
      const auto alone = ErrorOf(session, files);
      CHECK(Has(alone, text) && Has(alone, fs::path(files.paths[place]).filename().string()));
      for (const auto& second : seconds) {
        for (const size_t behind : {place + 1, place + 3, kFiles - 1}) {
          second(files.paths[behind], files.bytes[behind]);
          CHECK(ErrorOf(session, files) == alone);
        }
        for (const size_t behind : {place + 1, place + 3, kFiles - 1}) files.Restore(behind);
      }
      files.Restore(place);
    }
  CHECK(ScanParquet(session, files.paths).Collect().num_rows() == 2 * kFiles);
}

// All footers are read before the first one is decoded.
void AFileThatCannotBeReadComesBeforeOneThatDoesNotFit() {
  const Files files;
  const Session session(MakeTestRuntime());
  Remove(files.paths[20], {});
  const auto missing = ErrorOf(session, files);
  for (const auto& bad : {ZeroTheFooter, OtherType}) {
    bad(files.paths[3], files.bytes[3]);
    CHECK(ErrorOf(session, files) == missing);
  }
  files.Restore(20);
  CHECK(Has(ErrorOf(session, files), "incompatible Parquet type for column a"));
}

void FootersOfVeryDifferentLength() {
  const std::vector<size_t> lengths{1, 40, 3000, 200'000, 7};
  const Files files(lengths);
  Session session(MakeTestRuntime());
  Forget(files.paths);
  session.RegisterQuery("t", ScanParquet(session, files.paths));
  size_t texts = 0, numbers = 0;
  for (size_t f = 0; f < kFiles; ++f) texts += 2 * lengths[f % lengths.size()], numbers += 2 * f + 100;
  CHECK(Rows(session.Sql("SELECT count(*) AS n, CAST(sum(a) AS BIGINT) AS a, CAST(sum(length(s)) AS BIGINT) AS s FROM t").Collect()) ==
        std::vector<std::string>{std::to_string(2 * kFiles) + "|" + std::to_string(numbers) + "|" + std::to_string(texts)});
}

#if !defined(_WIN32)
void AFewFreeFileHandlesAreEnough(size_t free) {
  const Files files;
  const Session session(MakeTestRuntime({.cpu_threads = 2}));
  Forget(files.paths);
  rlimit before;
  CHECK(::getrlimit(RLIMIT_NOFILE, &before) == 0);
  auto low = before;
  low.rlim_cur = 100;
  std::vector<int> held;
  const auto let_go = [&](size_t keep) {
    for (; held.size() > keep; held.pop_back()) ::close(held.back());
  };
  CHECK(::setrlimit(RLIMIT_NOFILE, &low) == 0);
  for (int handle; (handle = ::open("/dev/null", O_RDONLY)) >= 0;) held.push_back(handle);
  const auto most = held.size();
  let_go(most - free);
  fs::rename(files.paths[20], files.paths[20] + "x");
  std::string error;
  try { ScanParquet(session, files.paths); } catch (const EngineError& missing) { error = missing.what(); }
  fs::rename(files.paths[20] + "x", files.paths[20]);
  std::optional<Query> scan;
  try { scan = ScanParquet(session, files.paths); } catch (const EngineError& failed) { std::fprintf(stderr, "%s\n", failed.what()); }
  let_go(0);
  CHECK(::setrlimit(RLIMIT_NOFILE, &before) == 0);
  CHECK(most > 50 && Has(error, "No such file or directory") && scan);
  CHECK(scan->Collect().num_rows() == 2 * kFiles);
}
#endif
}  // namespace

int main() {
  RUN(TheFirstBadFileIsReported());
  RUN(AFileThatCannotBeReadComesBeforeOneThatDoesNotFit());
  RUN(FootersOfVeryDifferentLength());
#if !defined(_WIN32)
  RUN(AFewFreeFileHandlesAreEnough(1));
  RUN(AFewFreeFileHandlesAreEnough(3));
#endif
}
