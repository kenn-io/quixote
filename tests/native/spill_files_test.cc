// SPDX-License-Identifier: MIT
// A process may only have so many files open. If it has too many temporary ones, further ones are regions of a single file. Nobody must notice that.
#include <algorithm>
#include <array>
#include <cstdio>
#include <filesystem>
#include <latch>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include "memory.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "show_row.h"
#include "spill.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
void Need(bool good, const std::string& what) { if (!good) throw std::runtime_error(what); }

// Only so many temporary files may have a file of their own, and the regions are short.
struct Limits {
  explicit Limits(uint64_t own, uint64_t region = 4096) { TestSpillLimits().own_files = own, TestSpillLimits().region_bytes = region; }
  ~Limits() { TestSpillLimits().own_files = UINT64_MAX, TestSpillLimits().region_bytes = usual; }
  const uint64_t usual = TestSpillLimits().region_bytes;
};
struct Folder {
  ~Folder() { std::filesystem::remove_all(path); }
  const std::filesystem::path path = MakeTestDirectory("quixote-spill-files");
};
struct Disk {
  Disk() { ledger->spill = std::make_shared<SpillDirectory>(folder.path); }
  const SharedSpillFile* shared() const { return ledger->spill->Shared(); }
  uint64_t SharedBytes() const {
    struct stat stat;
    Need(::fstat(shared()->fd(), &stat) == 0, "no shared file");
    return static_cast<uint64_t>(stat.st_size);
  }
  Folder folder;
  std::shared_ptr<MemoryLedger> ledger = std::make_shared<MemoryLedger>();
};
std::vector<std::byte> Bytes(size_t count, unsigned seed) {
  std::mt19937 random(seed);
  std::vector<std::byte> out(count);
  for (auto& b : out) b = static_cast<std::byte>(random());
  return out;
}

// Forty files grow in turn, get shorter, and go. Each one has to have its own bytes at any time, in regions that others had before.
void EachHasItsOwnBytes() {
  const Limits limits(3);
  const Disk disk;
  struct File {
    SpillFile file;
    std::vector<std::byte> bytes;
  };
  std::vector<File> files;
  std::mt19937 random(1);
  const auto check = [&](const File& one) {
    Need(one.file.size() == one.bytes.size(), "another size");
    for (size_t at = 0; at < one.bytes.size();) {
      std::vector<std::byte> some(std::min<size_t>(1 + random() % 9000, one.bytes.size() - at));
      one.file.Read(at, some);
      Need(std::equal(some.begin(), some.end(), one.bytes.begin() + static_cast<std::ptrdiff_t>(at)), "other bytes");
      at += some.size();
    }
  };
  for (unsigned step = 0; step < 1500; ++step) {
    if (files.size() < 40 && random() % 8 == 0) files.push_back({SpillFile(disk.ledger), {}});
    if (files.empty()) continue;
    const auto place = random() % files.size();
    auto& one = files[place];
    switch (random() % 16) {
      case 0:
        check(one);
        files.erase(files.begin() + static_cast<std::ptrdiff_t>(place));  // This also moves files.
        break;
      case 1: {
        const auto size = random() % (one.bytes.size() + 1);
        one.file.Truncate(size, 0), one.bytes.resize(size);
        break;
      }
      case 2: check(one); break;
      default: {
        const auto more = Bytes(random() % 6000, step);
        one.file.Append(more), one.bytes.insert(one.bytes.end(), more.begin(), more.end());
      }
    }
  }
  uint64_t all = 0;
  for (const auto& one : files) check(one), all += one.bytes.size();
  Need(files.size() > 20 && disk.ledger->stats().spilled_bytes == all, "other bytes on disk than counted");
  Need(disk.SharedBytes() > 0, "nobody was in the shared file");
  files.clear();
  Need(!disk.SharedBytes() && !disk.ledger->stats().spilled_bytes, "the disk has not got its space back");
}

// Threads append to the same files at once.
void ThreadsWriteTogether() {
  const Limits limits(0);
  const Disk disk;
  std::array<std::optional<SpillFile>, 3> files;
  for (auto& file : files) file.emplace(disk.ledger);
  struct Part { size_t file; uint64_t at; std::vector<std::byte> bytes; };
  std::array<std::vector<Part>, 4> written;
  {
    std::vector<std::jthread> threads;
    for (unsigned t = 0; t < written.size(); ++t)
      threads.emplace_back([&, t] {
        auto& parts = written[t];
        std::mt19937 random(t);
        for (unsigned i = 0; i < 200; ++i) {
          auto bytes = Bytes(1 + random() % 7000, t * 1000 + i);
          const size_t file = random() % files.size();
          const auto at = files[file]->AppendShared(bytes, 1);
          parts.push_back({file, at, std::move(bytes)});
        }
      });
  }
  // Only now, so that it also finds what somebody has written over later.
  int wrong = 0;
  for (const auto& parts : written)
    for (const auto& part : parts) {
      std::vector<std::byte> got(part.bytes.size());
      files[part.file]->Read(part.at, got);
      wrong += got != part.bytes;
    }
  Need(!wrong, std::to_string(wrong) + " parts have other bytes");
}

// Threads that want a file at the same moment get no more files of their own together than the process may have.
void ThreadsShareTheLimit() {
  constexpr uint64_t kOwn = 3;
  const Limits limits(kOwn);
  const Disk disk;
  // Those without a name, as the engine takes it away at once.
  const auto count = [] {
    int files = 0;
    struct stat stat;
    for (int fd = 0; fd < 1024; ++fd) files += ::fstat(fd, &stat) == 0 && S_ISREG(stat.st_mode) && !stat.st_nlink;
    return files;
  };
  const int before = count();
  for (int round = 0; round < 50; ++round) {
    std::array<std::optional<SpillFile>, 8> files;
    std::latch together(files.size());
    {
      std::vector<std::jthread> threads;
      for (auto& file : files) threads.emplace_back([&] { together.arrive_and_wait(), file.emplace(disk.ledger); });
    }
    Need(count() - before == kOwn, std::to_string(count() - before) + " files of their own");
  }
}

// A forked child lets go of what it has got from its parent. Both have the same file open, and the parent still reads its regions.
void AChildTakesNothingAway() {
  const Limits limits(0);
  const Disk disk;
  const auto bytes = Bytes(30'000, 3);
  std::optional<SpillFile> file(std::in_place, disk.ledger);
  file->Append(bytes);
  const auto child = ::fork();
  if (child == 0) {
    ::alarm(10);  // Only a child that waits for ever gets there.
    file->Truncate(5000, 0);
    file.reset();
    ::_exit(0);
  }
  int status = 1;
  while (::waitpid(child, &status, 0) != child) {}
  Need(child > 0 && !status, "the child has not ended well: " + std::to_string(status));
  std::vector<std::byte> got(bytes.size());
  file->Read(0, got);
  Need(got == bytes, "the child has changed the bytes of its parent");
}

// The application has opened all files that the process may have.
void NoFileIsLeft() {
  const Disk disk;
  rlimit before;
  Need(::getrlimit(RLIMIT_NOFILE, &before) == 0, "no limit");
  auto less = before;
  less.rlim_cur = 64;
  Need(::setrlimit(RLIMIT_NOFILE, &less) == 0, "no lower limit");
  std::vector<int> others;
  for (int fd; (fd = ::dup(STDERR_FILENO)) >= 0;) others.push_back(fd);
  std::string error;
  std::vector<std::byte> got(5000);
  const auto bytes = Bytes(5000, 7);
  try {
    SpillFile file(disk.ledger);
    file.Append(bytes), file.Read(0, got);
  } catch (const std::exception& failed) { error = failed.what(); }
  for (const int fd : others) ::close(fd);
  ::setrlimit(RLIMIT_NOFILE, &before);
  Need(error.empty() && got == bytes, "without a free number: " + error);
}

// Each count of different values that goes to disk takes sixteen files or more. So one query alone could take more than the process may open.
void OneQueryWithManyCounts() {
  const Folder folder;
  const Session session(Runtime::Make({.cpu_threads = 2, .io_threads = 1, .memory_limit = 256 << 20, .spill_directory = folder.path}), 6 << 20);
  std::string sql = "SELECT g";
  for (int i = 0; i < 12; ++i) sql += ", count(DISTINCT (x * " + std::to_string(2 * i + 3) + ") % " + std::to_string(10007 + i) + ")";
  const auto query = session.Sql(sql + " FROM (SELECT range % 50 AS g, range * 7919 AS x FROM range(40000)) GROUP BY g ORDER BY g");
  const auto run = [&] {
    const auto table = query.Collect({.profile = true});
    std::vector<std::string> rows;
    for (const auto& batch : table.batches()) for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(ShowRow(batch, row));
    return rows;
  };
  const auto all = run();
  rlimit before;
  Need(::getrlimit(RLIMIT_NOFILE, &before) == 0, "no limit");
  auto less = before;
  less.rlim_cur = 80;
  Need(::setrlimit(RLIMIT_NOFILE, &less) == 0, "no lower limit");
  std::string error;
  std::vector<std::string> some;
  try { some = run(); } catch (const std::exception& failed) { error = failed.what(); }
  ::setrlimit(RLIMIT_NOFILE, &before);
  Need(error.empty(), error);
  Need(all.size() == 50 && some == all, "other counts");
}
}  // namespace

int main() {
  // Whoever has started this program can have left files open. The limits here are on the numbers.
  for (int fd = STDERR_FILENO + 1; fd < 1024; ++fd) ::close(fd);
  // The engine does not use the single file then.
  rlimit longest;
  if (::getrlimit(RLIMIT_FSIZE, &longest) != 0 || longest.rlim_cur != RLIM_INFINITY) return std::puts("skipped: this process may not write long files"), 0;
  RUN(EachHasItsOwnBytes());
  RUN(ThreadsWriteTogether());
  RUN(ThreadsShareTheLimit());
  RUN(AChildTakesNothingAway());
  RUN(NoFileIsLeft());
  RUN(OneQueryWithManyCounts());
}
