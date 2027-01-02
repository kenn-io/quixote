// SPDX-License-Identifier: MIT
// When a file that a query writes takes the place of the old one.
#include "check.h"
#include "array_fixture.h"
#include "parquet/write.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#if !defined(_WIN32)
#include <cerrno>
#include <cstdlib>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <dlfcn.h>
#else
#include <sys/syscall.h>
#include <sys/xattr.h>
#endif

// These stand in for those of the system, so that a test can let them fail. A number is that of the error, or 0.
#if defined(__APPLE__)
#define REAL(name, ...) reinterpret_cast<decltype(&name)>(dlsym(RTLD_NEXT, #name))(__VA_ARGS__)
#else
#define REAL(name, ...) static_cast<int>(syscall(SYS_##name, __VA_ARGS__))
#endif
namespace {
std::function<void()> before_acl;  // Runs once.
int acl_fails = 0, link_fails = 0, new_name_fails = 0, group_fails = 0, mode_fails = 0, interrupts = 0;
bool Fails(int error) {
  if (interrupts > 0) return --interrupts, errno = EINTR, true;
  return error && (errno = error, true);
}
}  // namespace
extern "C" {
int linkat(int a, const char* from, int b, const char* to, int flags) { return Fails(link_fails) ? -1 : REAL(linkat, a, from, b, to, flags); }
int fchown(int file, uid_t user, gid_t group) { return Fails(group_fails) ? -1 : REAL(fchown, file, user, group); }
int fchmod(int file, mode_t mode) { return Fails(mode_fails) ? -1 : REAL(fchmod, file, mode); }
#if defined(__APPLE__)
int renameatx_np(int a, const char* from, int b, const char* to, unsigned flags) { return Fails(new_name_fails) ? -1 : REAL(renameatx_np, a, from, b, to, flags); }
#else
ssize_t fgetxattr(int file, const char* name, void* value, size_t size) {
  if (before_acl) std::exchange(before_acl, {})();
  if (acl_fails) return errno = acl_fails, -1;
  return syscall(SYS_fgetxattr, file, name, value, size);
}
int renameat2(int a, const char* from, int b, const char* to, unsigned flags) { return Fails(new_name_fails) ? -1 : REAL(renameat2, a, from, b, to, flags); }
#endif
}
#endif

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_write;

namespace {
// A Parquet file has whole days in 32 bits. A DATE64 from outside can have a time of day, or a day far away.
void DatesThatDoNotFit() {
  const auto dir = MakeTestDirectory("quixote-write-publish");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  constexpr int64_t kDay = 86'400'000;
  const Schema schema{{{"d", Type::Date64(), true, {}}}, {}};
  Session session(MakeTestRuntime({.cpu_threads = 2}));
  const auto path = dir / "dates.parquet";
  const auto write = [&](const std::vector<Cell>& days) { WriteParquet(session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {days})})), path.string(), {.overwrite = true}); };
  for (const auto& [wrong, message] : {std::pair{int64_t{-1}, "midnight"}, {kDay + 1, "midnight"}, {(int64_t{1} << 31) * kDay, "overflow"}, {((int64_t{-1} << 31) - 1) * kDay, "overflow"}}) {
    std::ofstream(path) << "original";
    std::string error;
    try { write({0, {}, wrong}); }
    catch (const EngineError& e) { if (e.code() == ErrorCode::Invalid) error = e.what(); }
    std::ifstream in(path);
    std::string line;
    std::getline(in, line);
    CHECK(error.find(message) != error.npos && line == "original" && std::distance(std::filesystem::directory_iterator(dir), {}) == 1);
  }
  write({0, {}, -kDay, INT32_MAX * kDay, INT32_MIN * kDay});
  CHECK(Values(ScanParquet(session, path.string()).Collect()) == (std::vector<Cell>{0, {}, -1, INT32_MAX, INT32_MIN}));
}

// After its three rows, the LIMIT needs no more from the source, but the read that has begun can still fail. The new
// file must wait for it: a statement that reports an error has not replaced the old one.
void WaitsForAReadAfterALimit() {
  const auto dir = MakeTestDirectory("quixote-write-publish");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  struct Late final : BatchSource {
    explicit Late(bool f) : fails(f) {}
    const Schema& schema() const override { return x; }
    std::optional<Batch> Next() override {
      if (!std::exchange(given, true)) return FixtureBatch(x, {{7, 7, 7, 7, 7}});
      began.count_down(); may_end.wait();
      if (fails) throw EngineError(ErrorCode::IO, "a later row");
      return {};
    }
    void RequestCancel() noexcept override {}
    const Schema x{{{"x", Type::Int64, false, {}}}, {}};
    const bool fails;
    bool given = false;
    std::latch began{1}, may_end{1};
  };
  // Hands on the first rows once the source is at its second read. After the LIMIT there would be none.
  struct Pass final : FunctionEvaluator {
    explicit Pass(Late& l) : late(l) {}
    Batch Evaluate(const Batch& arguments) override { late.began.wait(); return arguments; }
    void RequestCancel() noexcept override {}
    Late& late;
  };
  const auto path = dir / "late.parquet", other = dir / "other.parquet";
  const auto contents = [&] { std::ifstream in(path); std::string line; std::getline(in, line); return line; };
  for (const bool fails : {false, true}) {
    auto runtime = MakeTestRuntime({4, 2, 32 << 20});
    Session session(runtime, 4 << 20);
    std::ofstream(path) << "original";
    const auto late = std::make_shared<Late>(fails);
    session.RegisterFunction("acme_pass", {{Type::Int64}, Type::Int64, [&](const CallRequest&) { return std::make_shared<Pass>(*late); }});
    auto operation = StartWrite(session.Sql("SELECT acme_pass(x) AS x FROM s LIMIT 3", {{"s", session.FromSource(late)}}),
                                OpenWriteFile(path.string(), true), {}, {.max_contexts=4});
    late->began.wait();
    // A writer that did not wait would replace the file while the same threads write these.
    const auto rows = session.FromTable(Table::FromBatches(late->x, {FixtureBatch(late->x, {{1, 2, 3}})}));
    for (int i = 0; i < 5; ++i) WriteParquet(rows, other.string(), {.overwrite=true});
    const bool kept = contents() == "original";
    late->may_end.count_down();
    bool failed = false;
    try { operation.Finish(); }
    catch (const EngineError& e) { failed = e.code() == ErrorCode::IO; CHECK(failed); }
    CHECK(kept && failed == fails);
    if (fails) CHECK(contents() == "original");
    else CHECK(Values(ScanParquet(session, path.string()).Collect()) == (std::vector<Cell>{7, 7, 7}));
    CHECK(std::filesystem::remove(path) && std::filesystem::remove(other) && std::filesystem::is_empty(dir));
  }
}

#if !defined(_WIN32)
struct Files {
  ~Files() { std::filesystem::remove_all(dir); }
  void Write(int64_t value, bool overwrite) const {
    WriteParquet(session.FromTable(Table::FromBatches(x, {FixtureBatch(x, {{value}})})), path, {.overwrite = overwrite});
  }
  std::string Error(int64_t value, bool overwrite) const {
    try { Write(value, overwrite); }
    catch (const EngineError& error) { CHECK(error.code() == ErrorCode::IO); return error.what(); }
    return {};
  }
  // Whether the folder has this file and nothing else.
  bool Holds(int64_t value) const {
    const auto files = std::distance(std::filesystem::directory_iterator(dir), {});
    return files == 1 && Values(ScanParquet(session, path).Collect()) == std::vector<Cell>{value};
  }
  struct stat Info() const { struct stat info; CHECK(::stat(path.c_str(), &info) == 0); return info; }
  mode_t Mode() const { return Info().st_mode & 0777; }
  const std::filesystem::path dir = MakeTestDirectory("quixote-publish");
  const std::string path = (dir / "t.parquet").string();
  const Schema x{{{"x", Type::Int64, false, {}}}, {}};
  Session session{MakeTestRuntime({1, 1, 32 << 20}), 4 << 20};
};

// Others can read a new file if they can read what this user makes otherwise. One that takes the place of another keeps its
// permissions, also if it is a private one.
void Permissions() {
  const Files files;
  const auto before = ::umask(027);
  for (const bool overwrite : {false, true}) {
    files.Write(1, overwrite);
    CHECK(files.Mode() == 0640 && std::filesystem::remove(files.path));
  }
  files.Write(1, false);
  for (const mode_t old : {0600, 0604, 0666}) {
    CHECK(::chmod(files.path.c_str(), old) == 0);
    files.Write(2, true);
    CHECK(files.Mode() == old);
  }
  interrupts = 2;
  files.Write(2, true);
  CHECK(files.Mode() == 0666 && !interrupts && ::chmod(files.path.c_str(), 0600) == 0);
  // Without a way to change them, the old file stays. If they are right already, there is nothing to change.
  mode_fails = EIO;
  files.Write(3, true);
  CHECK(files.Mode() == 0600 && files.Holds(3) && ::chmod(files.path.c_str(), 0644) == 0);
  CHECK(!files.Error(4, true).empty() && files.Mode() == 0644 && files.Holds(3));
  mode_fails = 0;
  // A link that leads in a circle has no permissions.
  CHECK(std::filesystem::remove(files.path));
  std::filesystem::create_symlink(files.path, files.path);
  files.Write(5, true);
  CHECK(files.Mode() == 0640 && files.Holds(5));
  ::umask(before);
}

// A file stays with its group. If it cannot, others may only do what the old group and everybody could.
void Groups() {
  const Files files;
  files.Write(1, false);
  const auto usual = files.Info().st_gid;
  std::vector<gid_t> groups(static_cast<size_t>(std::max(0, ::getgroups(0, nullptr))));
  CHECK(::getgroups(static_cast<int>(groups.size()), groups.data()) == std::ssize(groups));
  if (::geteuid() == 0) groups.push_back(usual + 1);
  const auto other = std::ranges::find_if(groups, [&](gid_t group) { return group != usual; });
  if (other == groups.end()) return;  // This user has only one.
  for (const auto& [old, without] : {std::pair{0640, 0600}, {0604, 0600}, {0644, 0644}, {0664, 0644}}) {
    for (const bool may : {true, false}) {
      CHECK(::chown(files.path.c_str(), static_cast<uid_t>(-1), *other) == 0 && ::chmod(files.path.c_str(), static_cast<mode_t>(old)) == 0);
      group_fails = may ? 0 : EPERM;
      files.Write(2, true);
      CHECK(files.Info().st_gid == (may ? *other : usual) && files.Mode() == static_cast<mode_t>(may ? old : without));
    }
  }
  group_fails = 0;
}

// If the permissions do not say everything about who may read the old file, only its owner may read the new one.
void OnlyForTheOwner() {
  const Files files;
  const auto check = [&](int64_t value) {
    files.Write(value, true);
    CHECK(files.Mode() == 0600 && files.Holds(value));
    CHECK(::chmod(files.path.c_str(), 0640) == 0);
  };
  CHECK(::mkfifo(files.path.c_str(), 0644) == 0);
  check(1);
  if (::geteuid() != 0) {  // Nobody keeps that user from reading.
    CHECK(::chmod(files.path.c_str(), 0240) == 0);
    files.Write(2, true);
    CHECK(files.Mode() == 0200 && ::chmod(files.path.c_str(), 0640) == 0);
  }
#if defined(__APPLE__)
  for (const std::string rule : {"everyone deny execute", "everyone deny read"}) {
    CHECK(std::system(("/bin/chmod +a '" + rule + "' " + files.path).c_str()) == 0);
    check(3);
  }
#else
  acl_fails = EIO;  // Nobody knows whether it has one.
  check(3);
  acl_fails = ENOTSUP;
  files.Write(3, true);
  CHECK(files.Mode() == 0640);
  acl_fails = 0;
  // The user may read and write, and user 12345 may read. The group and all others may do nothing, but the bits are 0640.
  struct Entry { uint16_t tag, rights; uint32_t id; };
  struct { uint32_t version = 2; Entry entries[5]{{1, 6, UINT32_MAX}, {2, 4, 12345}, {4, 0, UINT32_MAX}, {16, 4, UINT32_MAX}, {32, 0, UINT32_MAX}}; } acl;
  if (::setxattr(files.path.c_str(), "system.posix_acl_access", &acl, sizeof(acl), 0)) return;  // Not every file system has them.
  CHECK(files.Mode() == 0640);
  // Another writer replaces the file at that moment. Its own has no ACL.
  const auto other = files.path + "-other";
  { std::ofstream out(other); }
  before_acl = [&] { std::filesystem::rename(other, files.path); };
  check(4);
  CHECK(!before_acl && !::setxattr(files.path.c_str(), "system.posix_acl_access", &acl, sizeof(acl), 0));
  check(5);
  // The folder gives one to each new file.
  CHECK(::setxattr(files.dir.c_str(), "system.posix_acl_default", &acl, sizeof(acl), 0) == 0);
  check(6);
#endif
}

// A link into a folder that this user may not enter. Only the link is replaced.
void ALinkIntoAPrivateFolder() {
  if (::geteuid() == 0) return;  // Nobody keeps that user out.
  const Files files, other;
  other.Write(1, false);
  std::filesystem::create_symlink(other.path, files.path);
  CHECK(::chmod(other.dir.c_str(), 0) == 0);
  const auto error = files.Error(2, true);
  CHECK(::chmod(other.dir.c_str(), 0700) == 0 && error.empty());
  CHECK(files.Mode() == 0600 && files.Holds(2) && other.Holds(1));
}

void WithoutHardLinks() {
  const Files files;
  link_fails = EPERM;
  files.Write(1, false);
  CHECK(files.Holds(1) && files.Error(2, false).find("exists") != std::string::npos && files.Holds(1));
  // Nor a way to give a file its name only if nobody has it. Then nothing can be promised.
  new_name_fails = EINVAL;
  CHECK(files.Error(2, false).find("overwrite=True") != std::string::npos && files.Holds(1));
  files.Write(3, true);
  CHECK(files.Holds(3));
  new_name_fails = EIO;
  CHECK(files.Error(4, false).find("overwrite") == std::string::npos && files.Holds(3));
  link_fails = new_name_fails = 0;
}
#endif
}  // namespace

int main() {
  RUN(DatesThatDoNotFit());
  RUN(WaitsForAReadAfterALimit());
#if !defined(_WIN32)
  RUN(Permissions());
  RUN(Groups());
  RUN(OnlyForTheOwner());
  RUN(ALinkIntoAPrivateFolder());
  RUN(WithoutHardLinks());
#endif
}
