// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "check.h"
#include "parquet/file.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "sql/catalog.h"
#include "test_platform.h"
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <string>
#include <vector>

// The first statement after RegisterParquet uses the footers that the registration read.
using namespace quixote;
namespace fs = std::filesystem;

namespace {
// A file counts as settled some time after it was written. The tests move the clock instead of waiting.
constexpr int64_t kLater = 3600;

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
  // `rows` numbers from `start` on. Numbers of one length give files of one size.
  void Write(const std::string& path, int64_t start, int rows = 300) {
    const Schema schema{{{"v", Type::Int64, false, {}}}, {}};
    std::vector<Cell> values;
    for (int i = 0; i < rows; ++i) values.emplace_back(start + i);
    WriteParquet(session->FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})})), path,
                 {.compression = ParquetCompression::Uncompressed, .row_group_rows = 100, .page_rows = 100, .overwrite = true});
  }
  int64_t Smallest(const std::string& table) { return *Values(session->Sql("SELECT min(v) FROM " + table).Collect())[0]; }
};

// What this process has read from files so far, where the system tells.
std::optional<uint64_t> BytesRead() {
  std::ifstream in("/proc/self/io");
  std::string name;
  uint64_t value;
  if (in >> name >> value && name == "rchar:") return value;
  return {};
}

std::vector<std::string> Files(const Fixture& f, size_t count) {
  std::vector<std::string> paths;
  for (size_t i = 0; i < count; ++i) paths.push_back(f.Path("part" + std::to_string(i) + ".parquet"));
  return paths;
}

void ReadsFootersOnce(size_t count) {
  Fixture f;
  const auto paths = Files(f, count);
  for (size_t i = 0; i < count; ++i) f.Write(paths[i], 1000 + 1000 * i, 5000);
  f.before = f.held();
  detail::parquet_scan::RegisterParquetAhead(*f.session, "t", paths, kLater);
  CHECK(f.held() > f.before);
  const auto start = BytesRead();
  {
    const auto query = f.session->Sql("SELECT min(v), max(v) FROM t");
    if (const auto end = BytesRead(); start && end) CHECK(*end - *start < 1000);  // One footer has more.
    const auto result = query.Collect();
    CHECK(Values(result, 0)[0] == 1000 && Values(result, 1)[0] == int64_t(1000 * count + 4999));
  }
  CHECK(f.held() == f.before);
  // From then on every statement reads them itself.
  const auto again = BytesRead();
  {
    const auto query = f.session->Sql("SELECT min(v) FROM t");
    if (const auto end = BytesRead(); again && end) CHECK(*end - *again > 1000 * count);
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
    detail::parquet_scan::RegisterParquetAhead(*f.session, "t", paths, kLater);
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
      try { f.Smallest("t"); } catch (const EngineError& error) { failed = error.code() == ErrorCode::IO; }
      CHECK(failed);
    } else {
      CHECK(f.Smallest("t") == 1000);
    }
    CHECK(f.held() == f.before);
  }
}

// A file that was just written can change again without a new time.
void LeavesNewFilesAlone() {
  Fixture f;
  f.Write(f.Path("a"), 1000);
  f.before = f.held();
  // An hour ago the file was not there yet, so any clock calls it too new.
  detail::parquet_scan::RegisterParquetAhead(*f.session, "t", {f.Path("a")}, -kLater);
  CHECK(f.held() == f.before && f.Smallest("t") == 1000);
}

void NothingStays() {
  Fixture f;
  f.Write(f.Path("a"), 1000);
  f.Write(f.Path("b"), 2000);
  f.before = f.held();
  const auto put = [&](const char* name) { detail::parquet_scan::RegisterParquetAhead(*f.session, name, {f.Path(name)}, kLater); };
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
  const auto start = fs::current_path();
  std::vector<std::string> names;
  for (size_t i = 0; i < count; ++i) names.push_back("part" + std::to_string(i));
  for (const char* folder : {"one", "two"}) {
    fs::create_directory(f.dir / folder);
    for (const auto& name : names) f.Write((f.dir / folder / name).string(), folder[0] == 'o' ? 1000 : 2000);
  }
  fs::current_path(f.dir / "one");
  detail::parquet_scan::RegisterParquetAhead(*f.session, "t", names, kLater);
  fs::current_path(f.dir / "two");
  const auto smallest = f.Smallest("t");
  fs::current_path(start);
  CHECK(smallest == 2000);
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
  CHECK(taken.size() == 2 && taken.contains({"parquet", {"a"}}) && taken.contains({"parquet", {"c"}}));
  CHECK(catalog.TakeOpened().empty());
  leave("a", most);
  leave("a", most + 1);  // Replaces the first, and is too large itself.
  CHECK(catalog.TakeOpened().empty());
  catalog.Close();
  leave("a", 1);
  CHECK(catalog.TakeOpened().empty());
}
}  // namespace

int main() {
  for (const size_t count : {1, 3}) {
    ReadsFootersOnce(count);
    SeesNewFiles(count);
    FollowsTheWorkingDirectory(count);
  }
  LeavesNewFilesAlone();
  NothingStays();
  KeepsToTheLimit();
}
