// SPDX-License-Identifier: MIT
// When a file that a query writes takes the place of the old one.
#include "check.h"
#include "array_fixture.h"
#include "parquet/write.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <filesystem>
#include <fstream>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#if !defined(_WIN32)
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

// Stands in for that of the system, so that a test can do without hard links.
namespace { bool no_hard_links = false; }
extern "C" int link(const char* from, const char* to) {
  if (no_hard_links) { errno = EPERM; return -1; }
  return linkat(AT_FDCWD, from, AT_FDCWD, to, 0);
}
#endif

using namespace quixote;
using namespace quixote::detail;
using namespace quixote::detail::parquet_write;

namespace {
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
// Other users can read a new file if they can read what this user makes otherwise. A file that is replaced keeps its permissions, also
// if it is a private one.
void Permissions() {
  const auto dir = MakeTestDirectory("quixote-permissions");
  const auto path = (dir / "t.parquet").string();
  Session session(MakeTestRuntime({1, 1, 32 << 20}), 4 << 20);
  const Schema x{{{"x", Type::Int64, false, {}}}, {}};
  const auto mode = [&] { struct stat info; CHECK(::stat(path.c_str(), &info) == 0); return info.st_mode & 0777; };
  const auto write = [&](bool overwrite) { WriteParquet(session.FromTable(Table::FromBatches(x, {FixtureBatch(x, {{1, 2, 3}})})), path, {.overwrite = overwrite}); };
  const auto before = ::umask(027);
  for (const bool overwrite : {false, true}) {
    write(overwrite);
    CHECK(mode() == 0640 && std::filesystem::remove(path));
  }
  write(false);
  for (const mode_t old : {0666, 0604, 0600}) {
    CHECK(::chmod(path.c_str(), old) == 0);
    write(true);
    CHECK(mode() == old);
  }
  ::umask(before);
  std::filesystem::remove_all(dir);
}

void WithoutHardLinks() {
  const auto dir = MakeTestDirectory("quixote-no-links");
  const auto path = dir / "t.parquet";
  Session session(MakeTestRuntime({1, 1, 32 << 20}), 4 << 20);
  const Schema x{{{"x", Type::Int64, false, {}}}, {}};
  const auto write = [&](int64_t value) { WriteParquet(session.FromTable(Table::FromBatches(x, {FixtureBatch(x, {{value}})})), path.string()); };
  no_hard_links = true;
  write(1);
  bool failed = false;
  try { write(2); }
  catch (const EngineError& error) { failed = error.code() == ErrorCode::IO && std::string(error.what()).find("exists") != std::string::npos; }
  no_hard_links = false;
  CHECK(failed && Values(ScanParquet(session, path.string()).Collect()) == std::vector<Cell>{1});
  // Nothing else is left.
  CHECK(std::filesystem::remove(path) && std::filesystem::remove(dir));
}
#endif
}  // namespace

int main() {
  WaitsForAReadAfterALimit();
#if !defined(_WIN32)
  Permissions();
  WithoutHardLinks();
#endif
}
