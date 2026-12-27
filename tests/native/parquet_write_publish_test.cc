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
#include <filesystem>
#include <fstream>
#include <latch>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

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
  const std::vector<Cell> ends{0, {}, -kDay, ((int64_t{1} << 31) - 1) * kDay, (int64_t{-1} << 31) * kDay};
  write(ends);
  const auto back = ScanParquet(session, path.string()).Collect();
  CHECK(back.schema().fields[0].type == Type::Date64() && Values(back) == ends);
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
}  // namespace

int main() {
  RUN(DatesThatDoNotFit());
  RUN(WaitsForAReadAfterALimit());
}
