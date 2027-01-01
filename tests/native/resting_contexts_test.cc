// SPDX-License-Identifier: MIT
// Contexts that cannot go on rest: they do not get up for each batch that the caller takes. They must not miss anything else, and the
// rows of others must go out without delay.
#include "check.h"
#include "chosen_order.h"
#include "parquet/file.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>

using namespace quixote;
using namespace quixote::detail;

namespace {
// Most contexts have nothing to do here: the file has fewer parts than there are contexts, or only a few of them have room to read at
// once. They rest, and do not get up for each batch that goes out. Otherwise nearly all steps would be such looks. But they must hear
// of everything else: room, and the end of the stage. And a query that the caller cancels, or that fails, ends with them asleep.
void TheOthersRestWhileAFewRead(const std::filesystem::path& dir) {
  constexpr size_t kContexts = 16;
  constexpr uint64_t kRows = 6'000, kMemory = 1'280 << 10;
  for (const uint64_t rows : {kRows / 6, kRows / 20}) {
    const auto path = (dir / ("rest" + std::to_string(rows) + ".parquet")).string();
    WriteParquet(Session(MakeTestRuntime({1, 1, 128 << 20}), 128 << 20).Sql("SELECT i, repeat(CAST(i AS VARCHAR), 60) AS s FROM range(" + std::to_string(kRows) + ") t(i)"),
                 path, {.row_group_rows = static_cast<uint32_t>(rows), .page_rows = static_cast<uint32_t>(rows)});
    const auto [runtime, order] = ChosenOrder::Make({kContexts, 1, 64 << 20});
    Session session(runtime, kMemory);
    for (const bool filters : {false, true}) {
      auto query = ScanParquet(session, path);
      if (filters) query = query.Filter(Col("i").Modulo(Lit(int64_t{7})).Greater(Lit(int64_t{0})));
      const uint64_t expected = filters ? kRows - (kRows + 6) / 7 : kRows;
      for (uint64_t seed = 0; seed < 2; ++seed) {
        order->Seed(seed);
        const auto before = order->steps();
        // Takes the next batch when all threads sleep. Then there has to be one, or the end.
        auto stream = query.Stream();
        uint64_t batches = 0, found = 0;
        const auto take = [&] {
          order->RunAll();
          CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
          const auto batch = stream.Next();
          if (!batch) return false;
          ++batches;
          found += batch->num_rows();
          return true;
        };
        while (take()) {}
        CHECK(found == expected);
        const auto steps = order->steps() - before;
        if (steps > batches * kContexts * 3 / 4) throw std::runtime_error(std::to_string(steps) + " steps for " + std::to_string(batches) + " batches");
        // Whenever all sleep, one more wake for everybody must find nothing to do.
        if (!seed) CHECK(order->RunForASlowCaller(session, query, kMemory) == expected);
        stream = query.Stream();
        for (const auto taken = batches = 0; batches < taken + 1 + 40 * seed;) CHECK(take());
        QueryAccess::CancelHandle(stream)();
        order->RunAll();
        const auto ends_with = [&] {
          try { while (take()) {} }
          catch (const EngineError& error) { return std::optional(error.code()); }
          return std::optional<ErrorCode>();
        };
        CHECK(ends_with() == ErrorCode::Cancelled);
        // The last two rows fail, and the filter leaves one of them.
        stream = query.Select({Col("i").Add(Lit(INT64_MAX - static_cast<int64_t>(kRows) + 3)).Alias("x"), Col("s")}).Stream();
        CHECK(ends_with() == ErrorCode::Invalid);
      }
    }
  }
}
// Most of the second row group is not in the cache of the system, so its reads are steps of their own, which the test holds back. The
// index behind it is there.
struct HalfInCache final : parquet_scan::File {
  explicit HalfInCache(const std::string& path) {
    std::ifstream file(path, std::ios::binary);
    bytes.assign(std::istreambuf_iterator<char>(file), {});
  }
  int64_t size() const override { return static_cast<int64_t>(bytes.size()); }
  bool CanReadAvailable() const noexcept override { return true; }
  size_t ReadAvailable(int64_t offset, std::span<std::byte> to) const override {
    const auto wanted = static_cast<int64_t>(to.size()), there = offset > size() / 100 * 98 ? wanted : std::clamp<int64_t>(size() / 100 * 52 - offset, 0, wanted);
    Read(offset, to.first(static_cast<size_t>(there)));
    return static_cast<size_t>(there);
  }
  void Read(int64_t offset, std::span<std::byte> to) const override { std::memcpy(to.data(), bytes.data() + offset, to.size()); }
  std::string bytes;
};
// One context has read the first row group and rests. With much memory, several of its batches still wait behind those that the caller
// has. The other context waits for the disk, so it cannot hand them on. If nobody did, the caller would wait for a read that these rows
// do not need.
void RowsGoOutWhileAnotherOneReads(const std::filesystem::path& dir) {
  constexpr uint32_t kRows = 10'000;
  const auto path = (dir / "half.parquet").string();
  WriteParquet(Session(MakeTestRuntime({1, 1, 128 << 20}), 128 << 20).Sql("SELECT repeat(CAST(100000 + i AS VARCHAR), 30) AS s FROM range(" + std::to_string(2 * kRows) + ") t(i)"),
               path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = kRows, .page_rows = 1'000});
  const auto [runtime, order] = ChosenOrder::Make({2, 1, uint64_t{1} << 30});
  Session session(runtime, uint64_t{512} << 20);
  const auto plan = parquet_scan::MakeScan(std::make_shared<HalfInCache>(path), RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kRows);
  for (uint64_t seed = 0; seed < 10; ++seed) {
    order->Seed(seed);
    order->HoldIo();
    auto stream = QueryAccess::Make(session, std::make_shared<Input>(plan)).Stream();
    uint64_t rows = 0;
    const auto take = [&] {
      order->RunAll();
      if (!stream.WaitFor(std::chrono::milliseconds(0))) throw std::runtime_error("seed " + std::to_string(seed) + ": the caller waits for the disk after " + std::to_string(rows) + " rows");
      const auto batch = stream.Next();
      rows += batch ? batch->num_rows() : 0;
      return batch.has_value();
    };
    // The index of the pages is always a read of its own.
    for (order->RunAll(); !stream.WaitFor(std::chrono::milliseconds(0)); order->RunAll()) CHECK(order->LetIoGo());
    // Once the first context is at rest, the other one goes on to its next read.
    for (size_t batches = 1; rows < kRows; ++batches) {
      CHECK(take());
      if (batches == 2 + seed % 5) CHECK(order->LetIoGo());
    }
    do order->RunAll(); while (order->LetIoGo());
    while (take()) while (order->RunAll(), order->LetIoGo()) {}
    CHECK(rows == 2 * kRows);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-resting-contexts");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  RUN(TheOthersRestWhileAFewRead(dir));
  RUN(RowsGoOutWhileAnotherOneReads(dir));
}
