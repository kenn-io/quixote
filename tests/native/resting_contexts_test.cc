// SPDX-License-Identifier: MIT
// Contexts that cannot go on rest: they do not get up for each batch that the caller takes. They must not miss anything else, and the
// rows of others must go out without delay.
#include "check.h"
#include "chosen_order.h"
#include "grouping.h"
#include "join.h"
#include "parquet/file.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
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
// A join on disk works on one part after the other, and a block of its rows has work for a few contexts. The others rest until a later
// block needs them.
struct JoinsOnDisk {
  explicit JoinsOnDisk(uint32_t rows) { join_replay_steps.always = true, join_replay_steps.context_bytes = 1, join_replay_steps.rows = rows; }
  ~JoinsOnDisk() { join_replay_steps = {}; }
  Session source{MakeTestRuntime({1, 1, 256 << 20}), 64 << 20};
  Table Make(const std::string& sql) { return source.Sql(sql).Collect(); }
};
// None may miss a block. Here each row has twelve partners, and about 200 pairs make a batch. So a block has many ranges of 16 rows.
void NobodyMissesABlockOfAJoin(const std::filesystem::path& dir) {
  constexpr uint64_t kMemory = 32 << 20;
  JoinsOnDisk joins(16);
  const auto left = joins.Make("SELECT range AS i, range * 7919 % 250 AS k, repeat('a', 300) AS s FROM range(3000)");
  const auto right = joins.Make("SELECT range AS n, range * 104729 % 251 AS k, repeat('b', 300) AS u FROM range(3000)");
  joins.source.RegisterTable("a", left);
  joins.source.RegisterTable("b", right);
  const std::string joined = "SELECT a.i, a.s, b.n, b.u FROM a JOIN b ON a.k = b.k";
  for (const std::string& sql : {joined, std::string("SELECT a.i, a.s, b.n FROM a LEFT JOIN b ON a.k = b.k AND b.n > 2000"), std::string("SELECT a.i, a.s, b.n, b.u FROM a FULL JOIN b ON a.k = b.k AND a.i > b.n"),
                                 // All rows of `b` have one key, so they stay together, and nearly none has a partner. They are long, so a range has about 400 of them.
                                 std::string("SELECT a.i, b.n, b.u FROM a RIGHT JOIN (SELECT n, u, n // 1000000 AS k FROM b) AS b ON a.k = b.k AND a.i > b.n + 2900"),
                                 std::string("SELECT * FROM b WHERE NOT EXISTS (SELECT 1 FROM a WHERE a.k = b.k AND b.n > a.i + 2900)"), joined + " UNION ALL SELECT k, s, i, s FROM a"}) {
    const auto rows = joins.source.Sql("SELECT count(*) AS c FROM (" + sql + ") AS j").Collect();
    for (const size_t contexts : {4, 16}) {
      const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 128 << 20, dir / "spill"});
      Session session(runtime, kMemory);
      session.RegisterTable("a", left);
      session.RegisterTable("b", right);
      const auto query = session.Sql(sql);
      for (uint64_t seed = 0; seed < 3; ++seed) {
        order->Seed(seed);
        try { CHECK(std::to_string(order->RunForASlowCaller(session, query, kMemory)) == ShowRow(rows.batches()[0], 0)); }
        catch (const std::exception& error) { throw std::runtime_error(sql + ", " + std::to_string(contexts) + " contexts, seed " + std::to_string(seed) + ": " + error.what()); }
      }
      CHECK(runtime->stats().total_spilled_bytes);
    }
  }
}
// Scans whose rows go out in order, in front of a join on disk and beside one. A context can have a part of a file that nobody else reads, and
// wait for the turn of its rows while the join has no work for it.
void ScansInOrderAroundAJoinOnDisk(const std::filesystem::path& dir) {
  constexpr uint64_t kMemory = 4 << 20;  // So little that the join writes several times while the file is read.
  JoinsOnDisk joins(16);
  const auto path = (dir / "parts.parquet").generic_string();
  WriteParquet(joins.source.Sql("SELECT range AS i, range * 7919 % 250 AS k, repeat('a', 300) || range AS s FROM range(3000)"), path, {.row_group_rows = 200, .page_rows = 50});
  const auto right = joins.Make("SELECT range AS n, range * 104729 % 251 AS k, repeat('b', 100) AS u FROM range(1000)");
  EnableParquetSql(joins.source);
  joins.source.RegisterTable("b", right);
  const auto file = "'" + path + "'";
  const std::string few = "SELECT i, k, s FROM " + file + " WHERE i % 97 > 20", joined = "SELECT a.i, a.s, b.n FROM (" + few + ") AS a JOIN b ON a.k = b.k";
  const auto other = "SELECT i, s, k FROM " + file + " WHERE i % 89 > 85";
  for (const std::string& sql : {joined + " LIMIT 3000", "SELECT * FROM (" + other + " UNION ALL " + joined + ") AS u LIMIT 3000", "SELECT i, count(*) AS c FROM (" + joined + " UNION ALL " + other + ") AS u GROUP BY i"}) {
    const auto rows = joins.source.Sql(sql).Collect().num_rows();
    const auto [runtime, order] = ChosenOrder::Make({6, 1, 128 << 20, dir / "spill"});
    Session session(runtime, kMemory);
    EnableParquetSql(session);
    session.RegisterTable("b", right);
    for (uint64_t seed = 0; seed < 4; ++seed) {
      order->Seed(seed);
      try { CHECK(order->RunForASlowCaller(session, session.Sql(sql), kMemory) == rows); }
      catch (const std::exception& error) { throw std::runtime_error(sql + ", seed " + std::to_string(seed) + ": " + error.what()); }
    }
    CHECK(runtime->stats().total_spilled_bytes);
  }
}
// Most blocks are small here, and a step above takes the rows. So 16 contexts do not need many more steps than 4. They need up to 1.5 times
// as many. When each range of a block woke all contexts, that was 2.6 to 5.4 times.
void FewLookAtSmallBlocksOfAJoin(const std::filesystem::path& dir) {
  JoinsOnDisk joins(1024);
  // With so little memory only some contexts would group, and these never rest: nobody else can take the next rows for them. This test is
  // about the join. So all of them group.
  struct AllGroup {
    AllGroup() { PrepareMergeHooks().all_begin = true; }
    ~AllGroup() { PrepareMergeHooks().all_begin = false; }
  } const all;
  const auto left = joins.Make("SELECT range AS i, range * 7919 % 3001 AS k, 'text ' || range AS s FROM range(6000)");
  const auto right = joins.Make("SELECT range AS n, range * 104729 % 4001 AS k, 'other ' || range AS u FROM range(4000)");
  const std::string joined = "SELECT a.i, a.s, b.n, b.u FROM a JOIN b ON a.k = b.k";
  // Without the sum at the end, the join works on one partition after the other. The steps above get rows from few contexts then, and have as
  // many parts to merge, whatever the number of contexts is.
  const std::string sums = "SELECT count(*) AS c, sum(n) AS t FROM (" + joined + ") AS j";
  for (const std::string& sql : {sums, "SELECT s, count(*) AS c, sum(n) AS t FROM (" + joined + ") AS j GROUP BY s", joined + " ORDER BY b.u, a.i", std::string("SELECT s, count(n) AS c FROM (SELECT a.s, b.n FROM a LEFT JOIN b ON a.k = b.k AND b.n > 3000) AS j GROUP BY s"),
                                 "SELECT count(*) AS c FROM (" + joined + ") AS j JOIN b ON j.i = b.n"}) {
    join_replay_steps.side_by_side = sql == sums;
    size_t steps[2]{};
    for (const bool many : {false, true}) {
      const auto [runtime, order] = ChosenOrder::Make({many ? size_t{16} : size_t{4}, 1, 64 << 20, dir / "spill"});
      Session session(runtime, 4 << 20);
      session.RegisterTable("a", left);
      session.RegisterTable("b", right);
      for (uint64_t seed = 0; seed < 4; ++seed) {
        order->Seed(seed);
        auto stream = session.Sql(sql).Stream();
        order->TakeAll(stream);
      }
      steps[many] = order->steps();
    }
    std::cout << "  " << steps[0] << " steps with 4 contexts, " << steps[1] << " with 16: " << sql << std::endl;
    CHECK(steps[1] < 3 * steps[0]);
  }
}
}  // namespace

int main() {
  const auto dir = MakeTestDirectory("quixote-resting-contexts");
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  RUN(TheOthersRestWhileAFewRead(dir));
  RUN(RowsGoOutWhileAnotherOneReads(dir));
  RUN(NobodyMissesABlockOfAJoin(dir));
  RUN(FewLookAtSmallBlocksOfAJoin(dir));
  RUN(ScansInOrderAroundAJoinOnDisk(dir));
}
