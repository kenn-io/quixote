// SPDX-License-Identifier: MIT
// A read or a write of a file begins on another thread while the step that started it still runs. If that step holds memory
// that nobody needs any more, the other thread may not get what it needs. Then a query near its limit fails or not as the
// threads happen to run. Here the steps run one after the other, so the memory at both times can be compared.
#include <filesystem>
#include <iostream>
#include <string>

#include "check.h"
#include "chosen_order.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;

namespace {
void NothingIsHeld(const std::string& select, uint64_t limit, uint64_t rows) {
  const auto path = MakeTestDirectory("quixote-spill-order");
  {
    auto [runtime, order] = ChosenOrder::Make({1, 1, 64 << 20, path});
    Session session(runtime, limit);
    uint64_t handed_over = 0;
    order->on_io = [&, &runtime = runtime](bool begins) {
      const auto used = runtime->stats().working_live_bytes;
      if (!begins) handed_over = used;
      else if (used != handed_over) throw std::runtime_error(select + ": " + std::to_string(handed_over - used) + " bytes were still held");
    };
    auto stream = session.Sql("WITH t AS (SELECT i, i % 3000 AS k, 'text ' || i % 3000 AS s FROM range(9000) AS r(i)) " + select).Stream();
    CHECK(order->TakeAll(stream) == rows);
    CHECK(runtime->stats().total_spilled_bytes);
  }
  CHECK(std::filesystem::remove(path));
}

// Pairs that are distinct, counted for each first key. With a little more memory than where they need the disk, there is
// room for the pairs and none for the counts. Then the pairs go on without them.
void CountsNeedRoomToo() {
  const auto path = MakeTestDirectory("quixote-counts");
  size_t in_memory = 0, on_disk = 0;
  for (uint64_t kib = 256; kib <= 1536; kib += 16)
    for (uint64_t seed = 0; seed < 2; ++seed) {
      auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, path});
      Session session(runtime, kib << 10);
      order->Seed(seed);
      auto stream = session.Sql("SELECT k, count(*) AS n FROM (SELECT DISTINCT i * 1000000007 AS k, i AS j FROM range(3000) AS r(i)) t GROUP BY k").Stream();
      try {
        CHECK(order->TakeAll(stream) == 3000);
      } catch (const EngineError& error) {
        throw std::runtime_error(std::to_string(kib) + " KiB, seed " + std::to_string(seed) + ": " + error.what());
      }
      ++(runtime->stats().total_spilled_bytes ? on_disk : in_memory);
    }
  CHECK(in_memory && on_disk);
  CHECK(std::filesystem::remove(path));
}

// A join on disk makes the rows of a sort on disk, and takes the memory that it finds free. The sort has to write its rows
// and to merge its runs with what is left.
void ASortGoesOnBesideAJoin() {
  const auto path = MakeTestDirectory("quixote-sort-join");
  const std::string sql = "SELECT a.id, b.id AS other, a.p FROM t a JOIN t b ON a.m = b.m ORDER BY a.id, b.id";
  Session main(Runtime::Make({1, 1, 64 << 20}), 32 << 20);
  const auto table = main.Sql("SELECT i * 7919 % 2000 AS id, i * 31 % 667 AS m, repeat(chr(CAST(97 + i % 26 AS INTEGER)), 2000) || i AS p FROM range(2000) AS r(i)").Collect();
  main.RegisterTable("t", table);
  detail::RowSums expected;
  for (auto stream = main.Sql(sql).Stream(); const auto batch = stream.Next();) expected.Add(*batch);
  for (const uint64_t kib : {740, 820, 1010})
    for (uint64_t seed = 1; seed <= 3; ++seed) {
      auto [runtime, order] = ChosenOrder::Make({4, 1, 64 << 20, path});
      Session session(runtime, kib << 10);
      session.RegisterTable("t", table);
      order->Seed(seed);
      detail::RowSums rows;
      try {
        auto stream = session.Sql(sql).Stream();
        for (;;) {
          order->RunAll();
          CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
          const auto batch = stream.Next();
          if (!batch) break;
          rows.Add(*batch);
        }
      } catch (const EngineError& error) {
        throw std::runtime_error(std::to_string(kib) + " KiB, seed " + std::to_string(seed) + ": " + error.what());
      }
      CHECK(rows.rows == expected.rows && rows.ordered == expected.ordered);
    }
  CHECK(std::filesystem::remove(path));
}
}  // namespace

int main() {
  try {
    CountsNeedRoomToo();
    ASortGoesOnBesideAJoin();
    NothingIsHeld("SELECT k FROM t GROUP BY k", 256 << 10, 3000);
    NothingIsHeld("SELECT s, max(i), sum(k), count(*) FROM t GROUP BY s", 256 << 10, 3000);
    NothingIsHeld("SELECT k, count(DISTINCT i) FROM t GROUP BY k", 256 << 10, 3000);
    NothingIsHeld("SELECT count(DISTINCT i) FROM t", 128 << 10, 1);
    NothingIsHeld("SELECT i, s FROM t ORDER BY s, i", 256 << 10, 9000);
    NothingIsHeld("SELECT a.i, b.s FROM t a JOIN t b ON a.i = b.i", 1 << 20, 9000);
    NothingIsHeld("SELECT i, row_number() OVER (PARTITION BY k ORDER BY i) AS n FROM t", 512 << 10, 9000);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
