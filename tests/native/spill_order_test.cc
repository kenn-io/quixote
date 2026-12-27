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
}  // namespace

int main() {
  try {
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
