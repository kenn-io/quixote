// SPDX-License-Identifier: MIT
// Windows over long texts with a disk: a larger memory limit never fails where a smaller one works. The sort before a window and
// the window itself share the memory. With a large limit the sort keeps all rows, and then neither may take the rest in one piece.
#include <filesystem>
#include <iostream>
#include <string>

#include "check.h"
#include "chosen_order.h"
#include "quixote/sql.h"
#include "show_row.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
struct Case {
  std::string sql;
  uint64_t least;  // KiB. The rows have about 4 MiB.
};

void ALargerLimitNeverFails(const std::filesystem::path& disk) {
  Session main(Runtime::Make({1, 1, 256 << 20}), 64 << 20);
  const auto text = [](const std::string& number, int length) { return "repeat(chr(CAST(97 + " + number + " % 26 AS INTEGER)), " + std::to_string(length) + ") || " + number; };
  const auto rows = main.Sql("SELECT i * 7919 % 400 AS id, " + text("(i * 31 % 10)", 3000) + " AS g, " + text("(i * 17 % 133)", 3000) + " AS m, " + text("i", 5000) + " AS p FROM range(400) AS q(i)").Collect();
  main.RegisterTable("t", rows);
  for (const auto& [sql, least] : {
           Case{"SELECT id, lag(p) OVER (PARTITION BY g ORDER BY id) AS x FROM t", 700}, Case{"SELECT id, first_value(p) OVER (PARTITION BY g ORDER BY id) AS x FROM t", 700},
           Case{"SELECT id, max(p) OVER (PARTITION BY m) AS x FROM t", 700}, Case{"SELECT id, sum(id) OVER (PARTITION BY g ORDER BY id) AS x, count(*) OVER (PARTITION BY g) AS y FROM t", 400},
           Case{"SELECT id, p FROM (SELECT id, p, row_number() OVER (PARTITION BY g ORDER BY id DESC) AS x FROM t) AS w WHERE x <= 2", 700},
           Case{"SELECT x, count(*) AS c, max(p) AS m FROM (SELECT p, rank() OVER (PARTITION BY g ORDER BY m) AS x FROM t) AS w GROUP BY x", 1000}}) {
    RowSums expected;
    const auto table = main.Sql(sql).Collect();
    for (const auto& batch : table.batches()) expected.Add(batch);
    for (const size_t contexts : {1, 4})
      for (uint64_t kib = 8000; kib > least; kib = kib * 9 / 10) {
        const auto [runtime, order] = ChosenOrder::Make({contexts, 1, 256 << 20, disk});
        order->Seed(kib);
        Session session(runtime, kib << 10);
        session.RegisterTable("t", rows);
        RowSums got;
        try {
          auto stream = session.Sql(sql).Stream();
          for (;;) {
            order->RunAll();
            CHECK(stream.WaitFor(std::chrono::milliseconds(0)));
            const auto batch = stream.Next();
            if (!batch) break;
            got.Add(*batch);
          }
        } catch (const EngineError& error) {
          std::cerr << sql << "\n" << contexts << " contexts, " << kib << " KiB: " << error.what() << "\n";
          CHECK(false);
        }
        CHECK(got.SameRows(expected));
      }
  }
}
}  // namespace

int main() {
  const struct Directory {
    ~Directory() { std::error_code ignored; std::filesystem::remove_all(path, ignored); }
    const std::filesystem::path path = MakeTestDirectory("quixote-window-memory");
  } disk;
  ALargerLimitNeverFails(disk.path);
}
