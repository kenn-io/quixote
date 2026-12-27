// SPDX-License-Identifier: MIT
#include "array_fixture.h"
#include "quixote/parquet.h"
#include "runtime_factory.h"
#include <iostream>

using namespace quixote;

int main(int argc, char** argv) try {
  CHECK(argc == 2);
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime);
  for (std::size_t contexts : {1, 2}) {
    auto scan = ScanParquet(session, argv[1]);
    const ExecutionOptions options{16 << 20, contexts};
    auto selected = scan.Filter(Col("p").Less(Lit(int64_t{0})));
    const auto both = Col("x").Add(Col("z")).Sum();
    CHECK(Values(scan.Filter(Col("p").Equal(Lit(int64_t{0}))).Select({both}).Collect(options)) == (std::vector<Cell>{13}));
    // The least value and three that add up to -10.
    bool rejected = false;
    try { selected.Select({both}).Collect(options); }
    catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected);
    // x is borrowable, y is dictionary encoded: a failed borrow must not consume x.
    CHECK(Values(selected.Select({Col("x").Add(Col("y")).Sum()}).Collect(options)) ==
          (std::vector<Cell>{INT64_MIN + 24}));
    CHECK(Values(scan.Filter(Col("p").Equal(Lit(int64_t{0})))
        .Select({Col("x").Add(Col("y")).Sum()}).Collect(options)) == (std::vector<Cell>{5}));
    CHECK(Values(selected.Select({Col("x").Add(Col("x")).Sum()}).Collect(options)) ==
          (std::vector<Cell>{32}));
    CHECK(Values(selected.Select({Col("x").Add(Col("n")).Sum()}).Collect(options)) ==
          (std::vector<Cell>{INT64_MIN + 19}));
    CHECK(Values(scan.Filter(Col("z").Less(Lit(int64_t{0})))
        .Select({Col("x").Add(Col("y")).Sum()}).Collect(options)) ==
          (std::vector<Cell>{INT64_MIN + 46}));
    auto empty = scan.Filter(Col("p").Equal(Lit(int64_t{123})))
        .Select({Col("x").Add(Col("z")).Sum()}).Stream(options);
    auto result = empty.Next();
    CHECK(result && !empty.Next());
    CHECK(Values(Table::FromBatches(empty.schema(), {*result})) == (std::vector<Cell>{{}}));
    empty.Close();
  }
  runtime->Close();
} catch (const std::exception& error) {
  std::cerr << error.what() << '\n';
  return 1;
}
