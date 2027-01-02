// SPDX-License-Identifier: MIT
// Chained Query::Filter calls and Sancho `where` lines must share their base stage
// in O(N) memory and plan/execute cleanly without stack overflow.
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <vector>

#include "batch.h"
#include "check.h"
#include "quixote/expression.h"
#include "quixote/query.h"
#include "quixote/runtime.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime_factory.h"

using namespace quixote;

namespace {
std::vector<int64_t> CollectInt64s(const Table& table) {
  std::vector<int64_t> out;
  for (const auto& batch : table.batches()) {
    const auto cols = detail::Columns(batch);
    for (uint64_t r = 0; r < batch.num_rows(); ++r) {
      int64_t v = 0;
      std::memcpy(&v, cols[0].values.data() + (cols[0].offset + r) * sizeof(int64_t), sizeof(int64_t));
      out.push_back(v);
    }
  }
  return out;
}

void ChainedFiltersExecuteAndKeepIntermediateHandles() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  Query q = session.Sql("SELECT id FROM range(0, 10) AS t(id)");
  std::vector<Query> kept;
  kept.reserve(8000);
  for (int i = 0; i < 8000; ++i) {
    if (i == 100) q = q.Filter(Col("id").GreaterEqual(Lit(int64_t{5})));
    else if (i == 7900) q = q.Filter(Col("id").LessEqual(Lit(int64_t{5})));
    else q = q.Filter(Col("id").GreaterEqual(Lit(int64_t{0})));
    kept.push_back(q);
  }
  CHECK(q.schema().fields.size() == 1 && q.schema().fields[0].name == "id");
  CHECK(CollectInt64s(q.Collect()) == std::vector<int64_t>{5});
  // Intermediate handle before the upper bound still keeps rows 5..9.
  CHECK(CollectInt64s(kept[500].Collect()) == (std::vector<int64_t>{5, 6, 7, 8, 9}));
}

void InvalidPredicateFailsImmediately() {
  auto runtime = MakeTestRuntime({1, 1, 32 << 20});
  Session session(runtime, 16 << 20);
  Query q = session.Sql("SELECT id FROM range(0, 5) AS t(id)").Filter(Col("id").GreaterEqual(Lit(int64_t{0})));
  bool missing_threw = false;
  try {
    (void)q.Filter(Col("no_such_col").Equal(Lit(int64_t{1})));
  } catch (const EngineError&) {
    missing_threw = true;
  }
  CHECK(missing_threw);

  bool type_threw = false;
  try {
    (void)q.Filter(Col("id"));
  } catch (const EngineError& e) {
    CHECK(e.code() == ErrorCode::Type);
    type_threw = true;
  }
  CHECK(type_threw);
}

void SharedSubplansAndStagedChainedFilters() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  // Start from a staged plan (Sort + Limit) and chain 2,000 filters.
  Query base = session.Sql("SELECT id FROM range(0, 20) AS t(id) ORDER BY id DESC LIMIT 10");
  for (int i = 0; i < 2000; ++i) {
    base = base.Filter(Col("id").GreaterEqual(Lit(int64_t{12})));
  }
  // Share `base` across UnionAll and Join with further chained filters.
  Query extra = base;
  for (int i = 0; i < 1000; ++i) {
    extra = extra.Filter(Col("id").LessEqual(Lit(int64_t{13})));
  }
  const auto union_rows = CollectInt64s(base.UnionAll(extra).Sort({SortKey{"id", false, false}}).Collect());
  CHECK(union_rows == (std::vector<int64_t>{12, 12, 13, 13, 14, 15, 16, 17, 18, 19}));

  const auto join_rows = CollectInt64s(
      base.Join(extra.Select({Col("id").Alias("rid")}), {"id"}, {"rid"}, JoinType::Inner)
          .Select({Col("id")})
          .Sort({SortKey{"id", false, false}})
          .Collect());
  CHECK(join_rows == (std::vector<int64_t>{12, 13}));
  CHECK(!base.Explain().empty());
}

void SanchoManyWhereLines() {
  auto runtime = MakeTestRuntime({2, 1, 64 << 20});
  Session session(runtime, 32 << 20);
  session.RegisterQuery("src", session.Sql("SELECT id FROM range(0, 10) AS t(id)"));
  std::string program = "input src\n  id : int\n\ntable out: each row of src\n";
  program.reserve(program.size() + 8000 * 16);
  for (int i = 0; i < 8000; ++i) {
    if (i == 4000) program += "  where id == 7\n";
    else program += "  where id >= 0\n";
  }
  program += "  keep id\n";
  CHECK(CollectInt64s(session.Sancho(program).Collect()) == std::vector<int64_t>{7});
}
}  // namespace

int main() {
  RUN(ChainedFiltersExecuteAndKeepIntermediateHandles());
  RUN(InvalidPredicateFailsImmediately());
  RUN(SharedSubplansAndStagedChainedFilters());
  RUN(SanchoManyWhereLines());
  std::cout << "chained_filter tests passed\n";
}
