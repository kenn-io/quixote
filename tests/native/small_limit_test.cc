// SPDX-License-Identifier: MIT
// Filters and computed columns with many contexts and little memory. Only some of the contexts take rows then.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime_factory.h"
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr int64_t kRows = 160'000;
constexpr uint64_t kLimit = 1 << 20;  // a batch of each context would take sixteen times as much

Schema Numbers() {
  Schema schema;
  for (auto name : {"x", "a", "b", "c"}) schema.fields.push_back({name, Type::Int64, false, {}});
  return schema;
}
Table TestRows() {
  std::vector<Batch> batches;
  for (int64_t first = 0; first < kRows; first += 20'000) {
    std::vector<Cell> values;
    for (int64_t i = first; i < first + 20'000; ++i) values.push_back(i);
    batches.push_back(FixtureBatch(Numbers(), {values, values, values, values}));
  }
  return Table::FromBatches(Numbers(), batches);
}
// Makes all columns anew, for two of three rows.
Query Computed(const Query& input) {
  return input.Filter(Col("x").Modulo(Lit(int64_t{3})).Greater(Lit(int64_t{0})))
      .Select({Col("x"), Col("a").Add(Lit(int64_t{1})).Alias("a"), Col("b").Multiply(Lit(int64_t{2})).Alias("b"), Col("c")});
}
uint64_t CheckRows(ResultStream& stream) {
  int64_t next = 1;
  uint64_t rows = 0;
  while (const auto batch = stream.Next()) {
    const auto part = Table::FromBatches(batch->schema(), {*batch});
    const auto x = Values(part, 0), a = Values(part, 1), b = Values(part, 2);
    for (size_t i = 0; i < x.size(); ++i, next += next % 3 == 1 ? 1 : 2)
      CHECK(*x[i] == next && *a[i] == next + 1 && *b[i] == 2 * next);
    rows += x.size();
  }
  return rows;
}

void RowsStayInOrder(const Table& input) {
  auto runtime = MakeTestRuntime({16, 2, 64 << 20});
  Session session(runtime, kLimit);
  for (int i = 0; i < 4; ++i) {
    // A table is a scan, and each context learns itself that there are no more rows. A stream has one end for all.
    auto scan = Computed(session.FromTable(input)).Stream();
    CHECK(CheckRows(scan) == kRows - kRows / 3 - 1);
    auto stream = Computed(session.FromSource(std::make_shared<BatchesSource>(input))).Stream();
    CHECK(CheckRows(stream) == kRows - kRows / 3 - 1);
  }
  CHECK(!runtime->stats().working_live_bytes);
}

// A join takes the rows of its probe side in any order, and an aggregate above it does as well.
void StepsBesideAJoin(const Table& input) {
  auto runtime = MakeTestRuntime({16, 2, 64 << 20});
  Session session(runtime, 4 * kLimit);
  for (int i = 0; i < 4; ++i) {
    const auto few = Computed(session.FromTable(input)).Filter(Col("x").Less(Lit(int64_t{3000}))).Select({Col("x"), Col("a").Alias("y")});
    const auto rows = Computed(session.FromTable(input)).Join(few, {"x"}, {"x"})
        .Select({Col("a").Add(Col("y")).Sum().Alias("s"), CountRows().Alias("n")}).Collect();
    // 1, 2, 4, 5 up to 2999, each with one added, twice.
    CHECK(Values(rows, 1) == std::vector<Cell>{2000} && Values(rows, 0) == std::vector<Cell>{2 * (3'000'000 + 2000)});
  }
  CHECK(!runtime->stats().working_live_bytes);
}

void CancelledInTheMiddle(const Table& input) {
  auto runtime = MakeTestRuntime({16, 2, 64 << 20});
  for (int batches = 0; batches < 4; ++batches) {
    Session session(runtime, kLimit);
    auto stream = Computed(session.FromTable(input)).Stream();
    for (int i = 0; i < batches; ++i) CHECK(stream.Next());
    session.Cancel();
    std::optional<ErrorCode> error;
    try { while (stream.Next()) {} }
    catch (const EngineError& e) { error = e.code(); }
    CHECK(error == ErrorCode::Cancelled);
  }
  CHECK(!runtime->stats().working_live_bytes);
}
}  // namespace

int main() {
  const auto input = TestRows();
  RowsStayInOrder(input);
  StepsBesideAJoin(input);
  CancelledInTheMiddle(input);
}
