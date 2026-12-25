// SPDX-License-Identifier: MIT
// Filters and computed columns with many contexts and little memory. Only some of the contexts take rows then.
#include "array_fixture.h"
#include "batches_source.h"
#include "check.h"
#include "query.h"
#include "quixote/error.h"
#include "runtime_factory.h"
#include "scan.h"
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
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
// Gives out ranges of 40,000 rows, and each in two pieces, like a file with row groups. A table does not take this path.
struct RangeScan final : ScanPlan {
  explicit RangeScan(const Table& table) {
    std::vector<Cell> values;
    for (int64_t i = 0; i < kRows; ++i) values.push_back(i);
    rows.emplace(FixtureBatch(table.schema(), {values, values, values, values}));
  }
  struct State final : ScanState {
    State(const Batch& batch, const ScanProjection& projection, size_t contexts)
        : rows(Columns(batch)), outputs(projection.outputs), first(projection.filtering ? projection.filters : projection.outputs),
          contexts(contexts) {}
    ScanResult Next(QueryState&, size_t index, uint64_t most, ScanWork&) override {
      auto& c = contexts[index];
      if (c.row == c.end) {
        c.row = next.fetch_add(40'000);
        if (c.row >= kRows) return {ScanStatus::Finished, {}, 0, 0};
        c.end = c.row + 40'000;
      }
      const auto count = std::min<uint64_t>({most, 20'000, uint64_t(c.end - c.row)});
      const auto take = [&](const std::vector<size_t>& from, std::vector<Column>& to) {
        to.clear();
        for (const auto column : from) {
          to.push_back(rows[column]);
          to.back().offset += c.row;
        }
      };
      take(first, c.first);
      take(outputs, c.outputs);
      const auto row = std::exchange(c.row, c.row + int64_t(count));
      return {ScanStatus::Ready, c.first, count, uint64_t(row)};
    }
    std::optional<std::span<const Column>> BorrowOutput(size_t index, uint32_t) override { return contexts[index].outputs; }
    ScanOutput Hydrate(size_t index, uint32_t, std::span<const uint32_t>) override { return {contexts[index].outputs, false}; }
    struct Context {
      int64_t row = 0, end = 0;
      std::vector<Column> first, outputs;
    };
    const std::span<const Column> rows;
    const std::vector<size_t> outputs, first;
    std::vector<Context> contexts;
    std::atomic<int64_t> next{0};
  };
  const Schema& schema() const override { return rows->schema(); }
  std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget>, const ScanProjection& projection, size_t contexts,
                                  std::span<const ScanKeyFilter>) const override {
    return std::make_unique<State>(*rows, projection, contexts);
  }
  std::optional<Batch> rows;
};
Query Scan(const Session& session, const Table& table) {
  return QueryAccess::Make(session, std::make_shared<Input>(std::make_shared<RangeScan>(table)));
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
  // With few contexts, all others can wait for the one whose rows are next. With 4 MiB each of three contexts has room
  // for a batch, so the others can have a finished one and more rows, and wait all the same.
  for (const auto& [workers, limit] : {std::pair<size_t, uint64_t>{3, kLimit}, {3, 4 * kLimit}, {8, 8 * kLimit}, {16, kLimit}}) {
    auto runtime = MakeTestRuntime({workers, 2, 64 << 20});
    Session session(runtime, limit);
    for (int i = 0; i < 4; ++i) {
      // In a scan each context learns itself that there are no more rows. A table and a stream have one end for all.
      auto scan = Computed(Scan(session, input)).Stream();
      CHECK(CheckRows(scan) == kRows - kRows / 3 - 1);
      auto table = Computed(session.FromTable(input)).Stream();
      CHECK(CheckRows(table) == kRows - kRows / 3 - 1);
      auto stream = Computed(session.FromSource(std::make_shared<BatchesSource>(input))).Stream();
      CHECK(CheckRows(stream) == kRows - kRows / 3 - 1);
    }
    CHECK(!runtime->stats().working_live_bytes);
  }
}

// A join takes the rows of its probe side in any order, and an aggregate above it does as well.
void StepsBesideAJoin(const Table& input) {
  auto runtime = MakeTestRuntime({16, 2, 64 << 20});
  Session session(runtime, 4 * kLimit);
  for (const bool scan : {true, false, true, false}) {
    const auto rows_of = [&] { return Computed(scan ? Scan(session, input) : session.FromTable(input)); };
    const auto few = rows_of().Filter(Col("x").Less(Lit(int64_t{3000}))).Select({Col("x"), Col("a").Alias("y")});
    const auto rows = rows_of().Join(few, {"x"}, {"x"})
        .Select({Col("a").Add(Col("y")).Sum().Alias("s"), CountRows().Alias("n")}).Collect();
    // 1, 2, 4, 5 up to 2999, each with one added, twice.
    CHECK(Values(rows, 1) == std::vector<Cell>{2000} && Values(rows, 0) == std::vector<Cell>{2 * (3'000'000 + 2000)});
  }
  CHECK(!runtime->stats().working_live_bytes);
}

// The last context to end destroys what all of them had, while others can just have seen the end.
void SumsOverAScan(const Table& input) {
  auto runtime = MakeTestRuntime({16, 2, 64 << 20});
  Session session(runtime, kLimit);
  for (int i = 0; i < 20; ++i) {
    const auto sum = Scan(session, input).Filter(Col("x").Modulo(Lit(int64_t{3})).Greater(Lit(int64_t{0})))
        .Select({Col("a").Multiply(Lit(int64_t{2})).Add(Col("b")).Sum().Alias("s"), CountRows().Alias("n")}).Collect();
    // 3 * (1 + 2 + 4 + 5 + ...) up to kRows, without the multiples of three.
    const int64_t threes = (kRows - 1) / 3;
    CHECK(Values(sum, 0) == std::vector<Cell>{3 * (kRows * (kRows - 1) / 2 - 3 * threes * (threes + 1) / 2)});
    CHECK(Values(sum, 1) == std::vector<Cell>{kRows - threes - 1});
  }
  CHECK(!runtime->stats().working_live_bytes);
}

// The rows after a limit are not needed, and contexts can hold some of them.
void ALimitEndsTheScan(const Table& input) {
  auto runtime = MakeTestRuntime({8, 2, 64 << 20});
  Session session(runtime, kLimit);
  for (const uint64_t most : {1, 30'000, 70'000}) {
    auto stream = Computed(Scan(session, input)).Limit(most).Stream();
    CHECK(CheckRows(stream) == most);
  }
  CHECK(!runtime->stats().working_live_bytes);
}

void CancelledInTheMiddle(const Table& input) {
  auto runtime = MakeTestRuntime({16, 2, 64 << 20});
  for (int batches = 0; batches < 4; ++batches) {
    Session session(runtime, kLimit);
    auto stream = Computed(batches % 2 ? Scan(session, input) : session.FromTable(input)).Stream();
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
  ALimitEndsTheScan(input);
  SumsOverAScan(input);
  CancelledInTheMiddle(input);
}
