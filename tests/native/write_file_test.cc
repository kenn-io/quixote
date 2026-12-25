// SPDX-License-Identifier: MIT
#include "parquet/write_file.h"
#include "quixote/parquet.h"
#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "check.h"
#include <atomic>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <latch>
#include <memory>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail::parquet_write;

namespace {
const Schema kOne{{{"x", Type::Int64, false, {}}}, {}};
constexpr uint64_t kRows = 100;

// Returns rows that belong to the application. The second result comes when the release function of the first one is
// running, and that function waits for the third call. Between the two, the writer takes the second result. So it must
// not hold its lock while it frees the first one.
class Results final : public FunctionEvaluator {
 public:
  Results(const Runtime& runtime, std::atomic<int>& released) : runtime_(runtime), released_(released) {}
  Batch Evaluate(const Batch& arguments) override {
    CHECK(arguments.num_rows() == kRows);
    const int call = ++calls_;
    if (call == 2) order_->releasing.wait();
    if (call == 3) order_->third_call.count_down();
    auto release = [&runtime = runtime_, &released = released_, order = order_, call](std::vector<int64_t>* values) {
      if (call == 1) {
        order->releasing.count_down();
        order->third_call.wait();
        CHECK(runtime.stats().working_live_bytes > 0);  // It can also ask the runtime something.
      }
      ++released;
      delete values;
    };
    const std::shared_ptr<std::vector<int64_t>> values(new std::vector<int64_t>(kRows, call), std::move(release));
    const auto ledger = std::make_shared<detail::MemoryLedger>();
    const detail::Column column(detail::Buffer::Import(ledger, values, std::as_bytes(std::span(*values))));
    return detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger, 1 << 20), kOne, kRows, {&column, 1});
  }
  void RequestCancel() noexcept override {}

 private:
  const Runtime& runtime_;
  std::atomic<int>& released_;
  struct Order { std::latch releasing{1}, third_call{1}; };
  std::shared_ptr<Order> order_ = std::make_shared<Order>();
  int calls_ = 0;
};

void ReleaseFunctionsRunWithoutTheLock(const std::string& path) {
  auto runtime = Runtime::Make({2, 1, 8 << 20});  // One thread waits in the release function.
  std::atomic<int> released = 0;
  {
    Session session(runtime, 4 << 20);
    session.RegisterFunction("from_outside", {Type::Int64}, Type::Int64, [&] { return std::make_shared<Results>(*runtime, released); });
    const auto rows = FixtureBatch(kOne, {std::vector<Cell>(kRows, 1)});
    session.RegisterTable("t", Table::FromBatches(kOne, {rows, rows, rows, rows}));
    WriteParquet(session.Sql("SELECT from_outside(x) AS y FROM t"), path, {.row_group_rows=kRows, .page_rows=kRows, .overwrite=true}, {.max_contexts=1});
    const auto written = Values(ScanParquet(session, path).Collect());
    CHECK(written.size() == 4 * kRows);
    for (uint64_t row = 0; row < written.size(); ++row) CHECK(written[row] == int64_t(row / kRows + 1));
  }
  CHECK(released == 4);
}
}  // namespace

int main() {
  char pattern[] = "quixote-write-XXXXXX";
  CHECK(mkdtemp(pattern));
  const std::filesystem::path dir(pattern), path = dir / "data.parquet";
  struct Cleanup { std::filesystem::path path; ~Cleanup() { std::filesystem::remove_all(path); } } cleanup{dir};
  auto read = [&] {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input), {});
  };
  auto bytes = [](const char* p, std::size_t n) { return std::as_bytes(std::span(p, n)); };
  {
    auto file = OpenWriteFile(path.string(), false);
    file->Write(bytes("first", 5));
    CHECK(!std::filesystem::exists(path));
    file->Write(bytes(" complete", 9));
    file->Finish();
  }
  CHECK(read() == "first complete");
  {
    auto file = OpenWriteFile(path.string(), false);
    file->Write(bytes("replacement", 11));
    bool failed = false;
    try { file->Finish(); } catch (const EngineError& e) { failed = e.code() == ErrorCode::IO; }
    CHECK(failed && read() == "first complete");
  }
  CHECK(std::distance(std::filesystem::directory_iterator(dir), {}) == 1);
  for (const bool overwrite : {false, true}) {
    auto file = OpenWriteFile(path.string(), overwrite);
    file->Write(bytes("cancelled", 9));
    file->RequestCancel();
    bool cancelled = false;
    try { file->Finish(); } catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
    CHECK(cancelled && read() == "first complete");
  }
  CHECK(std::distance(std::filesystem::directory_iterator(dir), {}) == 1);
  {
    auto file = OpenWriteFile(path.string(), true);
    file->Write(bytes("second complete", 15));
    CHECK(read() == "first complete");
    file->Finish();
  }
  CHECK(read() == "second complete");
  {
    auto file = OpenWriteFile((dir / "missing" / "bad").string(), false);
    bool failed = false;
    try { file->Write(bytes("data", 4)); } catch (const EngineError& e) { failed = e.code() == ErrorCode::IO; }
    CHECK(failed);
  }
  CHECK(std::distance(std::filesystem::directory_iterator(dir), {}) == 1);
  {
    // Slices start at different bit offsets; pages and groups end mid-byte.
    const Schema schema{{{"required", Type::Boolean, false, {}},
                         {"optional", Type::Boolean, true, {}}}, {}};
    const std::vector<Cell> required{1, 0, 0, 1, 1, 0}, optional{0, {}, 1, {}, 1, 0};
    auto first = FixtureBatch(schema, {required, optional}, 3);
    auto second = FixtureBatch(schema, {required, optional}, 7);
    auto runtime = Runtime::Make({1, 1, 8 << 20});
    Session session(runtime, 2 << 20);
    WriteParquet(session.FromTable(Table::FromBatches(schema, {first, second})), path.string(),
                 {.row_group_rows=7, .page_rows=3, .overwrite=true});
    auto result = ScanParquet(session, path.string()).Collect();
    CHECK(!result.schema().fields[0].nullable && result.schema().fields[1].nullable);
    CHECK(Values(result, 0) == (std::vector<Cell>{1, 0, 0, 1, 1, 0, 1, 0, 0, 1, 1, 0}));
    CHECK(Values(result, 1) == (std::vector<Cell>{0, {}, 1, {}, 1, 0, 0, {}, 1, {}, 1, 0}));
  }
  ReleaseFunctionsRunWithoutTheLock(path.string());
}
