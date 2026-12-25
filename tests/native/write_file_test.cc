// SPDX-License-Identifier: MIT
#include "parquet/write.h"
#include "parquet/write_file.h"
#include "quixote/parquet.h"
#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "check.h"
#include <atomic>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <latch>
#include <memory>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail::parquet_write;

namespace {
const Schema kTwo{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};
constexpr uint64_t kRows = 100;

// What the test below waits for, in this order.
struct Order { std::latch second_read{1}, releasing{1}, third_read{1}; };

// Rows that belong to the application, with a release function that a test writes in place.
class ForeignRows final : public BatchSource {
 public:
  ForeignRows(std::shared_ptr<Order> order, std::function<void(int)> release) : order_(std::move(order)), release_(std::move(release)) {}
  const Schema& schema() const override { return kTwo; }
  std::optional<Batch> Next() override {
    const int read = ++reads_;
    if (read == 2) {
      order_->second_read.count_down();
      order_->releasing.wait();
    }
    if (read == 3) order_->third_read.count_down();
    if (read > 4) return {};
    const std::shared_ptr<std::vector<int64_t>> values(new std::vector<int64_t>(kRows, read), [release = release_, read](auto* data) {
      release(read);
      delete data;
    });
    const auto ledger = std::make_shared<detail::MemoryLedger>();
    const detail::Column column(detail::Buffer::Import(ledger, values, std::as_bytes(std::span(*values))));
    return detail::MakeBatch(std::make_shared<detail::QueryBudget>(ledger, 1 << 20), kTwo, kRows, std::vector{column, column});
  }
  void RequestCancel() noexcept override {}

 private:
  std::shared_ptr<Order> order_;
  std::function<void(int)> release_;
  int reads_ = 0;
};

class LateFile final : public WriteFile {
 public:
  LateFile(std::shared_ptr<WriteFile> file, std::shared_ptr<Order> order) : file_(std::move(file)), order_(std::move(order)) {}
  void Write(std::span<const std::byte> bytes) override {
    order_->second_read.wait();
    file_->Write(bytes);
  }
  void Finish() override { file_->Finish(); }
  void RequestCancel() noexcept override { file_->RequestCancel(); }

 private:
  std::shared_ptr<WriteFile> file_;
  std::shared_ptr<Order> order_;
};

// The release function of the first rows waits until the source is asked for the third ones. The writer has to take the
// second rows for that, so it must not hold its lock while it lets go of the first ones.
//
// Nobody else has the first rows by then. The query lets go of them before it asks for the second ones, and the file
// does not take the first of the two columns until that has happened. The second rows come when the release function is
// running, and wake the writer.
void ReleaseFunctionsRunWithoutTheLock(const std::string& path) {
  // One CPU thread waits in the release function. The source and the file both need an I/O thread.
  auto runtime = Runtime::Make({2, 2, 8 << 20});
  const auto order = std::make_shared<Order>();
  std::atomic<int> released = 0;
  const auto release = [&](int read) {
    if (read == 1) {
      order->releasing.count_down();
      order->third_read.wait();
      CHECK(runtime->stats().working_live_bytes > 0);  // It can also ask the runtime something.
    }
    ++released;
  };
  {
    Session session(runtime, 4 << 20);
    StartWrite(session.FromSource(std::make_shared<ForeignRows>(order, release)), std::make_shared<LateFile>(OpenWriteFile(path, true), order),
               {.row_group_rows=kRows, .page_rows=kRows}, {.max_contexts=1}).Finish();
    const auto written = Values(ScanParquet(session, path).Collect(), 1);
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
