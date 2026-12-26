// SPDX-License-Identifier: MIT
#include "parquet/write.h"
#include "parquet/write_file.h"
#include "quixote/parquet.h"
#include "array_fixture.h"
#include "quixote/error.h"
#include "quixote/query.h"
#include "check.h"
#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <memory>
#include <memory_resource>
#include <string>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail::parquet_write;

namespace {
const Schema kTwo{{{"x", Type::Int64, false, {}}, {"y", Type::Int64, false, {}}}, {}};
constexpr uint64_t kRows = 100;
constexpr int kBatches = 6;

// How far the source is. A release function or a file can wait until it was asked for the batch with this number.
struct Reads {
  std::atomic<int> count = 0;
  void Wait(int number) const {
    for (int now = count; now < number; now = count) count.wait(now);
  }
};

// Rows that belong to the application, with a release function that a test writes in place.
class ForeignRows final : public BatchSource {
 public:
  ForeignRows(std::shared_ptr<Reads> reads, std::function<void(int)> release) : reads_(std::move(reads)), release_(std::move(release)) {}
  const Schema& schema() const override { return kTwo; }
  std::optional<Batch> Next() override {
    const int read = ++reads_->count;
    reads_->count.notify_all();
    if (read > kBatches) return {};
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
  std::shared_ptr<Reads> reads_;
  std::function<void(int)> release_;
};

class LateFile final : public WriteFile {
 public:
  LateFile(std::shared_ptr<WriteFile> file, std::shared_ptr<Reads> reads, int late) : file_(std::move(file)), reads_(std::move(reads)), late_(late) {}
  void Write(std::span<const std::byte> bytes) override {
    reads_->Wait(late_);
    file_->Write(bytes);
  }
  void Finish() override { file_->Finish(); }
  void RequestCancel() noexcept override { file_->RequestCancel(); }

 private:
  std::shared_ptr<WriteFile> file_;
  std::shared_ptr<Reads> reads_;
  const int late_;
};

// Counts what is allocated, and has no more than `most`.
struct Limited final : std::pmr::memory_resource {
  explicit Limited(size_t most) : most(most) {}
  const size_t most;
  size_t live = 0, peak = 0;
  void* do_allocate(size_t bytes, size_t alignment) override {
    if (live + bytes > most) throw EngineError(ErrorCode::ResourceLimit, "too much");
    peak = std::max(peak, live += bytes);
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }
  void do_deallocate(void* data, size_t bytes, size_t alignment) override {
    live -= bytes;
    std::pmr::new_delete_resource()->deallocate(data, bytes, alignment);
  }
  bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
};

// The indexes come out as they went in, whether they stay in memory, move to a file on the way, or find no memory.
void IndexesStayInMemoryUpToALimit() {
  struct Collect final : WriteFile {
    void Write(std::span<const std::byte> bytes) override { text.append(reinterpret_cast<const char*>(bytes.data()), bytes.size()); }
    void Finish() override {}
    void RequestCancel() noexcept override {}
    std::string text;
  };
  constexpr size_t limit = 64 << 20, most = IndexSpool::MostMemory(limit);
  static_assert(most == 65536 && !IndexSpool::MostMemory(limit - 1));
  for (const size_t part : {size_t{100}, size_t{3000}, most, most + 1})
    for (const size_t total : {size_t{0}, size_t{100}, most, most + 1, 3 * most}) for (const size_t memory : {size_t{1} << 20, size_t{3000}, size_t{0}}) {
      Limited resource(memory);
      std::string expected;
      for (size_t i = 0; i < total; ++i) expected += static_cast<char>('a' + i * i % 23);
      {
        IndexSpool spool(&resource, limit);
        for (size_t at = 0; at < total; at += part) spool.Append(std::as_bytes(std::span(expected).subspan(at, std::min(part, total - at))));
        CHECK(total <= most || !resource.live);  // The file has it all.
        Collect out;
        spool.CopyTo(out);
        CHECK(out.text == expected);
      }
      CHECK(!resource.live && resource.peak <= 2 * most);
    }
  // With a small limit, it takes nothing from it.
  Limited none(0);
  IndexSpool spool(&none, limit - 1);
  spool.Append(std::as_bytes(std::span("index", 5)));
  Collect out;
  spool.CopyTo(out);
  CHECK(out.text == "index");
}

// The release function of the first rows waits until the source is asked for more. The writer has to take the rows that
// wait before that. So it must not hold its lock while it lets go of the first ones, and all that the others wait for
// must be under way by then.
//
// The file takes nothing before the source is at the batch `late`. So the rows up to there are on their way already,
// and nothing but the writer can wake the others when it lets go of the first ones. Each batch is a row group.
void ReleaseFunctionsHoldNothingUp(const std::string& path, uint64_t limit, size_t contexts, int late, int wanted) {
  // One CPU thread waits in the release function. The source and the file both need an I/O thread.
  auto runtime = Runtime::Make({2, 2, 8 << 20});
  const auto reads = std::make_shared<Reads>();
  std::atomic<int> released = 0;
  const auto release = [&](int read) {
    if (read == 1) {
      reads->Wait(wanted);
      CHECK(runtime->stats().working_live_bytes > 0);  // It can also ask the runtime something.
    }
    ++released;
  };
  {
    Session session(runtime, 4 << 20);
    StartWrite(session.FromSource(std::make_shared<ForeignRows>(reads, release)), std::make_shared<LateFile>(OpenWriteFile(path, true), reads, late),
               {.compression=ParquetCompression::Uncompressed, .row_group_rows=kRows, .page_rows=kRows}, {.memory_limit=limit, .max_contexts=contexts}).Finish();
    const auto written = Values(ScanParquet(session, path).Collect(), 1);
    CHECK(written.size() == kBatches * kRows);
    for (uint64_t row = 0; row < written.size(); ++row) CHECK(written[row] == int64_t(row / kRows + 1));
  }
  CHECK(released == kBatches);
}
}  // namespace

int main() {
  IndexesStayInMemoryUpToALimit();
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
    // The level belongs to Zstd, which has 1 to 22.
    const Schema schema{{{"x", Type::Int64, false, {}}}, {}};
    std::vector<Cell> values;
    for (int64_t i = 0; i < 5000; ++i) values.push_back(i * i % 1009);
    auto runtime = Runtime::Make({1, 1, 32 << 20});
    Session session(runtime, 16 << 20);
    const auto query = session.FromTable(Table::FromBatches(schema, {FixtureBatch(schema, {values})}));
    const auto levels = dir / "levels.parquet";
    const auto fails = [&](ParquetCompression codec, int level) {
      try { WriteParquet(query, levels.string(), {.compression = codec, .compression_level = level}); }
      catch (const EngineError& e) { return e.code() == ErrorCode::Invalid && !std::filesystem::exists(levels); }
      return false;
    };
    using enum ParquetCompression;
    for (const auto codec : {Uncompressed, Snappy, Lz4Raw, Gzip}) CHECK(fails(codec, 1));
    for (const int level : {-1, 0, 23}) CHECK(fails(Zstd, level));
    for (const int level : {1, 22}) {
      WriteParquet(query, levels.string(), {.overwrite = true, .compression_level = level});
      CHECK(ScanParquet(session, levels.string()).Collect().num_rows() == 5000);
    }
    std::filesystem::remove(levels);
  }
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
  // One row group after the other, with memory for the next one and without. Then two at once.
  ReleaseFunctionsHoldNothingUp(path.string(), 4 << 20, 1, 2, 3);
  ReleaseFunctionsHoldNothingUp(path.string(), 1 << 20, 1, 2, 3);
  ReleaseFunctionsHoldNothingUp(path.string(), 4 << 20, 4, 3, 4);
}
