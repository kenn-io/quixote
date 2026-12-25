// SPDX-License-Identifier: MIT
// An arm of a union can have all its rows while threads still read a Parquet file for it. The state of the arm has to
// stay until these reads have ended, and only then does the next arm open.
#include <atomic>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <latch>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "check.h"
#include "parquet/file.h"
#include "pipeline.h"
#include "query.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail;

namespace {
constexpr uint32_t kGroupRows = 5000, kGroups = 16;

// A file in memory whose reads behind the first row group wait, but not those of the page index at the end. The first
// row group comes only when another read waits. Otherwise its rows could be enough before anybody reads more.
class HeldFile final : public parquet_scan::File {
 public:
  explicit HeldFile(const std::string& path) {
    const auto file = parquet_scan::OpenFile(path);
    bytes_.resize(static_cast<size_t>(file->size()));
    file->Read(0, bytes_);
  }
  int64_t size() const override { return static_cast<int64_t>(bytes_.size()); }
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> out) const override {
    if (hold && offset < size() * 9 / 10) {
      if (offset > size() * 3 / 2 / kGroups) {
        if (!waits.exchange(true)) another.count_down();
        release.wait();
      } else {
        another.wait();
      }
    }
    CHECK(static_cast<size_t>(offset) + out.size() <= bytes_.size());
    std::memcpy(out.data(), bytes_.data() + offset, out.size());
  }
  std::atomic<bool> hold{false};
  mutable std::atomic<bool> waits{false};
  mutable std::latch another{1}, release{1};

 private:
  std::vector<std::byte> bytes_;
};

// With `nested`, the reads are for the first arm of a union in the first arm of another one, which stands in a third. The
// limit then ends the arm of the second one, and the threads that read in it have to keep that one too.
void ReadsOutliveTheirArm(const std::string& path, bool nested) {
  auto runtime = MakeTestRuntime({8, 8, 256 << 20});
  Session session(runtime, 64 << 20);
  const auto file = std::make_shared<HeldFile>(path);
  const auto scan = QueryAccess::Make(session, std::make_shared<Input>(
      parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), {}, kGroupRows)));
  file->hold = true;
  // The filter keeps the limit out of the scan, so all threads take a row group.
  const auto filtered = scan.Filter(Col("x").Multiply(Lit(int64_t{2})).GreaterEqual(Lit(int64_t{0})));
  const auto one = session.Sql("SELECT CAST(-7 AS BIGINT) AS x");
  auto query = (nested ? filtered.UnionAll(one) : filtered).Limit(100).UnionAll(one);
  if (nested) query = query.Limit(1000).UnionAll(one);
  auto stream = query.Stream();
  uint64_t rows = 0;
  while (rows < 100) rows += stream.Next()->num_rows();
  CHECK(rows == 100);
  for (int turn = 0; turn < 20000; ++turn) std::this_thread::yield();
  const bool next_is_open = stream.WaitFor(std::chrono::milliseconds(0));
  file->release.count_down();
  CHECK(!next_is_open);
  while (const auto batch = stream.Next()) rows += batch->num_rows();
  CHECK(rows == (nested ? 102 : 101));
}
}  // namespace

int main() {
  auto directory = (std::filesystem::temp_directory_path() / "quixote-union-arm-XXXXXX").string();
  CHECK(mkdtemp(directory.data()));
  const auto path = std::filesystem::path(directory) / "x.parquet";
  int failed = 0;
  try {
    {
      auto runtime = MakeTestRuntime({2, 2, 256 << 20});
      Session session(runtime, 64 << 20);
      // Numbers that take much space, so that each row group has its share of the file.
      WriteParquet(session.Sql("SELECT i * 2654435761 % 4294967296 AS x FROM generate_series(1, " + std::to_string(kGroups * kGroupRows) + ") AS s(i)"), path.string(),
                   {.compression = ParquetCompression::Uncompressed, .row_group_rows = kGroupRows, .page_rows = 1000, .overwrite = true});
    }
    for (int run = 0; run < 10; ++run) ReadsOutliveTheirArm(path.string(), run % 2);
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    failed = 1;
  }
  std::error_code ignored;
  std::filesystem::remove_all(directory, ignored);
  return failed;
}
