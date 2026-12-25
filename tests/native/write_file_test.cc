// SPDX-License-Identifier: MIT
#include "parquet/write_file.h"
#include "quixote/parquet.h"
#include "array_fixture.h"
#include "quixote/error.h"
#include "check.h"
#include <filesystem>
#include <fstream>
#include <iterator>
#include "test_platform.h"

using namespace quixote;
using namespace quixote::detail::parquet_write;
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
}
