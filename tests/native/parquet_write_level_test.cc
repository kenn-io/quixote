// SPDX-License-Identifier: MIT
// The level of Zstd for Parquet files: what it makes of them, how much memory it takes, and which levels there are.
// Other readers read such files in tests/python/test_parquet_compression_level.py.
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "array_fixture.h"
#include "parquet_compare.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "utf8.h"

using namespace quixote;
using Codec = ParquetCompression;

namespace {
std::vector<std::string> RowsOf(const Table& table) {
  std::vector<std::string> rows;
  for (const auto& batch : table.batches())
    for (uint64_t row = 0; row < batch.num_rows(); ++row) rows.push_back(detail::ShowRow(batch, row));
  return rows;
}

class Files {
 public:
  Files() : session(MakeTestRuntime({8, 1, 1ULL << 30}), 512 << 20) { EnableParquetSql(session); }
  std::string path(const std::string& name) const { return (folder_.dir / (name + ".parquet")).string(); }
  bool Empty() const { return std::filesystem::is_empty(folder_.dir); }
  // The bytes of the file, after a look at its rows.
  test::Bytes Write(const std::string& name, const Table& table, ParquetWriteOptions options = {}, uint64_t limit = 512 << 20) {
    options.overwrite = true;
    WriteParquet(session.FromTable(table), path(name), options, {.memory_limit = limit});
    CHECK(RowsOf(ScanParquet(session, path(name)).Collect()) == RowsOf(table));
    return *test::Load(path(name));
  }
  std::string Error(const auto& write) {
    try { write(); }
    catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Invalid); return error.what(); }
    return "none";
  }
  Session session;

 private:
  test::Folder folder_;
};

// Columns with so many words in a row, out of a few hundred.
Table Texts(size_t rows, size_t columns, size_t words) {
  std::mt19937_64 random(3);
  std::vector<std::string> known(300);
  for (auto& word : known) for (auto length = 2 + random() % 7; length--;) word += static_cast<char>('a' + random() % 8);
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 << 30);
  Schema schema;
  std::vector<detail::Column> made;
  for (size_t c = 0; c < columns; ++c) {
    std::vector<std::string> texts(rows);
    for (auto& text : texts) for (size_t i = 0; i < words; ++i) (text += known[random() % known.size()]) += ' ';
    schema.fields.push_back({"t" + std::to_string(c), Type::Utf8, true, {}});
    made.push_back(detail::MakeStrings(budget, rows, 4, [&](size_t r) -> detail::StringValue { return texts[r]; }));
  }
  return Table::FromBatches(schema, {detail::MakeBatch(budget, schema, rows, made)});
}

void SizeAndDefault(Files& files) {
  const auto table = files.session.Sql("SELECT t0, row_number() OVER () AS id, [length(t0) / 7, NULL] AS list FROM t", {{"t", files.session.FromTable(Texts(20'000, 1, 12))}}).Collect();
  const auto one = files.Write("1", table, {.compression_level = 1}), nine = files.Write("9", table, {.compression_level = 9}), most = files.Write("22", table, {.compression_level = 22});
  CHECK(one.size() > nine.size() && nine.size() > most.size());
  // With settings for pages of another size, Zstd does not even halve these texts.
  CHECK(files.Write("plain", table, {.compression = Codec::Uncompressed}).size() > 2 * one.size());
  CHECK(files.Write("default", table) == one && one != nine);
  // COPY has the same levels.
  for (const std::string options : {"COMPRESSION_LEVEL 9", "COMPRESSION zstd, compression_level 9, OVERWRITE true"}) {
    files.session.Execute("COPY t TO '" + files.path("copy") + "' (FORMAT PARQUET, " + options + ")", {{"t", files.session.FromTable(table)}});
    CHECK(*test::Load(files.path("copy")) == nine);
  }
}

void Memory(Files& files) {
  // Each column that is encoded needs a large workspace, so with less memory there are fewer at a time.
  files.Write("texts", Texts(8192, 8, 20), {.compression_level = 9}, 64 << 20);
  // Pages of nulls, of empty lists and of empty texts have few bytes or none. That is not an unknown size, which would need the most.
  const auto empty = files.session.Sql("SELECT NULL::BIGINT AS a, NULL::VARCHAR AS b, '' AS c, []::VARCHAR[] AS d FROM range(20000)").Collect();
  for (const int level : {1, 19, 22}) files.Write("empty", empty, {.compression_level = level}, 8 << 20);
}

void OtherLevels(Files& files) {
  const auto table = files.session.Sql("SELECT 1 AS x").Collect();
  const auto write = [&](Codec codec, int level) {
    return files.Error([&] { WriteParquet(files.session.FromTable(table), files.path("t"), {.compression = codec, .compression_level = level}); });
  };
  const auto copy = [&](const std::string& options) {
    return files.Error([&] { files.session.Execute("COPY (SELECT 1 AS x) TO '" + files.path("t") + "' (FORMAT PARQUET, " + options + ")"); });
  };
  for (const int level : {0, -1, 23, INT32_MAX, INT32_MIN}) CHECK(test::Has(write(Codec::Zstd, level), "from 1 to 22"));
  for (const auto& [codec, name] : {std::pair(Codec::Snappy, "snappy"), {Codec::Lz4Raw, "lz4"}, {Codec::Gzip, "gzip"}, {Codec::Uncompressed, "uncompressed"}}) {
    CHECK(test::Has(write(codec, 1), "only zstd has a compression level"));
    CHECK(test::Has(copy("COMPRESSION " + std::string(name) + ", COMPRESSION_LEVEL 1"), "only zstd has a compression level"));
  }
  for (const std::string level : {"0", "23", "99999999999"}) CHECK(test::Has(copy("COMPRESSION_LEVEL " + level), "from 1 to 22"));
  for (const std::string level : {"9.5", "'9'", "high"}) CHECK(test::Has(copy("COMPRESSION_LEVEL " + level), "expected an integer"));
  CHECK(test::Has(copy("COMPRESSION_LEVEL -1"), "expected"));
}
}  // namespace

int main() {
  try {
    Files files;
    RUN(OtherLevels(files));
    CHECK(files.Empty());
    RUN(SizeAndDefault(files));
    RUN(Memory(files));
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
