// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "array_fixture.h"
#include "check.h"
#include "parquet/bloom_filter.h"
#include "parquet/write.h"
#include "parquet/write_file.h"
#include "parquet/write_metadata.h"
#include "parquet_files.h"
#include "show_row.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/file.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "sql/catalog.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"
#include "utf8.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;
using namespace quixote::test;
using namespace quixote::detail::parquet_scan;
namespace format = quixote::detail::parquet_format;
namespace thrift = quixote_thrift::thrift;

namespace {
constexpr uint64_t MiB = 1 << 20;

struct MemoryOutput final : OutputFile {
  void Write(std::span<const std::byte> part, const CancelToken& cancel) override {
    CHECK(!part.empty() && !finishes && !abandons);
    if (on_write) on_write(cancel);
    bytes.insert(bytes.end(), part.begin(), part.end());
  }
  void Finish(const CancelToken&) override {
    CHECK(!finishes && !abandons);
    ++finishes;
  }
  void Abandon() noexcept override { ++abandons; }

  std::function<void(const CancelToken&)> on_write;
  std::vector<std::byte> bytes;
  int finishes = 0, abandons = 0;
};

format::FileMetaData ReadFooter(std::span<const std::byte> file) {
  CHECK(file.size() > 12);
  CHECK(std::memcmp(file.data(), "PAR1", 4) == 0);
  CHECK(std::memcmp(file.data() + file.size() - 4, "PAR1", 4) == 0);
  uint32_t flen = 0;
  std::memcpy(&flen, file.data() + file.size() - 8, 4);
  CHECK(file.size() >= 12 + flen);
  auto buf = std::make_shared<thrift::transport::TMemoryBuffer>(
      reinterpret_cast<uint8_t*>(const_cast<std::byte*>(file.data() + file.size() - 8 - flen)),
      flen, thrift::transport::TMemoryBuffer::OBSERVE);
  thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
  format::FileMetaData footer;
  CHECK(footer.read(&proto) == flen);
  return footer;
}

std::span<const uint8_t> ExtractBitset(std::span<const std::byte> file, const format::ColumnMetaData& meta) {
  CHECK(meta.__isset.bloom_filter_offset && meta.__isset.bloom_filter_length);
  const auto off = static_cast<size_t>(meta.bloom_filter_offset);
  const auto len = static_cast<size_t>(meta.bloom_filter_length);
  CHECK(off >= 4 && off + len <= file.size() - 8);
  const auto slice = file.subspan(off, len);
  const auto hdr = ParseBloomHeader(slice);
  CHECK(hdr.has_value());
  CHECK(size_t(hdr->header_bytes) + hdr->num_bytes == len);
  return {reinterpret_cast<const uint8_t*>(slice.data() + hdr->header_bytes), hdr->num_bytes};
}

OperatorProfile FindOp(const QueryProfile& profile, std::string_view name) {
  for (const auto& op : profile.operators)
    if (op.name == name) return op;
  throw std::runtime_error("missing operator in profile: " + std::string(name));
}

std::vector<std::string> RowsOf(const Table& table) {
  std::vector<std::string> out;
  for (const auto& batch : table.batches())
    for (uint64_t r = 0; r < batch.num_rows(); ++r) out.push_back(detail::ShowRow(batch, r));
  return out;
}

double PopcountFpp(std::span<const uint8_t> bitset) {
  const size_t blocks = bitset.size() / 32;
  double sum = 0.0;
  for (size_t b = 0; b < blocks; ++b) {
    double p = 1.0;
    for (size_t w = 0; w < 8; ++w) {
      uint32_t word = 0;
      std::memcpy(&word, bitset.data() + b * 32 + w * 4, 4);
      p *= static_cast<double>(std::popcount(word)) / 32.0;
    }
    sum += p;
  }
  return sum / static_cast<double>(blocks);
}

// 1. Unit tests for sizing, header serialization, insertion, and exact popcount folding.
void CodecAndFoldingUnit() {
  // Header round-trip for every power-of-two size from 32 B to 8 MiB.
  for (uint32_t sz = 32; sz <= kMaxBloomBitsetBytes; sz <<= 1) {
    std::array<std::byte, 24> raw{};
    const uint8_t n = WriteBloomHeader(raw, sz);
    CHECK(n >= 15 && n <= 20);
    const auto parsed = ParseBloomHeader(std::span<const std::byte>(raw.data(), n));
    CHECK(parsed.has_value() && parsed->header_bytes == n && parsed->num_bytes == sz);
    // Also verify Thrift generated deserializer agrees identically.
    auto buf = std::make_shared<thrift::transport::TMemoryBuffer>(
        reinterpret_cast<uint8_t*>(raw.data()), n, thrift::transport::TMemoryBuffer::OBSERVE);
    thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
    format::BloomFilterHeader thrift_hdr;
    CHECK(thrift_hdr.read(&proto) == n);
    CHECK(thrift_hdr.numBytes == static_cast<int32_t>(sz));
    CHECK(thrift_hdr.algorithm.__isset.BLOCK && thrift_hdr.hash.__isset.XXHASH && thrift_hdr.compression.__isset.UNCOMPRESSED);
  }

  // Inline 4-byte and 8-byte integer xxHash64 must agree bit-for-bit with ZSTD_XXH64 over LE bytes.
  for (uint32_t v : {0u, 1u, 42u, 0x7fffffffu, 0x80000000u, 0xffffffffu, 0x12345678u, 0xdeadbeefu}) {
    const char le[4] = {static_cast<char>(v), static_cast<char>(v >> 8),
                        static_cast<char>(v >> 16), static_cast<char>(v >> 24)};
    CHECK(BloomHashInt32(v) == BloomHashBytes(std::string_view(le, 4)));
  }
  for (uint64_t v : {0ULL, 1ULL, 42ULL, 0x7fffffffffffffffULL, 0x8000000000000000ULL,
                     0xffffffffffffffffULL, 0x0123456789abcdefULL, 0xfedcba9876543210ULL}) {
    const char le[8] = {static_cast<char>(v), static_cast<char>(v >> 8),
                        static_cast<char>(v >> 16), static_cast<char>(v >> 24),
                        static_cast<char>(v >> 32), static_cast<char>(v >> 40),
                        static_cast<char>(v >> 48), static_cast<char>(v >> 56)};
    CHECK(BloomHashInt64(v) == BloomHashBytes(std::string_view(le, 8)));
  }

  // Numerical edge cases for BloomBitsetBytes (zero overflow, power-of-two clamping).
  CHECK(BloomBitsetBytes(0, 0.01, kDefaultBloomMaxBytes) == 32u);
  CHECK(BloomBitsetBytes(1, 0.01, kDefaultBloomMaxBytes) == 32u);
  CHECK(BloomBitsetBytes(1000, 0.01, kDefaultBloomMaxBytes) == 2048u);
  CHECK(BloomBitsetBytes(1000, 0.01, 1000u) == 512u);  // Non-power-of-two cap floors down.
  CHECK(BloomBitsetBytes(std::numeric_limits<uint64_t>::max(), 1e-12, kMaxBloomBitsetBytes) == kMaxBloomBitsetBytes);
  CHECK(BloomBitsetBytes(100, 1e-12, kMaxBloomBitsetBytes) >= 512u);
  CHECK(BloomBitsetBytes(100, 0.9999999, kDefaultBloomMaxBytes) == 32u);

  // Folding 256 KiB down for 1,000 keys at 0.01 must match a direct 2,048 B filter bit-for-bit.
  std::vector<uint8_t> big(262144, 0), direct(2048, 0);
  for (int64_t i = 0; i < 1000; ++i) {
    const uint64_t h = BloomHashInt64(static_cast<uint64_t>(i * 2));
    InsertSplitBlockBloom(big, h);
    InsertSplitBlockBloom(direct, h);
  }
  const size_t folded_len = FoldSplitBlockBloom(big, 0.01);
  CHECK(folded_len == 2048u);
  CHECK(std::memcmp(big.data(), direct.data(), 2048u) == 0);
  for (int64_t i = 0; i < 1000; ++i)
    CHECK(ProbeSplitBlockBloom(std::span<const uint8_t>(big.data(), folded_len),
                               BloomHashInt64(static_cast<uint64_t>(i * 2))));
  int fps = 0;
  for (int64_t i = 0; i < 1000; ++i)
    fps += ProbeSplitBlockBloom(std::span<const uint8_t>(big.data(), folded_len),
                                BloomHashInt64(static_cast<uint64_t>(i * 2 + 1)));
  CHECK(fps < 20);  // Expected ~1 at 0.096% actual FPP.
}

// 2. Option validation for C++ API and SQL COPY, plus disabled byte-for-byte identity.
void ValidationAndDisabledIdentity() {
  Directory tmp;
  auto rt = MakeTestRuntime({2, 1, 128 * MiB});
  Session session(rt, 64 * MiB);
  EnableParquetSql(session);

  const auto q = session.Sql(
      "SELECT range AS k, range::DOUBLE AS f, (range % 2 = 0) AS b, "
      "DATE '2024-01-01' + CAST(range % 10 AS INTEGER) AS d, "
      "CAST(range AS DECIMAL(10, 2)) AS dec, "
      "[range] AS arr, {'x': range} AS st FROM range(0, 64)");
  const auto out = (tmp.dir / "bad.parquet").string();

  // Unknown, duplicate, unsupported column types.
  Fails(ErrorCode::Invalid, [&] { WriteParquet(q, out, {.overwrite = true, .bloom_filter_columns = {"missing"}}); });
  Fails(ErrorCode::Invalid, [&] { WriteParquet(q, out, {.overwrite = true, .bloom_filter_columns = {"k", "k"}}); });
  for (const char* col : {"f", "b", "d", "dec", "arr", "st"}) {
    Fails(ErrorCode::Invalid, [&] { WriteParquet(q, out, {.overwrite = true, .bloom_filter_columns = {col}}); });
  }
  // Tuning options without columns or out of range.
  Fails(ErrorCode::Invalid, [&] { WriteParquet(q, out, {.overwrite = true, .bloom_filter_false_positive_ratio = 0.01}); });
  Fails(ErrorCode::Invalid, [&] { WriteParquet(q, out, {.overwrite = true, .bloom_filter_max_bytes = 1024}); });
  for (double bad_r : {0.0, -0.01, 1.0, 1.5, std::numeric_limits<double>::quiet_NaN(), std::numeric_limits<double>::infinity()}) {
    Fails(ErrorCode::Invalid, [&] {
      WriteParquet(q, out, {.overwrite = true, .bloom_filter_columns = {"k"}, .bloom_filter_false_positive_ratio = bad_r});
    });
  }
  for (uint32_t bad_b : {0u, 31u, (8u << 20) + 1u, 16u << 20}) {
    Fails(ErrorCode::Invalid, [&] {
      WriteParquet(q, out, {.overwrite = true, .bloom_filter_columns = {"k"}, .bloom_filter_max_bytes = bad_b});
    });
  }

  // Case-ambiguous column names in SQL COPY ("x" and "X"): verify SQL StoredColumn rejects ambiguity on direct projection.
  {
    const auto dup_budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 1 * MiB);
    const Schema case_schema{{{"x", Type::Utf8, false, {}}, {"X", Type::Utf8, false, {}}}, {}};
    const auto col = detail::MakeStrings(dup_budget, 4, 4, [](size_t) { return detail::StringValue("a"); });
    const std::array<detail::Column, 2> cols{col, col};
    const auto case_q = session.FromTable(Table::FromBatches(case_schema, {detail::MakeBatch(dup_budget, case_schema, 4, cols)}));
    // C++ API matches exact case ("x" vs "X" are distinct).
    WriteParquet(case_q, out, {.overwrite = true, .bloom_filter_columns = {"x"}});
    const auto case_footer = ReadFooter(*Load(out));
    CHECK(case_footer.row_groups[0].columns[0].meta_data.__isset.bloom_filter_offset);
    CHECK(!case_footer.row_groups[0].columns[1].meta_data.__isset.bloom_filter_offset);
    // SQL COPY on duplicate-name subquery rejects duplicate BLOOM_FILTER_COLUMNS entry.
    Fails(ErrorCode::Invalid, [&] {
      session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + out + "' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (k, K))");
    });
  }

  // SQL COPY parse-time and bind-time validation.
  const auto sql_out = (tmp.dir / "sql_bad.parquet").string();
  Fails(ErrorCode::Invalid, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + sql_out + "' (FORMAT PARQUET, BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01)");
  });
  Fails(ErrorCode::Invalid, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + sql_out + "' (FORMAT PARQUET, BLOOM_FILTER_MAX_BYTES 1024)");
  });
  Fails(ErrorCode::Invalid, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + sql_out + "' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (k), BLOOM_FILTER_FALSE_POSITIVE_RATIO 1.0)");
  });
  Fails(ErrorCode::Invalid, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + sql_out + "' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (k), BLOOM_FILTER_MAX_BYTES 16)");
  });
  Fails(ErrorCode::Invalid, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + sql_out + "' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (k), BLOOM_FILTER_COLUMNS (k))");
  });
  Fails(ErrorCode::Invalid, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + sql_out + "' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (nope))");
  });
  Fails(detail::KnownFileFormat("vortex") ? ErrorCode::Invalid : ErrorCode::NotImplemented, [&] {
    session.Execute("COPY (SELECT range AS k FROM range(10)) TO '" + (tmp.dir / "v.vortex").string() + "' (FORMAT VORTEX, BLOOM_FILTER_COLUMNS (k))");
  });

  // ColumnSummary must keep its 104-byte layout (reusing tail padding after coded_pages).
  static_assert(sizeof(detail::parquet_write::ColumnSummary) <= 104);

  // Disabled output must emit no Bloom metadata and place page indexes immediately after row-group data.
  const auto p_default = (tmp.dir / "def.parquet").string();
  const auto p_empty = (tmp.dir / "empty.parquet").string();
  const auto base_q = session.Sql("SELECT (range % 50) * 2 AS k, 's_' || CAST(range % 30 AS VARCHAR) AS s FROM range(0, 2000)");
  WriteParquet(base_q, p_default, {.overwrite = true}, {.max_contexts = 1});
  WriteParquet(base_q, p_empty, {.overwrite = true, .bloom_filter_columns = {}}, {.max_contexts = 1});
  const auto b1 = Load(p_default), b2 = Load(p_empty);
  CHECK(*b1 == *b2);
  const auto footer = ReadFooter(*b1);
  int64_t data_end = 4;
  for (const auto& rg : footer.row_groups) {
    for (const auto& col : rg.columns) {
      CHECK(!col.meta_data.__isset.bloom_filter_offset && !col.meta_data.__isset.bloom_filter_length);
      const int64_t start = col.meta_data.__isset.dictionary_page_offset
                                ? col.meta_data.dictionary_page_offset
                                : col.meta_data.data_page_offset;
      data_end = std::max(data_end, start + col.meta_data.total_compressed_size);
    }
  }
  CHECK(footer.row_groups[0].columns[0].column_index_offset == data_end);
}

// 3. Issue #1212 example (100k rows, 1k distinct Int64 keys), SQL COPY, and empty table.
void IssueExampleAndSqlCopy() {
  Directory tmp;
  auto rt = MakeTestRuntime({4, 1, 256 * MiB});
  Session session(rt, 128 * MiB);
  EnableParquetSql(session);

  const auto path = (tmp.dir / "issue1212.parquet").string();
  WriteParquet(session.Sql("SELECT (range % 1000) * 2 AS k, range AS other FROM range(0, 100000)"),
               path, {.compression = ParquetCompression::Uncompressed, .overwrite = true,
                      .bloom_filter_columns = {"k"}, .bloom_filter_false_positive_ratio = 0.01});
  const auto raw = Load(path);
  const auto footer = ReadFooter(*raw);
  CHECK(footer.row_groups.size() == 1);
  const auto& k_meta = footer.row_groups[0].columns[0].meta_data;
  const auto& other_meta = footer.row_groups[0].columns[1].meta_data;
  CHECK(k_meta.__isset.bloom_filter_offset && k_meta.__isset.bloom_filter_length);
  CHECK(k_meta.bloom_filter_length == 2064);  // 16-byte header + 2,048-byte bitset, matching DuckDB.
  CHECK(!other_meta.__isset.bloom_filter_offset && !other_meta.__isset.bloom_filter_length);
  const auto bitset = ExtractBitset(*raw, k_meta);
  CHECK(bitset.size() == 2048);
  for (int64_t i = 0; i < 1000; ++i)
    CHECK(ProbeSplitBlockBloom(bitset, BloomHashInt64(static_cast<uint64_t>(i * 2))));

  // Quixote's own reader prunes on absent odd key.
  session.RegisterQuery("t_ex", ScanParquet(session, path));
  const auto res = session.Sql("SELECT count(*) FROM t_ex WHERE k = 1001").Collect({.profile = true});
  CHECK(RowsOf(res) == std::vector<std::string>{"0"});
  CHECK(FindOp(*res.profile(), "ParquetScan").bloom_filter_row_groups_pruned == 1);

  // Low target ratio (6,400 distinct BIGINTs at 1e-6): initial sizing headroom ensures actual FPP <= 1e-6 (64 KiB).
  const auto low_path = (tmp.dir / "low_fpp.parquet").string();
  WriteParquet(session.Sql("SELECT range AS k FROM range(0, 6400)"), low_path,
               {.overwrite = true, .bloom_filter_columns = {"k"}, .bloom_filter_false_positive_ratio = 1e-6});
  const auto low_raw = Load(low_path);
  const auto low_footer = ReadFooter(*low_raw);
  const auto low_bs = ExtractBitset(*low_raw, low_footer.row_groups[0].columns[0].meta_data);
  CHECK(low_bs.size() == 65536u);
  CHECK(PopcountFpp(low_bs) <= 1e-6);

  // SQL COPY with case-insensitive column name resolution and max_bytes cap.
  const auto sql_path = (tmp.dir / "copy_bloom.parquet").string();
  session.Execute(
      "COPY (SELECT (range % 1000) * 2 AS k, 'v_' || CAST(range % 500 AS VARCHAR) AS txt, range AS skip "
      "FROM range(0, 100000)) TO '" + sql_path +
      "' (FORMAT PARQUET, BLOOM_FILTER_COLUMNS (K, \"txt\"), BLOOM_FILTER_FALSE_POSITIVE_RATIO 0.01, BLOOM_FILTER_MAX_BYTES 1024)");
  const auto sql_raw = Load(sql_path);
  const auto sql_footer = ReadFooter(*sql_raw);
  CHECK(sql_footer.row_groups.size() == 1);
  const auto bs_k = ExtractBitset(*sql_raw, sql_footer.row_groups[0].columns[0].meta_data);
  const auto bs_txt = ExtractBitset(*sql_raw, sql_footer.row_groups[0].columns[1].meta_data);
  CHECK(bs_k.size() == 1024u);  // Capped at max_bytes=1024.
  CHECK(bs_txt.size() == 1024u);
  CHECK(!sql_footer.row_groups[0].columns[2].meta_data.__isset.bloom_filter_offset);
  for (int64_t i = 0; i < 1000; ++i)
    CHECK(ProbeSplitBlockBloom(bs_k, BloomHashInt64(static_cast<uint64_t>(i * 2))));
  for (int64_t i = 0; i < 500; ++i)
    CHECK(ProbeSplitBlockBloom(bs_txt, BloomHashBytes("v_" + std::to_string(i))));

  // Empty 0-row table with bloom_filter_columns produces a valid empty file.
  const auto empty_path = (tmp.dir / "zero_rows.parquet").string();
  WriteParquet(session.Sql("SELECT range AS k FROM range(0, 0)"),
               empty_path, {.overwrite = true, .bloom_filter_columns = {"k"}});
  const auto empty_footer = ReadFooter(*Load(empty_path));
  CHECK(empty_footer.num_rows == 0 && empty_footer.row_groups.empty());
}

// 4. All-NULL chunks, dictionary with an all-null middle page, binary NULs, multi-RG contiguous layout, OutputFile (#624).
void AllNullsLayoutAndOutputFile() {
  Directory tmp;
  auto rt = MakeTestRuntime({4, 1, 256 * MiB});
  Session session(rt, 128 * MiB);

  // 3 row groups of 8,192 rows (page_rows = 2,048):
  //   RG0: all NULL -> must omit Bloom filter (and bloom_filters_omitted stays 0!).
  //   RG1: dictionary column with middle page (rows 2048..4095) all NULL -> all non-null values must pass.
  //   RG2: non-null values.
  const auto q_null = session.Sql(
      "SELECT range AS id, "
      "CASE WHEN range < 8192 THEN NULL "
      "     WHEN range >= 10240 AND range < 12288 THEN NULL "
      "     ELSE ((range % 100) * 2) END AS k, "
      "CASE WHEN range < 8192 THEN NULL "
      "     WHEN range = 8192 THEN '' "
      "     ELSE 'k_' || CAST((range % 100) * 2 AS VARCHAR) END AS s "
      "FROM range(0, 24576)");

  auto out = std::make_shared<MemoryOutput>();
  const auto info = WriteParquet(q_null, out,
      {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 2048,
       .bloom_filter_columns = {"k", "s"}}, {.max_contexts = 4});
  CHECK(out->finishes == 1 && out->abandons == 0);
  CHECK(info.bytes == out->bytes.size());
  CHECK(info.rows == 24576 && info.bloom_filters_omitted == 0);

  const auto footer = ReadFooter(out->bytes);
  CHECK(footer.row_groups.size() == 3);
  // RG0 all-null -> no Bloom metadata.
  CHECK(!footer.row_groups[0].columns[1].meta_data.__isset.bloom_filter_offset);
  CHECK(!footer.row_groups[0].columns[2].meta_data.__isset.bloom_filter_offset);
  // RG1 & RG2 -> contiguous Bloom filters placed AFTER all row-group data and BEFORE page indexes.
  int64_t data_end = 4;
  for (const auto& rg : footer.row_groups) {
    for (const auto& c : rg.columns) {
      const int64_t start = c.meta_data.__isset.dictionary_page_offset
                                ? c.meta_data.dictionary_page_offset
                                : c.meta_data.data_page_offset;
      data_end = std::max(data_end, start + c.meta_data.total_compressed_size);
    }
  }
  int64_t expected_bloom_off = data_end;
  for (size_t g : {size_t{1}, size_t{2}}) {
    for (size_t c : {size_t{1}, size_t{2}}) {
      const auto& meta = footer.row_groups[g].columns[c].meta_data;
      CHECK(meta.__isset.bloom_filter_offset && meta.__isset.bloom_filter_length);
      CHECK(meta.bloom_filter_offset == expected_bloom_off);
      expected_bloom_off += meta.bloom_filter_length;
    }
  }
  // First column index sits immediately after the last Bloom filter.
  CHECK(footer.row_groups[0].columns[0].column_index_offset == expected_bloom_off);

  // Verify empty string '' and all present keys in RG1 pass their Bloom filters.
  const auto rg1_s = ExtractBitset(out->bytes, footer.row_groups[1].columns[2].meta_data);
  CHECK(ProbeSplitBlockBloom(rg1_s, BloomHashBytes("")));
  for (int64_t v = 0; v < 100; ++v)
    CHECK(ProbeSplitBlockBloom(rg1_s, BloomHashBytes("k_" + std::to_string(v * 2))));

  // Verify Quixote scans the OutputFile bytes via MemoryFile and prunes RG1 & RG2 via Bloom (RG0 pruned by stats).
  auto shared_bytes = std::make_shared<std::vector<std::byte>>(std::move(out->bytes));
  session.RegisterQuery("t_mem", ScanParquet(session, {{.file = MemoryFile(*shared_bytes, shared_bytes, "mem.parquet")}}));
  const auto r_miss = session.Sql("SELECT count(*) FROM t_mem WHERE k = 101").Collect({.profile = true});
  CHECK(FindOp(*r_miss.profile(), "ParquetScan").bloom_filter_row_groups_pruned == 2);
  const auto r_empty = session.Sql("SELECT count(*) FROM t_mem WHERE s = ''").Collect();
  CHECK(r_empty.num_rows() == 1);
  // Check exact count = 1 for empty string row 8192.
  const auto r_empty_id = session.Sql("SELECT id FROM t_mem WHERE s = ''").Collect();
  CHECK(r_empty_id.num_rows() == 1);

  // Binary column with embedded NUL bytes (built via MakeStrings on Binary type).
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), 4 * MiB);
  const std::vector<std::string> blobs = {
      std::string("\0", 1),
      std::string("a\0b", 3),
      std::string("a\0c", 3),
      std::string("", 0),
  };
  const auto bin_col = detail::MakeStrings(budget, 4096, 4, [&](size_t i) {
    return detail::StringValue(blobs[i % blobs.size()]);
  });
  const Schema bin_schema{{{"b", Type::Binary(), false, {}}}, {}};
  const auto bin_q = session.FromTable(Table::FromBatches(
      bin_schema, {detail::MakeBatch(budget, bin_schema, 4096, std::span(&bin_col, 1))}));
  auto bin_out = std::make_shared<MemoryOutput>();
  (void)WriteParquet(bin_q, bin_out, {.row_group_rows = 4096, .page_rows = 1024, .bloom_filter_columns = {"b"}});
  const auto bin_footer = ReadFooter(bin_out->bytes);
  const auto bin_bs = ExtractBitset(bin_out->bytes, bin_footer.row_groups[0].columns[0].meta_data);
  for (const auto& blob : blobs) CHECK(ProbeSplitBlockBloom(bin_bs, BloomHashBytes(blob)));
  CHECK(!ProbeSplitBlockBloom(bin_bs, BloomHashBytes(std::string("a\0d", 3))));
}

// 5. Tight memory limit: Bloom filter is omitted (never fails the write) and reported on Profile + ParquetFileInfo.
void TightMemoryOmitsBloomAndReports() {
  Directory tmp;
  auto rt = MakeTestRuntime({4, 1, 128 * MiB});
  Session session(rt, 64 * MiB);

  // 131,072 rows with ratio=1e-12 and max_bytes=8 MiB requests a 4 MiB initial bitset,
  // which cannot fit in a 3 MiB query memory limit even though the 131k-row Parquet column fits.
  const auto q = session.Sql("SELECT (range % 500) * 2 AS k FROM range(0, 131072)");
  const auto path = (tmp.dir / "tight.parquet").string();
  const ParquetWriteOptions opts{
      .compression = ParquetCompression::Uncompressed,
      .row_group_rows = 131072,
      .page_rows = 4096,
      .overwrite = true,
      .bloom_filter_columns = {"k"},
      .bloom_filter_false_positive_ratio = 1e-12,
      .bloom_filter_max_bytes = kMaxBloomBitsetBytes,
  };
  const auto profile = WriteParquetWithProfile(q, path, opts, {.memory_limit = 3 * MiB, .max_contexts = 2});
  const auto write_op = FindOp(profile, "ParquetWrite");
  CHECK(write_op.bloom_filters_omitted == 1);
  CHECK(profile.Summary().find("1 bloom omitted") != std::string::npos);
  CHECK(profile.ToJson().find("\"bloom_filters_omitted\":1") != std::string::npos);
  const auto footer = ReadFooter(*Load(path));
  CHECK(footer.num_rows == 131072);
  CHECK(!footer.row_groups[0].columns[0].meta_data.__isset.bloom_filter_offset);
  // Written file still reads back all 131,072 rows with exact decoded values.
  session.RegisterQuery("t_tight", ScanParquet(session, path));
  const auto decoded = session.Sql("SELECT count(*), sum(k) FROM t_tight").Collect();
  CHECK(RowsOf(decoded) == std::vector<std::string>{"131072 | 65374112"});

  // Same via OutputFile (#624): ParquetFileInfo::bloom_filters_omitted reports the omitted filter.
  auto out = std::make_shared<MemoryOutput>();
  auto stream_opts = opts;
  stream_opts.overwrite = false;
  const auto info = WriteParquet(q, out, stream_opts, {.memory_limit = 3 * MiB, .max_contexts = 2});
  CHECK(info.rows == 131072 && info.bytes == out->bytes.size() && info.bloom_filters_omitted == 1);

  // All-NULL chunk under tight memory must NOT allocate a filter or count as omitted!
  const auto q_all_null = session.Sql("SELECT CAST(NULL AS BIGINT) AS k FROM range(0, 131072)");
  auto out_null = std::make_shared<MemoryOutput>();
  const auto info_null = WriteParquet(q_all_null, out_null, stream_opts, {.memory_limit = 3 * MiB, .max_contexts = 2});
  CHECK(info_null.rows == 131072 && info_null.bloom_filters_omitted == 0);
  CHECK(!ReadFooter(out_null->bytes).row_groups[0].columns[0].meta_data.__isset.bloom_filter_offset);

  // Boundary memory limits where the Bloom bitset itself fits, but subsequent EncodedColumn (344 B)
  // or page-index (~672 B) allocations would otherwise fail: must drop the optional filter and succeed!
  const auto q_edge = session.Sql("SELECT range AS k FROM range(0, 16384)");
  for (uint64_t tight_bytes : {uint64_t{170400}, uint64_t{171000}}) {
    auto out_edge = std::make_shared<MemoryOutput>();
    const auto edge_info = WriteParquet(
        q_edge, out_edge,
        {.compression = ParquetCompression::Uncompressed, .row_group_rows = 16384, .page_rows = 1024,
         .bloom_filter_columns = {"k"}, .bloom_filter_false_positive_ratio = 0.01},
        {.memory_limit = tight_bytes, .max_contexts = 1});
    CHECK(edge_info.rows == 16384 && edge_info.bytes == out_edge->bytes.size());
    CHECK(edge_info.bloom_filters_omitted == 1);
  }

  // Multi-encoder shedding: 4 contexts with enough memory for 1 encoder + Bloom (but not 4)
  // must shed concurrency via GiveBack and STILL emit all Bloom filters (0 omitted).
  const auto q_shed = session.Sql(
      "SELECT range AS a, range * 2 AS b, range * 3 AS c, range * 4 AS d FROM range(0, 65536)");
  auto out_shed = std::make_shared<MemoryOutput>();
  const auto shed_info = WriteParquet(
      q_shed, out_shed,
      {.compression = ParquetCompression::Uncompressed, .row_group_rows = 32768, .page_rows = 4096,
       .bloom_filter_columns = {"a", "b", "c", "d"}, .bloom_filter_false_positive_ratio = 0.01},
      {.memory_limit = 6 * MiB, .max_contexts = 4});
  CHECK(shed_info.rows == 65536 && shed_info.bloom_filters_omitted == 0);
  const auto shed_footer = ReadFooter(out_shed->bytes);
  CHECK(shed_footer.row_groups.size() == 2);
  for (const auto& rg : shed_footer.row_groups)
    for (const auto& col : rg.columns)
      CHECK(col.meta_data.__isset.bloom_filter_offset && col.meta_data.__isset.bloom_filter_length);
}

// 6. Cancellation mid-Bloom build and host write failure both abandon cleanly with zero leaked bytes.
void CancellationAndHostError() {
  auto rt = MakeTestRuntime({2, 1, 128 * MiB});
  Session session(rt, 64 * MiB);

  const auto q = session.Sql("SELECT (range % 5000) * 2 AS k FROM range(0, 65536)");
  auto out = std::make_shared<MemoryOutput>();
  out->on_write = [](const CancelToken&) { throw std::runtime_error("sink write failed"); };
  bool failed = false;
  try {
    (void)WriteParquet(q, out, {.row_group_rows = 16384, .page_rows = 4096, .bloom_filter_columns = {"k"}});
  } catch (const std::runtime_error&) {
    failed = true;
  }
  CHECK(failed && out->abandons == 1 && out->finishes == 0);

  // Cancel deterministically mid-Bloom build: watch for the exact Bloom bitset allocation
  // (256 KiB for 131,072 rows at 1% ratio, distinct from 64 KiB pages) and cancel on the next
  // Prepare step boundary while >100k rows remain unhashed.
  Directory tmp;
  const auto cancel_path = (tmp.dir / "cancel.parquet").string();
  const size_t expected_bitset = detail::parquet_scan::BloomBitsetBytes(131072, 0.01, kDefaultBloomMaxBytes);
  struct CancelState {
    std::atomic<bool> bloom_allocated{false};
    std::atomic<bool> cancel_triggered{false};
    std::mutex mu;
    std::condition_variable cv;
    std::function<void()> cancel;
  };
  struct WatchingResource final : std::pmr::memory_resource {
    explicit WatchingResource(std::shared_ptr<CancelState> s, size_t target) : state(std::move(s)), target_bytes(target) {}
    std::shared_ptr<CancelState> state;
    size_t target_bytes;
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
      if (bytes == target_bytes) state->bloom_allocated.store(true, std::memory_order_release);
      return std::pmr::new_delete_resource()->allocate(bytes, alignment);
    }
    void do_deallocate(void* p, std::size_t bytes, std::size_t alignment) override {
      std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  };
  auto state = std::make_shared<CancelState>();
  auto watcher = std::make_shared<WatchingResource>(state, expected_bitset);
  auto exec = detail::parquet_write::StartWrite(
      session.Sql("SELECT range AS k FROM range(0, 131072)"),
      detail::parquet_write::OpenWriteFile(cancel_path, true),
      {.row_group_rows = 131072, .page_rows = 8192, .overwrite = true, .bloom_filter_columns = {"k"}},
      {.max_contexts = 1}, {},
      [state](detail::QueryBudget&) {
        if (!state->bloom_allocated.load(std::memory_order_acquire)) return;
        if (state->cancel_triggered.exchange(true, std::memory_order_acq_rel)) return;
        std::function<void()> fn;
        {
          std::unique_lock lk(state->mu);
          state->cv.wait(lk, [&] { return static_cast<bool>(state->cancel); });
          fn = state->cancel;
        }
        fn();
      },
      watcher);
  {
    std::lock_guard lk(state->mu);
    state->cancel = exec.Canceller();
  }
  state->cv.notify_all();
  Fails(ErrorCode::Cancelled, [&] { (void)exec.Finish(); });
  CHECK(state->bloom_allocated.load());
  CHECK(state->cancel_triggered.load());
  CHECK(!std::filesystem::exists(cancel_path));
  CHECK(rt->stats().working_live_bytes == 0);
}

// 7. Writer metadata growth (summaries_ and bounds_) scales geometrically across many small row groups,
//    both with Bloom filters disabled and enabled. Regression test against per-chunk exact reserve().
void MetadataGrowthIsLinear() {
  struct CountingResource final : std::pmr::memory_resource {
    std::atomic<uint64_t> allocs{0};
    std::atomic<uint64_t> over_16k{0};
    std::atomic<uint64_t> total_bytes{0};
    void* do_allocate(std::size_t bytes, std::size_t alignment) override {
      allocs.fetch_add(1, std::memory_order_relaxed);
      if (bytes > 16384) over_16k.fetch_add(1, std::memory_order_relaxed);
      total_bytes.fetch_add(bytes, std::memory_order_relaxed);
      return std::pmr::new_delete_resource()->allocate(bytes, alignment);
    }
    void do_deallocate(void* p, std::size_t bytes, std::size_t alignment) override {
      std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
    }
    bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }
  };

  struct MemoryWriteFile final : detail::parquet_write::WriteFile {
    std::vector<std::byte> bytes;
    void Write(std::span<const std::byte> data) override { bytes.insert(bytes.end(), data.begin(), data.end()); }
    void Finish() override {}
    void RequestCancel() noexcept override {}
  };

  auto rt = MakeTestRuntime({2, 1, 256 * MiB});
  Session session(rt, 128 * MiB);

  auto measure = [&](int64_t groups, bool bloom) {
    auto counter = std::make_shared<CountingResource>();
    auto out = std::make_shared<MemoryWriteFile>();
    const auto q = session.Sql(
        "SELECT range AS a, 'val-' || CAST(range + 100000 AS VARCHAR) AS s, "
        "CAST(range AS INTEGER) AS b, 'tag-' || CAST(range + 200000 AS VARCHAR) AS t "
        "FROM range(0, " + std::to_string(groups) + ")");
    ParquetWriteOptions opts{
        .compression = ParquetCompression::Uncompressed,
        .row_group_rows = 1,
        .page_rows = 1,
    };
    if (bloom) opts.bloom_filter_columns = {"a", "s"};
    (void)detail::parquet_write::StartWrite(q, out, opts, {.max_contexts = 1}, nullptr, {}, counter).Finish();
    CHECK(ReadFooter(out->bytes).row_groups.size() == static_cast<size_t>(groups));
    return std::tuple{counter->allocs.load(), counter->over_16k.load(), counter->total_bytes.load()};
  };

  for (bool bloom : {false, true}) {
    const auto [a128, l128, b128] = measure(128, bloom);
    const auto [a512, l512, b512] = measure(512, bloom);
    // 512 row groups x 4 columns = 2,048 chunks. Exact reserve(size + 1) triggers > 1,800
    // allocations over 16 KiB and ~15x total allocated bytes vs 128 groups. Geometric doubling
    // keeps allocations over 16 KiB O(log N) and total bytes/allocations linear (~4x).
    CHECK(l512 <= 32);
    CHECK(b512 <= b128 * 5);
    CHECK(a512 <= a128 * 5);
    (void)l128;
  }
}
}  // namespace

int main() {
  RUN(CodecAndFoldingUnit());
  RUN(ValidationAndDisabledIdentity());
  RUN(IssueExampleAndSqlCopy());
  RUN(AllNullsLayoutAndOutputFile());
  RUN(TightMemoryOmitsBloomAndReports());
  RUN(CancellationAndHostError());
  RUN(MetadataGrowthIsLinear());
  return 0;
}
