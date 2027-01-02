// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "check.h"
#include "chosen_order.h"
#include "parquet/bloom_filter.h"
#include "parquet/file.h"
#include "parquet_files.h"
#include "query.h"
#include "quixote/error.h"
#include "quixote/parquet.h"
#include "quixote/profile.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "test_platform.h"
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

struct StoreError : std::runtime_error {
  StoreError() : std::runtime_error("bloom store error") {}
};

// Independent split-block Bloom filter builder for test fixtures.
void InsertSplitBlock(std::vector<uint8_t>& bitset, uint64_t hash) {
  static constexpr uint32_t kSalt[8] = {
      0x47b6137bU, 0x44974d91U, 0x8824ad5bU, 0xa2b7289dU,
      0x705495c7U, 0x2df1424bU, 0x9efc4947U, 0x5c6bfb31U,
  };
  const uint64_t blocks = bitset.size() / 32;
  const size_t block = static_cast<size_t>((static_cast<uint64_t>(static_cast<uint32_t>(hash >> 32)) * blocks) >> 32);
  const uint32_t key = static_cast<uint32_t>(hash);
  uint8_t* p = bitset.data() + block * 32;
  for (size_t i = 0; i < 8; ++i) {
    const uint32_t mask = uint32_t{1} << ((key * kSalt[i]) >> 27);
    uint32_t word = uint32_t(p[i * 4]) | (uint32_t(p[i * 4 + 1]) << 8) |
                    (uint32_t(p[i * 4 + 2]) << 16) | (uint32_t(p[i * 4 + 3]) << 24);
    word |= mask;
    p[i * 4] = static_cast<uint8_t>(word);
    p[i * 4 + 1] = static_cast<uint8_t>(word >> 8);
    p[i * 4 + 2] = static_cast<uint8_t>(word >> 16);
    p[i * 4 + 3] = static_cast<uint8_t>(word >> 24);
  }
}

std::vector<uint8_t> SerializeBloomHeader(int32_t num_bytes) {
  format::BloomFilterHeader hdr;
  hdr.__set_numBytes(num_bytes);
  format::BloomFilterAlgorithm alg;
  alg.__set_BLOCK(format::SplitBlockAlgorithm{});
  hdr.__set_algorithm(alg);
  format::BloomFilterHash h;
  h.__set_XXHASH(format::XxHash{});
  hdr.__set_hash(h);
  format::BloomFilterCompression comp;
  comp.__set_UNCOMPRESSED(format::Uncompressed{});
  hdr.__set_compression(comp);
  auto buf = std::make_shared<thrift::transport::TMemoryBuffer>();
  thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
  hdr.write(&proto);
  uint8_t* ptr = nullptr;
  uint32_t len = 0;
  buf->getBuffer(&ptr, &len);
  return {ptr, ptr + len};
}

struct BloomSpec {
  size_t group = 0;
  size_t column = 0;
  std::vector<uint8_t> payload;  // Serialized header + bitset.
  bool omit_length = false;
  std::optional<int64_t> override_offset;
  std::optional<int32_t> override_length;
  std::optional<int64_t> override_compressed_bytes;
};

// Rewrites a Quixote-written Parquet file by inserting Bloom filter payloads right before the footer.
std::shared_ptr<Bytes> AttachBloomFilters(const Bytes& base, const std::vector<BloomSpec>& specs) {
  CHECK(base.size() >= 12);
  uint32_t flen = 0;
  for (int i = 0; i < 4; ++i)
    flen |= static_cast<uint32_t>(std::to_integer<uint8_t>(base[base.size() - 8 + i])) << (8 * i);
  const size_t footer_start = base.size() - 8 - flen;
  format::FileMetaData meta;
  {
    auto buf = std::make_shared<thrift::transport::TMemoryBuffer>(
        const_cast<uint8_t*>(reinterpret_cast<const uint8_t*>(base.data() + footer_start)), flen,
        thrift::transport::TMemoryBuffer::OBSERVE);
    thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
    meta.read(&proto);
  }
  auto out = std::make_shared<Bytes>(base.begin(), base.begin() + static_cast<std::ptrdiff_t>(footer_start));
  for (const auto& s : specs) {
    CHECK(s.group < meta.row_groups.size() && s.column < meta.row_groups[s.group].columns.size());
    const int64_t offset = s.override_offset.value_or(static_cast<int64_t>(out->size()));
    if (!s.payload.empty()) {
      const auto* first = reinterpret_cast<const std::byte*>(s.payload.data());
      out->insert(out->end(), first, first + s.payload.size());
    }
    auto& col = meta.row_groups[s.group].columns[s.column].meta_data;
    col.__set_bloom_filter_offset(offset);
    if (!s.omit_length) col.__set_bloom_filter_length(s.override_length.value_or(static_cast<int32_t>(s.payload.size())));
    else col.__isset.bloom_filter_length = false;
    if (s.override_compressed_bytes) col.total_compressed_size = *s.override_compressed_bytes;
  }
  auto buf = std::make_shared<thrift::transport::TMemoryBuffer>();
  thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
  meta.write(&proto);
  uint8_t* ptr = nullptr;
  uint32_t new_len = 0;
  buf->getBuffer(&ptr, &new_len);
  out->insert(out->end(), reinterpret_cast<const std::byte*>(ptr), reinterpret_cast<const std::byte*>(ptr + new_len));
  for (int i = 0; i < 4; ++i) out->push_back(static_cast<std::byte>((new_len >> (8 * i)) & 0xff));
  for (char c : std::string_view("PAR1")) out->push_back(static_cast<std::byte>(c));
  return out;
}

std::vector<uint8_t> BuildInt64Bloom(std::span<const int64_t> values, uint32_t num_bytes) {
  std::vector<uint8_t> bits(num_bytes, 0);
  for (int64_t v : values) InsertSplitBlock(bits, BloomHashInt64(static_cast<uint64_t>(v)));
  auto payload = SerializeBloomHeader(static_cast<int32_t>(num_bytes));
  payload.insert(payload.end(), bits.begin(), bits.end());
  return payload;
}

std::vector<uint8_t> BuildStringBloom(std::span<const std::string> values, uint32_t num_bytes) {
  std::vector<uint8_t> bits(num_bytes, 0);
  for (const auto& v : values) InsertSplitBlock(bits, BloomHashBytes(v));
  auto payload = SerializeBloomHeader(static_cast<int32_t>(num_bytes));
  payload.insert(payload.end(), bits.begin(), bits.end());
  return payload;
}

struct ReadLog {
  mutable std::mutex mutex;
  std::vector<std::pair<uint64_t, size_t>> reads;
  void Record(uint64_t off, size_t len) {
    std::lock_guard lock(mutex);
    reads.emplace_back(off, len);
  }
  size_t Count() const {
    std::lock_guard lock(mutex);
    return reads.size();
  }
  uint64_t TotalBytes() const {
    std::lock_guard lock(mutex);
    uint64_t n = 0;
    for (const auto& [off, len] : reads) n += len;
    return n;
  }
  void Clear() {
    std::lock_guard lock(mutex);
    reads.clear();
  }
};

class CountingFile final : public RandomAccessFile {
 public:
  using Hook = std::function<std::optional<size_t>(uint64_t, size_t, const CancelToken&)>;
  CountingFile(std::shared_ptr<const Bytes> bytes, std::shared_ptr<ReadLog> log, Hook hook = {}, std::string name = "bloom.parquet")
      : bytes_(std::move(bytes)), log_(std::move(log)), hook_(std::move(hook)), name_(std::move(name)) {}
  uint64_t size() const override { return bytes_->size(); }
  std::string name() const override { return name_; }
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) override {
    CHECK(!to.empty() && offset <= bytes_->size() && to.size() <= bytes_->size() - offset);
    log_->Record(offset, to.size());
    if (hook_) {
      if (const auto custom = hook_(offset, to.size(), cancel)) return *custom;
    }
    std::memcpy(to.data(), bytes_->data() + offset, to.size());
    return to.size();
  }

 private:
  std::shared_ptr<const Bytes> bytes_;
  std::shared_ptr<ReadLog> log_;
  Hook hook_;
  std::string name_;
};

OperatorProfile ScanOp(const QueryProfile& p) {
  for (const auto& op : p.operators)
    if (op.name == "ParquetScan") return op;
  throw std::runtime_error("missing ParquetScan operator");
}

struct ReadAheadReset {
  int64_t saved_long_wait = HostReadAhead().long_wait.load();
  int64_t saved_cheap = HostReadAhead().cheap.load();
  ~ReadAheadReset() {
    HostReadAhead().long_wait.store(saved_long_wait);
    HostReadAhead().cheap.store(saved_cheap);
  }
};

// 1. Header parser truncation, unknown union fields, and bitset probe contracts.
void ParseAndProbeContract() {
  const auto valid_hdr = SerializeBloomHeader(2048);
  const auto parsed = ParseBloomHeader(std::as_bytes(std::span(valid_hdr)));
  CHECK(parsed && parsed->header_bytes == valid_hdr.size() && parsed->num_bytes == 2048);

  // Truncated at every single byte boundary must fail cleanly without OOB.
  for (size_t cut = 0; cut < valid_hdr.size(); ++cut) {
    CHECK(!ParseBloomHeader(std::as_bytes(std::span(valid_hdr).first(cut))));
  }

  // Invalid numBytes: 0, negative, <32, not multiple of 32, > kMaxBloomBytes.
  for (int32_t bad : {0, -32, 16, 33, 63, kMaxBloomBytes + 32}) {
    const auto bytes = SerializeBloomHeader(bad);
    CHECK(!ParseBloomHeader(std::as_bytes(std::span(bytes))));
  }

  // Unknown union member (field 2 instead of field 1) inside algorithm/hash/compression, plus unknown outer field.
  {
    int mutated = 0;
    for (size_t i = 0; i + 1 < valid_hdr.size(); ++i) {
      if (valid_hdr[i] == 0x1c && valid_hdr[i + 1] == 0x1c) {
        auto bad = valid_hdr;
        bad[i + 1] = 0x2c;
        CHECK(!ParseBloomHeader(std::as_bytes(std::span(bad))));
        ++mutated;
      }
    }
    CHECK(mutated == 3);  // algorithm, hash, and compression unions each verified.
    auto extra_field = valid_hdr;
    extra_field.back() = 0x15;  // Replace trailing Stop (0x00) with outer field 5 (delta 1, I32).
    extra_field.push_back(0x02);
    extra_field.push_back(0x00);
    CHECK(!ParseBloomHeader(std::as_bytes(std::span(extra_field))));
  }

  // Probe contract for empty strings, embedded NUL, negative int32, and uint64 max.
  std::vector<uint8_t> bits(2048, 0);
  const std::string empty;
  const std::string with_nul("a\0b", 3);
  const std::string prefix("a", 1);
  InsertSplitBlock(bits, BloomHashBytes(empty));
  InsertSplitBlock(bits, BloomHashBytes(with_nul));
  InsertSplitBlock(bits, BloomHashInt32(static_cast<uint32_t>(INT32_MIN)));
  InsertSplitBlock(bits, BloomHashInt64(UINT64_MAX));
  CHECK(ProbeSplitBlockBloom(bits, BloomHashBytes(empty)));
  CHECK(ProbeSplitBlockBloom(bits, BloomHashBytes(with_nul)));
  CHECK(ProbeSplitBlockBloom(bits, BloomHashInt32(static_cast<uint32_t>(INT32_MIN))));
  CHECK(ProbeSplitBlockBloom(bits, BloomHashInt64(UINT64_MAX)));
  CHECK(!ProbeSplitBlockBloom(bits, BloomHashBytes(prefix)));
  // Absent values should mostly be excluded (check a batch so no single FP can flake).
  int excluded = 0;
  for (int i = 1; i <= 50; ++i) excluded += !ProbeSplitBlockBloom(bits, BloomHashInt64(static_cast<uint64_t>(i)));
  CHECK(excluded >= 45);
}

// 2. RandomAccessFile read counts: Option B (smaller of Bloom vs dictionary), coalescing, no-filter parity.
void RandomAccessReadsAndOptionB() {
  Directory tmp;
  auto rt = MakeTestRuntime({4, 2, 256 * MiB});
  Session session(rt, 64 * MiB);

  // Build an 8-row-group file with unsorted 30-bit even keys in EVERY row group,
  // so min/max cannot prune k = 1001, and each delta-encoded chunk (~32 KB) is > 2x the 8 KB Bloom filter.
  const auto path = (tmp.dir / "plain8.parquet").string();
  WriteParquet(session.Sql(
      "SELECT range AS id, ((range * 2654435761) % 1000000000) * 2 AS k, "
      "'val_' || CAST(((range * 2654435761) % 1000000000) * 2 AS VARCHAR) AS s "
      "FROM range(0, 65536)"),
      path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw_no_bloom = Load(path);

  // Build Bloom filters for every row group's `k` and `s` columns (all `k` contiguous, then all `s` contiguous).
  std::vector<BloomSpec> specs;
  std::vector<BloomSpec> s_specs;
  int64_t sample_present = 0;
  for (size_t g = 0; g < 8; ++g) {
    std::vector<int64_t> ks;
    std::vector<std::string> ss;
    ks.reserve(8192);
    ss.reserve(8192);
    for (int64_t r = int64_t(g) * 8192; r < int64_t(g + 1) * 8192; ++r) {
      const int64_t k = ((r * 2654435761LL) % 1000000000LL) * 2;
      if (r == 42) sample_present = k;
      ks.push_back(k);
      ss.push_back("val_" + std::to_string(k));
    }
    specs.push_back({g, 1, BuildInt64Bloom(ks, 8192)});
    s_specs.push_back({g, 2, BuildStringBloom(ss, 16384)});
  }
  specs.insert(specs.end(), s_specs.begin(), s_specs.end());
  const auto raw_with_bloom = AttachBloomFilters(*raw_no_bloom, specs);

  // Run over file WITH Bloom: all 8 groups should be pruned by Bloom with coalesced reads!
  auto log = std::make_shared<ReadLog>();
  auto f_bloom = std::make_shared<CountingFile>(raw_with_bloom, log);
  session.RegisterQuery("t_bloom", ScanParquet(session, {{.file = f_bloom}}));
  log->Clear();  // Ignore footer planning read.
  const auto r_miss = session.Sql("SELECT count(*) FROM t_bloom WHERE k = 1000000001").Collect({.profile = true});
  CHECK(Rows(r_miss) == std::vector<std::string>{"0"});
  const auto& op_miss = ScanOp(*r_miss.profile());
  CHECK(op_miss.row_groups_total == 8);
  CHECK(op_miss.row_groups_pruned == 8);
  CHECK(op_miss.bloom_filter_row_groups_pruned == 8);
  // Coalesced reads: far fewer than 8 separate reads, and total bytes << data chunk bytes.
  CHECK(log->Count() >= 1 && log->Count() <= 4);
  CHECK(log->TotalBytes() < raw_no_bloom->size() / 2);
  // Summary includes "(8 bloom)".
  CHECK(r_miss.profile()->Summary().find("(8 bloom)") != std::string::npos);

  // Text equality and IN with NULL/duplicates.
  const auto r_text = session.Sql("SELECT count(*) FROM t_bloom WHERE s IN ('val_500000001', 'val_500000003', NULL, 'val_500000001')").Collect({.profile = true});
  CHECK(Rows(r_text) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r_text.profile()).bloom_filter_row_groups_pruned == 8);

  // Present key still returns exact rows!
  const auto r_hit = session.Sql("SELECT count(*) FROM t_bloom WHERE k IN (" + std::to_string(sample_present) + ", 1000000001)").Collect({.profile = true});
  const auto r_exact = session.Sql("SELECT count(*) FROM t_bloom WHERE k + 0 IN (" + std::to_string(sample_present) + ", 1000000001)").Collect();
  CHECK(Rows(r_hit) == Rows(r_exact) && Rows(r_hit) != std::vector<std::string>{"0"});

  // Option B test: dictionary-encoded file where bloom < dictionary (skip both dict and data pages)
  // vs tiny dictionary where dict <= bloom (do NOT read bloom).
  const auto dict_path = (tmp.dir / "dict.parquet").string();
  WriteParquet(session.Sql("SELECT ((range % 1000) * 2) AS k FROM range(0, 40000)"),
               dict_path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 40000, .page_rows = 8000});
  const auto raw_dict = Load(dict_path);
  std::vector<int64_t> dict_vals;
  for (int64_t i = 0; i < 1000; ++i) dict_vals.push_back(i * 2);
  // Dictionary for 1000 int64s is ~8 KB uncompressed; 2048 B Bloom is strictly smaller!
  const auto small_bloom_dict = AttachBloomFilters(*raw_dict, {{0, 0, BuildInt64Bloom(dict_vals, 2048)}});
  auto dlog = std::make_shared<ReadLog>();
  session.RegisterQuery("t_dict_small", ScanParquet(session, {{.file = std::make_shared<CountingFile>(small_bloom_dict, dlog)}}));
  dlog->Clear();
  const auto rd1 = session.Sql("SELECT count(*) FROM t_dict_small WHERE k = 1001").Collect({.profile = true});
  CHECK(Rows(rd1) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*rd1.profile()).bloom_filter_row_groups_pruned == 1);
  // Only the Bloom filter (2064 B) was read; neither dictionary nor data pages were read!
  CHECK(dlog->Count() == 1 && dlog->TotalBytes() < 3000);

  // Oversized 16384 B Bloom > ~8 KB dictionary -> Option B prefers smaller complete dictionary!
  const auto big_bloom_dict = AttachBloomFilters(*raw_dict, {{0, 0, BuildInt64Bloom(dict_vals, 16384)}});
  uint32_t bd_flen = 0;
  for (int i = 0; i < 4; ++i)
    bd_flen |= static_cast<uint32_t>(std::to_integer<uint8_t>((*big_bloom_dict)[big_bloom_dict->size() - 8 + i])) << (8 * i);
  const uint64_t bd_bloom_start = big_bloom_dict->size() - 8 - bd_flen - 16500;
  auto blog = std::make_shared<ReadLog>();
  session.RegisterQuery("t_dict_big", ScanParquet(session, {{.file = std::make_shared<CountingFile>(big_bloom_dict, blog)}}));
  blog->Clear();
  const auto rd2 = session.Sql("SELECT count(*) FROM t_dict_big WHERE k = 1001").Collect({.profile = true});
  CHECK(Rows(rd2) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*rd2.profile()).bloom_filter_row_groups_pruned == 0);
  {
    std::lock_guard lock(blog->mutex);
    for (const auto& [off, len] : blog->reads) CHECK(off < bd_bloom_start);  // Bloom region was NOT read!
  }

  // File without Bloom filters: zero Bloom reads and zero bloom_filter_row_groups_pruned.
  auto nlog = std::make_shared<ReadLog>();
  session.RegisterQuery("t_nobloom", ScanParquet(session, {{.file = std::make_shared<CountingFile>(raw_no_bloom, nlog)}}));
  nlog->Clear();
  const auto r_nb = session.Sql("SELECT count(*) FROM t_nobloom WHERE k = 1001").Collect({.profile = true});
  CHECK(Rows(r_nb) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r_nb.profile()).bloom_filter_row_groups_pruned == 0);
  CHECK(r_nb.profile()->Summary().find("bloom") == std::string::npos);
}

// 3. Omitted optional bloom_filter_length uses bounded header probe and still prunes.
void OmittedBloomLength() {
  Directory tmp;
  auto rt = MakeTestRuntime({2, 1, 128 * MiB});
  Session session(rt, 64 * MiB);
  const auto path = (tmp.dir / "omit.parquet").string();
  WriteParquet(session.Sql("SELECT ((range * 2654435761) % 1000000000) * 2 AS k FROM range(0, 16384)"),
               path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw = Load(path);
  std::vector<BloomSpec> specs;
  for (size_t g = 0; g < 2; ++g) {
    std::vector<int64_t> ks;
    for (int64_t r = int64_t(g) * 8192; r < int64_t(g + 1) * 8192; ++r)
      ks.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
    specs.push_back({g, 0, BuildInt64Bloom(ks, 8192), /*omit_length=*/true});
  }
  const auto with_omit = AttachBloomFilters(*raw, specs);
  auto log = std::make_shared<ReadLog>();
  session.RegisterQuery("t", ScanParquet(session, {{.file = std::make_shared<CountingFile>(with_omit, log)}}));
  log->Clear();
  const auto res = session.Sql("SELECT count(*) FROM t WHERE k = 1000000001").Collect({.profile = true});
  CHECK(Rows(res) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*res.profile()).bloom_filter_row_groups_pruned == 2);
}

// 4. Damaged, truncated, invalid-offset, and unknown-header filters fall back safely.
void DamagedAndInvalidFilters() {
  Directory tmp;
  auto rt = MakeTestRuntime({2, 1, 128 * MiB});
  Session session(rt, 64 * MiB);
  EnableParquetSql(session);
  const auto path = (tmp.dir / "dmg.parquet").string();
  WriteParquet(session.Sql("SELECT range * 2 AS k FROM range(0, 8192)"),
               path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw = Load(path);
  const auto expected = Rows(session.Sql("SELECT count(*) FROM read_parquet('" + path + "') WHERE k = 1000").Collect());
  CHECK(expected == std::vector<std::string>{"1"});

  const std::vector<BloomSpec> bad_cases = {
      {.group = 0, .column = 0, .payload = {1, 2, 3, 4}},                                    // garbage
      {.group = 0, .column = 0, .payload = SerializeBloomHeader(64)},                        // truncated bitset
      {.group = 0, .column = 0, .payload = SerializeBloomHeader(33)},                        // bad numBytes
      {.group = 0, .column = 0, .payload = {}, .override_offset = 0, .override_length = 64}, // offset < 4
      {.group = 0, .column = 0, .payload = {}, .override_offset = int64_t(raw->size()), .override_length = 64},
      {.group = 0, .column = 0, .payload = {}, .override_offset = 4, .override_length = 0},  // length == 0
      {.group = 0, .column = 0, .payload = {}, .override_offset = 4, .override_length = -5}, // negative length
      {.group = 0, .column = 0, .payload = {}, .override_offset = 4, .override_length = kMaxBloomBytes + 1},
  };
  for (const auto& spec : bad_cases) {
    const auto bytes = AttachBloomFilters(*raw, {spec});
    session.RegisterQuery("t_bad", ScanParquet(session, {InMemory(bytes, "bad.parquet")}));
    const auto r1 = session.Sql("SELECT count(*) FROM t_bad WHERE k = 1000").Collect({.profile = true});
    CHECK(Rows(r1) == expected);
    CHECK(ScanOp(*r1.profile()).bloom_filter_row_groups_pruned == 0);
    const auto r2 = session.Sql("SELECT count(*) FROM t_bad WHERE k = 1001").Collect({.profile = true});
    CHECK(Rows(r2) == std::vector<std::string>{"0"});
    CHECK(ScanOp(*r2.profile()).bloom_filter_row_groups_pruned == 0);
  }

  // Untrusted total_compressed_size = INT64_MAX across 2 row groups must not trigger signed overflow UB.
  {
    const auto p2 = (tmp.dir / "ovf2.parquet").string();
    WriteParquet(session.Sql("SELECT ((range * 2654435761) % 1000000000) * 2 AS k FROM range(0, 16384)"),
                 p2, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
    const auto raw2 = Load(p2);
    std::vector<int64_t> ks;
    for (int64_t r = 0; r < 8192; ++r) ks.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
    const auto bf = BuildInt64Bloom(ks, 8192);
    const auto ovf = AttachBloomFilters(*raw2, {
        {.group = 0, .column = 0, .payload = bf, .override_compressed_bytes = INT64_MAX},
        {.group = 1, .column = 0, .payload = bf, .override_compressed_bytes = INT64_MAX},
    });
    session.RegisterQuery("t_ovf", ScanParquet(session, {InMemory(ovf, "ovf.parquet")}));
    const auto r_ovf = session.Sql("SELECT count(*) FROM t_ovf WHERE k = 1000000001").Collect({.profile = true});
    CHECK(Rows(r_ovf) == std::vector<std::string>{"0"});
    CHECK(ScanOp(*r_ovf.profile()).bloom_filter_row_groups_pruned == 2);
  }
}

// 5. Host errors propagate, short reads fail IO, tight budget falls back, mid-read cancel succeeds cleanly.
void HostErrorsAndCancellation() {
  Directory tmp;
  auto rt = MakeTestRuntime({2, 1, 128 * MiB});
  Session session(rt, 64 * MiB);
  const auto path = (tmp.dir / "err.parquet").string();
  WriteParquet(session.Sql("SELECT ((range * 2654435761) % 1000000000) * 2 AS k FROM range(0, 8192)"),
               path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw = Load(path);
  std::vector<int64_t> ks;
  for (int64_t r = 0; r < 8192; ++r) ks.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
  const auto with_bloom = AttachBloomFilters(*raw, {{0, 0, BuildInt64Bloom(ks, 8192)}});
  // Footer ends at raw->size() - 8 - old_footer, so Bloom starts near the end before new footer.
  uint32_t flen = 0;
  for (int i = 0; i < 4; ++i)
    flen |= static_cast<uint32_t>(std::to_integer<uint8_t>((*with_bloom)[with_bloom->size() - 8 + i])) << (8 * i);
  const uint64_t bloom_region = with_bloom->size() - 8 - flen - 8256;

  // 5a. Host throws StoreError during Bloom read -> must reach caller unchanged.
  {
    auto log = std::make_shared<ReadLog>();
    std::atomic<bool> planned{false};
    auto f = std::make_shared<CountingFile>(with_bloom, log, [&](uint64_t off, size_t, const CancelToken&) -> std::optional<size_t> {
      if (planned.load() && off >= bloom_region) throw StoreError();
      return std::nullopt;
    });
    session.RegisterQuery("t_throw", ScanParquet(session, {{.file = f}}));
    planned.store(true);
    bool caught = false;
    try {
      (void)session.Sql("SELECT count(*) FROM t_throw WHERE k = 1000000001").Collect();
    } catch (const StoreError&) {
      caught = true;
    }
    CHECK(caught);
  }

  // 5b. Host returns short read during Bloom read -> ErrorCode::IO.
  {
    auto log = std::make_shared<ReadLog>();
    std::atomic<bool> planned{false};
    auto f = std::make_shared<CountingFile>(with_bloom, log, [&](uint64_t off, size_t len, const CancelToken&) -> std::optional<size_t> {
      if (planned.load() && off >= bloom_region) return len - 1;
      return std::nullopt;
    });
    session.RegisterQuery("t_short", ScanParquet(session, {{.file = f}}));
    planned.store(true);
    Fails(ErrorCode::IO, [&] { (void)session.Sql("SELECT count(*) FROM t_short WHERE k = 1000000001").Collect(); });
  }

  // 5c. Cancel in the middle of a Bloom filter read using ChosenOrder (no sleeps/latches).
  {
    const auto cancel_path = (tmp.dir / "cancel_bloom.parquet").string();
    Save(cancel_path, *with_bloom);
    auto [crt, order] = ChosenOrder::Make({2, 1, 128 * MiB});
    order->Seed(7);
    Session csession(crt, 64 * MiB);
    RegisterParquet(csession, "t_cancel", cancel_path);
    order->HoldIo();
    auto stream = csession.Sql("SELECT count(*) FROM t_cancel WHERE k = 1000000001").Stream();
    order->RunAll();  // Runs CPU steps until only the held Bloom StartStorageRead remains.
    detail::QueryAccess::CancelHandle(stream)();
    order->LetIoGo();
    order->RunAll();
    Fails(ErrorCode::Cancelled, [&] { while (stream.Next()) {} });
  }

  // 5d. Error ordering fence & tight-budget fallback + duplicate clauses on the same column.
  {
    const auto ferr_path = (tmp.dir / "err_fence.parquet").string();
    WriteParquet(session.Sql("SELECT ((range * 2654435761) % 1000000000) * 2 AS k, "
                             "CASE WHEN range = 10 THEN 'not_an_int' ELSE '1' END AS bad, "
                             "CASE WHEN range = 10 THEN NULL ELSE 1 END AS z FROM range(0, 8192)"),
                 ferr_path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
    const auto raw_ef = Load(ferr_path);
    std::vector<int64_t> ks_ef;
    for (int64_t r = 0; r < 8192; ++r) ks_ef.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
    const auto ef_bloom = AttachBloomFilters(*raw_ef, {{0, 0, BuildInt64Bloom(ks_ef, 8192)}});
    session.RegisterQuery("t_ef", ScanParquet(session, {InMemory(ef_bloom, "ef.parquet")}));
    // Non-Invalid error BEFORE absent-key equality: error fence must prevent Bloom pruning from hiding the error.
    Fails(ErrorCode::ResourceLimit, [&] {
      (void)session.Sql("SELECT count(*) FROM t_ef WHERE length(repeat('x', coalesce(z, 2000000000))) = 1 AND k = 1000000001").Collect();
    });
    // Absent-key equality BEFORE that predicate: Bloom pruning skips the group and no error occurs.
    const auto r_ef_short = session.Sql("SELECT count(*) FROM t_ef WHERE k = 1000000001 AND length(repeat('x', coalesce(z, 2000000000))) = 1")
                                .Collect({.profile = true});
    CHECK(Rows(r_ef_short) == std::vector<std::string>{"0"});
    CHECK(ScanOp(*r_ef_short.profile()).bloom_filter_row_groups_pruned == 1);
    // Cast error BEFORE absent-key equality: SelectRows drops row-value Invalid errors when another AND conjunct is false,
    // and the error fence still stops Bloom from pruning ahead of the throwing cast (0 vs 1 pruned when reversed).
    const auto r_cast_first = session.Sql("SELECT count(*) FROM t_ef WHERE CAST(bad AS BIGINT) = 1 AND k = 1000000001")
                                  .Collect({.profile = true});
    CHECK(Rows(r_cast_first) == std::vector<std::string>{"0"});
    CHECK(ScanOp(*r_cast_first.profile()).bloom_filter_row_groups_pruned == 0);
    const auto r_key_first = session.Sql("SELECT count(*) FROM t_ef WHERE k = 1000000001 AND CAST(bad AS BIGINT) = 1")
                                 .Collect({.profile = true});
    CHECK(Rows(r_key_first) == std::vector<std::string>{"0"});
    CHECK(ScanOp(*r_key_first.profile()).bloom_filter_row_groups_pruned == 1);
    // Cross-column OR with a failing arm must also preserve the error.
    Fails(ErrorCode::Invalid, [&] {
      (void)session.Sql("SELECT count(*) FROM t_ef WHERE k = 1000000001 OR CAST(bad AS BIGINT) = 1").Collect();
    });
    // Duplicate clauses on the same column must deduplicate and read the filter only once.
    auto dlog = std::make_shared<ReadLog>();
    session.RegisterQuery("t_dup", ScanParquet(session, {{.file = std::make_shared<CountingFile>(with_bloom, dlog)}}));
    dlog->Clear();
    const auto r_dup = session.Sql("SELECT count(*) FROM t_dup WHERE k = 1000000001 AND k IN (1000000001, 1000000003)").Collect({.profile = true});
    CHECK(Rows(r_dup) == std::vector<std::string>{"0"});
    CHECK(ScanOp(*r_dup.profile()).bloom_filter_row_groups_pruned == 1);
    CHECK(dlog->Count() == 1);
  }
}

// 6. Slow remote cost gate: isolated small chunk skips Bloom, coalesced multi-RG batch probes Bloom.
void SlowRemoteCostGate() {
  ReadAheadReset reset;
  HostReadAhead().long_wait.store(0);  // Treat every HostFile read as slow deterministically.
  HostReadAhead().cheap.store(1 << 20);  // rt_bytes = 256 KiB.

  Directory tmp;
  auto rt = MakeTestRuntime({2, 2, 256 * MiB});
  Session session(rt, 64 * MiB);

  // Isolated small 1-RG chunk (~32 KB < 256 KB rt_bytes): should skip Bloom on a slow store.
  const auto p1 = (tmp.dir / "small1.parquet").string();
  WriteParquet(session.Sql("SELECT ((range * 7919) % 20000) * 2 AS k FROM range(0, 4096)"),
               p1, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 4096, .page_rows = 4096});
  const auto raw1 = Load(p1);
  std::vector<int64_t> ks1;
  for (int64_t r = 0; r < 4096; ++r) ks1.push_back(((r * 7919) % 20000) * 2);
  const auto small_bloom = AttachBloomFilters(*raw1, {{0, 0, BuildInt64Bloom(ks1, 4096)}});
  auto log1 = std::make_shared<ReadLog>();
  session.RegisterQuery("t_small", ScanParquet(session, {{.file = std::make_shared<CountingFile>(small_bloom, log1)}}));
  const auto r1 = session.Sql("SELECT count(*) FROM t_small WHERE k = 1001").Collect({.profile = true});
  CHECK(Rows(r1) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r1.profile()).bloom_filter_row_groups_pruned == 0);

  // 8-RG file (~496 KB total data > 256 KB rt_bytes + 131 KB coalesced Bloom): should coalesce & prune!
  const auto p8 = (tmp.dir / "large8.parquet").string();
  WriteParquet(session.Sql("SELECT (((range % 4096) * 2654435761) % 1000000000) * 2 AS k FROM range(0, 131072)"),
               p8, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 16384, .page_rows = 4096});
  const auto raw8 = Load(p8);
  std::vector<BloomSpec> specs8;
  for (size_t g = 0; g < 8; ++g) {
    std::vector<int64_t> ks;
    for (int64_t r = int64_t(g) * 16384; r < int64_t(g + 1) * 16384; ++r)
      ks.push_back((((r % 4096) * 2654435761LL) % 1000000000LL) * 2);
    specs8.push_back({g, 0, BuildInt64Bloom(ks, 16384)});
  }
  const auto big_bloom = AttachBloomFilters(*raw8, specs8);
  auto log8 = std::make_shared<ReadLog>();
  session.RegisterQuery("t_big", ScanParquet(session, {{.file = std::make_shared<CountingFile>(big_bloom, log8)}}));
  log8->Clear();
  const auto r8 = session.Sql("SELECT count(*) FROM t_big WHERE k = 1000000001").Collect({.profile = true});
  CHECK(Rows(r8) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r8.profile()).bloom_filter_row_groups_pruned == 8);
  CHECK(log8->Count() == 1);  // All 8 contiguous Bloom filters fetched in ONE coalesced remote request!
}

// 7. ChosenOrder tests for LIMIT, Top-K, summaries (count/min/max), and split row groups.
void OrderedExecutionSummariesAndSplitGroups() {
  Directory tmp;
  auto rt = MakeTestRuntime({4, 2, 256 * MiB});
  Session setup(rt, 64 * MiB);

  // 4 row groups: RG0 & RG2 have only even keys; RG1 & RG3 contain target key k = 1000000001!
  const auto path = (tmp.dir / "mixed4.parquet").string();
  WriteParquet(setup.Sql(
      "SELECT range AS id, "
      "CASE WHEN (range >= 4096 AND range < 4101) OR (range >= 12288 AND range < 12293) THEN 1000000001 "
      "     ELSE ((range * 2654435761) % 1000000000) * 2 END AS k "
      "FROM range(0, 16384)"),
      path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 4096, .page_rows = 2048});
  const auto raw = Load(path);
  std::vector<BloomSpec> specs;
  for (size_t g = 0; g < 4; ++g) {
    std::vector<int64_t> ks;
    for (int64_t r = int64_t(g) * 4096; r < int64_t(g + 1) * 4096; ++r) {
      const bool hit = (g == 1 || g == 3) && (r % 4096) < 5;
      ks.push_back(hit ? 1000000001 : ((r * 2654435761LL) % 1000000000LL) * 2);
    }
    specs.push_back({g, 1, BuildInt64Bloom(ks, 4096)});
  }
  const auto mixed_bytes = AttachBloomFilters(*raw, specs);
  const auto mixed_path = (tmp.dir / "mixed4_bloom.parquet").string();
  Save(mixed_path, *mixed_bytes);

  const std::vector<std::pair<std::string, uint64_t>> queries = {
      {"SELECT id FROM t WHERE k = 1000000001 LIMIT 3", 3},
      {"SELECT id FROM t WHERE k = 1000000001 ORDER BY id DESC LIMIT 4", 4},
      {"SELECT count(*), min(id), max(id) FROM t WHERE k = 1000000001", 1},
      {"SELECT count(*) FROM t WHERE k = 1000000003", 1},
  };
  for (uint64_t seed = 0; seed < 8; ++seed) {
    auto [crt, order] = ChosenOrder::Make({4, 1, 256 * MiB}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session csession(crt, 128 * MiB);
    csession.RegisterQuery("t", ScanParquet(csession, {{.file = std::make_shared<Remote>(mixed_bytes)}}));
    for (const auto& [sql, expected_rows] : queries) {
      CHECK(order->RunForASlowCaller(csession, csession.Sql(sql), 64 * MiB) == expected_rows);
    }
  }
  // Verify exact aggregate values and actual Bloom pruning on mixed4 (RG0 & RG2 pruned, RG1 & RG3 scanned).
  setup.RegisterQuery("t_val", ScanParquet(setup, {{.file = std::make_shared<Remote>(mixed_bytes)}}));
  const auto r_agg = setup.Sql("SELECT count(*), min(id), max(id) FROM t_val WHERE k = 1000000001").Collect({.profile = true});
  CHECK(Rows(r_agg) == std::vector<std::string>{"10|4096|12292"});
  CHECK(ScanOp(*r_agg.profile()).bloom_filter_row_groups_pruned == 2);
  const auto r_top = setup.Sql("SELECT id FROM t_val WHERE k = 1000000001 ORDER BY id DESC LIMIT 4").Collect({.profile = true});
  CHECK(Rows(r_top) == (std::vector<std::string>{"12292", "12291", "12290", "12289"}));
  CHECK(ScanOp(*r_top.profile()).bloom_filter_row_groups_pruned >= 1);

  // Exact results & exact pruning count on split row groups (1 group of 262,144 rows > range_rows=65,536, split across 4 contexts).
  const auto split_path = (tmp.dir / "split1.parquet").string();
  WriteParquet(setup.Sql("SELECT range AS id, (((range % 4096) * 2654435761) % 1000000000) * 2 AS k FROM range(0, 262144)"),
               split_path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 262144, .page_rows = 4096});
  const auto raw_split = Load(split_path);
  std::vector<int64_t> ks_split;
  ks_split.reserve(4096);
  for (int64_t r = 0; r < 4096; ++r) ks_split.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
  const auto split_bloom = AttachBloomFilters(*raw_split, {{0, 1, BuildInt64Bloom(ks_split, 16384)}});
  for (uint64_t seed = 0; seed < 6; ++seed) {
    auto [crt, order] = ChosenOrder::Make({4, 1, 256 * MiB}, ChosenOrder::Calls::AreSteps);
    order->Seed(seed);
    Session csession(crt, 128 * MiB);
    csession.RegisterQuery("ts", ScanParquet(csession, {{.file = std::make_shared<Remote>(split_bloom)}}));
    auto running = detail::QueryAccess::StartCollect(csession.Sql("SELECT count(*) FROM ts WHERE k = 1000000001"), {.profile = true});
    order->RunAll();
    const auto res = running.Finish();
    CHECK(Rows(res) == std::vector<std::string>{"0"});
    const auto op = ScanOp(*res.profile());
    // Must be counted EXACTLY ONCE even when 4 contexts share 4 split ranges of the 1 row group!
    CHECK(op.row_groups_total == 1 && op.row_groups_pruned == 1 && op.bloom_filter_row_groups_pruned == 1);
  }

  // A 2 MiB bitset + Thrift header (> 2 MiB kMaxBatch) must NOT be split by PlanRequests.
  const auto big_path = (tmp.dir / "big_bloom.parquet").string();
  WriteParquet(setup.Sql("SELECT (((range % 4096) * 2654435761) % 1000000000) * 2 AS k FROM range(0, 1200000)"),
               big_path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 1200000, .page_rows = 8192});
  const auto raw_big = Load(big_path);
  const auto big_bloom = AttachBloomFilters(*raw_big, {{0, 0, BuildInt64Bloom(ks_split, 2 << 20)}});
  setup.RegisterQuery("t_2m", ScanParquet(setup, {InMemory(big_bloom, "big_bloom.parquet")}));
  const auto r_2m = setup.Sql("SELECT count(*) FROM t_2m WHERE k = 1000000001").Collect({.profile = true});
  CHECK(Rows(r_2m) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r_2m.profile()).bloom_filter_row_groups_pruned == 1);

  // Adaptive cutoff: when a value is present in every row group (24 groups, 4 threads),
  // Bloom stops reading after the first 8 fruitless groups instead of reading all 24 filters.
  const auto hitall_path = (tmp.dir / "hitall24.parquet").string();
  WriteParquet(setup.Sql(
      "SELECT CASE WHEN (range % 8192) = 0 THEN 0 "
      "            ELSE ((((range % 4096) + 1) * 2654435761) % 1000000000) * 2 END AS k "
      "FROM range(0, 196608)"),
      hitall_path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw_hitall = Load(hitall_path);
  std::vector<int64_t> ks_ha = {0};
  for (int64_t r = 1; r <= 4096; ++r) ks_ha.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
  const auto ha_filter = BuildInt64Bloom(ks_ha, 8192);
  std::vector<BloomSpec> ha_specs;
  for (size_t g = 0; g < 24; ++g) ha_specs.push_back({g, 0, ha_filter});
  const auto hitall_bloom = AttachBloomFilters(*raw_hitall, ha_specs);
  uint32_t ha_flen = 0;
  for (int i = 0; i < 4; ++i)
    ha_flen |= static_cast<uint32_t>(std::to_integer<uint8_t>((*hitall_bloom)[hitall_bloom->size() - 8 + i])) << (8 * i);
  const uint64_t ha_bloom_start = hitall_bloom->size() - 8 - ha_flen - 24 * ha_filter.size();
  auto halog = std::make_shared<ReadLog>();
  setup.RegisterQuery("t_ha", ScanParquet(setup, {{.file = std::make_shared<CountingFile>(hitall_bloom, halog)}}));
  halog->Clear();
  const auto r_ha = setup.Sql("SELECT count(*) FROM t_ha WHERE k = 0").Collect({.profile = true});
  CHECK(Rows(r_ha) == std::vector<std::string>{"24"});
  CHECK(ScanOp(*r_ha.profile()).bloom_filter_row_groups_pruned == 0);
  uint64_t bloom_region_bytes = 0;
  {
    std::lock_guard lock(halog->mutex);
    for (const auto& [off, len] : halog->reads)
      if (off >= ha_bloom_start) bloom_region_bytes += len;
  }
  // Only the first 8 filters (~66 KiB) should have been read, far less than all 24 (~197 KiB).
  CHECK(bloom_region_bytes > 0 && bloom_region_bytes <= 9 * ha_filter.size());
}

// 8. Cache reuse on retained footer and invalidation on file replacement.
void CacheReuseAndFileReplacement() {
  Directory tmp;
  auto rt = MakeTestRuntime({2, 1, 128 * MiB});
  Session session(rt, 64 * MiB);

  const auto path = (tmp.dir / "cache.parquet").string();
  WriteParquet(session.Sql("SELECT ((range * 2654435761) % 1000000000) * 2 AS k FROM range(0, 8192)"),
               path, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw = Load(path);
  std::vector<int64_t> ks;
  for (int64_t r = 0; r < 8192; ++r) ks.push_back(((r * 2654435761LL) % 1000000000LL) * 2);
  const auto with_bloom = AttachBloomFilters(*raw, {{0, 0, BuildInt64Bloom(ks, 8192)}});

  // Repeated queries on the same registered ScanParquet reuse cached Bloom bitsets with 0 I/O!
  auto log = std::make_shared<ReadLog>();
  session.RegisterQuery("t_cached", ScanParquet(session, {{.file = std::make_shared<CountingFile>(with_bloom, log)}}));
  log->Clear();
  const auto r1 = session.Sql("SELECT count(*) FROM t_cached WHERE k = 1000000001").Collect({.profile = true});
  CHECK(Rows(r1) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r1.profile()).bloom_filter_row_groups_pruned == 1);
  CHECK(log->Count() == 1);

  log->Clear();
  const auto r2 = session.Sql("SELECT count(*) FROM t_cached WHERE k = 1000000003").Collect({.profile = true});
  CHECK(Rows(r2) == std::vector<std::string>{"0"});
  CHECK(ScanOp(*r2.profile()).bloom_filter_row_groups_pruned == 1);
  CHECK(log->Count() == 0);  // 0 reads on second query!

  // Local file replacement invalidates kept footers/caches on re-read.
  const auto local_path = (tmp.dir / "local_bloom.parquet").string();
  Save(local_path, *with_bloom);
  RegisterParquet(session, "t_local", local_path);
  CHECK(Rows(session.Sql("SELECT count(*) FROM t_local WHERE k = 1000000001").Collect()) == std::vector<std::string>{"0"});

  // Replace the file with one containing k = 1000000001 (with matching Bloom filter).
  const auto p_new = (tmp.dir / "local_new.parquet").string();
  WriteParquet(session.Sql("SELECT CASE WHEN range = 0 THEN 1000000001 ELSE ((range * 2654435761) % 1000000000) * 2 END AS k FROM range(0, 8192)"),
               p_new, {.compression = ParquetCompression::Uncompressed, .row_group_rows = 8192, .page_rows = 4096});
  const auto raw_new = Load(p_new);
  ks[0] = 1000000001;
  const auto with_bloom_new = AttachBloomFilters(*raw_new, {{0, 0, BuildInt64Bloom(ks, 8192)}});
  Save(local_path, *with_bloom_new);
  // RegisterParquet re-checks file version on each statement -> sees new row k = 1000000001!
  CHECK(Rows(session.Sql("SELECT count(*) FROM t_local WHERE k = 1000000001").Collect()) == std::vector<std::string>{"1"});
}
}  // namespace

int main() {
  // Keep in-memory host files off the slow-remote path regardless of CPU load;
  // SlowRemoteCostGate overrides long_wait temporarily via ReadAheadReset.
  HostReadAhead().long_wait.store(std::numeric_limits<int64_t>::max());
  RUN(ParseAndProbeContract());
  RUN(RandomAccessReadsAndOptionB());
  RUN(OmittedBloomLength());
  RUN(DamagedAndInvalidFilters());
  RUN(HostErrorsAndCancellation());
  RUN(SlowRemoteCostGate());
  RUN(OrderedExecutionSummariesAndSplitGroups());
  RUN(CacheReuseAndFileReplacement());
  return 0;
}
