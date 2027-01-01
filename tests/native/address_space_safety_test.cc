// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>
#ifndef _WIN32
#include <fcntl.h>
#include <unistd.h>
#endif

#include "batch.h"
#include "check.h"
#include "memory.h"
#include "quixote/arrow.h"
#include "quixote/error.h"
#include "quixote/file.h"
#include "quixote/interchange.h"
#include "quixote/parquet.h"
#include "quixote/query.h"
#include "quixote/sql.h"
#include "run_test.h"
#include "runtime.h"
#include "runtime_factory.h"
#include "show_row.h"
#include "test_platform.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;
using namespace quixote::detail;
namespace format = quixote::detail::parquet_format;
namespace thrift = quixote_thrift::thrift;

namespace {
struct Directory {
  std::filesystem::path dir = MakeTestDirectory("quixote-addr-safety");
  ~Directory() {
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
  }
};

struct MemoryOutput final : OutputFile {
  std::vector<std::byte> bytes;
  void Write(std::span<const std::byte> data, const CancelToken&) override {
    bytes.insert(bytes.end(), data.begin(), data.end());
  }
  void Finish(const CancelToken&) override {}
  void Abandon() noexcept override {}
};

template <class Fn>
void Fails(ErrorCode code, Fn&& fn) {
  try {
    fn();
  } catch (const EngineError& error) {
    CHECK(error.code() == code);
    return;
  }
  throw std::runtime_error("expected EngineError");
}

std::vector<std::string> RowsOf(const Table& table) {
  std::vector<std::string> out;
  for (const auto& batch : table.batches())
    for (uint64_t r = 0; r < batch.num_rows(); ++r) out.push_back(ShowRow(batch, r));
  return out;
}

format::FileMetaData ReadFooter(std::span<const std::byte> bytes) {
  CHECK(bytes.size() >= 12);
  uint32_t flen = 0;
  for (int i = 0; i < 4; ++i)
    flen |= static_cast<uint32_t>(std::to_integer<uint8_t>(bytes[bytes.size() - 8 + i])) << (8 * i);
  auto buf = std::make_shared<thrift::transport::TMemoryBuffer>(
      reinterpret_cast<uint8_t*>(const_cast<std::byte*>(bytes.data() + bytes.size() - 8 - flen)), flen,
      thrift::transport::TMemoryBuffer::OBSERVE);
  thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
  format::FileMetaData meta;
  meta.read(&proto);
  return meta;
}

std::vector<std::byte> WriteFooter(const format::FileMetaData& meta) {
  auto buf = std::make_shared<thrift::transport::TMemoryBuffer>();
  thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> proto(buf);
  meta.write(&proto);
  uint8_t* ptr = nullptr;
  uint32_t len = 0;
  buf->getBuffer(&ptr, &len);
  std::vector<std::byte> out(len + 8);
  std::memcpy(out.data(), ptr, len);
  for (int i = 0; i < 4; ++i) out[len + i] = static_cast<std::byte>((len >> (8 * i)) & 0xffu);
  std::memcpy(out.data() + len + 4, "PAR1", 4);
  return out;
}

struct SparseSegment {
  uint64_t offset;
  std::vector<std::byte> data;
};

class SparseRandomAccessFile final : public RandomAccessFile {
 public:
  SparseRandomAccessFile(uint64_t total_size, std::vector<SparseSegment> segments)
      : size_(total_size), segments_(std::move(segments)) {}
  uint64_t size() const override { return size_; }
  std::string name() const override { return "sparse-over-4gib.parquet"; }
  std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken&) override {
    CHECK(offset <= size_ && to.size() <= size_ - offset);
    {
      std::lock_guard lock(mu_);
      reads_.push_back({offset, to.size()});
    }
    std::fill(to.begin(), to.end(), std::byte{0});
    const uint64_t end = offset + to.size();
    for (const auto& seg : segments_) {
      const uint64_t seg_end = seg.offset + seg.data.size();
      const uint64_t lo = std::max(offset, seg.offset);
      const uint64_t hi = std::min(end, seg_end);
      if (lo < hi) {
        std::memcpy(to.data() + (lo - offset), seg.data.data() + (lo - seg.offset), static_cast<size_t>(hi - lo));
      }
    }
    return to.size();
  }
  std::vector<std::pair<uint64_t, size_t>> Reads() const {
    std::lock_guard lock(mu_);
    return reads_;
  }

 private:
  uint64_t size_;
  std::vector<SparseSegment> segments_;
  mutable std::mutex mu_;
  std::vector<std::pair<uint64_t, size_t>> reads_;
};

// 1. CheckedSize rejects overflows and >SIZE_MAX extents with ResourceLimit without wrapping.
void CheckedSizeContract() {
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  CHECK(CheckedSize(0, UINT64_MAX) == 0);
  CHECK(CheckedSize(UINT64_MAX, 0) == 0);
  CHECK(CheckedSize(uint64_t{kMax}) == kMax);
  CHECK(CheckedSize(uint64_t{kMax}, 1) == kMax);
  CHECK(CheckedSize(uint64_t{kMax} / 8, 8) == (kMax / 8) * 8);

  Fails(ErrorCode::ResourceLimit, [&] { (void)CheckedSize(uint64_t{kMax} / 8 + 1, 8); });
  Fails(ErrorCode::ResourceLimit, [&] { (void)CheckedSize(uint64_t{kMax} / 4 + 1, 4); });
  Fails(ErrorCode::ResourceLimit, [&] { (void)CheckedSize(UINT64_MAX, 2); });
  if constexpr (sizeof(size_t) < sizeof(uint64_t)) {
    Fails(ErrorCode::ResourceLimit, [&] { (void)CheckedSize(uint64_t{kMax} + 1); });
    Fails(ErrorCode::ResourceLimit, [&] { (void)CheckedSize(uint64_t{kMax} + 1, 1); });
  }
}

// 2. Oversized Arrow arrays and invalid batch columns fail cleanly without releasing caller ownership.
void ArrowAndBatchBoundsPreserveOwnership() {
  auto noop_schema_release = [](ArrowSchema* s) { s->release = nullptr; };
  struct OwnerFlag {
    int released = 0;
  };
  auto track_array_release = [](ArrowArray* a) {
    if (a->private_data) ++static_cast<OwnerFlag*>(a->private_data)->released;
    a->release = nullptr;
  };

  // 2a. Fixed-size binary whose end * fixed_size overflows size_t (triggers on 64-bit too because
  // nanoarrow leaves element_size_bits[1] == 0 for fixed-size binary). Caller retains ownership.
  {
    OwnerFlag flag;
    uint8_t dummy_buf = 0;
    const void* child_bufs[2] = {nullptr, &dummy_buf};
    const void* root_bufs[1] = {nullptr};
    const int64_t oversized_len = static_cast<int64_t>(std::min<uint64_t>(
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max()),
        uint64_t{std::numeric_limits<size_t>::max()} / 1024 + 1));

    ArrowSchema child_schema{};
    child_schema.format = "w:1024";
    child_schema.name = "bin";
    child_schema.flags = ARROW_FLAG_NULLABLE;
    child_schema.release = noop_schema_release;
    ArrowSchema* schema_children[1] = {&child_schema};

    ArrowSchema root_schema{};
    root_schema.format = "+s";
    root_schema.n_children = 1;
    root_schema.children = schema_children;
    root_schema.release = noop_schema_release;

    ArrowArray child_array{};
    child_array.length = oversized_len;
    child_array.null_count = 0;
    child_array.n_buffers = 2;
    child_array.buffers = child_bufs;
    child_array.private_data = &flag;
    child_array.release = track_array_release;
    ArrowArray* array_children[1] = {&child_array};

    ArrowArray root_array{};
    root_array.length = oversized_len;
    root_array.null_count = 0;
    root_array.n_buffers = 1;
    root_array.buffers = root_bufs;
    root_array.n_children = 1;
    root_array.children = array_children;
    root_array.private_data = &flag;
    root_array.release = track_array_release;

    const ErrorCode expected_code = sizeof(size_t) < 8 ? ErrorCode::ResourceLimit : ErrorCode::Invalid;
    Fails(expected_code, [&] { (void)ImportArray(&root_schema, &root_array); });
    CHECK(flag.released == 0 && root_array.release != nullptr && child_array.release != nullptr);
    root_array.release(&root_array);
    child_array.release(&child_array);
  }

  // 2a-bis. On 32-bit, a 5 GiB fixed-size binary array (valid 64-bit bit extent, > 4 GiB address space)
  // must be rejected in Source with ResourceLimit before dereferencing any buffer.
  if constexpr (sizeof(size_t) < 8) {
    OwnerFlag flag;
    uint8_t dummy_buf = 0;
    const void* child_bufs[2] = {nullptr, &dummy_buf};
    const void* root_bufs[1] = {nullptr};
    ArrowSchema child_schema{};
    child_schema.format = "w:1024";
    child_schema.name = "bin5g";
    child_schema.release = noop_schema_release;
    ArrowSchema* schema_children[1] = {&child_schema};
    ArrowSchema root_schema{};
    root_schema.format = "+s";
    root_schema.n_children = 1;
    root_schema.children = schema_children;
    root_schema.release = noop_schema_release;
    ArrowArray child_array{};
    child_array.length = 5'000'000;  // 5 GiB > 32-bit SIZE_MAX
    child_array.n_buffers = 2;
    child_array.buffers = child_bufs;
    child_array.private_data = &flag;
    child_array.release = track_array_release;
    ArrowArray* array_children[1] = {&child_array};
    ArrowArray root_array{};
    root_array.length = 5'000'000;
    root_array.n_buffers = 1;
    root_array.buffers = root_bufs;
    root_array.n_children = 1;
    root_array.children = array_children;
    root_array.private_data = &flag;
    root_array.release = track_array_release;
    Fails(ErrorCode::ResourceLimit, [&] { (void)ImportArray(&root_schema, &root_array); });
    CHECK(flag.released == 0 && root_array.release != nullptr && child_array.release != nullptr);
    root_array.release(&root_array);
    child_array.release(&child_array);
  }

  // 2b. Dictionary column wrapping oversized fixed-size binary values must also fail before reading
  // buffers and leave caller ownership intact.
  {
    OwnerFlag flag;
    int32_t idx_buf[1] = {0};
    uint8_t dummy_val = 0;
    const void* idx_bufs[2] = {nullptr, idx_buf};
    const void* val_bufs[2] = {nullptr, &dummy_val};
    const void* root_bufs[1] = {nullptr};
    const int64_t oversized_dict = static_cast<int64_t>(std::min<uint64_t>(
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max()),
        uint64_t{std::numeric_limits<size_t>::max()} / 1024 + 1));

    ArrowSchema dict_schema{};
    dict_schema.format = "w:1024";
    dict_schema.release = noop_schema_release;

    ArrowSchema child_schema{};
    child_schema.format = "i";
    child_schema.name = "d";
    child_schema.flags = ARROW_FLAG_NULLABLE;
    child_schema.dictionary = &dict_schema;
    child_schema.release = noop_schema_release;
    ArrowSchema* schema_children[1] = {&child_schema};

    ArrowSchema root_schema{};
    root_schema.format = "+s";
    root_schema.n_children = 1;
    root_schema.children = schema_children;
    root_schema.release = noop_schema_release;

    ArrowArray dict_array{};
    dict_array.length = oversized_dict;
    dict_array.null_count = 0;
    dict_array.n_buffers = 2;
    dict_array.buffers = val_bufs;
    dict_array.private_data = &flag;
    dict_array.release = track_array_release;

    ArrowArray child_array{};
    child_array.length = 1;
    child_array.null_count = 0;
    child_array.n_buffers = 2;
    child_array.buffers = idx_bufs;
    child_array.dictionary = &dict_array;
    child_array.private_data = &flag;
    child_array.release = track_array_release;
    ArrowArray* array_children[1] = {&child_array};

    ArrowArray root_array{};
    root_array.length = 1;
    root_array.null_count = 0;
    root_array.n_buffers = 1;
    root_array.buffers = root_bufs;
    root_array.n_children = 1;
    root_array.children = array_children;
    root_array.private_data = &flag;
    root_array.release = track_array_release;

    const ErrorCode expected_code = sizeof(size_t) < 8 ? ErrorCode::ResourceLimit : ErrorCode::Invalid;
    Fails(expected_code, [&] { (void)ImportArray(&root_schema, &root_array); });
    CHECK(flag.released == 0 && root_array.release != nullptr && child_array.release != nullptr &&
          dict_array.release != nullptr);
    root_array.release(&root_array);
    child_array.release(&child_array);
    dict_array.release(&dict_array);
  }

  // 2c. Sliced LargeUtf8 array with negative end offset fails cleanly with Invalid and preserves ownership.
  {
    OwnerFlag flag;
    int64_t offs[3] = {0, 2, -5};
    const char data[4] = {'a', 'b', 'c', 'd'};
    const void* child_bufs[3] = {nullptr, offs, data};
    const void* root_bufs[1] = {nullptr};

    ArrowSchema child_schema{};
    child_schema.format = "U";
    child_schema.name = "s";
    child_schema.release = noop_schema_release;
    ArrowSchema* schema_children[1] = {&child_schema};

    ArrowSchema root_schema{};
    root_schema.format = "+s";
    root_schema.n_children = 1;
    root_schema.children = schema_children;
    root_schema.release = noop_schema_release;

    ArrowArray child_array{};
    child_array.length = 2;
    child_array.offset = 0;
    child_array.null_count = 0;
    child_array.n_buffers = 3;
    child_array.buffers = child_bufs;
    child_array.private_data = &flag;
    child_array.release = track_array_release;
    ArrowArray* array_children[1] = {&child_array};

    ArrowArray root_array{};
    root_array.length = 1;
    root_array.offset = 0;
    root_array.null_count = 0;
    root_array.n_buffers = 1;
    root_array.buffers = root_bufs;
    root_array.n_children = 1;
    root_array.children = array_children;
    root_array.private_data = &flag;
    root_array.release = track_array_release;

    Fails(ErrorCode::Invalid, [&] { (void)ImportArray(&root_schema, &root_array); });
    CHECK(flag.released == 0 && root_array.release != nullptr);
    root_array.release(&root_array);
    child_array.release(&child_array);
  }

  // 2d. MakeProjectedBatch (check_offsets = false) rejects negative StringOffset with Invalid instead
  // of narrowing to a huge size_t, and MakeBatch rejects overflowing offset + rows with ResourceLimit.
  {
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
    auto offs = MutableBuffer::Allocate(budget, 2 * sizeof(int64_t));
    int64_t raw[2] = {0, -1};
    std::memcpy(offs.data(), raw, sizeof(raw));
    Column col;
    col.offsets = std::move(offs).Freeze();
    col.offset_width = 8;
    const Schema schema{{{"s", Type::LargeUtf8(), false, {}}}, {}};
    const uint8_t checked[1] = {1};
    Fails(ErrorCode::Invalid, [&] {
      (void)MakeProjectedBatch(budget, schema, 1, std::span(&col, 1), std::span(checked, 1), false);
    });
    Column huge;
    huge.offset = std::numeric_limits<size_t>::max();
    huge.offset_width = 8;
    Fails(ErrorCode::ResourceLimit, [&] { (void)MakeBatch(budget, schema, 1, std::span(&huge, 1)); });
  }
}

// 3. Sparse >4 GiB RandomAccessFile Parquet scan (data above 4 GiB, outside final 64 KiB footer probe)
//    and sparse >4 GiB column-gap local file scan exercising TryReadPair.
void SparseOver4GiBParquetRead() {
  auto rt = MakeTestRuntime({2, 1, 128 << 20});
  Session session(rt, 64 << 20);

  auto out = std::make_shared<MemoryOutput>();
  (void)WriteParquet(
      session.Sql("SELECT range AS id, 'row-' || CAST(range AS VARCHAR) AS label FROM range(0, 8)"), out,
      {.compression = ParquetCompression::Uncompressed, .row_group_rows = 4, .page_rows = 4});

  const auto orig_meta = ReadFooter(out->bytes);
  uint32_t orig_flen = 0;
  for (int i = 0; i < 4; ++i)
    orig_flen |= static_cast<uint32_t>(std::to_integer<uint8_t>(out->bytes[out->bytes.size() - 8 + i])) << (8 * i);
  const size_t body_len = out->bytes.size() - 8 - orig_flen - 4;

  // 3a. Relocate body to 4 GiB + 2 MiB and footer 2 MiB past the body (outside the 64 KiB footer probe).
  constexpr uint64_t kShift = (uint64_t{4} << 30) + (2ULL << 20);
  auto shifted = orig_meta;
  for (auto& rg : shifted.row_groups) {
    if (rg.__isset.file_offset) rg.file_offset += static_cast<int64_t>(kShift);
    for (auto& col : rg.columns) {
      col.file_offset += static_cast<int64_t>(kShift);
      if (col.meta_data.__isset.dictionary_page_offset)
        col.meta_data.dictionary_page_offset += static_cast<int64_t>(kShift);
      col.meta_data.data_page_offset += static_cast<int64_t>(kShift);
      if (col.meta_data.__isset.index_page_offset) col.meta_data.index_page_offset += static_cast<int64_t>(kShift);
      if (col.meta_data.__isset.bloom_filter_offset) col.meta_data.bloom_filter_offset += static_cast<int64_t>(kShift);
      if (col.__isset.offset_index_offset) col.offset_index_offset += static_cast<int64_t>(kShift);
      if (col.__isset.column_index_offset) col.column_index_offset += static_cast<int64_t>(kShift);
    }
  }
  const auto footer_bytes = WriteFooter(shifted);
  const uint64_t body_offset = 4 + kShift;
  const uint64_t footer_offset = body_offset + body_len + (2ULL << 20);
  const uint64_t total_size = footer_offset + footer_bytes.size();

  std::vector<SparseSegment> segs;
  segs.push_back({0, {std::byte{'P'}, std::byte{'A'}, std::byte{'R'}, std::byte{'1'}}});
  segs.push_back({body_offset, std::vector<std::byte>(out->bytes.begin() + 4, out->bytes.begin() + 4 + body_len)});
  segs.push_back({footer_offset, footer_bytes});
  auto sparse = std::make_shared<SparseRandomAccessFile>(total_size, std::move(segs));

  session.RegisterQuery("t_4gib", ScanParquet(session, {{.file = sparse}}));
  const auto res = session.Sql("SELECT count(*), sum(id), sum(length(label)) FROM t_4gib").Collect();
  CHECK(RowsOf(res) == std::vector<std::string>{"8 | 28 | 40"});

  bool read_data_above_4gib = false;
  for (const auto& [off, len] : sparse->Reads()) {
    if (off >= body_offset && off + len <= body_offset + body_len) read_data_above_4gib = true;
  }
  CHECK(read_data_above_4gib);

  // 3b. Sparse local file with a 4 GiB + 16 byte gap between column 0 and column 1 (exercises TryReadPair).
#ifndef _WIN32
  Directory tmp;
  auto out1 = std::make_shared<MemoryOutput>();
  (void)WriteParquet(
      session.Sql("SELECT range AS id, 'lbl-' || CAST(range AS VARCHAR) AS label FROM range(0, 64)"), out1,
      {.compression = ParquetCompression::Uncompressed, .row_group_rows = 64, .page_rows = 64});
  auto gap_meta = ReadFooter(out1->bytes);
  CHECK(gap_meta.row_groups.size() == 1 && gap_meta.row_groups[0].columns.size() == 2);
  auto& c0 = gap_meta.row_groups[0].columns[0];
  auto& c1 = gap_meta.row_groups[0].columns[1];
  const int64_t c0_start = c0.meta_data.__isset.dictionary_page_offset ? c0.meta_data.dictionary_page_offset
                                                                       : c0.meta_data.data_page_offset;
  const int64_t c1_start = c1.meta_data.__isset.dictionary_page_offset ? c1.meta_data.dictionary_page_offset
                                                                       : c1.meta_data.data_page_offset;
  const int64_t c0_len = c0.meta_data.total_compressed_size;
  const int64_t c1_len = c1.meta_data.total_compressed_size;
  // Place column 1 exactly 4 GiB + 16 bytes after the end of column 0 (wraps to 16 B if narrowed to 32-bit).
  constexpr uint64_t kGap = (uint64_t{4} << 30) + 16;
  const int64_t new_c0 = 4;
  const int64_t new_c1 = static_cast<int64_t>(uint64_t(new_c0 + c0_len) + kGap);
  const int64_t c0_delta = new_c0 - c0_start;
  const int64_t c1_delta = new_c1 - c1_start;
  auto shift_col = [](format::ColumnChunk& col, int64_t delta) {
    col.file_offset += delta;
    if (col.meta_data.__isset.dictionary_page_offset) col.meta_data.dictionary_page_offset += delta;
    col.meta_data.data_page_offset += delta;
    col.__isset.offset_index_offset = false;
    col.__isset.offset_index_length = false;
    col.__isset.column_index_offset = false;
    col.__isset.column_index_length = false;
  };
  shift_col(c0, c0_delta);
  shift_col(c1, c1_delta);
  if (gap_meta.row_groups[0].__isset.file_offset) gap_meta.row_groups[0].file_offset = new_c0;
  const auto gap_footer = WriteFooter(gap_meta);

  const auto gap_path = (tmp.dir / "gap_4gib.parquet").string();
  const int fd = ::open(gap_path.c_str(), O_CREAT | O_TRUNC | O_RDWR, 0600);
  CHECK(fd >= 0);
  auto write_at = [&](uint64_t off, const void* p, size_t n) {
    const auto written = ::pwrite(fd, p, n, static_cast<off_t>(off));
    CHECK(written == static_cast<ssize_t>(n));
  };
  write_at(0, "PAR1", 4);
  write_at(static_cast<uint64_t>(new_c0), out1->bytes.data() + c0_start, static_cast<size_t>(c0_len));
  write_at(static_cast<uint64_t>(new_c1), out1->bytes.data() + c1_start, static_cast<size_t>(c1_len));
  write_at(static_cast<uint64_t>(new_c1 + c1_len), gap_footer.data(), gap_footer.size());
  ::close(fd);

  session.RegisterQuery("t_gap", ScanParquet(session, gap_path));
  const auto gap_res = session.Sql("SELECT count(*), sum(id), sum(length(label)) FROM t_gap").Collect();
  CHECK(RowsOf(gap_res) == std::vector<std::string>{"64 | 2016 | 374"});
#endif
}

// 4. SQL ORDER BY/GROUP BY/DISTINCT ON ordinals > 2^32 and sort OFFSET >= 2^32 stay 64-bit.
void LargeSqlSortOffsetAndOrdinalPositions() {
  auto rt = MakeTestRuntime({2, 1, 128 << 20});
  Session session(rt, 64 << 20);
  session.RegisterQuery("t", session.Sql("SELECT range AS x FROM range(0, 16)"));

  // Both TopKState (small LIMIT) and SortState (large LIMIT) must return 0 rows for OFFSET = 2^32.
  CHECK(session.Sql("SELECT x FROM t ORDER BY x LIMIT 1 OFFSET 4294967296").Collect().num_rows() == 0);
  CHECK(session.Sql("SELECT x FROM t ORDER BY x LIMIT 100000 OFFSET 4294967296").Collect().num_rows() == 0);

  // Ordinal 4294967297 (2^32 + 1) must be rejected as out of range in every clause, never wrapping to 1.
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT x FROM t ORDER BY 4294967297").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT x FROM t GROUP BY 4294967297").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT DISTINCT ON (4294967297) x FROM t ORDER BY x").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT x FROM t UNION ALL SELECT x FROM t ORDER BY 4294967297").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT * FROM (SELECT x FROM t) s ORDER BY 4294967297").Collect(); });
}
}  // namespace

int main() {
  RUN(CheckedSizeContract());
  RUN(ArrowAndBatchBoundsPreserveOwnership());
  RUN(SparseOver4GiBParquetRead());
  RUN(LargeSqlSortOffsetAndOrdinalPositions());
  return 0;
}
