// SPDX-License-Identifier: MIT
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "batch.h"
#include "check.h"
#include "memory.h"
#include "parquet/file.h"
#include "parquet/page.h"
#include "pipeline.h"
#include "query.h"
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
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"

using namespace quixote;
using namespace quixote::detail;
namespace format = quixote::detail::parquet_format;
namespace thrift = quixote_thrift::thrift;

namespace {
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

  // 2a. Fixed-size binary whose end * fixed_size overflows size_t (nanoarrow sets element_size_bits[1]
  // = 8192 for w:1024, so 64-bit hits the signed bit-extent check with Invalid and 32-bit hits CheckedSize
  // with ResourceLimit). Caller retains ownership on failure.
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

  // 2c-bis. Ownership is preserved when normalization succeeds on one column (half-float -> float)
  // and a later column fails in ImportArray.
  {
    OwnerFlag flag;
    uint16_t half_vals[2] = {0x3c00u, 0x4000u};  // 1.0, 2.0 in IEEE 754 binary16
    int64_t bad_offs[3] = {0, 2, -5};
    const char data[4] = {'a', 'b', 'c', 'd'};
    const void* half_bufs[2] = {nullptr, half_vals};
    const void* bad_bufs[3] = {nullptr, bad_offs, data};
    const void* root_bufs[1] = {nullptr};

    ArrowSchema c0_schema{};
    c0_schema.format = "e";
    c0_schema.name = "h";
    c0_schema.release = noop_schema_release;
    ArrowSchema c1_schema{};
    c1_schema.format = "U";
    c1_schema.name = "s";
    c1_schema.release = noop_schema_release;
    ArrowSchema* schema_children[2] = {&c0_schema, &c1_schema};

    ArrowSchema root_schema{};
    root_schema.format = "+s";
    root_schema.n_children = 2;
    root_schema.children = schema_children;
    root_schema.release = noop_schema_release;

    ArrowArray c0_array{};
    c0_array.length = 2;
    c0_array.n_buffers = 2;
    c0_array.buffers = half_bufs;
    c0_array.private_data = &flag;
    c0_array.release = track_array_release;

    ArrowArray c1_array{};
    c1_array.length = 2;
    c1_array.n_buffers = 3;
    c1_array.buffers = bad_bufs;
    c1_array.private_data = &flag;
    c1_array.release = track_array_release;
    ArrowArray* array_children[2] = {&c0_array, &c1_array};

    ArrowArray root_array{};
    root_array.length = 2;
    root_array.n_buffers = 1;
    root_array.buffers = root_bufs;
    root_array.n_children = 2;
    root_array.children = array_children;
    root_array.private_data = &flag;
    root_array.release = track_array_release;

    Fails(ErrorCode::Invalid, [&] { (void)ImportArray(&root_schema, &root_array); });
    CHECK(flag.released == 0 && root_array.release != nullptr && c0_array.release != nullptr &&
          c1_array.release != nullptr);
    root_array.release(&root_array);
    c0_array.release(&c0_array);
    c1_array.release(&c1_array);
  }

  // 2d. MakeProjectedBatch (check_offsets = false) rejects negative/out-of-bounds StringOffset with Invalid
  // (including -4294967296 that would wrap to 0 on 32-bit, and +4294967296 which raises ResourceLimit on
  // 32-bit targets because it exceeds size_t), and MakeBatch rejects overflowing offset + rows with ResourceLimit.
  {
    auto ledger = std::make_shared<MemoryLedger>();
    auto budget = std::make_shared<QueryBudget>(ledger, 16 << 20);
    const Schema schema{{{"s", Type::LargeUtf8(), false, {}}}, {}};
    const uint8_t checked[1] = {1};
    const std::pair<int64_t, ErrorCode> cases[]{
        {int64_t{-1}, ErrorCode::Invalid},
        {-(int64_t{1} << 32), ErrorCode::Invalid},
        {int64_t{16}, ErrorCode::Invalid},
        {int64_t{1} << 32, sizeof(size_t) < 8 ? ErrorCode::ResourceLimit : ErrorCode::Invalid},
    };
    for (const auto& [bad_end, expected] : cases) {
      auto offs = MutableBuffer::Allocate(budget, 2 * sizeof(int64_t));
      int64_t raw[2] = {0, bad_end};
      std::memcpy(offs.data(), raw, sizeof(raw));
      Column col;
      col.offsets = std::move(offs).Freeze();
      col.offset_width = 8;
      Fails(expected, [&] {
        (void)MakeProjectedBatch(budget, schema, 1, std::span(&col, 1), std::span(checked, 1), false);
      });
    }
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

  // 3b. In-memory VectoredFile exercising TryReadPair deterministically on all platforms:
  // positive control with a 16-byte gap pairs column reads, while a 4 GiB + 16 byte gap does not wrap or pair.
  {
    struct SparseVectoredFile final : parquet_scan::VectoredFile {
      int64_t total_size;
      std::vector<SparseSegment> segs;
      mutable std::mutex mu;
      mutable std::vector<std::pair<int64_t, size_t>> reads;
      mutable size_t pairs = 0;

      SparseVectoredFile(int64_t total, std::vector<SparseSegment> segments)
          : total_size(total), segs(std::move(segments)) {}
      int64_t size() const override { return total_size; }
      bool CanReadAvailable() const noexcept override { return false; }
      std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
      void Fill(int64_t offset, std::span<std::byte> to) const {
        CHECK(offset >= 0 && static_cast<uint64_t>(offset) <= static_cast<uint64_t>(total_size) &&
              to.size() <= static_cast<uint64_t>(total_size) - static_cast<uint64_t>(offset));
        std::fill(to.begin(), to.end(), std::byte{0});
        const uint64_t beg = static_cast<uint64_t>(offset), end = beg + to.size();
        for (const auto& seg : segs) {
          const uint64_t seg_end = seg.offset + seg.data.size();
          const uint64_t lo = std::max(beg, seg.offset);
          const uint64_t hi = std::min(end, seg_end);
          if (lo < hi)
            std::memcpy(to.data() + (lo - beg), seg.data.data() + (lo - seg.offset), static_cast<size_t>(hi - lo));
        }
      }
      void Read(int64_t offset, std::span<std::byte> to) const override {
        // Trigger ReadAheadPolicy::Observe (>= 64 us) without sleeping.
        for (const auto t0 = std::chrono::steady_clock::now();
             std::chrono::steady_clock::now() - t0 < std::chrono::microseconds(100);) {}
        Fill(offset, to);
        std::lock_guard lock(mu);
        reads.emplace_back(offset, to.size());
      }
      void ReadPair(int64_t offset, std::span<std::byte> first, size_t gap,
                    std::span<std::byte> second) const override {
        Fill(offset, first);
        Fill(offset + static_cast<int64_t>(first.size() + gap), second);
        std::lock_guard lock(mu);
        ++pairs;
        reads.emplace_back(offset, first.size() + gap + second.size());
      }
    };

    auto out2 = std::make_shared<MemoryOutput>();
    (void)WriteParquet(
        session.Sql("SELECT range AS a, range * 3 AS b FROM range(0, 8192)"), out2,
        {.compression = ParquetCompression::Uncompressed, .row_group_rows = 4096, .page_rows = 4096});
    const auto base_meta = ReadFooter(out2->bytes);
    CHECK(base_meta.row_groups.size() == 2 && base_meta.row_groups[0].columns.size() == 2);

    auto run_gap = [&](uint64_t rg1_gap, bool expect_pair) {
      auto meta = base_meta;
      std::vector<SparseSegment> v_segs;
      v_segs.push_back({0, {std::byte{'P'}, std::byte{'A'}, std::byte{'R'}, std::byte{'1'}}});
      int64_t cursor = 4;
      auto place_col = [&](format::ColumnChunk& col, uint64_t extra_gap) {
        cursor = static_cast<int64_t>(static_cast<uint64_t>(cursor) + extra_gap);
        const int64_t old_start = col.meta_data.__isset.dictionary_page_offset ? col.meta_data.dictionary_page_offset
                                                                               : col.meta_data.data_page_offset;
        const int64_t len = col.meta_data.total_compressed_size;
        const int64_t delta = cursor - old_start;
        v_segs.push_back({static_cast<uint64_t>(cursor),
                          std::vector<std::byte>(out2->bytes.begin() + old_start,
                                                 out2->bytes.begin() + old_start + len)});
        col.file_offset += delta;
        if (col.meta_data.__isset.dictionary_page_offset) col.meta_data.dictionary_page_offset += delta;
        col.meta_data.data_page_offset += delta;
        col.__isset.offset_index_offset = false;
        col.__isset.offset_index_length = false;
        col.__isset.column_index_offset = false;
        col.__isset.column_index_length = false;
        cursor += len;
      };
      // RG 0: two separate reads warm ReadAheadPolicy::preferred() on the single context.
      if (meta.row_groups[0].__isset.file_offset) meta.row_groups[0].file_offset = cursor;
      place_col(meta.row_groups[0].columns[0], 0);
      place_col(meta.row_groups[0].columns[1], 0);
      // RG 1: gap between column a and column b tests TryReadPair.
      if (meta.row_groups[1].__isset.file_offset) meta.row_groups[1].file_offset = cursor;
      place_col(meta.row_groups[1].columns[0], 0);
      const int64_t rg1_c1_offset = static_cast<int64_t>(static_cast<uint64_t>(cursor) + rg1_gap);
      place_col(meta.row_groups[1].columns[1], rg1_gap);
      const auto fbytes = WriteFooter(meta);
      const int64_t total = cursor + static_cast<int64_t>(fbytes.size());
      v_segs.push_back({static_cast<uint64_t>(cursor), fbytes});

      auto vfile = std::make_shared<SparseVectoredFile>(total, std::move(v_segs));
      auto rt1 = MakeTestRuntime({1, 1, 64 << 20});
      Session s1(rt1, 32 << 20);
      auto plan = parquet_scan::MakeScan(vfile, RuntimeAccess::Ledger(RuntimeAccess::Bind(s1)));
      s1.RegisterQuery("t_gap", QueryAccess::Make(s1, std::make_shared<Input>(plan)));
      const auto res_gap = s1.Sql("SELECT count(*), sum(a), sum(b) FROM t_gap").Collect({{}, 1});
      CHECK(RowsOf(res_gap) == std::vector<std::string>{"8192 | 33550336 | 100651008"});
      if (expect_pair) {
        CHECK(vfile->pairs >= 1);
      } else {
        CHECK(vfile->pairs == 0);
        bool saw_high = false;
        for (const auto& [off, len] : vfile->reads) {
          if (off >= rg1_c1_offset && off > static_cast<int64_t>(UINT32_MAX)) saw_high = true;
        }
        CHECK(saw_high);
      }
    };
    run_gap(16, true);
    run_gap((uint64_t{4} << 30) + 16, false);
  }
}

// 4. SQL ORDER BY/GROUP BY/DISTINCT ON ordinals > 2^32 and sort LIMIT/OFFSET >= 2^32 stay 64-bit.
void LargeSqlSortOffsetAndOrdinalPositions() {
  auto rt = MakeTestRuntime({2, 1, 128 << 20});
  Session session(rt, 64 << 20);
  session.RegisterQuery("t", session.Sql("SELECT range AS x FROM range(0, 16)"));

  // SortState with LIMIT = 2^32 + 1 must keep all 16 rows (not truncate KeepIndex to 1).
  CHECK(session.Sql("SELECT x FROM t ORDER BY x LIMIT 4294967297").Collect().num_rows() == 16);
  // Large OFFSET >= 2^32 must return 0 rows.
  CHECK(session.Sql("SELECT x FROM t ORDER BY x LIMIT 1 OFFSET 4294967296").Collect().num_rows() == 0);
  CHECK(session.Sql("SELECT x FROM t ORDER BY x LIMIT 100000 OFFSET 4294967296").Collect().num_rows() == 0);

  // Ordinal 4294967297 (2^32 + 1) must be rejected as out of range in every clause, never wrapping to 1.
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT x FROM t ORDER BY 4294967297").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT x FROM t GROUP BY 4294967297").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT DISTINCT ON (4294967297) x FROM t ORDER BY x").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("SELECT x FROM t UNION ALL SELECT x FROM t ORDER BY 4294967297").Collect(); });
  Fails(ErrorCode::Invalid, [&] { (void)session.Sql("VALUES (1) ORDER BY 4294967297").Collect(); });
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
