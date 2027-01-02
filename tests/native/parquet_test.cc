// SPDX-License-Identifier: MIT
#include <arrow/io/memory.h>
#include <arrow/result.h>
#include <parquet/column_writer.h>
#include <parquet/column_reader.h>
#include <parquet/column_page.h>
#include <parquet/file_writer.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>
#include <array>
#include <chrono>
#include <thread>
#include <limits>
#include <latch>
#include <random>
#include <iostream>
#include <semaphore>
#include "array_fixture.h"
#include "check.h"
#include "pipeline.h"
#include "query.h"
#include "decimal.h"
#include "parquet/file.h"
#include "parquet/column.h"
#include "utf8.h"
#include "vendor/parquet/parquet_types.h"
#include "vendor/thrift/protocol/TCompactProtocol.h"
#include "vendor/thrift/transport/TBufferTransports.h"
#include "run_test.h"
#include "runtime_factory.h"
#include "quixote/error.h"

using namespace quixote;
using namespace quixote::detail;

Executor* cpu = nullptr;
std::unique_ptr<Executor> MakeCpu(std::size_t count) {
  auto value = MakeTestExecutor(count); cpu = value.get(); return value;
}

struct ObservedFile : parquet_scan::File {
  std::shared_ptr<arrow::Buffer> bytes;
  std::thread::id caller = std::this_thread::get_id();
  bool planned = false, delay = false;
  mutable std::atomic<int> data_reads{0};
  mutable std::atomic<std::size_t> largest_read{0};
  std::vector<std::pair<int64_t, int64_t>> forbidden;
  mutable std::latch entered{1}, release{1};
  int64_t size() const override { return bytes->size(); }
  bool CanReadAvailable() const noexcept override { return false; }
  std::size_t ReadAvailable(int64_t, std::span<std::byte>) const override { return 0; }
  void Read(int64_t offset, std::span<std::byte> output) const override {
    if (planned) {
      CHECK(!cpu->IsWorker() && std::this_thread::get_id() != caller);
      for (auto [begin, end] : forbidden)
        CHECK(offset >= end || offset + output.size() <= begin);
      auto largest = largest_read.load();
      while (largest < output.size() && !largest_read.compare_exchange_weak(largest, output.size())) {}
      if (++data_reads == 1 && delay) { entered.count_down(); release.wait(); }
    }
    CHECK(offset >= 0 && offset + output.size() <= bytes->size());
    std::memcpy(output.data(), bytes->data() + offset, output.size());
  }
};

void InitialScanAdmission() {
  struct GatedFile : ObservedFile {
    mutable std::binary_semaphore blocked{0};
    void Read(int64_t offset, std::span<std::byte> output) const override {
      ObservedFile::Read(offset, output);
      if (planned && data_reads == 1) { blocked.release(); release.wait(); }
    }
  };
  auto bytes = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
          parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED,
                                             parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary();
  auto writer = parquet::ParquetFileWriter::Open(bytes, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  const int64_t values[]{1, 2, 3, 4};
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(4, nullptr, nullptr, values);
  group->Close(); writer->Close();
  auto encoded = bytes->Finish().ValueOrDie();
  auto first_file = std::make_shared<GatedFile>(), second_file = std::make_shared<GatedFile>();
  first_file->bytes = second_file->bytes = encoded;
  auto runtime = RuntimeAccess::Make({1, 2, 129 << 20}, MakeCpu);
  Session session(runtime, 128 << 20);
  auto prepare = [&](const auto& file) {
    auto scan = QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
        file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)))));
    file->planned = true;
    return scan.Select({Col("x").Sum()});
  };
  auto first_query = prepare(first_file), second_query = prepare(second_file);
  std::optional<Collection> first, second;
  struct ReleaseReads {
    GatedFile& first;
    GatedFile& second;
    bool opened = false;
    void Open() {
      if (!opened) { opened = true; first.release.count_down(); second.release.count_down(); }
    }
    ~ReleaseReads() { Open(); }
  } release{*first_file, *second_file};
  first.emplace(QueryAccess::StartCollect(first_query, {{}, 1}));
  const bool first_entered = first_file->blocked.try_acquire_for(std::chrono::seconds{2});
  if (first_entered) cpu->Drain();
  const auto first_reserved = runtime->stats().active_reserved_bytes;
  second.emplace(QueryAccess::StartCollect(second_query, {{}, 1}));
  const bool second_entered = second_file->blocked.try_acquire_for(std::chrono::seconds{2});
  const auto both_reserved = runtime->stats().active_reserved_bytes;
  release.Open();
  CHECK(Values(first->Finish()) == (std::vector<Cell>{10}));
  CHECK(Values(second->Finish()) == (std::vector<Cell>{10}));
  runtime->Close();
  CHECK(first_entered && first_reserved < (64U << 20));
  CHECK(second_entered && both_reserved <= (129U << 20));
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void QueuedReadBuffers() {
  struct QueuedFile : ObservedFile {
    mutable std::binary_semaphore blocked{0}, resume{0};
    void Read(int64_t offset, std::span<std::byte> output) const override {
      ObservedFile::Read(offset, output);
      if (planned && data_reads == 1) { blocked.release(); resume.acquire(); }
    }
  };
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
          parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64),
          parquet::schema::PrimitiveNode::Make("y", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->data_pagesize(128 << 10)->max_rows_per_page(20000);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  std::vector<int64_t> x(131072), y(131072);
  for (std::size_t i = 0; i < x.size(); ++i) { x[i] = i % 1024; y[i] = 2 * x[i] + 1; }
  for (int g = 0; g < 8; ++g) {
    auto* group = writer->AppendRowGroup();
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(x.size(), nullptr, nullptr, x.data());
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(y.size(), nullptr, nullptr, y.data());
    group->Close();
  }
  writer->Close();
  auto file = std::make_shared<QueuedFile>();
  file->bytes = output->Finish().ValueOrDie();
  auto runtime = RuntimeAccess::Make({1, 1, 256 << 20}, MakeCpu);
  Session session(runtime, 128 << 20);
  auto query = QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
      file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)))));
  query = query.Filter(Col("x").Less(Lit(int64_t{512})))
      .Select({Col("x").Add(Col("y")).Sum()});
  file->planned = true;
  for (bool cancel : {false, true}) {
    file->data_reads = 0;
    auto collecting = QueryAccess::StartCollect(query, {{}, 8});
    const bool entered = file->blocked.try_acquire_for(std::chrono::seconds{2});
    if (entered) cpu->Drain();
    const auto working = runtime->stats().working_live_bytes;
    if (cancel) session.Cancel();
    file->resume.release();
    CHECK(entered);
    bool cancelled = false;
    try {
      auto result = collecting.Finish();
      CHECK(Values(result) == (std::vector<Cell>{402391040}));
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Cancelled);
      cancelled = true;
    }
    CHECK(cancelled == cancel);
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    if (working >= (128U << 10))
      throw std::runtime_error("queued reader working bytes: " + std::to_string(working));
  }
}

#if defined(__APPLE__)
// The external I/O boundary deliberately exceeds the slow-read threshold.
struct SlowColumnFile : ObservedFile {
  bool block_wide = false, fail_wide = false, cached = false, parallel = false;
  std::vector<int64_t> cached_headers;
  mutable std::binary_semaphore wide_entered{0}, release_wide{0}, contexts_ready{0};
  mutable std::atomic<int> probes{0};
  mutable std::vector<std::pair<int64_t, int64_t>> ranges;
  bool CanReadAvailable() const noexcept override {
    return parallel || cached || !cached_headers.empty();
  }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> output) const override {
    if (!cached && std::find(cached_headers.begin(), cached_headers.end(), offset) == cached_headers.end()) {
      if (parallel && ++probes == 4) contexts_ready.release();
      return 0;
    }
    CHECK(offset >= 0 && offset + output.size() <= bytes->size());
    std::memcpy(output.data(), bytes->data() + offset, output.size());
    return output.size();
  }
  void Read(int64_t offset, std::span<std::byte> output) const override {
    const auto before = std::chrono::steady_clock::now();
    ObservedFile::Read(offset, output);
    if (!planned) return;
    if (parallel && data_reads == 1)
      CHECK(contexts_ready.try_acquire_for(std::chrono::seconds{2}));
    ranges.emplace_back(offset, offset + output.size());
    if (output.size() > (1536U << 10)) {
      if (block_wide) { wide_entered.release(); release_wide.acquire(); }
      if (fail_wide) throw EngineError(ErrorCode::IO, "injected coalesced-read failure");
    }
    while (std::chrono::steady_clock::now() - before < std::chrono::microseconds{100}) {}
  }
};

void CoalescedColumns() {
  enum Mode { Adjacent, Parallel, CachedHeaders, Tiny, Gap, Materialized, TightBudget, TooWide, GrowingRange, Cancel, Failure, CancelFailure };
  for (auto mode : {Adjacent, Parallel, CachedHeaders, Tiny, Gap, Materialized, TightBudget, TooWide, GrowingRange, Cancel, Failure, CancelFailure}) {
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    parquet::schema::NodeVector fields{
        parquet::schema::PrimitiveNode::Make("y", parquet::Repetition::REQUIRED, parquet::Type::INT64)};
    if (mode == Gap) fields.push_back(parquet::schema::PrimitiveNode::Make(
        "unused", parquet::Repetition::REQUIRED, parquet::Type::INT64));
    fields.push_back(parquet::schema::PrimitiveNode::Make(
        "x", parquet::Repetition::REQUIRED, parquet::Type::INT64));
    auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
        parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, fields));
    parquet::WriterProperties::Builder properties;
    properties.disable_dictionary()->data_pagesize(128 << 10)->max_rows_per_page(20000);
    if (mode == CachedHeaders) properties.enable_dictionary("x");
    auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
    const int rows = mode == Tiny ? 8 : mode == TooWide || mode == GrowingRange ? 262144 : 131072;
    std::vector<int64_t> x(rows), y(rows);
    for (int i = 0; i < rows; ++i) { x[i] = i % 1024; y[i] = 2 * x[i] + 1; }
    for (int g = 0; g < 2; ++g) {
      auto* group = writer->AppendRowGroup();
      const auto count = mode == GrowingRange && g == 0 ? 131072 : rows;
      static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(count, nullptr, nullptr, y.data());
      if (mode == Gap)
        static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(count, nullptr, nullptr, y.data());
      static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(count, nullptr, nullptr, x.data());
      group->Close();
    }
    writer->Close();
    auto file = std::make_shared<SlowColumnFile>();
    file->bytes = output->Finish().ValueOrDie();
    file->ranges.reserve(128);
    auto metadata = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(file->bytes))->metadata();
    std::vector<std::pair<int64_t, int64_t>> combined;
    for (int g = 0; g < 2; ++g) {
      auto group = metadata->RowGroup(g);
      auto first = group->ColumnChunk(0), last = group->ColumnChunk(mode == Gap ? 2 : 1);
      const auto last_begin = last->has_dictionary_page() ? last->dictionary_page_offset() : last->data_page_offset();
      combined.emplace_back(first->data_page_offset(), last_begin + last->total_compressed_size());
      if (mode == CachedHeaders) {
        CHECK(last->has_dictionary_page());
        file->cached_headers.push_back(first->data_page_offset());
        file->cached_headers.push_back(last_begin);
      }
      if (mode == Gap) {
        auto unused = group->ColumnChunk(1);
        file->forbidden.emplace_back(unused->data_page_offset(),
            unused->data_page_offset() + unused->total_compressed_size());
      } else {
        CHECK(first->data_page_offset() + first->total_compressed_size() == last_begin);
        CHECK((combined.back().second - combined.back().first > (4 << 20)) ==
            (mode == TooWide || (mode == GrowingRange && g == 1)));
      }
    }
    auto runtime = RuntimeAccess::Make({1, 1, 128 << 20}, MakeCpu);
    Session session(runtime, mode == TightBudget ? 4 << 20 : mode == Parallel ? 64 << 20 : 32 << 20);
    auto query = QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
        file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)), std::vector<std::string>{"x", "y"})));
    auto filtered = query.Filter(Col("x").Less(Lit(int64_t{512})));
    auto value = Col("x").Add(Col("y"));
    file->planned = true;
    file->parallel = mode == Parallel;
    file->block_wide = mode == Cancel || mode == CancelFailure;
    file->fail_wide = mode == Failure || mode == CancelFailure;
    auto collecting = QueryAccess::StartCollect(filtered.Select({mode == Materialized ? value : value.Sum()}),
                                                {{}, mode == Parallel ? 2U : 1U});
    bool entered = false;
    if (file->block_wide) {
      entered = file->wide_entered.try_acquire_for(std::chrono::seconds{2});
      session.Cancel();
      file->release_wide.release();
    }
    bool failed = false;
    try {
      auto result = collecting.Finish();
      CHECK(mode != Cancel && mode != Failure && mode != CancelFailure);
      const auto actual = Values(result);
      if (mode == Materialized) {
        CHECK(actual.size() == 131072);
        for (std::size_t i = 0; i < actual.size(); ++i) CHECK(actual[i] == static_cast<int64_t>(3 * (i % 512) + 1));
      } else CHECK(actual == (std::vector<Cell>{mode == Tiny ? 184 : mode == TooWide ? 201195520 :
                                              mode == GrowingRange ? 150896640 : 100597760}));
    } catch (const EngineError& error) {
      failed = true;
      CHECK(error.code() == (file->block_wide ? ErrorCode::Cancelled : ErrorCode::IO));
      if (!file->block_wide) CHECK(std::string(error.what()) == "injected coalesced-read failure");
    }
    CHECK(failed == (mode == Cancel || mode == Failure || mode == CancelFailure));
    if (file->block_wide) CHECK(entered);
    if (mode == Adjacent || mode == Parallel) {
      CHECK(file->ranges.size() == 4);
      CHECK(file->ranges[2] == combined[0] && file->ranges[3] == combined[1]);
      const auto reads = file->data_reads.load();
      file->cached = true;
      auto again = filtered.Select({value.Sum()}).Collect({{}, 1});
      CHECK(Values(again) == (std::vector<Cell>{100597760}));
      CHECK(file->data_reads == reads);
    }
    if (mode == Tiny) CHECK(file->ranges.size() == 3);
    if (mode == CachedHeaders) {
      CHECK(file->ranges.back() == combined[1]);
      for (auto range : file->ranges) CHECK(range != combined[0]);
    }
    if (mode == Gap || mode == Materialized || mode == TightBudget || mode == TooWide)
      CHECK(file->largest_read <= (512U << 10));
    if (mode == GrowingRange) {
      CHECK(file->ranges.size() > 2);
      CHECK(file->ranges[2] == combined[0]);
      for (auto [begin, end] : file->ranges)
        if (begin >= combined[1].first) CHECK(end - begin <= (512 << 10));
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}
#endif

void ColumnProjection() {
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("note", parquet::Repetition::REQUIRED, parquet::Type::BYTE_ARRAY,
                                            parquet::ConvertedType::UTF8),
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64),
        parquet::schema::PrimitiveNode::Make("unused", parquet::Repetition::REQUIRED, parquet::Type::INT32),
        parquet::schema::PrimitiveNode::Make("y", parquet::Repetition::OPTIONAL, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary();
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  const int64_t x[]{1, 600, 2, 3, 4, 700, 5, 6}, y[]{10, 30, 40, 50, 70, 80};
  const int16_t levels[]{1, 0, 1, 1};
  const int32_t unused[]{11, 22, 33, 44};
  const auto* text = reinterpret_cast<const uint8_t*>("unused payload");
  const parquet::ByteArray notes[]{{14, text}, {14, text}, {14, text}, {14, text}};
  for (int g = 0; g < 2; ++g) {
    auto* group = writer->AppendRowGroup();
    static_cast<parquet::ByteArrayWriter*>(group->NextColumn())->WriteBatch(4, nullptr, nullptr, notes);
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(4, nullptr, nullptr, x + g * 4);
    static_cast<parquet::Int32Writer*>(group->NextColumn())->WriteBatch(4, nullptr, nullptr, unused);
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(4, levels, nullptr, y + g * 3);
    group->Close();
  }
  writer->Close();
  auto file = std::make_shared<ObservedFile>();
  file->bytes = output->Finish().ValueOrDie();
  auto metadata = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(file->bytes))->metadata();
  for (int g = 0; g < 2; ++g) for (int c : {0, 2}) {
    auto chunk = metadata->RowGroup(g)->ColumnChunk(c);
    const auto begin = chunk->data_page_offset();
    file->forbidden.emplace_back(begin, begin + chunk->total_compressed_size());
  }
  auto runtime = RuntimeAccess::Make({1, 1, 8 << 20}, MakeCpu);
  Session session(runtime, 1 << 20);
  auto ledger = RuntimeAccess::Ledger(RuntimeAccess::Bind(session));
  auto scan = QueryAccess::Make(session, std::make_shared<Input>(
      parquet_scan::MakeScan(file, ledger, std::vector<std::string>{"y", "x"})));
  file->planned = true;
  auto all = scan.Collect({{}, 1});
  CHECK(all.num_rows() == 8 && all.schema().fields[0].name == "y" && all.schema().fields[1].name == "x");
  CHECK(Values(all) == (std::vector<Cell>{10, {}, 30, 40, 50, {}, 70, 80}));
  CHECK(Values(all, 1) == (std::vector<Cell>{1, 600, 2, 3, 4, 700, 5, 6}));
  CHECK(Values(scan.Filter(Col("x").Less(Lit(int64_t{512})))
      .Select({Col("x").Add(Col("y"))}).Collect({{}, 1})) == (std::vector<Cell>{11, 32, 43, 54, 75, 86}));
  CHECK(file->data_reads > 0);
  const auto reads = file->data_reads.load();
  file->planned = false;
  auto count_only = QueryAccess::Make(session, std::make_shared<Input>(
      parquet_scan::MakeScan(file, ledger, std::vector<std::string>{})));
  file->planned = true;
  auto empty = count_only.Collect({{}, 1});
  CHECK(empty.num_rows() == 8 && empty.schema().fields.empty());
  CHECK(Values(count_only.Select({CountRows()}).Collect({{}, 1})) == (std::vector<Cell>{8}));
  CHECK(file->data_reads == reads);
  file->planned = false;
  for (auto [name, type] : {std::pair{"note", Type::Utf8}, std::pair{"unused", Type::Int32}}) {
    auto plan = parquet_scan::MakeScan(file, ledger, std::vector<std::string>{name});
    auto projected = QueryAccess::Make(session, std::make_shared<Input>(plan));
    CHECK(projected.schema().fields.size() == 1 && projected.schema().fields[0].type == type);
  }
  for (const auto& columns : std::vector<std::vector<std::string>>{{"missing"}, {"x", "x"}}) {
    bool rejected = false;
    try { (void)parquet_scan::MakeScan(file, ledger, columns); }
    catch (const EngineError& error) {
      rejected = error.code() == ErrorCode::Invalid;
    }
    CHECK(rejected);
  }
}

void DateMetadata() {
  namespace format = parquet_format;
  namespace thrift = quixote_thrift::thrift;
  for (int mode = 0; mode < 7; ++mode) {
    format::SchemaElement root, field;
    root.__set_name("schema"); root.__set_num_children(1);
    field.__set_name("day"); field.__set_type(format::Type::INT32);
    field.__set_repetition_type(format::FieldRepetitionType::REQUIRED);
    format::LogicalType logical;
    logical.__set_DATE(format::DateType{});
    if (mode != 1 && mode != 3) field.__set_converted_type(format::ConvertedType::DATE);
    if (mode != 0 && mode != 3) field.__set_logicalType(logical);
    if (mode == 4 || mode == 6) {
      format::IntType integer;
      integer.__set_bitWidth(32); integer.__set_isSigned(true);
      if (mode == 4) logical = {};
      logical.__set_INTEGER(integer);
      field.__set_logicalType(logical);
    }
    if (mode == 5) field.__set_converted_type(format::ConvertedType::INT_32);
    format::FileMetaData metadata;
    metadata.__set_version(2); metadata.__set_schema({root, field});
    metadata.__set_num_rows(0); metadata.__set_row_groups({});
    auto transport = std::make_shared<thrift::transport::TMemoryBuffer>();
    thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> protocol(transport);
    metadata.write(&protocol);
    uint8_t* footer; uint32_t length;
    transport->getBuffer(&footer, &length);
    std::string bytes("PAR1");
    bytes.append(reinterpret_cast<const char*>(footer), length);
    for (int shift = 0; shift < 32; shift += 8) bytes.push_back(char((length >> shift) & 255));
    bytes.append("PAR1");
    auto file = std::make_shared<ObservedFile>();
    file->bytes = arrow::Buffer::FromString(std::move(bytes));
    auto runtime = MakeTestRuntime(); Session session(runtime);
    bool rejected = false;
    try {
      auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
      auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
      auto result = query.Collect();
      CHECK(mode <= 3 && result.num_rows() == 0);
      CHECK(result.schema().fields[0].type == (mode == 3 ? Type::Int32 : Type::Date32));
    } catch (const EngineError& error) {
      CHECK(error.code() == ErrorCode::Invalid);
      rejected = true;
    }
    CHECK(rejected == (mode >= 4));
  }
}

void DeltaIntegerPages() {
  for (auto version : {parquet::ParquetDataPageVersion::V1, parquet::ParquetDataPageVersion::V2})
    for (auto codec : {parquet::Compression::UNCOMPRESSED, parquet::Compression::ZSTD}) {
      auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
          parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
          parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::OPTIONAL, parquet::Type::INT64),
          parquet::schema::PrimitiveNode::Make("day", parquet::Repetition::OPTIONAL, parquet::Type::INT32,
                                              parquet::ConvertedType::DATE)}));
      auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
      parquet::WriterProperties::Builder properties;
      properties.disable_dictionary()->encoding(parquet::Encoding::DELTA_BINARY_PACKED)
          ->data_page_version(version)->compression(codec)->max_rows_per_page(1009)->write_batch_size(127);
      auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
      std::vector<Cell> expected_x, expected_day;
      constexpr int64_t wide[]{INT64_MIN, INT64_MAX, -1, 0, 1, 1234567890123456789};
      constexpr int32_t narrow[]{INT32_MAX, INT32_MIN, -1, 0, 1, 123456789};
      for (int group = 0; group < 3; ++group) {
        std::vector<int64_t> x;
        std::vector<int32_t> day;
        std::vector<int16_t> x_levels, day_levels;
        for (int64_t i = 0; i < 32771; ++i) {
          const bool x_valid = i % 7 != 0, day_valid = group != 1 && i % 11 != 0;
          const int64_t xv = group == 0 ? i - 16385 : group == 1 ? wide[i % 6] : 42;
          const int32_t dv = group == 0 ? narrow[i % 6] : static_cast<int32_t>(i - 16385);
          expected_x.push_back(x_valid ? Cell{xv} : Cell{});
          expected_day.push_back(day_valid ? Cell{dv} : Cell{});
          x_levels.push_back(x_valid); day_levels.push_back(day_valid);
          if (x_valid) x.push_back(xv);
          if (day_valid) day.push_back(dv);
        }
        auto* row_group = writer->AppendRowGroup();
        static_cast<parquet::Int64Writer*>(row_group->NextColumn())->WriteBatch(
            x_levels.size(), x_levels.data(), nullptr, x.data());
        static_cast<parquet::Int32Writer*>(row_group->NextColumn())->WriteBatch(
            day_levels.size(), day_levels.data(), nullptr, day.data());
        row_group->Close();
      }
      writer->Close();
      auto bytes = output->Finish().ValueOrDie();
      for (std::size_t contexts : {1, 3}) {
        auto file = std::make_shared<ObservedFile>(); file->bytes = bytes;
        auto runtime = MakeTestRuntime({3, 1, 16 << 20}); Session session(runtime, 4 << 20);
        auto scan = QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
            file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)))));
        auto result = scan.Collect({{}, contexts});
        CHECK(Values(result) == expected_x && Values(result, 1) == expected_day);
        std::vector<Cell> selected_day;
        for (std::size_t i = 0; i < expected_x.size(); ++i)
          if (expected_x[i] && *expected_x[i] < 0) selected_day.push_back(expected_day[i]);
        auto stream = scan.Filter(Col("x").Less(Lit(int64_t{0}))).Select({Col("day")}).Stream({{}, contexts});
        std::vector<Batch> retained;
        while (auto batch = stream.Next()) retained.push_back(*batch);
        auto selected = Table::FromBatches(stream.schema(), std::move(retained));
        CHECK(Values(selected) == selected_day);
        CHECK(scan.Filter(Col("x").Less(Lit(INT64_MIN))).Collect({{}, contexts}).num_rows() == 0);
        CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
      }
    }
}

void DeltaDefinitionCount() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::OPTIONAL, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor; descriptor.Init(schema);
  for (bool selected : {false, true}) for (uint8_t encoded_count : {2, 4}) {
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(parquet::default_writer_properties(), descriptor.Column(0));
    auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
    // Four rows, three present: RLE length4, three ones then one zero.
    // The delta header declares2 or4 encoded values, contradicting the levels.
    const uint8_t raw[]{4, 0, 0, 0, 6, 1, 2, 0, 128, 1, 4, encoded_count, 2, 2, 0, 0, 0, 0};
    auto payload = std::make_shared<arrow::Buffer>(raw, sizeof(raw));
    parquet::DataPageV1 page(payload, 4, parquet::Encoding::DELTA_BINARY_PACKED,
        parquet::Encoding::RLE, parquet::Encoding::RLE, payload->size());
    writer->WriteDataPage(page); writer->Close(false, false);
    auto bytes = output->Finish().ValueOrDie();
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    BudgetResource resource(budget); std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    bool rejected = false;
    try {
      parquet_scan::ZstdDecoder decoder(budget);
      parquet_scan::ColumnReader reader(budget, decoder, Type::Int64, true, 4, parquet_scan::Codec::Uncompressed, {8, false});
      parquet_scan::PageInput input(budget, 0, bytes->size());
      auto decode_bytes = std::numeric_limits<std::size_t>::max();
      while (!reader.Prepare(input, decode_bytes)) {
        auto range = input.read_buffer(); std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
        input.CompleteRead();
      }
      const uint32_t selection[]{0, 3};
      if (selected) reader.ReadSelected(4, selection, levels, indices);
      else reader.Read(4, levels);
    } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Invalid); rejected = true; }
    CHECK(rejected);
  }
}

void DecimalMetadata() {
  namespace format = parquet_format;
  namespace thrift = quixote_thrift::thrift;
  for (int mode = 0; mode < 17; ++mode) {
    format::SchemaElement root, field;
    root.__set_name("schema"); root.__set_num_children(1);
    field.__set_name("amount"); field.__set_type(format::Type::FIXED_LEN_BYTE_ARRAY);
    field.__set_type_length(7); field.__set_repetition_type(format::FieldRepetitionType::REQUIRED);
    field.__set_converted_type(format::ConvertedType::DECIMAL);
    field.__set_precision(15); field.__set_scale(2);
    format::DecimalType decimal;
    decimal.__set_precision(15); decimal.__set_scale(2);
    format::LogicalType logical; logical.__set_DECIMAL(decimal);
    field.__set_logicalType(logical);
    if (mode == 1) field.__isset.logicalType = false;
    if (mode == 2) field.__isset.converted_type = field.__isset.precision = field.__isset.scale = false;
    if (mode == 3) field.__isset.precision = false;
    if (mode == 4) { field.__set_scale(-1); logical.DECIMAL.__set_scale(-1); }
    if (mode == 5) { field.__set_scale(16); logical.DECIMAL.__set_scale(16); }
    if (mode == 6) { field.__set_precision(0); logical.DECIMAL.__set_precision(0); }
    if (mode == 7) logical.DECIMAL.__set_precision(14);
    if (mode == 8) field.__isset.type_length = false;
    if (mode == 9) field.__set_type_length(0);
    if (mode == 10) field.__set_type_length(1);
    if (mode == 11) field.__set_type(format::Type::INT32);
    if (mode == 12) {
      field.__set_type(format::Type::INT64); field.__set_precision(19); logical.DECIMAL.__set_precision(19);
    }
    if (mode == 13) field.__set_type(format::Type::BYTE_ARRAY);
    if (mode == 14) { field.__set_type_length(17); field.__set_precision(39); logical.DECIMAL.__set_precision(39); }
    if (mode == 15) { logical = {}; logical.__set_STRING(format::StringType{}); }
    if (mode == 16) logical.__set_DATE(format::DateType{});
    if (mode != 1) field.__set_logicalType(logical);
    format::FileMetaData metadata;
    metadata.__set_version(2); metadata.__set_schema({root, field});
    metadata.__set_num_rows(0); metadata.__set_row_groups({});
    auto transport = std::make_shared<thrift::transport::TMemoryBuffer>();
    thrift::protocol::TCompactProtocolT<thrift::transport::TMemoryBuffer> protocol(transport);
    metadata.write(&protocol);
    uint8_t* footer; uint32_t length; transport->getBuffer(&footer, &length);
    std::string bytes("PAR1"); bytes.append(reinterpret_cast<const char*>(footer), length);
    for (int shift = 0; shift < 32; shift += 8) bytes.push_back(char((length >> shift) & 255));
    bytes.append("PAR1");
    auto file = std::make_shared<ObservedFile>(); file->bytes = arrow::Buffer::FromString(std::move(bytes));
    auto runtime = MakeTestRuntime(); Session session(runtime);
    bool rejected = false;
    try {
      auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
      auto result = QueryAccess::Make(session, std::make_shared<Input>(plan)).Collect();
      CHECK(mode < 3 && result.num_rows() == 0 && result.schema().fields[0].type == Type::Decimal128(15, 2));
    } catch (const EngineError& error) {
      CHECK(error.code() == (mode == 13 || mode == 14 ? ErrorCode::NotImplemented : ErrorCode::Invalid));
      rejected = true;
    }
    CHECK(rejected == (mode >= 3));
  }
}

void DecimalPages() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor; descriptor.Init(schema);
  for (uint8_t width = 1; width <= 16; ++width) for (bool dictionary : {false, true})
    for (int truncated = 0; truncated < 2; ++truncated) for (bool selected : {false, true}) {
      auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
      auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(parquet::default_writer_properties(), descriptor.Column(0));
      auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
      // Literal signed big-endian values 7,-7,7,-7,...; no engine encoder.
      std::vector<uint8_t> raw((dictionary ? 2 : 9) * width);
      for (std::size_t i = 0; i < raw.size() / width; ++i) {
        std::fill_n(raw.data() + i * width, width, i % 2 ? 255 : 0);
        raw[(i + 1) * width - 1] = i % 2 ? 249 : 7;
      }
      if (truncated) raw.pop_back();
      auto payload = std::make_shared<arrow::Buffer>(raw.data(), raw.size());
      const uint8_t packed_indices[] = {1, 5, 0xaa, 0};
      if (dictionary) {
        parquet::DictionaryPage page(payload, 2, parquet::Encoding::PLAIN);
        writer->WriteDictionaryPage(page);
        payload = std::make_shared<arrow::Buffer>(packed_indices, sizeof(packed_indices));
      }
      parquet::DataPageV1 page(payload, 9, dictionary ? parquet::Encoding::RLE_DICTIONARY : parquet::Encoding::PLAIN,
          parquet::Encoding::RLE, parquet::Encoding::RLE, payload->size());
      writer->WriteDataPage(page); writer->Close(false, false);
      auto bytes = output->Finish().ValueOrDie();
      auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
      BudgetResource resource(budget); std::pmr::vector<int16_t> levels(&resource);
      std::pmr::vector<uint32_t> indices(&resource);
      bool rejected = false;
      try {
        parquet_scan::ZstdDecoder decoder(budget);
        parquet_scan::ColumnReader reader(budget, decoder, Type::Decimal128(2, 0), false, 9,
            parquet_scan::Codec::Uncompressed, {width, true});
        parquet_scan::PageInput input(budget, 0, bytes->size());
        auto decode_bytes = std::numeric_limits<std::size_t>::max();
        while (!reader.Prepare(input, decode_bytes)) {
          auto range = input.read_buffer(); std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
          input.CompleteRead();
        }
        const uint32_t selection[] = {1, 4, 8};
        const auto column = selected ? reader.ReadSelected(9, selection, levels, indices) : reader.Read(9, levels);
        const auto count = selected ? 3 : 9;
        for (int i = 0; i < count; ++i) {
          Int128 value;
          const auto output_width = column.value_width ? column.value_width : 16;
          const auto* data = column.values.data() + i * output_width;
          if (output_width == 4) { int32_t small; std::memcpy(&small, data, 4); value = small; }
          else if (output_width == 8) { int64_t small; std::memcpy(&small, data, 8); value = small; }
          else std::memcpy(&value, data, 16);
          CHECK(value == (selected ? (i == 0 ? -7 : 7) : (i % 2 ? -7 : 7)));
        }
      } catch (const EngineError& error) { CHECK(error.code() == ErrorCode::Invalid); rejected = true; }
      CHECK(rejected == bool(truncated));
    }
}

void CachedReads() {
  static thread_local std::size_t attempted_bytes = 0;
  struct CountedCpu : Executor {
    explicit CountedCpu(std::size_t count) : inner(MakeTestExecutor(count)) {}
    bool Submit(std::function<void()> body) override {
      return inner->Submit([body = std::move(body)] {
        attempted_bytes = 0;
        body();
      });
    }
    std::size_t capacity() const noexcept override { return inner->capacity(); }
    std::size_t metadata_bytes() const noexcept override { return inner->metadata_bytes() + sizeof(*this); }
    bool IsWorker() const noexcept override { return inner->IsWorker(); }
    void Drain() override { inner->Drain(); }
    void Close() override { inner->Close(); }
    std::unique_ptr<Executor> inner;
  };
  struct CachedFile : ObservedFile {
    bool CanReadAvailable() const noexcept override { return true; }
    int mode = 0;
    mutable uint64_t available_bytes = 0, blocking_bytes = 0, attempts = 0, max_attempted = 0;
    mutable bool contended = false;
    std::atomic<bool> short_ran{false};
    std::size_t ReadAvailable(int64_t offset, std::span<std::byte> output) const override {
      CHECK(cpu->IsWorker());
      attempted_bytes += output.size();
      CHECK(attempted_bytes <= (512U << 10));
      max_attempted = std::max<uint64_t>(max_attempted, attempted_bytes);
      if (mode == 6) {
        if (contended) CHECK(short_ran.load());
        if (!contended && attempted_bytes >= (128U << 10)) {
          contended = true;
          entered.count_down();
          release.wait();
        }
      }
      ++attempts;
      if (mode == 3) throw EngineError(ErrorCode::IO, "injected cached-read failure");
      if (mode == 2) return 0;
      const auto count = mode == 1 ? std::min<std::size_t>(7, output.size()) : output.size();
      CHECK(offset >= 0 && offset + count <= bytes->size());
      std::memcpy(output.data(), bytes->data() + offset, count);
      available_bytes += count;
      return count;
    }
    void Read(int64_t offset, std::span<std::byte> output) const override {
      ObservedFile::Read(offset, output);
      if (planned) blocking_bytes += output.size();
    }
  };
  for (int mode = 0; mode < 7; ++mode) {
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    std::vector<parquet::schema::NodePtr> fields{
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)};
    if (mode == 5) fields.push_back(parquet::schema::PrimitiveNode::Make(
        "y", parquet::Repetition::REQUIRED, parquet::Type::INT64));
    auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
        parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, fields));
    parquet::WriterProperties::Builder properties;
    properties.disable_dictionary()->data_pagesize(2 << 20)
        ->max_rows_per_page(mode == 4 ? 100000 : 20000)->write_batch_size(1000);
    auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
    auto* group = writer->AppendRowGroup();
    const int rows = mode == 4 ? 100000 : 40000;
    std::vector<int64_t> x(rows);
    for (int i = 0; i < rows; ++i) x[i] = i;
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(rows, nullptr, nullptr, x.data());
    if (mode == 5)
      static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(rows, nullptr, nullptr, x.data());
    group->Close(); writer->Close();
    auto file = std::make_shared<CachedFile>();
    file->mode = mode;
    file->bytes = output->Finish().ValueOrDie();
    const auto metadata = parquet::ParquetFileReader::Open(
        std::make_shared<arrow::io::BufferReader>(file->bytes))->metadata();
    auto encoded_bytes = metadata->RowGroup(0)->ColumnChunk(0)->total_compressed_size();
    if (mode == 5) encoded_bytes += metadata->RowGroup(0)->ColumnChunk(1)->total_compressed_size();
    auto runtime = RuntimeAccess::Make({1, 1, 16 << 20}, +[](std::size_t count) -> std::unique_ptr<Executor> {
      auto value = std::make_unique<CountedCpu>(count); cpu = value.get(); return value;
    });
    Session session(runtime, 4 << 20);
    auto query = QueryAccess::Make(session, std::make_shared<Input>(parquet_scan::MakeScan(
        file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)))));
    file->planned = true;
    bool failed = false;
    auto collect = [&] { try {
      const auto result = query.Select({mode == 5 ? Col("x").Add(Col("y")).Sum() : Col("x").Sum()}).Collect({{}, 1});
      CHECK(Values(result) == (std::vector<Cell>{mode == 5 ? 1599960000LL :
                                               mode == 4 ? 4999950000LL : 799980000LL}));
    } catch (const EngineError& error) {
      failed = error.code() == ErrorCode::IO && std::string(error.what()) == "injected cached-read failure";
      CHECK(failed && mode == 3);
    } };
    if (mode == 6) {
      std::thread consumer(collect);
      file->entered.wait();
      auto short_query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
        file->short_ran = true;
        return InvokeResult::Finished;
      });
      file->release.count_down();
      consumer.join();
      short_query->Wait();
      CHECK(file->short_ran.load());
    } else collect();
    CHECK(file->attempts > 0);
    CHECK(failed == (mode == 3));
    if (mode == 0 || mode == 4 || mode == 5 || mode == 6) CHECK(file->data_reads == 0);
    if (mode == 4) CHECK(file->max_attempted > (128U << 10));
    if (mode == 1 || mode == 2) CHECK(file->data_reads > 0);
    if (mode == 3) CHECK(file->data_reads == 0);
    else CHECK(file->available_bytes + file->blocking_bytes == uint64_t(encoded_bytes));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
}

void CancelBeforePageBody() {
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->data_pagesize(1 << 20)->max_rows_per_page(32768);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  std::vector<int64_t> values(32768);
  for (std::size_t i = 0; i < values.size(); ++i) values[i] = i;
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(values.size(), nullptr, nullptr, values.data());
  group->Close(); writer->Close();
  auto bytes = output->Finish().ValueOrDie();
  auto file = std::make_shared<ObservedFile>(); file->bytes = bytes;
  auto runtime = RuntimeAccess::Make({1, 1, 8 << 20}, MakeCpu);
  Session session(runtime, 2 << 20);
  auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
  file->planned = file->delay = true;
  auto collecting = QueryAccess::StartCollect(query, {{}, 1}); file->entered.wait();
  session.Cancel(); file->release.count_down();
  bool cancelled = false;
  try { (void)collecting.Finish(); }
  catch (const EngineError& e) { cancelled = e.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && file->data_reads == 1);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void BatchedPageInput() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor; descriptor.Init(schema);
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
      parquet::default_writer_properties(), descriptor.Column(0));
  auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
  std::vector<int64_t> values(20000);
  for (std::size_t i = 0; i < values.size(); ++i) values[i] = i;
  auto payload = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(values.data()),
                                                values.size() * sizeof(int64_t));
  for (int i = 0; i < 8; ++i) {
    parquet::DataPageV1 page(payload, values.size(), parquet::Encoding::PLAIN,
        parquet::Encoding::RLE, parquet::Encoding::RLE, payload->size());
    writer->WriteDataPage(page);
  }
  writer->Close(false, false);
  auto bytes = output->Finish().ValueOrDie();
  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 4 << 20);
  BudgetResource resource(budget); std::pmr::vector<int16_t> levels(&resource);
  for (int mode : {0, 1, 2}) {
    parquet_scan::ReadAheadPolicy policy;
    policy.Observe(mode ? std::chrono::milliseconds{1} : std::chrono::microseconds{1});
    policy.Observe(mode == 2 ? std::chrono::milliseconds{1} : std::chrono::microseconds{1});
    policy.Observe(mode == 1 ? std::chrono::milliseconds{1} : std::chrono::microseconds{1});
    parquet_scan::PageInput input(budget, 0, bytes->size());
    if (policy.preferred()) input.EnableReadAhead();
    parquet_scan::ZstdDecoder decoder(budget);
    parquet_scan::ColumnReader column(budget, decoder, Type::Int64, false, 160000,
                                     parquet_scan::Codec::Uncompressed, {8, false});
    uint64_t rows = 0, sum = 0; int reads = 0;
    while (rows < 160000) {
      auto decode_bytes = std::numeric_limits<std::size_t>::max();
      while (!column.Prepare(input, decode_bytes)) {
        const auto range = input.read_buffer();
        CHECK(input.read_offset() >= 0 && input.read_offset() + range.size() <= bytes->size());
        CHECK(range.size() <= (512 << 10));
        std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
        input.CompleteRead(); ++reads;
      }
      const auto count = column.BatchSize();
      const auto decoded = column.Read(count, levels);
      for (std::size_t i = 0; i < count; ++i) {
        int64_t value; std::memcpy(&value, decoded.values.data() + i * sizeof(int64_t), sizeof(value));
        CHECK(value == static_cast<int64_t>((rows + i) % 20000));
        sum += value;
      }
      rows += count;
    }
    CHECK(sum == 1599920000 && rows == 160000);
#if defined(__APPLE__)
    CHECK(reads == (mode == 2 ? 4 : 9));
#else
    CHECK(reads == 9);
#endif
  }
}

void BoundedPageInput() {
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->data_pagesize(512 << 10)->max_rows_per_page(20000);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  std::vector<int64_t> values(262144);
  for (std::size_t i = 0; i < values.size(); ++i) values[i] = i;
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(values.size(), nullptr, nullptr, values.data());
  group->Close(); writer->Close();
  auto file = std::make_shared<ObservedFile>();
  file->bytes = output->Finish().ValueOrDie();
  CHECK(file->bytes->size() > (2 << 20));
  std::vector<Table> retained;
  for (bool materialize : {false, true}) {
    auto runtime = RuntimeAccess::Make({1, 1, 1 << 20}, MakeCpu);
    Session session(runtime, 768 << 10);
    file->planned = false;
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->planned = true;
    // One page plus lookahead fits; allocating a second full window does not.
    CHECK(Values(query.Select({Col("x").Sum()}).Collect({256 << 10, 1})) ==
          (std::vector<Cell>{34359607296LL}));
    auto stream = (materialize ? query.Select({Col("x").Add(Lit(int64_t{1}))}) : query)
        .Stream({{}, 1});
    std::vector<Batch> batches;
    while (auto batch = stream.Next()) batches.push_back(*batch);
    retained.push_back(Table::FromBatches(stream.schema(), std::move(batches)));
    CHECK(file->largest_read <= (256 << 10));
    CHECK(runtime->stats().held_bytes > (2 << 20));
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
  for (std::size_t mode = 0; mode < retained.size(); ++mode) {
    const auto actual = Values(retained[mode]);
    CHECK(actual.size() == values.size());
    for (std::size_t i = 0; i < actual.size(); ++i)
      CHECK(actual[i] == static_cast<int64_t>(i + mode));
  }
}

void WideProjectionRetainsOutput(bool aliases, int64_t group_rows) {
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->data_pagesize(aliases ? 2 << 20 : 128 << 10)
      ->max_rows_per_page(aliases ? 131072 : 20000);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  std::vector<int64_t> values(131072);
  for (std::size_t i = 0; i < values.size(); ++i) values[i] = i;
  for (std::size_t offset = 0; offset < values.size(); offset += group_rows) {
    auto* group = writer->AppendRowGroup();
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(group_rows, nullptr, nullptr, values.data() + offset);
    group->Close();
  }
  writer->Close();
  auto file = std::make_shared<ObservedFile>(); file->bytes = output->Finish().ValueOrDie();
  if (aliases) {
    auto inspect = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(file->bytes));
    CHECK(inspect->metadata()->num_row_groups() == values.size() / group_rows);
    for (int g = 0; g < inspect->metadata()->num_row_groups(); ++g) {
      auto group_metadata = inspect->metadata()->RowGroup(g);
      auto column_metadata = group_metadata->ColumnChunk(0);
      int pages = 0;
      for (const auto& stat : column_metadata->encoding_stats())
        if (stat.page_type == parquet::PageType::DATA_PAGE || stat.page_type == parquet::PageType::DATA_PAGE_V2)
          pages += stat.count;
      CHECK(pages == 1);
    }
  }
  std::optional<Table> retained;
  {
    auto runtime = RuntimeAccess::Make({1, 1, 16 << 20}, MakeCpu);
    Session session(runtime, 8 << 20);
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->planned = true;
    std::vector<Expr> projections;
    for (int64_t c = 1; c <= 56; ++c)
      projections.push_back((aliases ? Col("x") : Col("x").Add(Lit(c))).Alias("v" + std::to_string(c)));
    auto stream = query.Select(std::move(projections)).Stream({{}, 1});
    std::vector<Batch> batches;
    while (auto batch = stream.Next()) batches.push_back(*batch);
    retained = Table::FromBatches(stream.schema(), std::move(batches));
    if (aliases) CHECK(runtime->stats().held_bytes < (2 << 20));
    else CHECK(runtime->stats().held_bytes > (16 << 20));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  file.reset();
  CHECK(retained->num_rows() == 131072);
  const auto first = Values(*retained, 0), last = Values(*retained, 55);
  CHECK(first.front() == (aliases ? 0 : 1) && first.back() == (aliases ? 131071 : 131072));
  CHECK(last.front() == (aliases ? 0 : 56) && last.back() == (aliases ? 131071 : 131127));
  int64_t first_sum = 0, last_sum = 0;
  for (std::size_t i = 0; i < first.size(); ++i) {
    CHECK(first[i] == static_cast<int64_t>(i + (aliases ? 0 : 1)));
    CHECK(last[i] == static_cast<int64_t>(i + (aliases ? 0 : 56)));
    first_sum += *first[i]; last_sum += *last[i];
  }
  CHECK(first_sum == (aliases ? 8589869056LL : 8590000128LL));
  CHECK(last_sum == (aliases ? 8589869056LL : 8597209088LL));
}

void BorrowedRequiredPages() {
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->data_pagesize(512 * 1024)->max_rows_per_page(20000);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  auto* column = static_cast<parquet::Int64Writer*>(group->NextColumn());
  std::vector<int64_t> values(98321);
  for (std::size_t i = 0; i < values.size(); ++i) values[i] = i;
  column->WriteBatch(values.size(), nullptr, nullptr, values.data());
  group->Close(); writer->Close();
  auto file = std::make_shared<ObservedFile>();
  file->bytes = output->Finish().ValueOrDie();
  std::optional<Table> retained;
  {
    auto runtime = RuntimeAccess::Make({1, 1, 8 << 20}, MakeCpu);
    // Room for the immutable chunk and descriptors, but not another 32K values.
    Session session(runtime, file->bytes->size() + (128 << 10));
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->planned = true;
    retained = query.Collect({{}, 1});
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
    CHECK(file->largest_read <= (256 << 10));
  }
  // Reading later pages and destroying every cursor/runtime must not invalidate views.
  const auto actual = Values(*retained);
  CHECK(actual.size() == 98321);
  for (std::size_t i = 0; i < actual.size(); ++i) CHECK(actual[i] == static_cast<int64_t>(i));
}

void StreamBackpressure() {
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->data_pagesize(1 << 20)->max_rows_per_page(50000);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  std::vector<int64_t> values(40000);
  for (std::size_t row = 0; row < values.size(); ++row) values[row] = row;
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(values.size(), nullptr, nullptr, values.data());
  group->Close(); writer->Close();
  auto file = std::make_shared<ObservedFile>(); file->bytes = output->Finish().ValueOrDie();
  auto inspect = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(file->bytes));
  auto first_group = inspect->metadata()->RowGroup(0);
  auto first_column = first_group->ColumnChunk(0);
  int data_pages = 0;
  for (const auto& stat : first_column->encoding_stats())
    if (stat.page_type == parquet::PageType::DATA_PAGE || stat.page_type == parquet::PageType::DATA_PAGE_V2)
      data_pages += stat.count;
  CHECK(data_pages == 1);
  std::optional<Table> retained;
  {
    auto runtime = RuntimeAccess::Make({1, 1, 8 << 20}, MakeCpu);
    Session session(runtime, 600 << 10);
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->planned = true;
    auto stream = query.Select({Col("x").Add(Lit(int64_t{1}))}).Stream({{}, 1});
    CHECK(stream.WaitFor(std::chrono::seconds{2}));
    // One prepared page spans both CPU quanta. Let the producer settle before
    // pulling, so a second undelivered output cannot rely on a fast consumer.
    cpu->Drain();
    std::vector<Batch> batches;
    while (auto batch = stream.Next()) batches.push_back(*batch);
    retained = Table::FromBatches(stream.schema(), std::move(batches));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
  }
  const auto actual = Values(*retained);
  CHECK(actual.size() == 40000);
  for (std::size_t row = 0; row < actual.size(); ++row)
    CHECK(actual[row] == static_cast<int64_t>(row + 1));
}

void MalformedFlatPages() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor;
  descriptor.Init(schema);
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  BudgetResource resource(budget);
  std::pmr::vector<int16_t> levels(&resource);
  std::pmr::vector<uint32_t> indices(&resource);
  const int64_t value = 7;
  auto payload = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(&value), sizeof(value));
  for (int test = 0; test < 10; ++test) {
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
        parquet::default_writer_properties(), descriptor.Column(0));
    auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
    if (test == 9) {
      // The negative dictionary count from ARROW-RS-GH-6229 is type-independent.
      parquet::DictionaryPage dictionary(payload, -1, parquet::Encoding::PLAIN);
      writer->WriteDictionaryPage(dictionary);
    } else if (test >= 3 && test < 8) {
      parquet::DictionaryPage dictionary(payload, 1, parquet::Encoding::PLAIN);
      writer->WriteDictionaryPage(dictionary);
      // Invalid indices, widths, headers and truncated packed payloads.
      const std::vector<std::vector<uint8_t>> malformed = {
          {2, 4, 3}, {33, 4, 0}, {3, 3, 0x88}, {1, 0}, {32, 4, 255, 255, 255, 255}};
      const auto& encoded = malformed[test - 3];
      auto bad_indices = std::make_shared<arrow::Buffer>(encoded.data(), encoded.size());
      parquet::DataPageV1 page(bad_indices, 2, parquet::Encoding::RLE_DICTIONARY,
          parquet::Encoding::RLE, parquet::Encoding::RLE, encoded.size());
      writer->WriteDataPage(page);
    } else if (test == 2) {
      // Flat columns must declare the same number of rows and level entries.
      parquet::DataPageV2 page(payload, 2, 0, 1, parquet::Encoding::PLAIN, 0, 0, sizeof(value));
      writer->WriteDataPage(page);
    } else {
      // The page either overstates the column's rows, or has too few value bytes.
      parquet::DataPageV1 page(payload, test == 0 ? 3 : 2, parquet::Encoding::PLAIN,
          parquet::Encoding::RLE, parquet::Encoding::RLE, sizeof(value));
      writer->WriteDataPage(page);
    }
    writer->Close(false, false);
    auto bytes = output->Finish().ValueOrDie();
    for (const bool discard : {false, true}) {
      bool rejected = false;
      try {
        // Case 8 supplies a non-ZSTD body to a column declared as compressed.
        parquet_scan::ZstdDecoder decoder(budget);
        parquet_scan::ColumnReader column(budget, decoder, Type::Int64, false,
            2, test == 8 ? parquet_scan::Codec::Zstd : parquet_scan::Codec::Uncompressed, {8, false});
        parquet_scan::PageInput input(budget, 0, bytes->size());
        auto decode_bytes = std::numeric_limits<std::size_t>::max();
        while (!column.Prepare(input, decode_bytes)) {
          const auto range = input.read_buffer();
          CHECK(input.read_offset() + range.size() <= bytes->size());
          std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
          input.CompleteRead();
        }
        if (discard) column.ReadSelected(2, {}, levels, indices);
        else column.Read(2, levels);
      } catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    }
  }
}

void RepeatedDictionaryIds() {
  for (unsigned width = 0; width <= 32; ++width) {
    const auto bytes = (width + 7) / 8;
    const auto id = 0xfedcba97u & uint32_t((uint64_t{1} << width) - 1);
    // Two consecutive runs. Leave no padding after the second value.
    std::vector<uint8_t> wire{6};
    wire.resize(1 + bytes);
    wire.push_back(8);
    for (unsigned i = 0; i < bytes; ++i) wire.push_back(id >> (8 * i));
    parquet_scan::RleDecoder decoder;
    decoder.Reset(wire, width);
    CHECK(!decoder.ReadRepeated(4));
    CHECK(decoder.ReadRepeated(2) == 0);
    std::array<uint32_t, 5> ids;
    decoder.Read(ids);
    CHECK((ids == std::array<uint32_t, 5>{0, id, id, id, id}));
    CHECK(decoder.finished());
    decoder.Reset(wire, width);
    decoder.Skip(3);
    CHECK(decoder.ReadRepeated(4) == id);
    CHECK(decoder.finished());
    if (!bytes) continue;
    auto reject = [&] {
      decoder.Reset(wire, width);
      bool rejected = false;
      try { decoder.Skip(7); }
      catch (const EngineError& e) { rejected = e.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    };
    if (width % 8) {
      wire.back() |= 0x80;
      reject();
    }
    wire.pop_back();
    reject();
  }
}

void FlatLevelFraming() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::OPTIONAL, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor;
  descriptor.Init(schema);
  // Nine levels: 1,1,0,1,0,0,0,0,1. Legacy packs MSB first; hybrid packs LSB first.
  for (int mode = 0; mode < 3; ++mode) {
    std::vector<uint8_t> encoded = mode == 0 ? std::vector<uint8_t>{0xd0, 0x80} :
        mode == 1 ? std::vector<uint8_t>{3, 0, 0, 0, 5, 0x0b, 1} :
                    std::vector<uint8_t>{5, 0x0b, 1};
    const auto level_bytes = encoded.size();
    const int64_t values[] = {11, 22, 33, 44};
    encoded.resize(level_bytes + sizeof(values));
    std::memcpy(encoded.data() + level_bytes, values, sizeof(values));
    auto payload = std::make_shared<arrow::Buffer>(encoded.data(), encoded.size());
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
        parquet::default_writer_properties(), descriptor.Column(0));
    auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
    if (mode == 2) {
      parquet::DataPageV2 page(payload, 9, 5, 9, parquet::Encoding::PLAIN, level_bytes, 0, encoded.size());
      writer->WriteDataPage(page);
    } else {
      parquet::DataPageV1 page(payload, 9, parquet::Encoding::PLAIN,
          mode == 0 ? parquet::Encoding::BIT_PACKED : parquet::Encoding::RLE,
          parquet::Encoding::RLE, encoded.size());
      writer->WriteDataPage(page);
    }
    writer->Close(false, false);
    auto bytes = output->Finish().ValueOrDie();
    auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
    BudgetResource resource(budget);
    std::pmr::vector<int16_t> levels(&resource);
    std::pmr::vector<uint32_t> indices(&resource);
    parquet_scan::ZstdDecoder decoder(budget);
    parquet_scan::ColumnReader column(budget, decoder, Type::Int64, true, 9, parquet_scan::Codec::Uncompressed, {8, false});
    parquet_scan::PageInput input(budget, 0, bytes->size());
    auto decode_bytes = std::numeric_limits<std::size_t>::max();
    while (!column.Prepare(input, decode_bytes)) {
      auto range = input.read_buffer();
      std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
      input.CompleteRead();
    }
    auto first = column.Read(3, levels);
    int64_t decoded[3]; std::memcpy(decoded, first.values.data(), sizeof(decoded));
    CHECK(decoded[0] == 11 && decoded[1] == 22 && decoded[2] == 0);
    CHECK(first.validity.data()[0] == std::byte{3});
    const uint32_t selected[] = {0, 5};
    auto last = column.ReadSelected(6, selected, levels, indices);
    std::memcpy(decoded, last.values.data(), 2 * sizeof(int64_t));
    CHECK(decoded[0] == 33 && decoded[1] == 44);
    CHECK(last.validity.data()[0] == std::byte{3});
  }
}

void ZstdFrameTransitions() {
  // Literal raw Zstd frames, with a skippable frame between different block sizes.
  std::vector<std::byte> input;
  for (uint8_t value : {0x28, 0xb5, 0x2f, 0xfd, 0x20, 4, 0x21, 0, 0, 7, 11, 22, 33,
                       0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 9, 8, 7,
                       0x28, 0xb5, 0x2f, 0xfd, 0xa0, 0, 0, 4, 0}) input.push_back(std::byte(value));
  std::vector<std::byte> expected{std::byte{7}, std::byte{11}, std::byte{22}, std::byte{33}};
  for (uint32_t i = 0; i < 262144; ++i) expected.push_back(std::byte(i % 251));
  for (uint8_t last : {0, 1}) {
    input.push_back(std::byte(last)); input.push_back(std::byte{0}); input.push_back(std::byte{0x10});
    input.insert(input.end(), expected.begin() + 4 + last * 131072,
                 expected.begin() + 4 + (last + 1) * 131072);
  }
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
  {
    parquet_scan::ZstdDecoder decoder(budget);
    std::vector<std::byte> output(expected.size());
    decoder.Begin(input, output);
    std::size_t none = 0;
    CHECK(!decoder.Advance(none) && ledger->stats().working_live_bytes == 0);
    int suspensions = 0;
    for (;;) {
      std::size_t bytes = 64 << 10;
      if (decoder.Advance(bytes)) break;
      CHECK(bytes == 0 && ++suspensions < 16);
    }
    CHECK(suspensions > 0 && output == expected);
    // Reuse after completion starts another independent page without stale history.
    std::array<std::byte, 4> small{};
    decoder.Begin(std::span(input).first(13), small);
    auto bytes = std::numeric_limits<std::size_t>::max();
    CHECK(decoder.Advance(bytes));
    CHECK(std::equal(small.begin(), small.end(), expected.begin()));
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  // Literal large-window, valid-checksum, empty and zero-payload skippable frames.
  const std::vector<std::vector<uint8_t>> frames{
      {0x28, 0xb5, 0x2f, 0xfd, 0, 0xaf, 0x21, 0, 0, 7, 11, 22, 33},
      {0x28, 0xb5, 0x2f, 0xfd, 0x24, 4, 0x21, 0, 0, 7, 11, 22, 33, 99, 176, 41, 253},
      {0x28, 0xb5, 0x2f, 0xfd, 0x20, 0, 1, 0, 0},
      {0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0}};
  for (std::size_t frame = 0; frame < frames.size(); ++frame) {
    parquet_scan::ZstdDecoder decoder(budget);
    std::vector<std::byte> decoded(frame < 2 ? 4 : 0);
    decoder.Begin(std::as_bytes(std::span(frames[frame])), decoded);
    int steps = 0;
    for (;;) {
      std::size_t bytes = 1;
      if (decoder.Advance(bytes)) break;
      CHECK(bytes == 0 && ++steps < 16);
    }
    CHECK(decoded == (frame < 2 ? std::vector<std::byte>{std::byte{7}, std::byte{11},
                                                      std::byte{22}, std::byte{33}} : std::vector<std::byte>{}));
  }
  CHECK(ledger->stats().working_live_bytes == 0);
  for (int mode = 0; mode < 6; ++mode) {
    auto corrupt = input;
    std::size_t size = expected.size();
    if (mode == 0) corrupt.pop_back();
    if (mode == 1) corrupt.push_back(std::byte{1});
    if (mode == 2) --size;
    if (mode == 4) corrupt[5] = std::byte{5};  // Frame content size disagrees with its block.
    if (mode == 5) ++size;
    if (mode == 3) {
      corrupt.resize(13); corrupt[4] = std::byte{0x24};
      corrupt.insert(corrupt.end(), 4, std::byte{0});  // Incorrect frame checksum.
      size = 4;
    }
    {
      parquet_scan::ZstdDecoder decoder(budget);
      std::vector<std::byte> output(size);
      decoder.Begin(corrupt, output);
      bool invalid = false;
      try {
        auto bytes = std::numeric_limits<std::size_t>::max();
        (void)decoder.Advance(bytes);
      } catch (const EngineError& error) { invalid = error.code() == ErrorCode::Invalid; }
      CHECK(invalid);
    }
    CHECK(ledger->stats().working_live_bytes == 0);
  }
}

struct PausedCachedFile : ObservedFile {
  mutable std::atomic<bool> paused{false};
  int64_t pause_offset = 0;
  bool CanReadAvailable() const noexcept override { return true; }
  std::size_t ReadAvailable(int64_t offset, std::span<std::byte> output) const override {
    CHECK(planned && cpu->IsWorker());
    if (offset >= pause_offset && !paused.exchange(true)) { entered.count_down(); release.wait(); }
    CHECK(offset >= 0 && offset + output.size() <= bytes->size());
    std::memcpy(output.data(), bytes->data() + offset, output.size());
    return output.size();
  }
};

void CompressedPageYieldsToShortQuery() {
  struct ObservedScan : ScanPlan {
    explicit ObservedScan(std::shared_ptr<ScanPlan> source) : source(std::move(source)) {}
    std::shared_ptr<ScanPlan> source;
    mutable std::atomic<uint64_t> ready_rows{0};
    const Schema& schema() const override { return source->schema(); }
    struct State : ScanState {
      State(std::unique_ptr<ScanState> source, std::atomic<uint64_t>& rows)
          : source(std::move(source)), rows(rows) {}
      std::unique_ptr<ScanState> source;
      std::atomic<uint64_t>& rows;
      ScanResult Next(QueryState& query, std::size_t context, uint64_t max_rows,
                      ScanWork& bytes) override {
        auto result = source->Next(query, context, max_rows, bytes);
        if (result.status == ScanStatus::Ready) rows += result.rows;
        return result;
      }
      std::optional<std::span<const Column>> BorrowOutput(std::size_t context, uint32_t count) override {
        return source->BorrowOutput(context, count);
      }
      ScanOutput Hydrate(std::size_t context, uint32_t count, std::span<const uint32_t> selection) override {
        return source->Hydrate(context, count, selection);
      }
    };
    std::unique_ptr<ScanState> Open(std::shared_ptr<QueryBudget> budget,
        const ScanProjection& projection, std::size_t contexts, std::span<const ScanKeyFilter> keys) const override {
      return std::make_unique<State>(source->Open(std::move(budget), projection, contexts, keys), ready_rows);
    }
  };
  constexpr int rows = 262144;
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->compression(parquet::Compression::ZSTD)
      ->data_pagesize(2 << 20)->max_rows_per_page(rows)->write_batch_size(rows);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  std::vector<int64_t> values(rows, 0);
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(rows, nullptr, nullptr, values.data());
  group->Close(); writer->Close();
  auto file = std::make_shared<PausedCachedFile>();
  file->bytes = output->Finish().ValueOrDie();
  CHECK(file->bytes->size() < (16 << 10));
  auto runtime = RuntimeAccess::Make({1, 1, 16 << 20}, MakeCpu);
  Session session(runtime, 8 << 20);
  auto source = std::make_shared<ObservedScan>(parquet_scan::MakeScan(
      file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session))));
  auto plan = std::make_shared<BoundPlan>(BindInput(source->schema()));
  auto result = std::make_shared<OutputState>();
  file->planned = true;
  auto prepared = MakePipeline(std::make_shared<Input>(source), plan, result, false, 1, 8 << 20);
  auto long_query = RuntimeAccess::Start(RuntimeAccess::Bind(session), std::move(prepared.invoke), {},
      [result] { result->Fail(); }, 1, prepared.reservation, prepared.serial_start);
  file->entered.wait();
  bool ran_before_output = false;
  auto short_query = RuntimeAccess::Start(session, [&](QueryState&, std::size_t) {
    ran_before_output = source->ready_rows == 0;
    // This query owns the only worker. Cancel while the page decoder is
    // suspended, before it can resume and finish the scan.
    long_query->Cancel();
    return InvokeResult::Finished;
  }, 64 << 10);
  file->release.count_down();
  short_query->Wait();
  bool cancelled = false;
  try { long_query->Wait(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && ran_before_output);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void SuspendedDecoderOwnership() {
  constexpr int rows = 262144;
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64),
        parquet::schema::PrimitiveNode::Make("y", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary()->compression(parquet::Compression::ZSTD)
      ->data_pagesize(2 << 20)->max_rows_per_page(rows)->write_batch_size(rows);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  std::mt19937_64 random(1729);
  std::vector<int64_t> x(rows), y(rows, 0);
  for (auto& value : x) value = random() % 1000000000;
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(rows, nullptr, nullptr, x.data());
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(rows, nullptr, nullptr, y.data());
  group->Close(); writer->Close();
  auto file = std::make_shared<PausedCachedFile>();
  file->bytes = output->Finish().ValueOrDie();
  auto reference = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(file->bytes));
  CHECK(reference->metadata()->RowGroup(0)->ColumnChunk(0)->total_compressed_size() > (512 << 10));
  CHECK(reference->metadata()->RowGroup(0)->ColumnChunk(1)->total_compressed_size() < (16 << 10));
  file->pause_offset = reference->metadata()->RowGroup(0)->ColumnChunk(1)->data_page_offset();
  auto runtime = RuntimeAccess::Make({1, 1, 32 << 20}, MakeCpu);
  Session session(runtime, 16 << 20);
  auto source = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  auto query = QueryAccess::Make(session, std::make_shared<Input>(source))
      .Filter(Col("x").Less(Lit(int64_t{1000000000}))).Select({Col("y").Add(Lit(int64_t{7})).Sum()});
  file->planned = true;
  std::optional<Table> result;
  std::exception_ptr error;
  std::jthread collecting([&] {
    try { result.emplace(query.Collect({{}, 1})); }
    catch (...) { error = std::current_exception(); }
  });
  file->entered.wait();
  auto short_query = RuntimeAccess::Start(session, [](QueryState&, std::size_t) {
    return InvokeResult::Finished;
  }, 64 << 10);
  file->release.count_down();
  short_query->Wait();
  collecting.join();
  if (error) {
    try { std::rethrow_exception(error); }
    catch (const std::exception& failure) { std::cerr << "suspended decoder: " << failure.what() << '\n'; }
  }
  CHECK(!error);
  CHECK(Values(*result) == (std::vector<Cell>{1835008}));
  result.reset();
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
}

void DictionaryDecodeReadBoundary() {
  constexpr int rows = 262144;
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.data_pagesize(2 << 20)->max_rows_per_page(rows)->write_batch_size(rows);
  properties.compression(parquet::Compression::ZSTD);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  std::mt19937_64 random(1729);
  std::vector<int64_t> values(rows);
  for (int i = 0; i < rows; ++i) {
    const auto index = i < 32768 ? i : random() % 32768;
    values[i] = (uint64_t(index) * 2654435761ULL) % 1000000000;
  }
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(rows, nullptr, nullptr, values.data());
  group->Close(); writer->Close();
  auto file = std::make_shared<PausedCachedFile>();
  file->bytes = output->Finish().ValueOrDie();
  auto reference = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(file->bytes));
  const auto column = reference->metadata()->RowGroup(0)->ColumnChunk(0);
  CHECK(column->dictionary_page_offset() < column->data_page_offset());
  CHECK(column->total_compressed_size() > (512 << 10));
  auto runtime = RuntimeAccess::Make({1, 1, 32 << 20}, MakeCpu);
  Session session(runtime, 16 << 20);
  auto source = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  file->planned = true;
  file->release.count_down();
  auto result = QueryAccess::Make(session, std::make_shared<Input>(source))
      .Filter(Col("x").Less(Lit(int64_t{1000000000})))
      .Select({Col("x").Count()}).Collect({{}, 1});
  CHECK(Values(result) == (std::vector<Cell>{262144}));
}

void ZstdDecodeBudget() {
  for (auto codec : {parquet::Compression::UNCOMPRESSED, parquet::Compression::ZSTD}) {
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
        parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
          parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64),
          parquet::schema::PrimitiveNode::Make("y", parquet::Repetition::REQUIRED, parquet::Type::INT64),
          parquet::schema::PrimitiveNode::Make("z", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
    parquet::WriterProperties::Builder properties;
    properties.disable_dictionary()->compression(codec);
    auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
    const int64_t values[][4] = {{7, -11, 22, 33}, {0, 3, -4, 9}, {-9, 4, 6, 11}};
    for (int g = 0; g < 2; ++g) {
      auto* group = writer->AppendRowGroup();
      for (const auto& column : values)
        static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(4, nullptr, nullptr, column);
      group->Close();
    }
    writer->Close();
    auto file = std::make_shared<ObservedFile>();
    file->bytes = output->Finish().ValueOrDie();
    auto runtime = RuntimeAccess::Make({1, 1, 1 << 20}, MakeCpu);
    Session session(runtime, 256 << 10);
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto query = QueryAccess::Make(session, std::make_shared<Input>(plan))
        .Select({Col("x").Sum(), Col("y").Sum(), Col("z").Sum()});
    file->planned = true;
    bool exhausted = false;
    try {
      auto result = query.Collect({32 << 10, 1});
      CHECK(Values(result, 0) == (std::vector<Cell>{102}));
      CHECK(Values(result, 1) == (std::vector<Cell>{16}));
      CHECK(Values(result, 2) == (std::vector<Cell>{24}));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
      exhausted = true;
    }
    CHECK(exhausted == (codec == parquet::Compression::ZSTD));
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    {
      // Three simultaneous per-column workspaces would exceed this budget.
      auto result = query.Collect({256 << 10, 1});
      CHECK(Values(result, 0) == (std::vector<Cell>{102}));
      CHECK(Values(result, 1) == (std::vector<Cell>{16}));
      CHECK(Values(result, 2) == (std::vector<Cell>{24}));
    }
    CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);
    CHECK(runtime->stats().held_bytes == 0);
  }
}

void CompressedPageLeases() {
  const int64_t expected[] = {7, -11, 22, 33, 44, 55, -66, 77};
  for (const Type type : std::array<Type, 3>{Type::Int64, Type::Date32, Type::Decimal128(15, 2)})
    for (bool v2 : {false, true}) {
      const uint8_t width = type == Type::Date32 ? 4 : 8;
      auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
          parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED,
              width == 4 ? parquet::Type::INT32 : parquet::Type::INT64)});
      parquet::SchemaDescriptor descriptor; descriptor.Init(schema);
      auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
      auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
          parquet::default_writer_properties(), descriptor.Column(0));
      auto writer = parquet::PageWriter::Open(output, parquet::Compression::ZSTD, metadata.get());
      for (int page = 0; page < 2; ++page) {
        std::array<uint8_t, 32> raw{};
        for (int row = 0; row < 4; ++row) {
          const int64_t value = expected[page * 4 + row];
          if (width == 4) {
            const int32_t small = value; std::memcpy(raw.data() + row * width, &small, width);
          } else std::memcpy(raw.data() + row * width, &value, width);
        }
        const arrow::Buffer values(raw.data(), 4 * width);
        auto compressed = arrow::AllocateResizableBuffer(0).ValueOrDie();
        writer->Compress(values, compressed.get());
        std::shared_ptr<arrow::Buffer> payload = std::move(compressed);
        if (v2) {
          parquet::DataPageV2 data(payload, 4, 0, 4, parquet::Encoding::PLAIN,
              0, 0, 4 * width, true);
          writer->WriteDataPage(data);
        } else {
          parquet::DataPageV1 data(payload, 4, parquet::Encoding::PLAIN,
              parquet::Encoding::RLE, parquet::Encoding::RLE, 4 * width);
          writer->WriteDataPage(data);
        }
      }
      writer->Close(false, false);
      auto bytes = output->Finish().ValueOrDie();
      auto ledger = std::make_shared<MemoryLedger>();
      std::array<Column, 3> retained;
      {
        auto input_budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 20);
        // Input and codec scratch are separate; two decoded pages fit without value copies.
        auto budget = std::make_shared<QueryBudget>(ledger, 8 * width);
        parquet_scan::PageInput input(input_budget, 0, bytes->size());
        parquet_scan::ZstdDecoder decoder(input_budget);
        parquet_scan::ColumnReader reader(budget, decoder, type, false, 8,
            parquet_scan::Codec::Zstd, {width, false});
        std::pmr::vector<int16_t> levels;
        std::pmr::vector<uint32_t> indices;
        for (int page = 0; page < 2; ++page) {
          auto decode_bytes = std::numeric_limits<std::size_t>::max();
          while (!reader.Prepare(input, decode_bytes)) {
            auto range = input.read_buffer();
            std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
            input.CompleteRead();
          }
          if (page == 0) {
            retained[0] = reader.Read(1, levels);
            const uint32_t selected[] = {0, 1, 2};
            retained[1] = reader.ReadSelected(3, selected, levels, indices);
          } else retained[2] = reader.Read(4, levels);
        }
        for (const auto& column : retained) column.values.Export();
      }
      CHECK(ledger->stats().working_live_bytes == 0 && ledger->stats().active_reserved_bytes == 0);
      CHECK(ledger->stats().held_bytes == 8 * width);
      int row = 0;
      for (const auto& column : retained) {
        CHECK(column.validity.size() == 0);
        for (std::size_t offset = 0; offset < column.values.size(); offset += width) {
          int64_t actual;
          if (width == 4) {
            int32_t small; std::memcpy(&small, column.values.data() + offset, width); actual = small;
          } else std::memcpy(&actual, column.values.data() + offset, width);
          CHECK(actual == expected[row++]);
        }
      }
      CHECK(row == 8);
      retained[0] = {}; CHECK(ledger->stats().held_bytes == 8 * width);
      retained[1] = {}; CHECK(ledger->stats().held_bytes == 4 * width);
      retained[2] = {}; CHECK(ledger->stats().held_bytes == 0);
    }
}

void SelectedPlainStringBudget() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("s", parquet::Repetition::OPTIONAL, parquet::Type::BYTE_ARRAY)});
  parquet::SchemaDescriptor descriptor;
  descriptor.Init(schema);
  // One packed group of levels, followed by "x", null, "", "ab", null, "z".
  const uint8_t data[]{3, 0x2d, 1,0,0,0,'x', 0,0,0,0, 2,0,0,0,'a','b', 1,0,0,0,'z'};
  auto payload = std::make_shared<arrow::Buffer>(data, sizeof(data));
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
      parquet::default_writer_properties(), descriptor.Column(0));
  auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
  parquet::DataPageV2 page(payload, 6, 2, 6, parquet::Encoding::PLAIN, 2, 0, sizeof(data));
  writer->WriteDataPage(page);
  writer->Close(false, false);
  auto bytes = output->Finish().ValueOrDie();
  for (auto type : {Type::Utf8, Type::LargeUtf8()}) {
    auto ledger = std::make_shared<MemoryLedger>();
    auto input_budget = std::make_shared<QueryBudget>(ledger, 4096);
    parquet_scan::PageInput input(input_budget, 0, bytes->size());
    // The reader has room for five offsets, three bytes and one validity byte.
    auto budget = std::make_shared<QueryBudget>(ledger, 5 * type.offset_width() + 4);
    parquet_scan::ZstdDecoder decoder(budget);
    parquet_scan::ColumnReader reader(budget, decoder, type, true, 6,
                                      parquet_scan::Codec::Uncompressed, {0, false});
    size_t quantum = SIZE_MAX;
    while (!reader.Prepare(input, quantum)) {
      auto dest = input.read_buffer();
      std::memcpy(dest.data(), bytes->data() + input.read_offset(), dest.size());
      input.CompleteRead();
    }
    std::pmr::vector<int16_t> levels;
    std::pmr::vector<uint32_t> indices;
    auto result = reader.ReadSelected(6, std::array<uint32_t, 4>{1, 2, 3, 5}, levels, indices);
    CHECK(!StringAt(result, 0));
    CHECK(StringAt(result, 1) == "");
    CHECK(StringAt(result, 2) == "ab");
    CHECK(StringAt(result, 3) == "z");
  }
}

void NullableReadPayloadBudget() {
  constexpr uint32_t rows = 1031, missing = 14;
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::OPTIONAL, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor; descriptor.Init(schema);
  for (int mode = 0; mode < 3; ++mode) for (bool selected : {false, true})
    for (bool has_null : {false, true}) {
      std::vector<uint8_t> definitions;
      if (mode == 1) {
        definitions.assign((rows + 7) / 8, 255);
        if (has_null) definitions[missing / 8] &= ~(1U << (7 - missing % 8));
      } else {
        auto run = [&](uint32_t count, uint8_t value) {
          uint32_t header = count * 2;
          while (header >= 128) { definitions.push_back(uint8_t(header) | 128); header >>= 7; }
          definitions.push_back(uint8_t(header)); definitions.push_back(value);
        };
        if (has_null) { run(missing, 1); run(1, 0); run(rows - missing - 1, 1); }
        else run(rows, 1);
      }
      std::vector<uint8_t> encoded;
      if (mode == 0) {
        const uint32_t size = definitions.size();
        encoded.resize(4); std::memcpy(encoded.data(), &size, 4);
      }
      encoded.insert(encoded.end(), definitions.begin(), definitions.end());
      for (uint32_t row = 0; row < rows; ++row) if (!has_null || row != missing) {
        const int64_t value = int64_t(row) * 3 - 7;
        const auto position = encoded.size(); encoded.resize(position + 8);
        std::memcpy(encoded.data() + position, &value, 8);
      }
      auto payload = std::make_shared<arrow::Buffer>(encoded.data(), encoded.size());
      auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
      auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
          parquet::default_writer_properties(), descriptor.Column(0));
      auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
      if (mode == 2) {
        parquet::DataPageV2 page(payload, rows, has_null ? 1 : 0, rows,
            parquet::Encoding::PLAIN, definitions.size(), 0, encoded.size());
        writer->WriteDataPage(page);
      } else {
        parquet::DataPageV1 page(payload, rows, parquet::Encoding::PLAIN,
            mode == 1 ? parquet::Encoding::BIT_PACKED : parquet::Encoding::RLE,
            parquet::Encoding::RLE, encoded.size());
        writer->WriteDataPage(page);
      }
      writer->Close(false, false);
      auto bytes = output->Finish().ValueOrDie();
      const auto count = selected ? (rows + 1) / 2 : rows;
      // Isolate the decoder's actual output allocations from its already-read input.
      auto ledger = std::make_shared<MemoryLedger>();
      auto input_budget = std::make_shared<QueryBudget>(ledger, 1 << 20);
      auto budget = std::make_shared<QueryBudget>(ledger, count * 8 + (has_null ? (count + 7) / 8 : 0));
      parquet_scan::PageInput input(input_budget, 0, bytes->size());
      parquet_scan::ZstdDecoder decoder(budget);
      parquet_scan::ColumnReader reader(budget, decoder, Type::Int64, true, rows,
          parquet_scan::Codec::Uncompressed, {8, false});
      auto decode_bytes = std::numeric_limits<std::size_t>::max();
      while (!reader.Prepare(input, decode_bytes)) {
        auto range = input.read_buffer();
        std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size()); input.CompleteRead();
      }
      std::pmr::vector<int16_t> levels;
      std::pmr::vector<uint32_t> indices;
      std::vector<uint32_t> selection;
      for (uint32_t row = 0; row < rows; row += 2) selection.push_back(row);
      auto column = selected ? reader.ReadSelected(rows, selection, levels, indices) : reader.Read(rows, levels);
      CHECK(column.values.size() == count * 8);
      // An all-present RLE run can borrow the PLAIN input for a full read.
      // Legacy packed levels and a sparse selection both materialize values.
      const bool borrowed = std::endian::native == std::endian::little && !selected && !has_null && mode != 1;
      CHECK(budget->state()->Used() == (borrowed ? 0 : count * 8 + (has_null ? (count + 7) / 8 : 0)));
      for (uint32_t i = 0; i < count; ++i) {
        const auto row = selected ? selection[i] : i;
        int64_t actual; std::memcpy(&actual, column.values.data() + i * 8, 8);
        const bool valid = column.validity.size() == 0 ||
            (uint8_t(column.validity.data()[i / 8]) & (1U << (i % 8)));
        CHECK(valid == (!has_null || row != missing));
        CHECK(actual == (valid ? int64_t(row) * 3 - 7 : 0));
      }
    }
}

void NonminimalPageHeader() {
  // Literal V1 page with a ten-byte varint0 for the page type and values17,-9.
  std::vector<uint8_t> bytes{0x15};
  bytes.insert(bytes.end(), 9, 0x80);
  const uint8_t tail[]{0, 0x15, 32, 0x15, 32, 0x2c, 0x15, 4, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0,
      17, 0, 0, 0, 0, 0, 0, 0, 0xf7, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff};
  bytes.insert(bytes.end(), std::begin(tail), std::end(tail));
  auto buffer = arrow::Buffer::FromString(std::string(reinterpret_cast<const char*>(bytes.data()), bytes.size()));
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor; descriptor.Init(schema);
  auto reference = parquet::PageReader::Open(std::make_shared<arrow::io::BufferReader>(buffer),
      2, parquet::Compression::UNCOMPRESSED, parquet::ReaderProperties{}, *descriptor.Column(0));
  const auto page = reference->NextPage();
  CHECK(page && page->type() == parquet::PageType::DATA_PAGE && page->size() == 16);
  int64_t expected[2]; std::memcpy(expected, page->data(), sizeof(expected));
  CHECK(expected[0] == 17 && expected[1] == -9);

  auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), 1 << 16);
  BudgetResource resource(budget);
  std::pmr::vector<int16_t> levels(&resource);
  parquet_scan::ZstdDecoder decoder(budget);
  parquet_scan::ColumnReader column(budget, decoder, Type::Int64, false, 2,
                                   parquet_scan::Codec::Uncompressed, {8, false});
  parquet_scan::PageInput input(budget, 0, buffer->size());
  auto decode_bytes = std::numeric_limits<std::size_t>::max();
  while (!column.Prepare(input, decode_bytes)) {
    auto range = input.read_buffer();
    CHECK(input.read_offset() + range.size() <= buffer->size());
    std::memcpy(range.data(), buffer->data() + input.read_offset(), range.size());
    input.CompleteRead();
  }
  const auto decoded = column.Read(2, levels);
  int64_t actual[2]; std::memcpy(actual, decoded.values.data(), sizeof(actual));
  CHECK(actual[0] == 17 && actual[1] == -9);
}

void PageFramingBoundaries() {
  auto schema = parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
      parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)});
  parquet::SchemaDescriptor descriptor;
  descriptor.Init(schema);
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto metadata = parquet::ColumnChunkMetaDataBuilder::Make(
      parquet::default_writer_properties(), descriptor.Column(0));
  auto writer = parquet::PageWriter::Open(output, parquet::Compression::UNCOMPRESSED, metadata.get());
  const int64_t values[] = {11, 17};
  auto payload = std::make_shared<arrow::Buffer>(reinterpret_cast<const uint8_t*>(values), sizeof(values));
  // Unused statistics force header continuation beyond a coalesced read window.
  // A small body ensures the header itself requires multiple reads.
  parquet::EncodedStatistics statistics;
  statistics.set_min(std::string(600000, 'x'));
  parquet::DataPageV1 page(payload, 2, parquet::Encoding::PLAIN,
      parquet::Encoding::RLE, parquet::Encoding::RLE, sizeof(values), statistics);
  writer->WriteDataPage(page);
  writer->Close(false, false);
  auto bytes = output->Finish().ValueOrDie();
  auto ledger = std::make_shared<MemoryLedger>();
  auto budget = std::make_shared<QueryBudget>(ledger, 2 << 20);
  BudgetResource resource(budget);
  std::pmr::vector<int16_t> levels(&resource);
  for (const int removed : {0, 1, static_cast<int>(bytes->size()) - 10}) {
    bool rejected = false;
    int reads = 0;
    try {
      parquet_scan::PageInput input(budget, 0, bytes->size() - removed);
      parquet_scan::ZstdDecoder decoder(budget);
      parquet_scan::ColumnReader column(budget, decoder, Type::Int64, false, 2,
                                      parquet_scan::Codec::Uncompressed, {8, false});
      auto decode_bytes = std::numeric_limits<std::size_t>::max();
      while (!column.Prepare(input, decode_bytes)) {
        const auto range = input.read_buffer();
        CHECK(input.read_offset() + range.size() <= bytes->size() - removed);
        std::memcpy(range.data(), bytes->data() + input.read_offset(), range.size());
        ++reads;
        input.CompleteRead();
      }
      const auto decoded = column.Read(2, levels);
      int64_t actual[2];
      std::memcpy(actual, decoded.values.data(), sizeof(actual));
      CHECK(actual[0] == 11 && actual[1] == 17);
      CHECK(reads >= 2);
    } catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
    CHECK(rejected == (removed != 0));
  }
}

void SparseHydrationBudget() {
  for (const bool nullable : {false, true}) {
    auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
    auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64),
        parquet::schema::PrimitiveNode::Make("y", nullable ? parquet::Repetition::OPTIONAL : parquet::Repetition::REQUIRED,
                                           parquet::Type::INT64)}));
    parquet::WriterProperties::Builder properties;
    properties.disable_dictionary()->data_pagesize(2 << 20)->max_rows_per_page(32768);
    auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
    auto* group = writer->AppendRowGroup();
    std::vector<int64_t> x(32768), y(32768, 7);
    std::vector<int16_t> present(32768, 1);
    for (std::size_t i = 0; i < x.size(); ++i) x[i] = i;
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(x.size(), nullptr, nullptr, x.data());
    static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(y.size(), nullable ? present.data() : nullptr, nullptr, y.data());
    group->Close(); writer->Close();
    auto file = std::make_shared<ObservedFile>();
    file->bytes = output->Finish().ValueOrDie();
    auto runtime = RuntimeAccess::Make({1, 1, 8 << 20}, MakeCpu);
    // Encoded chunks plus selection/level scratch fit. Nullable y must hydrate only
    // survivors; borrowable y must not allocate a redundant compacted input.
    Session session(runtime, file->bytes->size() + ((nullable ? 240 : 192) << 10));
    auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
    auto scan = QueryAccess::Make(session, std::make_shared<Input>(plan));
    file->planned = true;
    auto result = scan.Filter(Col("x").Less(Lit(int64_t{nullable ? 3 : 16384})))
        .Select({nullable ? Col("y") : Col("y").Sum()}).Collect({{}, 1});
    CHECK(Values(result) == (nullable ? std::vector<Cell>{7, 7, 7} : std::vector<Cell>{114688}));
    CHECK(file->data_reads > 0);
    CHECK(runtime->stats().working_live_bytes == 0);
  }
}

void FooterInterpretation() {
  namespace format = quixote::detail::parquet_format;
  namespace thrift = quixote_thrift::thrift;
  using Transport = thrift::transport::TMemoryBuffer;
  using Protocol = thrift::protocol::TCompactProtocolT<Transport>;
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::REQUIRED, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.disable_dictionary();
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  auto* group = writer->AppendRowGroup();
  const int64_t values[] = {1, 2, 3};
  static_cast<parquet::Int64Writer*>(group->NextColumn())->WriteBatch(3, nullptr, nullptr, values);
  group->Close(); writer->Close();
  auto bytes = output->Finish().ValueOrDie();
  uint32_t footer_size = 0;
  for (int i = 0; i < 4; ++i) footer_size |= uint32_t(bytes->data()[bytes->size() - 8 + i]) << (8 * i);
  const auto footer_start = bytes->size() - 8 - footer_size;
  auto input = std::make_shared<Transport>(const_cast<uint8_t*>(bytes->data()) + footer_start,
                                          footer_size, Transport::OBSERVE);
  Protocol protocol(input);
  format::FileMetaData original;
  original.read(&protocol);
  for (int test = 0; test < 25; ++test) {
    auto metadata = original;
    auto& field = metadata.schema[1];
    auto& chunk = metadata.row_groups[0].columns[0].meta_data;
    std::optional<ErrorCode> expected;
    switch (test) {
      case 0: break;
      case 1: metadata.version = 2; break;
      case 2: field.__set_converted_type(format::ConvertedType::INT_64); break;
      case 3: {
        format::IntType integer; integer.__set_bitWidth(64); integer.__set_isSigned(true);
        format::LogicalType logical; logical.__set_INTEGER(integer);
        field.__set_logicalType(logical);
        break;
      }
      case 4: chunk.path_in_schema[0] = "wrong"; expected = ErrorCode::Invalid; break;
      case 5: chunk.type = format::Type::INT32; expected = ErrorCode::Invalid; break;
      case 6: metadata.row_groups[0].columns.clear(); expected = ErrorCode::Invalid; break;
      case 7: field.__isset.repetition_type = false; expected = ErrorCode::Invalid; break;
      case 8: metadata.row_groups[0].num_rows = -1; expected = ErrorCode::Invalid; break;
      case 9: chunk.num_values = 4; expected = ErrorCode::Invalid; break;
      case 10: field.__set_converted_type(format::ConvertedType::UINT_64); break;
      case 11: field.__set_repetition_type(format::FieldRepetitionType::REPEATED); expected = ErrorCode::Invalid; break;
      case 12: field.__set_converted_type(format::ConvertedType::TIMESTAMP_MICROS); break;
      case 13: metadata.schema[0].num_children = 2; expected = ErrorCode::Invalid; break;
      case 14: metadata.version = 3; expected = ErrorCode::NotImplemented; break;
      case 15: {
        format::IntType integer; integer.__set_bitWidth(64); integer.__set_isSigned(false);
        format::LogicalType logical; logical.__set_INTEGER(integer);
        field.__set_logicalType(logical);
        break;
      }
      case 16: metadata.row_groups[0].columns[0].__isset.meta_data = false; expected = ErrorCode::Invalid; break;
      case 17: field.__set_type(static_cast<format::Type::type>(-7)); expected = ErrorCode::Invalid; break;
      case 18: field.__set_type(static_cast<format::Type::type>(std::numeric_limits<int32_t>::max())); expected = ErrorCode::Invalid; break;
      case 19: chunk.type = static_cast<format::Type::type>(-7); expected = ErrorCode::Invalid; break;
      case 20: field.__set_repetition_type(static_cast<format::FieldRepetitionType::type>(-7)); expected = ErrorCode::Invalid; break;
      case 21: field.__set_repetition_type(static_cast<format::FieldRepetitionType::type>(std::numeric_limits<int32_t>::max())); expected = ErrorCode::Invalid; break;
      case 22: field.__set_converted_type(static_cast<format::ConvertedType::type>(-7)); expected = ErrorCode::NotImplemented; break;
      case 23: chunk.__set_codec(static_cast<format::CompressionCodec::type>(-7)); expected = ErrorCode::NotImplemented; break;
      case 24: chunk.__set_encodings({static_cast<format::Encoding::type>(std::numeric_limits<int32_t>::max())}); expected = ErrorCode::NotImplemented; break;
    }
    auto encoded = std::make_shared<Transport>();
    Protocol encoder(encoded); metadata.write(&encoder);
    uint8_t* footer; uint32_t length; encoded->getBuffer(&footer, &length);
    auto rebuilt = arrow::io::BufferOutputStream::Create().ValueOrDie();
    CHECK(rebuilt->Write(bytes->data(), footer_start).ok());
    CHECK(rebuilt->Write(footer, length).ok());
    uint8_t trailer[] = {uint8_t(length), uint8_t(length >> 8), uint8_t(length >> 16), uint8_t(length >> 24), 'P', 'A', 'R', '1'};
    CHECK(rebuilt->Write(trailer, sizeof(trailer)).ok());
    auto file = std::make_shared<ObservedFile>();
    file->bytes = rebuilt->Finish().ValueOrDie();
    auto runtime = RuntimeAccess::Make({1, 1, 4 << 20}, MakeCpu);
    Session session(runtime, 1 << 20);
    std::optional<ErrorCode> actual;
    try {
      auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
      file->planned = true;
      auto result = QueryAccess::Make(session, std::make_shared<Input>(plan)).Collect({{}, 1});
      const auto type = test == 10 || test == 15 ? Type::UInt64 : test == 12 ? Type::TimestampUtc() : Type::Int64;
      CHECK(result.schema().fields[0].type == type);
      CHECK(Values(result) == (std::vector<Cell>{1, 2, 3}));
    } catch (const EngineError& error) { actual = error.code(); }
    if (actual != expected)
      throw std::runtime_error("unexpected result for footer case " + std::to_string(test));
    if (expected == ErrorCode::Invalid && test != 9 && test != 11) {
      file->planned = false;
      bool rejected = false;
      try { (void)parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)),
                                       std::vector<std::string>{}); }
      catch (const EngineError& error) { rejected = error.code() == ErrorCode::Invalid; }
      CHECK(rejected);
    }
    CHECK(runtime->stats().working_live_bytes == 0);
    CHECK(runtime->stats().active_reserved_bytes == 0);
  }
}

int main() {
  RUN(DictionaryDecodeReadBoundary());
  RUN(SuspendedDecoderOwnership());
  RUN(ZstdFrameTransitions());
  RUN(CompressedPageYieldsToShortQuery());
  RUN(InitialScanAdmission());
  RUN(ZstdDecodeBudget());
  RUN(CompressedPageLeases());
  RUN(SelectedPlainStringBudget());
  RUN(NullableReadPayloadBudget());
  RUN(CachedReads());
  RUN(NonminimalPageHeader());
  RUN(DeltaIntegerPages());
  RUN(DeltaDefinitionCount());
  RUN(ColumnProjection());
  RUN(DateMetadata());
  RUN(DecimalMetadata());
  RUN(DecimalPages());
  RUN(StreamBackpressure());
  RUN(FooterInterpretation());
  RUN(CancelBeforePageBody());
  RUN(BatchedPageInput());
  RUN(QueuedReadBuffers());
#if defined(__APPLE__)
  RUN(CoalescedColumns());
#endif
  RUN(BoundedPageInput());
  for (int64_t group_rows : {131072, 32768}) {
    RUN(WideProjectionRetainsOutput(false, group_rows));
    RUN(WideProjectionRetainsOutput(true, group_rows));
  }
  RUN(SparseHydrationBudget());
  RUN(BorrowedRequiredPages());
  RUN(MalformedFlatPages());
  RUN(RepeatedDictionaryIds());
  RUN(FlatLevelFraming());
  RUN(PageFramingBoundaries());
  auto output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto schema = std::static_pointer_cast<parquet::schema::GroupNode>(
      parquet::schema::GroupNode::Make("schema", parquet::Repetition::REQUIRED, {
        parquet::schema::PrimitiveNode::Make("x", parquet::Repetition::OPTIONAL, parquet::Type::INT64)}));
  parquet::WriterProperties::Builder properties;
  properties.compression(parquet::Compression::ZSTD)->data_pagesize(1024);
  auto writer = parquet::ParquetFileWriter::Open(output, schema, properties.build());
  for (int g = 0; g < 3; ++g) {
    auto* group = writer->AppendRowGroup();
    auto* column = static_cast<parquet::Int64Writer*>(group->NextColumn());
    const int16_t levels[] = {1, 0, 1, 1};
    const int64_t values[] = {1, 600, 3};
    for (int i = 0; i < (g == 0 ? 10000 : 1); ++i) column->WriteBatch(4, levels, nullptr, values);
    group->Close();
  }
  writer->Close();
  auto file = std::make_shared<ObservedFile>();
  file->bytes = output->Finish().ValueOrDie();
  auto runtime = RuntimeAccess::Make({1, 2, 8 << 20}, MakeCpu);
  Session session(runtime, 4 << 20);
  auto plan = parquet_scan::MakeScan(file, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  auto query = QueryAccess::Make(session, std::make_shared<Input>(plan))
      .Filter(Col("x").Less(Lit(int64_t{512}))).Select({Col("x").Add(Lit(int64_t{10})).Alias("y")});
  file->planned = true; file->delay = true;
  auto stream = query.Stream({{}, 3});
  file->entered.wait();
  const Schema short_schema{{{"z", Type::Int64, false, {}}}, {}};
  CHECK(Values(session.FromTable(Table::FromBatches(short_schema,
      {FixtureBatch(short_schema, {{7}})})).Collect()) == (std::vector<Cell>{7}));
  file->release.count_down();
  std::vector<Batch> batches;
  while (auto batch = stream.Next()) batches.push_back(*batch);
  auto actual = Values(Table::FromBatches(stream.schema(), batches));
  CHECK(actual.size() == 20004);
  for (std::size_t i = 0; i < actual.size(); i += 2) CHECK(actual[i] == 11 && actual[i + 1] == 13);
  auto reduced = query.Select({Col("y").Sum().Alias("sum")}).Collect({{}, 3});
  CHECK(Values(reduced) == (std::vector<Cell>{240048}));
  CHECK(runtime->stats().working_live_bytes == 0);
  CHECK(runtime->stats().active_reserved_bytes == 0);

  auto blocked = std::make_shared<ObservedFile>();
  blocked->bytes = file->bytes;
  auto blocked_plan = parquet_scan::MakeScan(blocked, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  auto blocked_query = QueryAccess::Make(session, std::make_shared<Input>(blocked_plan));
  blocked->planned = true; blocked->delay = true;
  auto collecting = QueryAccess::StartCollect(blocked_query, {{}, 1});
  blocked->entered.wait();
  session.Cancel();
  CHECK(!collecting.WaitFor(std::chrono::milliseconds{0}));
  blocked->release.count_down();
  bool cancelled = false;
  try { collecting.Finish(); }
  catch (const EngineError& error) { cancelled = error.code() == ErrorCode::Cancelled; }
  CHECK(cancelled && blocked->data_reads == 1);
  CHECK(runtime->stats().working_live_bytes == 0 && runtime->stats().active_reserved_bytes == 0);

  auto mixed_output = arrow::io::BufferOutputStream::Create().ValueOrDie();
  properties.dictionary_pagesize_limit(128);
  auto mixed_writer = parquet::ParquetFileWriter::Open(mixed_output, schema, properties.build());
  auto* group = mixed_writer->AppendRowGroup();
  auto* column = static_cast<parquet::Int64Writer*>(group->NextColumn());
  std::vector<int64_t> distinct(10000);
  for (int64_t i = 0; i < 10000; ++i) distinct[i] = i;
  std::vector<int16_t> defined(10000, 1);
  column->WriteBatch(10000, defined.data(), nullptr, distinct.data());
  group->Close(); mixed_writer->Close();
  auto mixed = std::make_shared<ObservedFile>();
  mixed->bytes = mixed_output->Finish().ValueOrDie();
  auto inspect = parquet::ParquetFileReader::Open(std::make_shared<arrow::io::BufferReader>(mixed->bytes));
  bool plain = false, dictionary = false;
  auto mixed_group = inspect->metadata()->RowGroup(0);
  auto mixed_column = mixed_group->ColumnChunk(0);
  for (const auto& stat : mixed_column->encoding_stats()) {
    if (stat.page_type == parquet::PageType::DATA_PAGE) {
      plain |= stat.encoding == parquet::Encoding::PLAIN;
      dictionary |= stat.encoding == parquet::Encoding::RLE_DICTIONARY || stat.encoding == parquet::Encoding::PLAIN_DICTIONARY;
    }
  }
  CHECK(plain && dictionary);  // Prove the fixture crosses the decoder transition.
  auto mixed_plan = parquet_scan::MakeScan(mixed, RuntimeAccess::Ledger(RuntimeAccess::Bind(session)));
  auto mixed_query = QueryAccess::Make(session, std::make_shared<Input>(mixed_plan));
  mixed->planned = true;
  CHECK(Values(mixed_query.Select({Col("x").Sum().Alias("sum")}).Collect()) == (std::vector<Cell>{49995000}));
}
