// SPDX-License-Identifier: MIT
// Vortex 0.93 exports scans as Arrow streams. Strings arrive as views and
// low-cardinality columns can arrive as dictionaries. Filtered scans can
// retain these representations until the output rows are known.
#include "vortex/source.h"

#include "interchange/internal.h"
#include "vortex/arrow_filter.h"

namespace quixote::detail::vortex {
namespace {
std::string Quoted(const std::string& path) { return "'" + path + "'"; }

// Converts each column on its own, so an unsupported column fails only when it
// is selected, and its error names it.
std::vector<FileSource::Column> ColumnsFromDtype(const SessionHandle& session, const vx_dtype* dtype,
                                                 const std::string& path) {
  if (vx_dtype_get_variant(dtype) != DTYPE_STRUCT)
    throw EngineError(ErrorCode::Type, "Vortex file " + Quoted(path) + " does not hold a struct of columns");
  interop::Owned<ArrowSchema> arrow;
  ErrorSlot error;
  if (vx_dtype_to_arrow_schema(session.get(), dtype, &arrow.value, error.out()) != 0)
    error.Check("read schema of Vortex file " + Quoted(path), ErrorCode::Type);
  std::vector<FileSource::Column> columns;
  for (int64_t i = 0; i < arrow.value.n_children; ++i) {
    ArrowSchema* child = arrow.value.children[i];
    FileSource::Column column{child->name ? child->name : ""};
    // A one-column struct that borrows the child. Its release only marks it
    // released; the child stays owned by `arrow`.
    ArrowSchema probe{};
    probe.format = "+s";
    probe.name = "";
    probe.n_children = 1;
    probe.children = &child;
    probe.release = [](ArrowSchema* self) { self->release = nullptr; };
    try {
      if (!interop::NeedsNormalize(&probe)) {
        column.field = interop::ReadSchema(&probe).fields.at(0);
      } else {
        interop::Owned<ArrowSchema> normalized;
        interop::NormalizeSchema(&probe, &normalized.value);
        column.field = interop::ReadSchema(&normalized.value).fields.at(0);
      }
    } catch (const EngineError& e) {
      column.code = e.code();
      column.error = "Vortex file " + Quoted(path) + " column " + column.name + ": " + e.what();
    }
    columns.push_back(std::move(column));
  }
  return columns;
}
}  // namespace

FileSource::FileSource(DataSourceHandle source, std::string path, std::vector<Column> columns, uint64_t rows)
    : source_(std::move(source)), path_(std::move(path)), columns_(std::move(columns)), rows_(rows) {}

const FileSource::Column* FileSource::Find(const std::string& name) const noexcept {
  for (const auto& column : columns_)
    if (column.name == name) return &column;
  return nullptr;
}

const Field& FileSource::Select(const std::string& name) const {
  const auto* column = Find(name);
  if (!column) throw EngineError(ErrorCode::Invalid, "unknown Vortex column: " + name + " in " + Quoted(path_));
  if (!column->field) throw EngineError(column->code, column->error);
  return *column->field;
}

Schema FileSource::schema() const {
  Schema schema;
  for (const auto& column : columns_) schema.fields.push_back(Select(column.name));
  return schema;
}

FileSource FileSource::Open(const SessionHandle& session, const std::string& path) {
  const vx_view view = View(path);
  const vx_data_source_options options{&view, 1};
  ErrorSlot error;
  DataSourceHandle source(vx_data_source_new(session.get(), &options, error.out()));
  error.Check("open Vortex file " + Quoted(path), ErrorCode::IO);
  if (!source) throw EngineError(ErrorCode::IO, "open Vortex file " + Quoted(path) + ": no data source");
  DtypeHandle dtype(vx_data_source_dtype(source.get()));
  if (!dtype) throw EngineError(ErrorCode::IO, "Vortex file " + Quoted(path) + " has no schema");
  auto columns = ColumnsFromDtype(session, dtype.get(), path);
  vx_estimate rows{};
  vx_data_source_get_row_count(source.get(), &rows);
  if (rows.type != VX_ESTIMATE_EXACT)
    throw EngineError(ErrorCode::Invalid, "Vortex file has no exact row count: " + path);
  return FileSource(std::move(source), path, std::move(columns), rows.estimate);
}

PartitionHandle FileSource::Scan(const vx_scan_options& options) const {
  ErrorSlot error;
  ScanHandle scan(vx_data_source_scan(get(), &options, nullptr, error.out()));
  error.Check("scan Vortex file " + Quoted(path_), ErrorCode::IO);
  PartitionHandle partition(vx_scan_next_partition(scan.get(), error.out()));
  error.Check("scan Vortex file " + Quoted(path_), ErrorCode::IO);
  if (!partition) return {};
  PartitionHandle extra(vx_scan_next_partition(scan.get(), error.out()));
  error.Check("scan Vortex file " + Quoted(path_), ErrorCode::IO);
  if (extra) throw EngineError(ErrorCode::Internal, "Vortex returned several partitions for " + Quoted(path_));
  return partition;
}

RangeReader::RangeReader(const SessionHandle& session, const FileSource& source,
                         std::span<const std::string> columns, uint64_t begin, uint64_t end,
                         std::optional<std::span<const uint64_t>> rows, const vx_expression* filter)
    : path_(source.path()) {
  if (begin > end || end > source.rows())
    throw EngineError(ErrorCode::Internal, "invalid Vortex row range for " + Quoted(path_));
  if (rows) {
    for (std::size_t i = 0; i < rows->size(); ++i) {
      if (i && (*rows)[i] <= (*rows)[i - 1])
        throw EngineError(ErrorCode::Invalid, "Vortex row positions must be strictly increasing");
      if ((*rows)[i] < begin || (*rows)[i] >= end)
        throw EngineError(ErrorCode::Invalid, "Vortex row position " + std::to_string((*rows)[i]) +
                                                  " is outside the file's rows");
    }
    if (rows->empty()) return;
  }
  std::vector<vx_view> names;
  names.reserve(columns.size());
  for (const auto& column : columns) names.push_back(View(column));
  ExpressionHandle root(vx_expression_root());
  ExpressionHandle projection(vx_expression_select(names.data(), names.size(), root.get()));
  vx_scan_options options{};
  options.projection = projection.get();
  options.filter = filter;
  options.ordered = true;
  // Vortex 0.93 uses file-local indices even inside a bounded range.
  // Restrict split planning to the range that produced those positions.
  options.row_range_begin = begin;
  options.row_range_end = end;
  if (rows) options.selection = {rows->data(), rows->size(), VX_SELECTION_INCLUDE_RANGE};
  // Row range [0, 0) means "no limit" to Vortex; an empty range reads nothing.
  if (begin == end) return;
  auto partition = source.Scan(options);
  if (!partition) return;
  ErrorSlot error;
  // Consumes the partition, including on failure.
  if (vx_partition_scan_arrow(session.get(), partition.release(), &stream_, error.out()) != 0)
    error.Check("read Vortex file " + Quoted(path_), ErrorCode::IO);
  if (const int code = stream_.get_schema(&stream_, &schema_); code != 0) {
    const char* message = stream_.get_last_error ? stream_.get_last_error(&stream_) : nullptr;
    throw EngineError(ErrorCode::IO, "read Vortex file " + Quoted(path_) + ": " +
                                         (message ? message : "Arrow stream has no schema"));
  }
}

RangeReader::RangeReader(RangeReader&& other) noexcept
    : path_(std::move(other.path_)), stream_(std::exchange(other.stream_, {})),
      schema_(std::exchange(other.schema_, {})) {}

RangeReader& RangeReader::operator=(RangeReader&& other) noexcept {
  if (this != &other) {
    interop::Release(&schema_);
    interop::Release(&stream_);
    path_ = std::move(other.path_);
    stream_ = std::exchange(other.stream_, {});
    schema_ = std::exchange(other.schema_, {});
  }
  return *this;
}

RangeReader::~RangeReader() {
  interop::Release(&schema_);
  interop::Release(&stream_);
}

std::optional<Batch> RangeReader::Next(uint64_t max_converted_bytes, ArrowFilter* strings) {
  while (stream_.release) {
    interop::Owned<ArrowArray> array;
    if (const int code = stream_.get_next(&stream_, &array.value); code != 0) {
      const char* message = stream_.get_last_error ? stream_.get_last_error(&stream_) : nullptr;
      std::string text = "read Vortex file " + Quoted(path_) + ": " + (message ? message : "Arrow stream failed");
      interop::Release(&schema_);
      interop::Release(&stream_);
      throw EngineError(ErrorCode::IO, std::move(text));
    }
    if (!array.value.release) {
      interop::Release(&schema_);
      interop::Release(&stream_);
      return std::nullopt;
    }
    if (array.value.length == 0) continue;
    auto schema = schema_;
    if (strings) strings->Project(schema, array.value);
    if (!interop::NeedsNormalize(&schema)) return interop::ReadArray(&schema, &array.value);
    interop::Owned<ArrowSchema> normalized_schema;
    interop::NormalizeSchema(&schema, &normalized_schema.value);
    ArrowArray normalized{};
    // Takes ownership of the array only on success.
    interop::NormalizeArray(&schema, &normalized_schema.value, &array.value, &normalized,
                            {.max_bytes = max_converted_bytes});
    // The scan holds the batch and charges its buffers; Vortex's views and
    // dictionaries for converted columns would otherwise stay alive uncharged.
    interop::ReleaseConvertedSources(&normalized);
    try {
      return interop::ReadArray(&normalized_schema.value, &normalized);
    } catch (...) {
      interop::RestoreNormalized(&normalized, &array.value);
      throw;
    }
  }
  return std::nullopt;
}
}  // namespace quixote::detail::vortex
