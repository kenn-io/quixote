// SPDX-License-Identifier: MIT
// Vortex 0.93 exports scans as Arrow streams. Strings arrive as views and
// low-cardinality columns can arrive as dictionaries. Filtered scans can
// retain these representations until the output rows are known.
#include "vortex/source.h"

#include <cerrno>
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "file_error.h"
#include "interchange/internal.h"
#include "vortex/arrow_filter.h"

namespace quixote::detail::vortex {
// Read-only mapping of a local Vortex file. Using vx_data_source_new_buffer
// avoids Vortex 0.93's MultiFileSession footer cache, whose moka table retains
// both the cached footers and the VortexSession indefinitely.
struct MappedFile {
  void* data = nullptr;
  std::size_t size = 0;

  MappedFile(void* ptr, std::size_t bytes) noexcept : data(ptr), size(bytes) {}
  MappedFile(const MappedFile&) = delete;
  MappedFile& operator=(const MappedFile&) = delete;
  ~MappedFile() {
    if (data && size) ::munmap(data, size);
  }
};

namespace {
std::string Quoted(const std::string& path) { return "'" + path + "'"; }

std::shared_ptr<const MappedFile> MapFile(const std::string& path) {
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
  if (fd < 0) throw FileError({errno, std::generic_category()}, path);
  struct stat info{};
  if (::fstat(fd, &info) != 0) {
    const int error = errno;
    ::close(fd);
    throw FileError({error, std::generic_category()}, path);
  }
  if (S_ISDIR(info.st_mode)) {
    ::close(fd);
    throw FileError(std::errc::is_a_directory, "open Vortex file", path);
  }
  if (!S_ISREG(info.st_mode)) {
    ::close(fd);
    throw FileError(std::errc::invalid_argument, "open Vortex file: not a regular file", path);
  }
  if (info.st_size < 0) {
    ::close(fd);
    throw FileError(std::errc::io_error, "open Vortex file: invalid file size", path);
  }
  const auto size = static_cast<std::size_t>(info.st_size);
  if (size == 0) {
    ::close(fd);
    return std::make_shared<MappedFile>(nullptr, 0);
  }
  void* mapped = ::mmap(nullptr, size, PROT_READ, MAP_PRIVATE, fd, 0);
  const int error = errno;
  ::close(fd);
  if (mapped == MAP_FAILED) throw FileError({error, std::generic_category()}, path);
  return std::make_shared<MappedFile>(mapped, size);
}

// Keeps the file mapping alive until every Arrow buffer exported from it is
// released, even when a caller retains a Batch past FileSource and RangeReader.
void PinMapping(ArrowArray& array, std::shared_ptr<const MappedFile> mapping) {
  if (!mapping || !mapping->size || !array.release) return;
  struct Pinned {
    ArrowArray array;
    std::shared_ptr<const MappedFile> mapping;
  };
  auto* pinned = new Pinned{array, std::move(mapping)};
  array.private_data = pinned;
  array.release = [](ArrowArray* released) {
    const std::unique_ptr<Pinned> inner(static_cast<Pinned*>(released->private_data));
    interop::Release(&inner->array);
    released->release = nullptr;
  };
}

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
    try {
      column.field = interop::ReadColumn(child);
    } catch (const EngineError& e) {
      column.code = e.code();
      column.error = "Vortex file " + Quoted(path) + " column " + column.name + ": " + e.what();
    }
    columns.push_back(std::move(column));
  }
  return columns;
}
}  // namespace

FileSource::FileSource(std::shared_ptr<const MappedFile> mapping, DataSourceHandle source, std::string path,
                       std::vector<Column> columns, uint64_t rows)
    : mapping_(std::move(mapping)), source_(std::move(source)), path_(std::move(path)),
      columns_(std::move(columns)), rows_(rows) {}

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
  auto mapping = MapFile(path);
  static const unsigned char empty_placeholder = 0;
  const void* buffer = mapping->size ? mapping->data : &empty_placeholder;
  ErrorSlot error;
  DataSourceHandle source(vx_data_source_new_buffer(session.get(), buffer, mapping->size, error.out()));
  error.Check("open Vortex file " + Quoted(path), ErrorCode::IO);
  if (!source) throw EngineError(ErrorCode::IO, "open Vortex file " + Quoted(path) + ": no data source");
  DtypeHandle dtype(vx_data_source_dtype(source.get()));
  if (!dtype) throw EngineError(ErrorCode::IO, "Vortex file " + Quoted(path) + " has no schema");
  auto columns = ColumnsFromDtype(session, dtype.get(), path);
  vx_estimate rows{};
  vx_data_source_get_row_count(source.get(), &rows);
  if (rows.type != VX_ESTIMATE_EXACT)
    throw EngineError(ErrorCode::Invalid, "Vortex file has no exact row count: " + path);
  return FileSource(std::move(mapping), std::move(source), path, std::move(columns), rows.estimate);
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
    : mapping_(source.mapping()), path_(source.path()) {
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
  if (!partition) {
    RunVortexTasks(session.get());
    return;
  }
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
    : mapping_(std::move(other.mapping_)), path_(std::move(other.path_)),
      stream_(std::exchange(other.stream_, {})), schema_(std::exchange(other.schema_, {})) {}

RangeReader& RangeReader::operator=(RangeReader&& other) noexcept {
  if (this != &other) {
    interop::Release(&schema_);
    interop::Release(&stream_);
    mapping_ = std::move(other.mapping_);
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
    PinMapping(array.value, mapping_);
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
