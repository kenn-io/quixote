// SPDX-License-Identifier: MIT
#include "lance/table.h"

#include <algorithm>
#include <filesystem>

#include "file_error.h"
#include "interchange/internal.h"
#include "path_text.h"

namespace quixote::detail::lance {
namespace {
// Lance takes a URL as well. Only a table on this machine can be read, and an absolute path is never taken for a URL.
std::string LocalPath(const std::string& path) {
  if (path.empty()) throw EngineError(ErrorCode::Invalid, "Lance path cannot be empty");
  if (path.find('\0') != std::string::npos) throw EngineError(ErrorCode::Invalid, "Lance path contains null byte");
  if (path.find("://") != std::string::npos)
    throw EngineError(ErrorCode::NotImplemented, "Lance tables can only be read from a local path: " + path);
  std::error_code error;
  const auto full = std::filesystem::absolute(PathFromText(path), error).lexically_normal();
  if (error) throw FileError(error, path);
  const auto status = std::filesystem::status(full, error);
  if (status.type() == std::filesystem::file_type::not_found)
    throw FileError(std::errc::no_such_file_or_directory, "no Lance table", path);
  if (error) throw FileError(error, path);
  if (!std::filesystem::is_directory(status))
    throw FileError(std::errc::not_a_directory, "a Lance table is a directory", path);
  auto text = PathText(full);
  while (text.size() > 1 && text.back() == '/') text.pop_back();
  return text;
}
// For a blob, Lance returns where it is and not what is in it. The schema does not say that by a type.
bool HasBlob(const ArrowSchema& field) {
  if (field.metadata && ArrowMetadataHasKey(field.metadata, ArrowCharView("lance-encoding:blob"))) return true;
  return std::any_of(field.children, field.children + field.n_children, [](const ArrowSchema* child) { return HasBlob(*child); });
}
}  // namespace

std::shared_ptr<const Table> Table::Open(const std::string& path, std::optional<uint64_t> version, uint64_t cache_bytes) {
  if (version && *version == 0) throw EngineError(ErrorCode::Invalid, "the versions of a Lance table start at 1");
  const auto& library = Load();
  std::shared_ptr<Table> table(new Table(library, LocalPath(path)));
  ErrorText error;
  error.Check(library.table_open(table->path_.c_str(), version.value_or(0), cache_bytes, &table->table_, error.out()),
              "open Lance table", table->path_);
  size_t fragments = 0;
  const auto* starts = library.table_starts(table->table_, &fragments);
  table->starts_ = {starts, fragments + 1};
  interop::Owned<ArrowSchema> schema;
  error.Check(library.table_schema(table->table_, &schema.value, error.out()), "read schema of Lance table", table->path_);
  table->columns_ = interop::ReadFileColumns(schema.value, "Lance table '" + table->path_ + "'");
  for (size_t i = 0; i < table->columns_.size(); ++i) {
    auto& column = table->columns_[i];
    if (!column.field || !HasBlob(*schema.value.children[i])) continue;
    column.field.reset();
    column.code = ErrorCode::NotImplemented;
    column.error = "Lance table '" + table->path_ + "' column " + column.name + ": blobs are unsupported";
  }
  return table;
}

Table::~Table() {
  if (table_) library_.table_close(table_);
}

uint32_t Table::Find(const std::string& name) const {
  const auto column = std::ranges::find(columns_, name, &interop::FileColumn::name);
  if (column == columns_.end()) throw EngineError(ErrorCode::Invalid, "unknown Lance column: " + name + " in '" + path_ + "'");
  if (!column->field) throw EngineError(column->code, column->error);
  return static_cast<uint32_t>(column - columns_.begin());
}

uint64_t Table::FragmentEnd(uint64_t row) const { return *std::ranges::upper_bound(starts_, row); }

uint64_t Table::cached_bytes() const { return library_.table_cached_bytes(table_); }

Reader::Reader(std::shared_ptr<const Table> table, std::span<const uint32_t> columns) : table_(std::move(table)) {
  const auto& library = table_->library_;
  ErrorText error;
  interop::Owned<ArrowSchema> all;
  error.Check(library.table_schema(table_->table_, &all.value, error.out()), "read schema of Lance table", table_->path_);
  for (const auto column : columns) fields_.push_back(all.value.children[column]);
  error.Check(library.reader_open(table_->table_, columns.data(), columns.size(), &reader_, error.out()),
              "read Lance table", table_->path_);
  all.MoveTo(&all_);
  schema_.format = "+s";
  schema_.name = "";
  schema_.n_children = static_cast<int64_t>(fields_.size());
  schema_.children = fields_.data();
  schema_.release = [](ArrowSchema* self) { self->release = nullptr; };
}

Reader::~Reader() {
  if (reader_) table_->library_.reader_close(reader_);
  interop::Release(&all_);
}

void Reader::Start(uint64_t begin, uint64_t end, uint32_t batch_rows) {
  ErrorText error;
  error.Check(table_->library_.reader_range(reader_, begin, end, batch_rows, error.out()), "read Lance table", table_->path_);
}

void Reader::Start(std::span<const uint64_t> rows) {
  ErrorText error;
  error.Check(table_->library_.reader_rows(reader_, rows.data(), rows.size(), error.out()), "read Lance table", table_->path_);
}

std::optional<Batch> Reader::Next(uint64_t max_converted_bytes) {
  for (;;) {
    ErrorText error;
    interop::Owned<ArrowArray> array;
    error.Check(table_->library_.reader_next(reader_, &array.value, error.out()), "read Lance table", table_->path_);
    if (!array.value.release) return std::nullopt;
    if (array.value.length) return interop::ReadFileBatch(schema_, array.value, max_converted_bytes);
  }
}
}  // namespace quixote::detail::lance
