// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <cstring>
#include <limits>
#include <memory>
#include <memory_resource>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "quixote/error.h"
#include "quixote/parquet.h"

namespace quixote::detail::parquet_write {
using Bytes = std::pmr::vector<std::byte>;
// Completed wire bytes move to I/O; only the initialized prefix is published.
class ByteBuffer {
 public:
  explicit ByteBuffer(std::pmr::memory_resource* resource) : resource_(resource) {}
  ByteBuffer(const ByteBuffer&) = delete;
  ByteBuffer& operator=(const ByteBuffer&) = delete;
  ByteBuffer(ByteBuffer&& other) noexcept
      : resource_(other.resource_), data_(std::exchange(other.data_, nullptr)),
        size_(std::exchange(other.size_, 0)), capacity_(std::exchange(other.capacity_, 0)) {}
  ByteBuffer& operator=(ByteBuffer&& other) noexcept {
    if (this != &other) {
      if (data_) resource_->deallocate(data_, capacity_, alignof(std::byte));
      resource_ = other.resource_;
      data_ = std::exchange(other.data_, nullptr);
      size_ = std::exchange(other.size_, 0);
      capacity_ = std::exchange(other.capacity_, 0);
    }
    return *this;
  }
  ~ByteBuffer() {
    if (data_) resource_->deallocate(data_, capacity_, alignof(std::byte));
  }
  std::size_t size() const { return size_; }
  std::span<const std::byte> view() const { return {data_, size_}; }
  // The source is disjoint from this buffer, including across growth.
  void Append(std::span<const std::byte> data) {
    if (data.empty()) return;
    constexpr auto maximum = std::size_t(std::numeric_limits<std::ptrdiff_t>::max());
    if (data.size() > maximum - size_)
      throw EngineError(ErrorCode::ResourceLimit, "Parquet byte buffer exceeds size limit");
    const auto required = size_ + data.size();
    if (required > capacity_) Reserve(size_ + std::min(std::max(size_, data.size()), maximum - size_));
    std::memcpy(data_ + size_, data.data(), data.size());
    size_ = required;
  }
  void Reserve(size_t capacity) {
    if (capacity <= capacity_) return;
    auto* grown = static_cast<std::byte*>(resource_->allocate(capacity, alignof(std::byte)));
    if (size_) std::memcpy(grown, data_, size_);
    if (data_) resource_->deallocate(data_, capacity_, alignof(std::byte));
    data_ = grown;
    capacity_ = capacity;
  }
  void Push(std::byte value) { Append({&value, 1}); }
 private:
  std::pmr::memory_resource* resource_;
  std::byte* data_ = nullptr;
  std::size_t size_ = 0, capacity_ = 0;
};
enum ValueEncoding : uint8_t { Plain = 1, Delta = 2, Dictionary = 4, DeltaLength = 8, DeltaBytes = 16, ByteStreamSplit = 32,
    RunLength = 64 };  // Of booleans. The writer does not use it.
struct PageSummary {
  int64_t first_row;
  int32_t size = 0, nulls = 0;
  bool all_null = false;
  uint16_t lower_size = 0, upper_size = 0;
  size_t start = 0;
  std::string_view Lower(std::string_view bounds) const { return bounds.substr(start, lower_size); }
  std::string_view Upper(std::string_view bounds) const { return bounds.substr(start + lower_size, upper_size); }
};
// The smallest and largest value of a column chunk or a page as the file stores
// them. The bytes of both bounds follow each other in a buffer that others share.
struct ChunkBounds {
  size_t start = 0;
  uint16_t lower_size = 0, upper_size = 0;
  bool has_lower = false, has_upper = false;
  // Whether the bound is a value of the chunk and not only a limit.
  bool lower_exact = false, upper_exact = false;
  std::string_view Lower(std::string_view bounds) const { return bounds.substr(start, lower_size); }
  std::string_view Upper(std::string_view bounds) const { return bounds.substr(start + lower_size, upper_size); }
};
struct ColumnSummary {
  int64_t offset, compressed = 0, uncompressed = 0;
  uint8_t encodings = Plain;
  int64_t dictionary_bytes = 0;
  int64_t null_count = 0;
  int64_t byte_array_data_bytes = 0;
  ChunkBounds bounds;
  int64_t nan_count = 0;
  int32_t locations_size = 0, bounds_size = 0;
  int64_t level_count = 0;
  int32_t coded_pages = 0;  // How many data pages there are, if all of them have the numbers of dictionary entries.
  int32_t bloom_length = 0;
};
// For rows that are much longer than the others of their row group. Otherwise a page never gets so large.
[[noreturn]] void PageTooLarge();
void AppendDictionaryHeader(ByteBuffer&, int32_t entries, int32_t raw_size, int32_t encoded_size);
void AppendPageHeader(ByteBuffer&, int32_t rows, int32_t nulls, int32_t levels,
    int32_t raw_values, int32_t encoded_values, bool compressed, ValueEncoding, int32_t repetitions = 0, int32_t row_count = -1);
int CompareBounds(Type, std::string_view, std::string_view);
// Appends the bounds of text or binary values to `out`. Long values are cut.
ChunkBounds AppendByteBounds(std::pmr::string& out, Type, std::string_view low, std::string_view high);
void AppendIndexes(ByteBuffer&, Type, std::span<const PageSummary>, std::string_view values, bool bounds, ColumnSummary&);
// `field_ids` are those of the options.
void AppendFooter(ByteBuffer&, const Schema&, ParquetCompression,
    std::span<const int64_t> rows, std::span<const ColumnSummary> columns, std::string_view bounds = {},
    int64_t index_offset = 0, std::span<const std::vector<int32_t>> field_ids = {}, int64_t bloom_offset = 0);
// Throws if the options have IDs that do not fit the schema.
void CheckFieldIds(const Schema&, std::span<const std::vector<int32_t>> field_ids);
// What the footer of these row groups says about each column of the file.
std::vector<ParquetColumnInfo> DescribeColumns(const Schema&, std::span<const int64_t> rows,
    std::span<const ColumnSummary> columns, std::string_view bounds, std::span<const std::vector<int32_t>> field_ids);
}  // namespace quixote::detail::parquet_write
