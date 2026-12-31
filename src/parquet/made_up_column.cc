// SPDX-License-Identifier: MIT
#include "made_up_column.h"

#include <algorithm>
#include <bit>
#include <climits>
#include <cstring>

#include "quixote/error.h"
#include "utf8_check.h"
#include "value.h"
#include "write_metadata.h"

namespace quixote::detail::parquet_scan {
namespace {
static_assert(std::endian::native == std::endian::little);
template <class T> std::string BytesOf(T value) {
  std::string bytes(sizeof(T), '\0');
  std::memcpy(bytes.data(), &value, sizeof(T));
  return bytes;
}
std::string Varint(uint64_t value) {
  std::string bytes;
  for (; value > 127; value >>= 7) bytes += static_cast<char>(value | 128);
  return bytes += static_cast<char>(value);
}
// A run of one value that takes no more than a byte.
std::string Run(int64_t rows, std::optional<char> value) {
  auto bytes = Varint(static_cast<uint32_t>(rows) << 1);
  if (value) bytes += *value;
  return bytes;
}
constexpr int64_t kBlock = 32768;  // Rows in a block of the delta encoding.
}  // namespace

ConstantColumn::ConstantColumn(const Value& value, const std::shared_ptr<MemoryLedger>& ledger)
    : type_(value.type()), null_(value.is_null()) {
  const auto id = type_.id();
  const auto bits = null_ ? 0 : ValueAccess::Bits(value);
  if (type_ == Type::Boolean) {
    encoding_ = {1, false};
    value_ = static_cast<char>(bits != 0);
  } else if (type_.has_byte_offsets()) {
    if (!null_) value_ = value.as_string();
    if (type_.is_text() && !ValidUtf8(reinterpret_cast<const uint8_t*>(value_.data()), value_.size()))
      throw EngineError(ErrorCode::Invalid, "the value of a Parquet column is not UTF-8");
    // With a much longer one, a page would have a single row, and the headers alone would take much memory.
    if (value_.size() > 1 << 20)
      throw EngineError(ErrorCode::ResourceLimit, "the value of a column that a Parquet file does not have is longer than 1 MiB");
  } else if (id == TypeId::Decimal128) {
    const auto number = null_ ? Int128{0} : ValueAccess::Decimal(value);
    if (type_.precision() > 18) {
      value_ = BytesOf(number);
      std::ranges::reverse(value_);
      encoding_ = {16, true};
    } else {
      value_ = type_.precision() > 9 ? BytesOf(static_cast<int64_t>(number)) : BytesOf(static_cast<int32_t>(number));
      encoding_ = {static_cast<uint8_t>(value_.size()), false};
    }
  } else if (type_.integer_bits() == 64 || type_ == Type::Float64 || id == TypeId::Timestamp || id == TypeId::kTime64 || id == TypeId::kDuration) {
    value_ = BytesOf(bits);
    encoding_ = {8, false};
  } else if (type_.integer_bits() || type_ == Type::Float32 || type_ == Type::Date32 || id == TypeId::kTime32) {
    value_ = BytesOf(static_cast<int32_t>(bits));
    encoding_ = {4, false};
  } else {
    throw EngineError(ErrorCode::NotImplemented, "a column of type " + type_.ToString() + " cannot have a value for Parquet files without it");
  }
  if (null_) value_.clear();
  if (ledger) charge_.emplace(ledger, sizeof(*this) + value_.capacity());
}

Value ConstantColumn::Zero(const Type& type) {
  return type.id() == TypeId::Decimal128 ? ValueAccess::Decimal(type, 0) : ValueAccess::Make(type, 0);
}

int64_t ConstantColumn::PageRows() const {
  if (null_ || !type_.has_byte_offsets()) return INT32_MAX;
  return std::clamp<int64_t>(kPageText / std::max<int64_t>(value_.size(), 1), 1, INT32_MAX);
}

ColumnRange ConstantColumn::Range(size_t, int64_t rows) const {
  ColumnRange range{0, 0, rows, Codec::Uncompressed, false, false, true};
  range.null_count = null_ ? rows : 0;
  // Headers and runs take less than this. For the estimates of what a reader holds.
  constexpr int64_t page = 64;
  if (const auto pages = 2 + rows / PageRows(); pages < INT64_MAX / (2 * page))
    range.uncompressed_bytes = static_cast<int64_t>(value_.size()) + page * pages;
  if (type_.has_byte_offsets()) {
    const auto length = static_cast<int64_t>(value_.size());
    range.logical_string_bytes = length && rows > INT64_MAX / length ? -1 : null_ ? 0 : rows * length;
  }
  // The order of floating-point values has special cases: NaN and the two zeros.
  if (null_ || type_.is_floating()) return range;
  range.lower = range.upper = value_;
  range.exact_bounds = range.extremes = true;
  return range;
}

Buffer ConstantColumn::Pages(const std::shared_ptr<QueryBudget>& budget, size_t, int64_t, int64_t rows) const {
  using namespace parquet_write;
  BudgetResource resource(budget);
  ByteBuffer pages(&resource);
  const auto append = [&](std::string_view bytes) { pages.Append(std::as_bytes(std::span(bytes))); };
  const bool boolean = type_ == Type::Boolean;
  if (!null_ && !boolean) {
    const bool text = type_.has_byte_offsets();
    const auto size = static_cast<int32_t>(value_.size() + (text ? 4 : 0));
    AppendDictionaryHeader(pages, 1, size, size);
    if (text) append(BytesOf(static_cast<int32_t>(value_.size())));
    append(value_);
  }
  while (rows) {
    const auto count = std::min(rows, PageRows());
    rows -= count;
    const auto levels = null_ ? Run(count, '\0') : std::string();
    std::string values;
    if (boolean && !null_) {
      const auto run = Run(count, value_.front());
      values = BytesOf(static_cast<int32_t>(run.size())) + run;
    } else if (!null_) {
      values = '\0' + Run(count, {});  // Numbers of no bits: the only entry.
    }
    const auto size = static_cast<int32_t>(values.size());
    AppendPageHeader(pages, static_cast<int32_t>(count), null_ ? static_cast<int32_t>(count) : 0, static_cast<int32_t>(levels.size()),
                     size, size, false, null_ ? Plain : boolean ? RunLength : Dictionary);
    append(levels);
    append(values);
  }
  return Buffer::Copy(budget, pages.view());
}

RowNumberColumn::RowNumberColumn(std::span<const int64_t> rows, const std::shared_ptr<MemoryLedger>& ledger) {
  groups_.reserve(rows.size());
  int64_t first = 0;
  for (const auto count : rows) {
    groups_.push_back({first, first + count - 1});
    first += count;
  }
  if (ledger) charge_.emplace(ledger, sizeof(*this) + groups_.capacity() * sizeof(Bounds));
}

ColumnRange RowNumberColumn::Range(size_t group, int64_t rows) const {
  ColumnRange range{0, 0, rows, Codec::Uncompressed, false, false, true};
  range.null_count = 0;
  range.uncompressed_bytes = 64 + rows / kBlock * 2;  // The headers take less than 64.
  if (!rows) return range;
  const auto bytes = [](const int64_t& bound) { return std::string_view(reinterpret_cast<const char*>(&bound), sizeof(bound)); };
  range.lower = bytes(groups_[group].first);
  range.upper = bytes(groups_[group].last);
  range.exact_bounds = range.extremes = true;
  return range;
}

Buffer RowNumberColumn::Pages(const std::shared_ptr<QueryBudget>& budget, size_t group, int64_t begin, int64_t rows) const {
  using namespace parquet_write;
  BudgetResource resource(budget);
  ByteBuffer pages(&resource);
  for (auto first = groups_[group].first + begin; rows;) {
    const auto count = std::min<int64_t>(rows, INT32_MAX);
    const auto zigzag = [](int64_t value) { return Varint(static_cast<uint64_t>(value) << 1); };  // None is negative.
    // One miniblock for each block, and the first value. Then of each block the least difference, and that the others need
    // no bits beyond it.
    auto values = Varint(kBlock) + Varint(1) + Varint(static_cast<uint64_t>(count)) + zigzag(first);
    const auto blocks = (count - 1 + kBlock - 1) / kBlock;
    values.reserve(values.size() + 2 * blocks);
    for (int64_t block = 0; block < blocks; ++block) values += zigzag(1) + '\0';
    const auto size = static_cast<int32_t>(values.size());
    AppendPageHeader(pages, static_cast<int32_t>(count), 0, 0, size, size, false, Delta);
    pages.Append(std::as_bytes(std::span(values)));
    first += count;
    rows -= count;
  }
  return Buffer::Copy(budget, pages.view());
}
}  // namespace quixote::detail::parquet_scan
