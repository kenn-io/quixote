// SPDX-License-Identifier: MIT
#include "batch.h"
#include "table_input.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <utility>
#include <unordered_set>

#include "quixote/error.h"

namespace quixote {
namespace detail {
inline constexpr size_t kMaxNestedFields = 65536;
inline constexpr size_t kMaxNestedTextBytes = 16u << 20;

struct TypeFields {
  TypeFields(std::vector<Field> fields, size_t total_fields, size_t total_text_bytes)
      : fields(std::move(fields)), total_fields(total_fields), total_text_bytes(total_text_bytes) {}
  explicit TypeFields(std::string timezone) : timezone(std::move(timezone)) {}
  mutable std::atomic<size_t> refs{1};
  std::vector<Field> fields;
  std::string timezone;  // a Timestamp's zone other than UTC
  size_t total_fields = 0;
  size_t total_text_bytes = 0;
};
}  // namespace detail

void Type::RetainFields(const detail::TypeFields* fields) noexcept {
  fields->refs.fetch_add(1, std::memory_order_relaxed);
}
void Type::ReleaseFields(const detail::TypeFields* fields) noexcept {
  if (fields->refs.fetch_sub(1, std::memory_order_acq_rel) == 1) delete fields;
}
bool Type::FieldsEqual(const detail::TypeFields* a, const detail::TypeFields* b) {
  return a->total_fields == b->total_fields && a->total_text_bytes == b->total_text_bytes &&
         a->fields == b->fields && a->timezone == b->timezone;
}

Type::Type(TypeId id, std::vector<Field> fields) : id_(id), depth_(1) {
  if (fields.empty()) throw EngineError(ErrorCode::Invalid, "nested type requires fields");
  std::unordered_set<std::string_view> names;
  size_t total_fields = 0;
  size_t total_text_bytes = 0;
  auto add_text = [&](size_t bytes) {
    if (bytes > detail::kMaxNestedTextBytes - total_text_bytes)
      throw EngineError(ErrorCode::ResourceLimit, "nested type names exceed size limit");
    total_text_bytes += bytes;
  };
  for (const auto& f : fields) {
    if (f.name.empty() || f.name.find(char(0)) != std::string::npos || !names.insert(f.name).second)
      throw EngineError(ErrorCode::Invalid, "empty, duplicate or invalid nested field name");
    if (f.type.depth_ >= 32) throw EngineError(ErrorCode::Invalid, "nested type depth exceeds 32");
    depth_ = std::max(depth_, static_cast<uint8_t>(1 + f.type.depth_));
    const size_t child_fields = 1 + (f.type.is_nested() ? f.type.fields_->total_fields : 0);
    if (child_fields > detail::kMaxNestedFields - total_fields)
      throw EngineError(ErrorCode::ResourceLimit,
                        "nested type exceeds " + std::to_string(detail::kMaxNestedFields) + " fields");
    total_fields += child_fields;
    add_text(f.name.size());
    add_text(f.type.timezone().size());
    for (const auto& [key, value] : f.metadata) {
      add_text(sizeof(Metadata::value_type));
      add_text(key.size());
      add_text(value.size());
    }
    if (f.type.is_nested()) add_text(f.type.fields_->total_text_bytes);
  }
  fields_ = new detail::TypeFields(std::move(fields), total_fields, total_text_bytes);
}
Type Type::Struct(std::vector<Field> fields) { return Type(TypeId::kStruct, std::move(fields)); }
Type Type::Timestamp(TimeUnit unit, std::string_view timezone) {
  if (static_cast<uint8_t>(unit) > static_cast<uint8_t>(TimeUnit::Nano))
    throw EngineError(ErrorCode::Invalid, "invalid time unit");
  if (timezone.find(char(0)) != std::string_view::npos) throw EngineError(ErrorCode::Invalid, "invalid timezone");
  Type type(TypeId::Timestamp, static_cast<uint8_t>(unit), 0, !timezone.empty());
  if (!timezone.empty() && timezone != "UTC") type.fields_ = new detail::TypeFields(std::string(timezone));
  return type;
}
std::string_view Type::timezone() const& {
  if (id_ != TypeId::Timestamp || !utc_) return {};
  return fields_ ? std::string_view(fields_->timezone) : std::string_view("UTC");
}
Type Type::List(Field item) { return Type(TypeId::kList, {std::move(item)}); }
Type Type::List(Type item) { return List(Field{"item", std::move(item)}); }
Type Type::LargeList(Field item) { return Type(TypeId::kLargeList, {std::move(item)}); }
Type Type::LargeList(Type item) { return LargeList(Field{"item", std::move(item)}); }
Type Type::Map(Field key, Field item, bool sorted) {
  if (key.nullable) throw EngineError(ErrorCode::Invalid, "map keys must be non-nullable");
  Type result(TypeId::kMap, {{"entries", Struct({std::move(key), std::move(item)}), false}});
  result.keys_sorted_ = sorted;
  return result;
}
Type Type::Map(Type key, Type item, bool sorted) {
  return Map({"key", std::move(key), false}, {"value", std::move(item)}, sorted);
}
const Field& Type::key_field() const& {
  if (id_ != TypeId::kMap) throw EngineError(ErrorCode::Type, "key_field requires a map");
  return fields().front().type.fields()[0];
}
const Field& Type::item_field() const& {
  if (id_ != TypeId::kMap) throw EngineError(ErrorCode::Type, "item_field requires a map");
  return fields().front().type.fields()[1];
}
std::span<const Field> Type::fields() const& {
  return fields_ ? std::span<const Field>(fields_->fields) : std::span<const Field>{};
}
const Field& Type::value_field() const& {
  if (!is_list()) throw EngineError(ErrorCode::Type, "value_field requires a list");
  return fields_->fields.front();
}
Field Type::key_field() const&& { return key_field(); }
Field Type::item_field() const&& { return item_field(); }
Field Type::value_field() const&& { return value_field(); }
namespace {
const char* UnitName(TimeUnit unit) {
  switch (unit) {
    case TimeUnit::Second: return "s";
    case TimeUnit::Milli: return "ms";
    case TimeUnit::Micro: return "us";
    case TimeUnit::Nano: return "ns";
  }
  return "?";
}
}  // namespace

std::string Type::ToString() const {
  switch (id()) {
    case TypeId::kStruct: case TypeId::kList: case TypeId::kLargeList: {
      std::string name = is_list() ? (id() == TypeId::kList ? "list<" : "large_list<") : "struct<";
      for (const auto& f : fields()) {
        if (name.back() != '<') name += ", ";
        name += f.name + ": " + f.type.ToString();
      }
      return name + ">";
    }
    case TypeId::kMap: return "map<" + key_field().type.ToString() + ", " + item_field().type.ToString() + (keys_sorted() ? ", keys_sorted>" : ">");
    case TypeId::Timestamp: {
      std::string name = std::string("timestamp(") + UnitName(unit());
      if (!timezone().empty()) name += ", " + std::string(timezone());
      return name + ")";
    }
    case TypeId::kTime32: case TypeId::kTime64:
      return std::string(id() == TypeId::kTime32 ? "time32(" : "time64(") + UnitName(unit()) + ")";
    case TypeId::kDate64: return "date64";
    case TypeId::kLargeUtf8: return "large_utf8";
    case TypeId::kLargeBinary: return "large_binary";
    case TypeId::Binary: return "binary";
    case TypeId::Int8: return "int8";
    case TypeId::Int16: return "int16";
    case TypeId::UInt8: return "uint8";
    case TypeId::UInt16: return "uint16";
    case TypeId::UInt32: return "uint32";
    case TypeId::UInt64: return "uint64";
    case TypeId::Int32: return "int32";
    case TypeId::Float32: return "float32";
    case TypeId::Float64: return "float64";
    case TypeId::Utf8: return "utf8";
    case TypeId::Int64: return "int64";
    case TypeId::Boolean: return "boolean";
    case TypeId::Date32: return "date32";
    case TypeId::Decimal128:
      return "decimal128(" + std::to_string(precision()) + ", " +
             std::to_string(scale()) + ")";
  }
  throw EngineError(ErrorCode::Internal, "invalid type descriptor");
}

Type Type::Decimal128(int precision, int scale) {
  // Decimal arithmetic assumes 0 <= scale; Arrow's negative scales are rejected at import.
  if (precision < 1 || precision > 38 || scale < 0 || scale > precision)
    throw EngineError(ErrorCode::Invalid, "decimal requires 1 <= precision <= 38 and 0 <= scale <= precision");
  return Type(TypeId::Decimal128, static_cast<uint8_t>(precision), static_cast<int8_t>(scale));
}
}

namespace quixote::detail {
std::size_t ValueBitWidth(Type type) {
  switch (type.id()) {
    case TypeId::UInt64:
    case TypeId::Float64:
    case TypeId::kDate64:
    case TypeId::Timestamp:
    case TypeId::kTime64:
    case TypeId::Int64: return 64;
    case TypeId::kTime32: return 32;
    case TypeId::Int8: case TypeId::UInt8: return 8;
    case TypeId::Int16: case TypeId::UInt16: return 16;
    case TypeId::Boolean: return 1;
    case TypeId::UInt32:
    case TypeId::Float32:
    case TypeId::Int32:
    case TypeId::Date32: return 32;
    case TypeId::Decimal128: return 128;
  }
  throw EngineError(ErrorCode::Type, "unsupported column type");
}
namespace {
uint64_t Add(uint64_t a, uint64_t b) {
  if (b > std::numeric_limits<uint64_t>::max() - a) {
    throw EngineError(ErrorCode::ResourceLimit, "batch size overflow");
  }
  return a + b;
}

uint64_t MetadataBytes(const Metadata& metadata) {
  uint64_t size = CheckedSize(metadata.size(), sizeof(Metadata::value_type));
  for (const auto& [key, value] : metadata) size = Add(Add(size, key.size()), value.size());
  return size;
}

uint64_t FieldBytes(std::span<const Field> fields) {
  auto size = CheckedSize(fields.size(), sizeof(Field));
  for (const auto& field : fields) {
    size = Add(Add(size, field.name.size()), MetadataBytes(field.metadata));
    if (field.type.is_nested()) size = Add(size, FieldBytes(field.type.fields()));
  }
  return size;
}

uint64_t SchemaBytes(const Schema& schema) {
  return Add(FieldBytes(schema.fields), MetadataBytes(schema.metadata));
}

bool HasRequiredBitmap(const Field& f, const Column& c) {
  if (!f.nullable && c.validity.size()) return true;
  if (c.children)
    for (size_t i = 0; i < f.type.fields().size(); ++i)
      if (HasRequiredBitmap(f.type.fields()[i], c.children->columns[i])) return true;
  return false;
}

// Validate required fields only on ranges visible through every ancestor.
void ValidateRequired(const Field& f, const Column& c, uint64_t first, uint64_t count) {
  if (!count || !HasRequiredBitmap(f, c)) return;
  const auto start = c.offset + first, end = start + count;
  auto children = [&](uint64_t begin, uint64_t stop) {
    if (!c.children || begin == stop) return;
    if (f.type.has_list_offsets()) {
      const auto lo = StringOffset(c, begin), hi = StringOffset(c, stop);
      ValidateRequired(f.type.fields().front(), c.children->columns.front(), lo, hi-lo);
    } else {
      for (size_t i = 0; i < f.type.fields().size(); ++i)
        ValidateRequired(f.type.fields()[i], c.children->columns[i], begin, stop-begin);
    }
  };
  if (!c.children || !f.type.is_nested()) {
    // Nothing below depends on where a null is, so 64 rows take one step.
    const auto* bits = reinterpret_cast<const uint8_t*>(c.validity.data());
    auto row = start;
    bool valid = true;
    for (; row < end && row % 8; ++row) valid &= bits::GetBit(bits, row);
    for (; end - row >= 64; row += 64) {
      uint64_t word;
      std::memcpy(&word, bits + row / 8, sizeof word);
      valid &= word == UINT64_MAX;
    }
    for (; row < end; ++row) valid &= bits::GetBit(bits, row);
    if (!valid) throw EngineError(ErrorCode::Invalid, "non-nullable field contains nulls");
    return;
  }
  uint64_t begin = start;
  if (c.validity.size()) for (auto row = start; row < end; ++row) {
    if ((uint8_t(c.validity.data()[row/8]) & (1u << (row%8))) != 0) continue;
    if (!f.nullable) throw EngineError(ErrorCode::Invalid, "non-nullable field contains nulls");
    children(begin, row);
    begin = row + 1;
  }
  children(begin, end);
}

// Resolve the buffer and offset width once per column. Foreign offsets may
// be unaligned, and only the selected slice (including its end) is readable.
int64_t ValidateOffsets(const Column& column, uint64_t end, bool list) {
  const auto* offsets = column.offsets.data();
  auto validate = [&]<class Offset>() {
    if (LoadOffset<Offset>(offsets, column.offset) < 0)
      throw EngineError(ErrorCode::Invalid, list ? "negative list offset" : "negative UTF-8 offset");
    // While no offset is negative, the difference of two is negative only if they descend. Without a branch for each
    // row, compilers make vector code of this.
    using Bits = std::make_unsigned_t<Offset>;
    Bits wrong = 0;
    for (auto i = column.offset; i < end; ++i) {
      const auto next = static_cast<Bits>(LoadOffset<Offset>(offsets, i + 1));
      wrong |= next | (next - static_cast<Bits>(LoadOffset<Offset>(offsets, i)));
    }
    if (static_cast<Offset>(wrong) < 0)
      throw EngineError(ErrorCode::Invalid, list ? "descending list offsets" : "descending UTF-8 offsets");
    return LoadOffset<Offset>(offsets, end);
  };
  return column.offset_width == 8 ? validate.operator()<int64_t>() : validate.operator()<int32_t>();
}

void ValidateColumn(const Field& field, uint64_t rows, const Column& column, bool sink, bool check_nulls = true,
                    bool check_offsets = true) {
  if (column.value_width && (!sink || field.type.id() != TypeId::Decimal128 ||
      field.type.precision() > 18 || (column.value_width != 4 && column.value_width != 8)))
    throw EngineError(ErrorCode::Internal, "private decimal storage cannot be published");
  auto end = Add(column.offset, rows);
  if (end > std::numeric_limits<std::size_t>::max()) {
    throw EngineError(ErrorCode::ResourceLimit, "column size exceeds address space");
  }
  auto bitmap_size = end / 8 + (end % 8 != 0);
  std::size_t bytes;
  switch (field.type.id()) {
    case TypeId::kStruct: case TypeId::kList: case TypeId::kLargeList: case TypeId::kMap: {
      bytes = 0;
      if (!column.children || column.children->type != field.type)
        throw EngineError(ErrorCode::Invalid, "nested children differ from schema");
      if (!field.type.has_list_offsets()) {
        if (end > column.children->length)
          throw EngineError(ErrorCode::Invalid, "struct child is shorter than parent");
      } else if (rows || column.offsets.size()) {
        if (column.offset_width != field.type.offset_width() ||
            column.offsets.size() < CheckedSize(Add(end, 1), column.offset_width))
          throw EngineError(ErrorCode::Invalid, "truncated list offsets");
        if (uint64_t(check_offsets ? ValidateOffsets(column, end, true) : StringOffset(column, end)) > column.children->length)
          throw EngineError(ErrorCode::Invalid, "list offset exceeds child length");
      }
      break;
    }
    case TypeId::UInt64:
    case TypeId::Float64:
    case TypeId::kDate64:
    case TypeId::Timestamp:
    case TypeId::kTime64:
    case TypeId::Int64: bytes = CheckedSize(static_cast<std::size_t>(end), 8); break;
    case TypeId::UInt32:
    case TypeId::Float32:
    case TypeId::Int32:
    case TypeId::kTime32:
    case TypeId::Date32: bytes = CheckedSize(static_cast<std::size_t>(end), 4); break;
    case TypeId::Decimal128: bytes = CheckedSize(static_cast<std::size_t>(end), column.value_width ? column.value_width : 16); break;
    case TypeId::kLargeUtf8:
    case TypeId::kLargeBinary:
    case TypeId::Binary:
    case TypeId::Utf8: {
      bytes = 0;
      if (column.offset_width != field.type.offset_width())
        throw EngineError(ErrorCode::Invalid, "column offset width differs from schema");
      if (!rows && !end && !column.offsets.size()) break;
      if (column.offsets.size() < CheckedSize(Add(end, 1), column.offset_width))
        throw EngineError(ErrorCode::Invalid, "truncated UTF-8 offsets");
      bytes = check_offsets ? ValidateOffsets(column, end, false) : StringOffset(column, end);
      break;
    }
    case TypeId::Int8: case TypeId::UInt8: bytes = end; break;
    case TypeId::Int16: case TypeId::UInt16: bytes = CheckedSize(end, 2); break;
    case TypeId::Boolean: bytes = bitmap_size; break;
    default: throw EngineError(ErrorCode::Type, "unsupported column type");
  }
  if (column.values.size() < bytes ||
      (column.validity.size() != 0 && column.validity.size() < bitmap_size)) {
    throw EngineError(ErrorCode::Invalid, "column buffers are shorter than their row range");
  }
  if (check_nulls) ValidateRequired(field, column, 0, rows);
}

std::shared_ptr<NestedColumns> AllocateChildren(const std::shared_ptr<QueryBudget>& budget,
                                                const Type& type, uint64_t length) {
  auto resource = std::make_shared<BudgetResource>(budget);
  auto children = std::allocate_shared<NestedColumns>(ResourceAllocator<NestedColumns>(resource),
                                                       resource, type, length);
  children->columns.reserve(type.fields().size());
  return children;
}
}  // namespace

std::shared_ptr<const NestedColumns> NestedColumns::Make(const std::shared_ptr<QueryBudget>& budget,
    const Type& type, uint64_t length, const std::function<Column(size_t)>& make_child) {
  auto children = AllocateChildren(budget, type, length);
  for (size_t i = 0; i < type.fields().size(); ++i) {
    auto child = make_child(i);
    // Required-field nullability depends on the parent bitmap and is checked
    // on the visible range when the batch is built.
    ValidateColumn(type.fields()[i], length, child, false, false);
    children->columns.push_back(std::move(child));
  }
  return children;
}

std::shared_ptr<const NestedColumns> NestedColumns::MakeDictionary(const std::shared_ptr<QueryBudget>& budget,
    const Type& text, uint64_t entries, Column texts) {
  auto dictionary = AllocateChildren(budget, text, entries);
  dictionary->columns.push_back(std::move(texts));
  return dictionary;
}

namespace {
// Copies numbers that fit into the other width. Compilers make vector code of a loop with a constant number of steps, if
// they know that a store changes no number that is still to be read.
template <class From, class To>
void CopyNumbers(const From* __restrict from, size_t count, To* __restrict to) {
  constexpr size_t kBlock = 64;
  size_t i = 0;
  for (; count - i >= kBlock; i += kBlock)
    for (size_t k = 0; k < kBlock; ++k) to[i + k] = static_cast<To>(from[i + k]);
  for (; i < count; ++i) to[i] = static_cast<To>(from[i]);
}
}  // namespace

std::shared_ptr<const TextEntries> TextEntries::Make(const std::shared_ptr<QueryBudget>& budget, std::span<const uint32_t> numbers,
                                                     uint64_t dictionary_rows, std::shared_ptr<const NestedColumns> dictionary) {
  const auto width = WidthFor(dictionary->length);
  auto narrow = MutableBuffer::Allocate(budget, CheckedSize(numbers.size(), width));
  if (width == 1) CopyNumbers(numbers.data(), numbers.size(), reinterpret_cast<uint8_t*>(narrow.data()));
  else CopyNumbers(numbers.data(), numbers.size(), reinterpret_cast<uint16_t*>(narrow.data()));
  // Not allocated through the resource of the dictionary, which can be that of a query that has ended.
  return std::make_shared<const TextEntries>(budget->state()->ledger, std::move(narrow).Freeze(), width, dictionary_rows, std::move(dictionary));
}

struct BatchData {
  BatchData(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
            uint64_t rows, std::span<const Column> source)
      : resource(std::make_shared<BudgetResource>(budget)),
        metadata(Borrow(budget->state()->ledger), Add(sizeof(BatchData), SchemaBytes(schema))),
        schema(schema), rows(rows), columns(source.begin(), source.end(), resource.get()) {}
  // The resource must outlive its PMR vector and all owned column handles.
  std::shared_ptr<BudgetResource> resource;
  MetadataCharge metadata;
  Schema schema;
  uint64_t rows;
  std::pmr::vector<Column> columns;
};

struct BatchAccess {
  static Batch Make(std::shared_ptr<const BatchData> data) { return Batch(std::move(data)); }
  static const BatchData& Get(const Batch& batch) { return *batch.data_; }
  static bool Shared(const Batch& batch) { return batch.data_.use_count() > 1; }
};

struct TableData {
  TableData(std::shared_ptr<BudgetResource> resource, Schema schema,
            std::pmr::vector<Batch> batches, uint64_t rows)
      : resource(std::move(resource)), schema(std::move(schema)),
        batches(std::move(batches)), rows(rows) {
    if (this->resource) metadata.emplace(this->resource->ledger(),
                                         Add(sizeof(TableData), SchemaBytes(this->schema)));
  }
  mutable std::shared_ptr<const QueryProfile> profile;
  mutable int64_t spare = 0;
  // The resource outlives the collected descriptor vector, including after handoff.
  std::shared_ptr<BudgetResource> resource;
  Schema schema;
  std::pmr::vector<Batch> batches;
  uint64_t rows;
  std::optional<MetadataCharge> metadata;
};

struct TableAccess {
  static Table Make(std::shared_ptr<const TableData> data) { return Table(std::move(data)); }
  static const TableData& Get(const Table& table) { return *table.data_; }
};

void AttachProfile(Table& result, std::shared_ptr<const QueryProfile> profile) {
  // The collecting sink has drained and has exclusive access until handoff.
  TableAccess::Get(result).profile = std::move(profile);
}

int64_t SpareBytes(const Table& table) { return TableAccess::Get(table).spare; }
void SetSpareBytes(Table& result, int64_t bytes) { TableAccess::Get(result).spare = bytes; }

Table MakeTable(Schema schema, std::shared_ptr<BudgetResource> resource,
                std::pmr::vector<Batch> batches, std::size_t known) {
  uint64_t rows = 0;
  for (const auto& batch : batches) {
    if (known) --known;
    else if (schema != batch.schema()) throw EngineError(ErrorCode::Type, "batch schema differs from table");
    rows = Add(rows, batch.num_rows());
  }
  return TableAccess::Make(std::make_shared<TableData>(std::move(resource), std::move(schema),
                                                     std::move(batches), rows));
}

namespace {
// Whether a column of type `from` has the buffers of a column of type `to`, with the same names inside structs.
bool SameLayout(const Type& to, const Type& from) {
  if (to == from) return true;
  if (!to.is_nested() || to.id() != from.id() || to.keys_sorted() != from.keys_sorted()) return false;
  return std::ranges::equal(to.fields(), from.fields(), [&](const Field& a, const Field& b) {
    return (a.name == b.name || to.has_list_offsets()) && SameLayout(a.type, b.type);
  });
}

// The column with `type` for the types that it has inside.
Column Retyped(const std::shared_ptr<QueryBudget>& budget, const Column& column, const Type& type) {
  if (!type.is_nested() || column.children->type == type) return column;
  auto children = AllocateChildren(budget, type, column.children->length);
  for (std::size_t i = 0; i < type.fields().size(); ++i)
    children->columns.push_back(Retyped(budget, column.children->columns[i], type.fields()[i].type));
  auto result = column;
  result.children = std::move(children);
  return result;
}
}  // namespace

bool SameColumns(const Schema& to, const Schema& from) {
  return std::ranges::equal(to.fields, from.fields, [](const Field& a, const Field& b) {
    return a.name == b.name && SameLayout(a.type, b.type);
  });
}

Table WithSchema(const Table& table, const Schema& schema) {
  const auto count = schema.fields.size();
  const auto& from = table.schema().fields;
  for (std::size_t i = 0; i < count; ++i)
    if (i >= from.size() || !SameLayout(schema.fields[i].type, from[i].type))
      throw EngineError(ErrorCode::Type, "batch schema differs from table");
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
  std::pmr::vector<Batch> batches(std::pmr::new_delete_resource());
  batches.reserve(table.batches().size());
  for (const auto& batch : table.batches()) {
    // The columns were checked when the batch was made, but not against these null rules.
    std::vector<Column> columns;
    columns.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
      columns.push_back(Retyped(budget, Columns(batch)[i], schema.fields[i].type));
      ValidateRequired(schema.fields[i], columns.back(), 0, batch.num_rows());
    }
    batches.push_back(BatchAccess::Make(std::make_shared<BatchData>(budget, schema, batch.num_rows(), columns)));
  }
  return MakeTable(schema, {}, std::move(batches));
}

uint64_t ExportTableBuffers(const Table& table) {
  const auto& data = TableAccess::Get(table);
  uint64_t bytes = 0;
  for (const auto& batch : data.batches) bytes += ExportBatch(batch);
  if (data.resource) bytes += data.resource->Export();
  return bytes;
}

namespace {
Batch MakeBatchImpl(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                    uint64_t rows, std::span<const Column> columns, bool sink, std::span<const uint8_t> checked = {}) {
  if (columns.size() != schema.fields.size()) {
    throw EngineError(ErrorCode::Invalid, "column count differs from schema");
  }
  for (std::size_t i = 0; i < columns.size(); ++i)
    ValidateColumn(schema.fields[i], rows, columns[i], sink, true, checked.empty() || !checked[i]);
  return BatchAccess::Make(std::make_shared<BatchData>(budget, schema, rows, columns));
}
}
Batch BuildBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, uint64_t rows,
                 const std::function<Column(size_t)>& make_column) {
  auto data = std::make_shared<BatchData>(budget, schema, rows, std::span<const Column>{});
  data->columns.reserve(schema.fields.size());
  for (size_t i = 0; i < schema.fields.size(); ++i) {
    auto column = make_column(i);
    ValidateColumn(schema.fields[i], rows, column, false);
    data->columns.push_back(std::move(column));
  }
  return BatchAccess::Make(std::move(data));
}
Batch MakeBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                uint64_t rows, std::span<const Column> columns) {
  return MakeBatchImpl(budget, schema, rows, columns, false);
}
Batch WithSchema(const std::shared_ptr<QueryBudget>& budget, const Batch& batch, const Schema& schema) {
  struct Both { Batch before, after; };
  const auto both = std::make_shared<const Both>(Both{batch, MakeBatch(budget, schema, batch.num_rows(), Columns(batch))});
  return BatchAccess::Make(std::shared_ptr<const BatchData>(both, &BatchAccess::Get(both->after)));
}
Batch MakeUncheckedBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                         uint64_t rows, std::span<const Column> columns) {
  return BatchAccess::Make(std::make_shared<BatchData>(budget, schema, rows, columns));
}
Batch MakeSinkBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema,
                    uint64_t rows, std::span<const Column> columns) {
  return MakeBatchImpl(budget, schema, rows, columns, true);
}
Batch MakeProjectedBatch(const std::shared_ptr<QueryBudget>& budget, const Schema& schema, uint64_t rows,
                         std::span<const Column> columns, std::span<const uint8_t> checked, bool sink) {
  return MakeBatchImpl(budget, schema, rows, columns, sink, checked);
}

std::span<const Column> Columns(const Batch& batch) { return BatchAccess::Get(batch).columns; }
namespace {
bool Charged(const Column& column, const auto& budget) {
  const auto* entries = TextEntriesOf(column);
  return column.values.ChargedTo(budget) && column.validity.ChargedTo(budget) && column.offsets.ChargedTo(budget) &&
         (!entries || entries->numbers.ChargedTo(budget)) &&
         (!column.children || std::ranges::all_of(column.children->columns, [&](const Column& c) { return Charged(c, budget); }));
}
}  // namespace
bool Column::ChargedTo(const QueryBudget& budget) const { return Charged(*this, budget); }
bool HasOwnStorage(const Batch& batch, size_t column) {
  const auto& data = BatchAccess::Get(batch);
  return Charged(data.columns[column], *data.resource);
}
uint64_t OwnedBytes(const Column& column, const QueryBudget& budget) {
  uint64_t bytes = 0;
  for (const auto* buffer : {&column.values, &column.validity, &column.offsets})
    if (!buffer->shared() && buffer->ChargedTo(budget)) bytes += buffer->capacity();
  if (column.children.use_count() == 1) {
    for (const auto& child : column.children->columns) bytes += OwnedBytes(child, budget);
    if (const auto* entries = TextEntriesOf(column); entries && entries->numbers.ChargedTo(budget)) bytes += entries->numbers.capacity();
  }
  return bytes;
}
uint64_t OwnedBytes(const Batch& batch, const QueryBudget& budget) {
  uint64_t bytes = 0;
  if (!BatchAccess::Shared(batch)) for (const auto& column : Columns(batch)) bytes += OwnedBytes(column, budget);
  return bytes;
}
bool IsForeign(const Batch& batch, const QueryBudget& budget) {
  return !std::ranges::all_of(Columns(batch), [&](const Column& c) { return c.ChargedTo(budget); });
}
void RequireCanonicalBatch(const Batch& batch) {
  for (const auto& column : Columns(batch))
    if (column.value_width)
      throw EngineError(ErrorCode::Internal, "private decimal storage cannot be published");
}

TableInputLease::TableInputLease(std::shared_ptr<MemoryLedger> ledger, Table input,
                                BudgetResource* scratch)
    : ledger_(std::move(ledger)), table_(std::move(input)) {
  if (!ledger_ || !scratch) throw EngineError(ErrorCode::Invalid, "input lease requires a ledger and allocator");
  std::pmr::vector<std::pair<const void*, std::size_t>> owners(scratch);
  owners.reserve(CheckedSize(table_.schema().fields.size(), 2));
  for (const auto& batch : table_.batches()) {
    owners.clear();
    auto visit = [&](auto& self, const Column& column) -> void {
      for (const auto* buffer : {&column.values, &column.validity, &column.offsets}) {
        const auto owner = buffer->ForeignOwner(ledger_.get());
        if (owner.first) owners.push_back(owner);
      }
      if (column.children) for (const auto& c : column.children->columns) self(self, c);
      // Without the dictionary, which is smaller and belongs to many batches.
      if (const auto* entries = TextEntriesOf(column))
        if (const auto owner = entries->numbers.ForeignOwner(ledger_.get()); owner.first) owners.push_back(owner);
    };
    for (const auto& col : Columns(batch)) visit(visit, col);
    std::sort(owners.begin(), owners.end(), [](const auto& a, const auto& b) {
      return std::less<const void*>{}(a.first, b.first);
    });
    const void* previous = nullptr;
    for (const auto& [owner, bytes] : owners) {
      if (owner != previous) imported_ = Add(imported_, bytes);
      previous = owner;
    }
  }
  std::lock_guard lock(ledger_->mutex);
  auto& imported = ledger_->counters.imported_logical_bytes;
  imported = Add(imported, imported_);
}

TableInputLease::~TableInputLease() {
  std::lock_guard lock(ledger_->mutex);
  ledger_->counters.imported_logical_bytes -= imported_;
}

namespace {
// Whether the entries have the text that the rows have. Only for builds with checks: it reads all of it.
[[maybe_unused]] bool EntriesFit(const Column& column, uint64_t rows) {
  if (!TextEntriesOf(column)) return true;
  const auto& entries = *TextEntriesOf(column);
  if (entries.numbers.size() < (column.offset + rows) * entries.width) return false;
  for (uint64_t row = 0; row < rows; ++row) {
    const auto text = StringAt(column, row);
    const auto number = entries.Number(column.offset + row);
    if (text && (number >= entries.dictionary->length || StringAt(entries.dictionary->columns.front(), number) != text)) return false;
  }
  return true;
}

bool PaysAsNumbers(const QueryBudget& budget, const Column& column, uint64_t rows, size_t threads) {
  const auto* entries = TextEntriesOf(column);
  if (!entries || !TextEntries::Pays(entries->dictionary->length, std::max(rows, entries->dictionary_rows / threads))) return false;
  // The texts take no room in the query, because they stay in the table. So they have to do where all threads together
  // would need more than a sixteenth of the limit for one column of numbers, or where the query needs its memory already.
  const auto& memory = *budget.state();
  return (column.offset + rows) * sizeof(uint32_t) <= memory.limit / threads / 16 && memory.Used() <= memory.limit / 2;
}

// The column as the readers of group keys want it: see Dictionary in utf8.h. The dictionary stays that of the table.
Column Numbers(const std::shared_ptr<QueryBudget>& budget, const Column& column, Buffer validity, uint64_t rows) {
  const auto& entries = *TextEntriesOf(column);
  auto wide = MutableBuffer::Allocate(budget, CheckedSize(column.offset + rows, sizeof(uint32_t)));
  auto* out = reinterpret_cast<uint32_t*>(wide.data()) + column.offset;
  const auto* numbers = entries.numbers.data() + column.offset * entries.width;
  if (entries.width == 1) CopyNumbers(reinterpret_cast<const uint8_t*>(numbers), rows, out);
  else CopyNumbers(reinterpret_cast<const uint16_t*>(numbers), rows, out);
  Column result(std::move(wide).Freeze(), std::move(validity), column.offset);
  result.children = entries.dictionary;
  return result;
}
}  // namespace

Batch ImportBatch(const std::shared_ptr<QueryBudget>& budget, BudgetResource* scratch,
                  const Batch& input, bool check, std::span<const Needed> needed, size_t threads) {
  RequireCanonicalBatch(input);
  std::pmr::unordered_map<const void*, Buffer> owners(scratch);

  auto import = [&](auto& self, const Column& column) -> Column {
    Column result{column.values.ImportInto(budget->state()->ledger, owners),
                       column.validity.ImportInto(budget->state()->ledger, owners), column.offset, 0,
                       column.offsets.ImportInto(budget->state()->ledger, owners), column.offset_width};
    if (column.children && !TextEntriesOf(column)) {
      // ImportInto rebinds the same immutable buffers to this ledger.
      auto children = AllocateChildren(budget, column.children->type, column.children->length);
      for (const auto& c : column.children->columns) children->columns.push_back(self(self, c));
      result.children = std::move(children);
    }
    return result;
  };
  const auto& schema = input.schema();
  auto data = std::make_shared<BatchData>(budget, schema, input.num_rows(), std::span<const Column>{});
  data->columns.reserve(schema.fields.size());
  for (size_t i = 0; i < schema.fields.size(); ++i) {
    assert(EntriesFit(Columns(input)[i], input.num_rows()));
    if (!needed.empty() && needed[i] == Needed::No) {
      data->columns.emplace_back();
      continue;
    }
    if (!needed.empty() && needed[i] == Needed::AsGroupKey && PaysAsNumbers(*budget, Columns(input)[i], input.num_rows(), threads)) {
      const auto& column = Columns(input)[i];
      data->columns.push_back(Numbers(budget, column, column.validity.ImportInto(budget->state()->ledger, owners), input.num_rows()));
      continue;
    }
    auto column = import(import, Columns(input)[i]);
    if (check) ValidateColumn(schema.fields[i], input.num_rows(), column, false);
    data->columns.push_back(std::move(column));
  }
  return BatchAccess::Make(std::move(data));
}

uint64_t ExportBatch(const Batch& batch) {
  RequireCanonicalBatch(batch);
  const auto& data = BatchAccess::Get(batch);
  uint64_t bytes = 0;
  auto visit = [&](auto& self, const Column& column) -> void {
    bytes += column.values.Export() + column.validity.Export() + column.offsets.Export();
    const auto nested = [&](const NestedColumns& columns) {
      for (const auto& c : columns.columns) self(self, c);
      // Those of a table that came straight from Arrow were never exported, but they are not of this query.
      const auto described = columns.resource->Export();
      if (columns.resource->SameBudget(*data.resource)) bytes += described;
    };
    if (const auto* entries = TextEntriesOf(column)) {
      bytes += entries->numbers.Export();
      nested(*entries->dictionary);
    } else if (column.children) {
      nested(*column.children);
    }
  };
  for (const auto& col : data.columns) visit(visit, col);
  return bytes + data.resource->Export();
}

}  // namespace quixote::detail

namespace quixote {

Batch::Batch(std::shared_ptr<const detail::BatchData> data) : data_(std::move(data)) {}
Batch Batch::WithoutColumns(Schema schema, uint64_t rows) {
  if (rows > INT64_MAX) throw EngineError(ErrorCode::Invalid, "a batch cannot have that many rows");
  const auto budget = std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(), UINT64_MAX);
  return detail::MakeBatch(budget, schema, rows, {});
}
uint64_t Batch::num_rows() const noexcept { return data_->rows; }
const Schema& Batch::schema() const& noexcept { return data_->schema; }

Table::Table(std::shared_ptr<const detail::TableData> data) : data_(std::move(data)) {}

Table Table::FromBatches(Schema schema, std::vector<Batch> batches) {
  return detail::MakeTable(std::move(schema), {},
      std::pmr::vector<Batch>(batches.begin(), batches.end(), std::pmr::new_delete_resource()));
}

std::optional<QueryProfile> Table::profile() const {
  if (data_->profile) return *data_->profile;
  return {};
}
uint64_t Table::num_rows() const noexcept { return data_->rows; }
const Schema& Table::schema() const& noexcept { return data_->schema; }
std::span<const Batch> Table::batches() const& noexcept { return data_->batches; }

}  // namespace quixote
