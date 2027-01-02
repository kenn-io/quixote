// SPDX-License-Identifier: MIT
#include "batch.h"
#include "decimal.h"
#include "simd_filter.h"
#include "stack_guard.h"
#include "string_ops_view.h"
#include "table_input.h"
#include "text_hash.h"
#include "utf8.h"
#include "vendor/arrow/bit_util.h"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstring>
#include <functional>
#include <limits>
#include <numeric>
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
    case TypeId::kDuration: return std::string("duration(") + UnitName(unit()) + ")";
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
    case TypeId::kDuration:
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

bool AllSet(const uint8_t* bits, uint64_t begin, uint64_t end) {
  for (; begin < end && begin % 8; ++begin) if (!bits::GetBit(bits, begin)) return false;
  for (; end - begin >= 64; begin += 64) {
    uint64_t word;
    std::memcpy(&word, bits + begin / 8, sizeof word);
    if (word != UINT64_MAX) return false;
  }
  for (; begin < end; ++begin) if (!bits::GetBit(bits, begin)) return false;
  return true;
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
    // Nothing below depends on where a null is.
    if (!AllSet(reinterpret_cast<const uint8_t*>(c.validity.data()), start, end))
      throw EngineError(ErrorCode::Invalid, "non-nullable field contains nulls");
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
    case TypeId::kDuration:
    case TypeId::Int64: bytes = CheckedSize(end, 8); break;
    case TypeId::UInt32:
    case TypeId::Float32:
    case TypeId::Int32:
    case TypeId::kTime32:
    case TypeId::Date32: bytes = CheckedSize(end, 4); break;
    case TypeId::Decimal128: bytes = CheckedSize(end, column.value_width ? column.value_width : 16); break;
    case TypeId::kLargeUtf8:
    case TypeId::kLargeBinary:
    case TypeId::Binary:
    case TypeId::Utf8: {
      bytes = 0;
      if (Dictionary(column)) {
        if (!sink) throw EngineError(ErrorCode::Internal, "private dictionary keys cannot be published");
        if (column.children->type != field.type || column.children->columns.size() != 1)
          throw EngineError(ErrorCode::Invalid, "dictionary column differs from schema");
        bytes = CheckedSize(end, sizeof(uint32_t));
        break;
      }
      if (column.offset_width != field.type.offset_width())
        throw EngineError(ErrorCode::Invalid, "column offset width differs from schema");
      if (!rows && !end && !column.offsets.size()) break;
      if (column.offsets.size() < CheckedSize(Add(end, 1), column.offset_width))
        throw EngineError(ErrorCode::Invalid, "truncated UTF-8 offsets");
      const int64_t text_bytes = check_offsets ? ValidateOffsets(column, end, false) : StringOffset(column, end);
      if (text_bytes < 0) throw EngineError(ErrorCode::Invalid, "negative UTF-8 offset");
      bytes = CheckedSize(static_cast<uint64_t>(text_bytes));
      break;
    }
    case TypeId::Int8: case TypeId::UInt8: bytes = CheckedSize(end); break;
    case TypeId::Int16: case TypeId::UInt16: bytes = CheckedSize(end, 2); break;
    case TypeId::Boolean: bytes = CheckedSize(bitmap_size); break;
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
  dictionary->dictionary_identity = std::make_unique<DictionaryIdentity>(dictionary->resource.get());
  return dictionary;
}

bool EntriesAreValid(const NestedColumns& dict) noexcept {
  auto* id = dict.dictionary_identity.get();
  if (id && id->offsets_valid.load(std::memory_order_acquire)) return true;
  if (dict.columns.empty()) return false;
  const auto& texts = dict.columns.front();
  const uint64_t entries = dict.length;
  if (!entries) return true;  // It may come without any offset.
  const uint8_t width = texts.offset_width;
  if (width != 4 && width != 8) return false;
  const uint64_t base = texts.offset;
  if (texts.offsets.size() < (base + entries + 1) * width) return false;
  const auto* raw = texts.offsets.data();
  auto check = [&]<class Offset>() -> bool {
    Offset prev = LoadOffset<Offset>(raw, base);
    if (prev < 0) return false;
    for (uint64_t i = 0; i < entries; ++i) {
      const Offset next = LoadOffset<Offset>(raw, base + i + 1);
      if (next < prev) return false;
      prev = next;
    }
    return static_cast<uint64_t>(prev) <= texts.values.size();
  };
  const bool valid = width == 8 ? check.template operator()<int64_t>() : check.template operator()<int32_t>();
  if (valid && id) id->offsets_valid.store(true, std::memory_order_release);
  return valid;
}

std::pair<uint32_t, uint32_t> DictionaryEmptyInfo(const NestedColumns& dict) {
  auto* id = dict.dictionary_identity.get();
  if (!id || !id->offsets_valid.load(std::memory_order_acquire)) return {2, 0};
  const uint64_t cached = id->empty_info.load(std::memory_order_acquire);
  if (cached) return {static_cast<uint32_t>((cached >> 32) & 3u), static_cast<uint32_t>(cached)};
  const auto& texts = dict.columns.front();
  const auto* offsets = texts.offsets.data();
  const auto width = texts.offset_width;
  const auto* validity = texts.validity.size()
      ? reinterpret_cast<const uint8_t*>(texts.validity.data()) : nullptr;
  const auto base = texts.offset;
  uint32_t count = 0, code = 0;
  auto scan = [&]<class Offset>() {
    Offset prev = LoadOffset<Offset>(offsets, base);
    for (uint64_t i = 0; i < dict.length; ++i) {
      const Offset next = LoadOffset<Offset>(offsets, base + i + 1);
      if (prev == next && (!validity || bits::GetBit(validity, base + i))) {
        if (count == 0) code = static_cast<uint32_t>(i);
        if (++count >= 2) break;
      }
      prev = next;
    }
  };
  if (width == 8) scan.template operator()<int64_t>();
  else scan.template operator()<int32_t>();
  const uint32_t clamped = std::min<uint32_t>(count, 2);
  const uint64_t packed = (uint64_t{1} << 34) | (uint64_t{clamped} << 32) | code;
  id->empty_info.store(packed, std::memory_order_release);
  return {clamped, code};
}

DictCanonicalizer::DictCanonicalizer(std::pmr::memory_resource* resource,
                                     std::vector<std::shared_ptr<const NestedColumns>> dicts, size_t contexts)
    : resource_(resource), dicts_(std::move(dicts)), workers_(std::max<size_t>(1, contexts)) {
  for (const auto& dict : dicts_) {
    if (!dict || !dict->dictionary_identity ||
        !dict->dictionary_identity->offsets_valid.load(std::memory_order_acquire) ||
        dict->length >= UINT32_MAX ||
        dict->dictionary_identity->identity_checked.load(std::memory_order_acquire)) continue;
    bool duplicate = false;
    for (const auto& j : jobs_) {
      if (j->dict.get() == dict.get()) { duplicate = true; break; }
    }
    if (duplicate) continue;
    auto job = std::make_unique<Job>(resource_);
    job->dict = dict;
    job->total_slices = (dict->length + kSliceEntries - 1) / kSliceEntries;
    job->buckets.reserve(workers_);
    for (size_t w = 0; w < workers_; ++w) {
      auto& wb = job->buckets.emplace_back();
      wb.resize(kPartitions);
    }
    job->worker_reserved.assign(workers_, 0);
    job->dups.resize(kPartitions);
    jobs_.push_back(std::move(job));
  }
  if (jobs_.empty()) done_.store(true, std::memory_order_release);
}

DictCanonicalizer::StepResult DictCanonicalizer::Step(size_t context) {
  if (done_.load(std::memory_order_acquire) || aborted_.load(std::memory_order_acquire)) return StepResult::Done;
  for (auto& job : jobs_) {
    if (aborted_.load(std::memory_order_acquire)) return StepResult::Done;
    if (job->finished.load(std::memory_order_acquire)) continue;
    const auto& dict = *job->dict;
    const StringColumnView texts(dict.columns.front());
    // Phase 1: cooperatively hash dictionary slices into 256 buckets and track empty entries.
    const uint64_t slice = job->next_slice.fetch_add(1, std::memory_order_relaxed);
    if (slice < job->total_slices) {
      const uint64_t begin = slice * kSliceEntries;
      const uint64_t end = std::min<uint64_t>(dict.length, begin + kSliceEntries);
      const size_t wi = context % job->buckets.size();
      auto& wb = job->buckets[wi];
      if (!job->worker_reserved[wi]) {
        job->worker_reserved[wi] = 1;
        const size_t est = static_cast<size_t>((dict.length / job->buckets.size() / kPartitions) * 5 / 4 + 16);
        for (size_t p = 0; p < kPartitions; ++p) wb[p].reserve(est);
      }
      uint32_t local_empty = 0, local_empty_code = 0;
      for (uint64_t i = begin; i < end; ++i) {
        if (const auto sv = texts.Get(i)) {
          if (sv->empty()) {
            if (local_empty == 0) local_empty_code = static_cast<uint32_t>(i);
            ++local_empty;
          }
          const uint64_t h = HashText64(*sv);
          wb[static_cast<size_t>(h >> 56)].push_back({static_cast<uint32_t>(h), static_cast<uint32_t>(i)});
        }
      }
      if (local_empty) {
        if (job->empty_count.fetch_add(local_empty, std::memory_order_relaxed) == 0 && local_empty == 1)
          job->empty_code.store(local_empty_code, std::memory_order_relaxed);
      }
      if (job->slices_done.fetch_add(1, std::memory_order_acq_rel) + 1 == job->total_slices)
        return StepResult::WakeAndContinue;
      return StepResult::Worked;
    }
    if (job->slices_done.load(std::memory_order_acquire) < job->total_slices) continue;
    // Phase 2: cooperatively probe each partition zero-copy against `texts`.
    const size_t p = job->next_part.fetch_add(1, std::memory_order_relaxed);
    if (p < kPartitions) {
      size_t total = 0;
      for (const auto& wb : job->buckets) total += wb[p].size();
      if (total > 1) {
        const size_t cap = std::bit_ceil(std::max<size_t>(16, total * 2));
        const size_t mask = cap - 1;
        std::pmr::vector<Entry> table(cap, Entry{0, UINT32_MAX}, resource_);
        uint64_t local_dups = 0;
        auto& dup_out = job->dups[p];
        for (const auto& wb : job->buckets) {
          for (const auto& e : wb[p]) {
            size_t slot = e.h32 & mask;
            while (true) {
              auto& cur = table[slot];
              if (cur.code == UINT32_MAX) {
                cur = e;
                break;
              }
              if (cur.h32 == e.h32 && *texts.Get(cur.code) == *texts.Get(e.code)) {
                dup_out.emplace_back(e.code, cur.code);
                ++local_dups;
                break;
              }
              slot = (slot + 1) & mask;
            }
          }
        }
        if (local_dups) job->dup_count.fetch_add(local_dups, std::memory_order_relaxed);
      }
      for (auto& wb : job->buckets) {
        std::pmr::vector<Entry>(resource_).swap(wb[p]);
      }
      if (job->parts_done.fetch_add(1, std::memory_order_acq_rel) + 1 == kPartitions) {
        auto& id = *dict.dictionary_identity;
        const uint32_t ec = std::min<uint32_t>(job->empty_count.load(std::memory_order_relaxed), 2);
        const uint32_t ecode = ec == 1 ? job->empty_code.load(std::memory_order_relaxed) : 0;
        id.empty_info.store((uint64_t{1} << 34) | (uint64_t{ec} << 32) | ecode, std::memory_order_release);
        std::lock_guard lock(id.mutex);
        if (!id.identity_checked.load(std::memory_order_relaxed)) {
          if (job->dup_count.load(std::memory_order_relaxed) == 0) {
            id.unique = true;
          } else {
            id.unique = false;
            try {
              id.canonical.resize(static_cast<size_t>(dict.length));
            } catch (...) {
              id.canonical.clear();
              throw;
            }
            std::iota(id.canonical.begin(), id.canonical.end(), uint32_t{0});
            for (const auto& part_dups : job->dups)
              for (const auto& [dup, rep] : part_dups) id.canonical[dup] = rep;
          }
          id.identity_checked.store(true, std::memory_order_release);
        }
        std::pmr::vector<std::pmr::vector<std::pair<uint32_t, uint32_t>>>(resource_).swap(job->dups);
        job->finished.store(true, std::memory_order_release);
        if (jobs_done_.fetch_add(1, std::memory_order_acq_rel) + 1 == jobs_.size()) {
          done_.store(true, std::memory_order_release);
          return StepResult::Done;
        }
        return StepResult::WakeAndContinue;
      }
      return StepResult::Worked;
    }
  }
  return (done_.load(std::memory_order_acquire) || aborted_.load(std::memory_order_acquire))
      ? StepResult::Done : StepResult::Waiting;
}

namespace {
// Copies numbers that fit into the other width, from any address. Compilers make vector code of a loop with a constant number of steps, if
// they know that a store changes no number that is still to be read.
template <class From, class To>
void CopyNumbers(const std::byte* __restrict from, size_t count, To* __restrict to) {
  constexpr size_t kBlock = 64;
  const auto copy = [&](size_t i) {
    From number;
    std::memcpy(&number, from + i * sizeof(From), sizeof(From));
    to[i] = static_cast<To>(number);
  };
  size_t i = 0;
  for (; count - i >= kBlock; i += kBlock)
    for (size_t k = 0; k < kBlock; ++k) copy(i + k);
  for (; i < count; ++i) copy(i);
}
}  // namespace

std::shared_ptr<const TextEntries> TextEntries::Make(const std::shared_ptr<QueryBudget>& budget, const std::byte* numbers, uint64_t rows,
                                                     std::shared_ptr<const NestedColumns> dictionary) {
  const auto width = WidthFor(dictionary->length);
  auto narrow = MutableBuffer::Allocate(budget, CheckedSize(rows, width));
  if (width == 1) CopyNumbers<uint32_t>(numbers, rows, reinterpret_cast<uint8_t*>(narrow.data()));
  else CopyNumbers<uint32_t>(numbers, rows, reinterpret_cast<uint16_t*>(narrow.data()));
  // Not allocated through the resource of the dictionary, which can be that of a query that has ended.
  return std::make_shared<const TextEntries>(budget->state()->ledger, std::move(narrow).Freeze(), width, rows, std::move(dictionary));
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
// Whether values of type `from` can be values of type `to`, with the same names inside structs. The entries of a map are a
// struct whose `names` do not matter.
bool SameKind(const Type& to, const Type& from, bool names = true) {
  CheckStack();
  if (to == from || (to.is_text() && from.is_text()) || (to.is_binary() && from.is_binary())) return true;
  if (!to.is_nested() || (to.id() != from.id() && !(to.is_list() && from.is_list())) || (to.keys_sorted() && !from.keys_sorted())) return false;
  return std::ranges::equal(to.fields(), from.fields(), [&](const Field& a, const Field& b) {
    return (!names || a.name == b.name || to.has_list_offsets()) && SameKind(a.type, b.type, to.id() != TypeId::kMap);
  });
}

// For two types of the same kind: whether their columns have the same buffers.
bool SameOffsets(const Type& to, const Type& from) {
  CheckStack();
  return to == from || (to.offset_width() == from.offset_width() &&
      std::ranges::equal(to.fields(), from.fields(), [](const Field& a, const Field& b) { return SameOffsets(a.type, b.type); }));
}

// Whether the offsets of `type` can count what these rows of a column of type `from` have.
bool OffsetsReach(const Type& type, const Type& from, const Column& column, uint64_t first, uint64_t rows) {
  CheckStack();
  if (!rows || SameOffsets(type, from)) return true;
  auto begin = column.offset + first;
  if (type.has_byte_offsets() || type.has_list_offsets()) {
    const auto start = static_cast<uint64_t>(StringOffset(column, begin));
    rows = static_cast<uint64_t>(StringOffset(column, begin + rows)) - start;
    begin = start;
    if (type.offset_width() == 4 && rows > INT32_MAX) return false;
  }
  for (std::size_t i = 0; i < type.fields().size(); ++i)
    if (!OffsetsReach(type.fields()[i].type, from.fields()[i].type, column.children->columns[i], begin, rows)) return false;
  return true;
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

template <class To, class From>
void CopyOffsets(const std::byte* from, uint64_t count, To* to) {
  const auto start = LoadOffset<From>(from, 0);
  for (uint64_t i = 0; i < count; ++i) to[i] = static_cast<To>(LoadOffset<From>(from, i) - start);
}

// The bits from `first` on. They are copied only if they begin inside a byte.
Buffer BitsFrom(const std::shared_ptr<QueryBudget>& budget, const Buffer& bits, uint64_t first, uint64_t count) {
  if (!bits.size() || !count) return {};
  if (first % 8 == 0) return bits.Slice(first / 8, (count + 7) / 8);
  auto out = MutableBuffer::Allocate(budget, (count + 7) / 8);
  for (uint64_t at = 0; at < count; at += 64) {
    const auto some = static_cast<unsigned>(std::min<uint64_t>(64, count - at));
    const auto word = ValidityMask(reinterpret_cast<const uint8_t*>(bits.data()), first + at, some);
    std::memcpy(out.data() + at / 8, &word, (some + 7) / 8);
  }
  return std::move(out).Freeze();
}

// These rows of a column of type `from`, with the offsets of `type`.
Column WithOffsets(const std::shared_ptr<QueryBudget>& budget, const Column& column, const Type& from, const Type& type,
                   uint64_t first, uint64_t rows) {
  CheckStack();
  if (SameOffsets(type, from)) {
    auto result = Retyped(budget, column, type);
    result.offset += first;
    return result;
  }
  auto begin = column.offset + first, count = rows;
  Column result;
  result.offset_width = type.offset_width();
  result.validity = BitsFrom(budget, column.validity, begin, rows);
  if (type.has_byte_offsets() || type.has_list_offsets()) {
    count = 0;
    if (rows) {
      const auto* starts = column.offsets.data() + begin * column.offset_width;
      auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, type.offset_width()));
      const auto copy = [&]<class To>(To* to) {
        if (column.offset_width == 8) CopyOffsets<To, int64_t>(starts, rows + 1, to);
        else CopyOffsets<To, int32_t>(starts, rows + 1, to);
      };
      if (type.offset_width() == 8) copy(reinterpret_cast<int64_t*>(offsets.data()));
      else copy(reinterpret_cast<int32_t*>(offsets.data()));
      result.offsets = std::move(offsets).Freeze();
      const auto end = static_cast<uint64_t>(StringOffset(column, begin + rows));
      begin = static_cast<uint64_t>(StringOffset(column, begin));
      count = end - begin;
    }
    if (type.has_byte_offsets()) {
      if (count) result.values = column.values.Slice(begin, count);
      return result;
    }
  }
  auto children = AllocateChildren(budget, type, count);
  for (std::size_t i = 0; i < type.fields().size(); ++i)
    children->columns.push_back(WithOffsets(budget, column.children->columns[i], from.fields()[i].type, type.fields()[i].type, count ? begin : 0, count));
  result.children = std::move(children);
  return result;
}
}  // namespace

std::optional<Type> TypeForBoth(const Type& a, const Type& b, bool keep_lengths) {
  CheckStack();
  if (a == b) return a;
  if (a.is_text() && b.is_text()) return Type::LargeUtf8();
  if (a.is_binary() && b.is_binary()) return Type::LargeBinary();
  if ((a.is_duration() && b == Type::Int64) || (a == Type::Int64 && b.is_duration())) return keep_lengths == a.is_duration() ? a : b;
  const auto both = [&](const Field& x, const Field& y, const char* name) -> std::optional<Field> {
    auto type = TypeForBoth(x.type, y.type, keep_lengths);
    if (!type) return {};
    return Field{x.name == y.name ? x.name : name, std::move(*type), x.nullable || y.nullable};
  };
  if (a.is_list() && b.is_list()) {
    auto item = both(a.fields()[0], b.fields()[0], "element");
    if (!item) return {};
    return a.id() == TypeId::kList && b.id() == TypeId::kList ? Type::List(std::move(*item)) : Type::LargeList(std::move(*item));
  }
  if (a.id() != b.id()) return {};
  if (a.id() == TypeId::kMap) {
    auto key = both(a.key_field(), b.key_field(), ""), item = both(a.item_field(), b.item_field(), "");
    if (!key || !item) return {};
    // Together, so that they stay two different names.
    if (key->name.empty() || item->name.empty()) key->name = "key", item->name = "value";
    return Type::Map(std::move(*key), std::move(*item), a.keys_sorted() && b.keys_sorted());
  }
  if (a.id() != TypeId::kStruct || a.fields().size() != b.fields().size()) return {};
  std::vector<Field> fields;
  for (size_t i = 0; i < a.fields().size(); ++i) {
    if (a.fields()[i].name != b.fields()[i].name) return {};
    auto field = both(a.fields()[i], b.fields()[i], "");
    if (!field) return {};
    fields.push_back(std::move(*field));
  }
  return Type::Struct(std::move(fields));
}

bool SameColumns(const Schema& to, const Schema& from) {
  return std::ranges::equal(to.fields, from.fields, [](const Field& a, const Field& b) {
    return a.name == b.name && SameKind(a.type, b.type);
  });
}

Table WithSchema(const Table& table, const Schema& schema) {
  const auto count = schema.fields.size();
  const auto& from = table.schema().fields;
  for (std::size_t i = 0; i < count; ++i)
    if (i >= from.size() || !SameKind(schema.fields[i].type, from[i].type))
      throw EngineError(ErrorCode::Type, "batch schema differs from table");
  const auto budget = std::make_shared<QueryBudget>(std::make_shared<MemoryLedger>(), UINT64_MAX);
  std::pmr::vector<Batch> batches(std::pmr::new_delete_resource());
  batches.reserve(table.batches().size());
  const auto reach = [&](const Batch& batch, uint64_t first, uint64_t rows) {
    for (std::size_t i = 0; i < count; ++i)
      if (!OffsetsReach(schema.fields[i].type, from[i].type, Columns(batch)[i], first, rows)) return false;
    return true;
  };
  for (const auto& batch : table.batches()) {
    uint64_t first = 0;
    do {
      auto rows = batch.num_rows() - first;
      while (!reach(batch, first, rows)) {
        if (rows == 1) throw EngineError(ErrorCode::ResourceLimit, "a value is too large for 32-bit offsets");
        rows = (rows + 1) / 2;
      }
      // The columns were checked when the batch was made, but not against these null rules.
      std::vector<Column> columns;
      columns.reserve(count);
      for (std::size_t i = 0; i < count; ++i) {
        columns.push_back(WithOffsets(budget, Columns(batch)[i], from[i].type, schema.fields[i].type, first, rows));
        ValidateRequired(schema.fields[i], columns.back(), 0, rows);
      }
      batches.push_back(BatchAccess::Make(std::make_shared<BatchData>(budget, schema, rows, columns)));
      first += rows;
    } while (first < batch.num_rows());
  }
  return MakeTable(schema, {}, std::move(batches));
}

void DropIdleBits(std::span<Column> columns, uint64_t rows) {
  for (auto& column : columns)
    if (column.validity.size() && AllSet(reinterpret_cast<const uint8_t*>(column.validity.data()), column.offset, column.offset + rows))
      column.validity = {};
}

Table WithoutIdleBits(const std::shared_ptr<MemoryLedger>& ledger, const Table& table) {
  const auto with_bits = [](std::span<const Column> columns) {
    return std::ranges::count_if(columns, [](const auto& column) { return column.validity.size() != 0; });
  };
  const auto batches = table.batches();
  std::vector<std::pair<size_t, std::vector<Column>>> changed;
  for (size_t b = 0; b < batches.size(); ++b) {
    const auto before = Columns(batches[b]);
    if (!with_bits(before)) continue;
    std::vector<Column> columns(before.begin(), before.end());
    DropIdleBits(columns, batches[b].num_rows());
    if (with_bits(columns) != with_bits(before)) changed.emplace_back(b, std::move(columns));
  }
  if (changed.empty()) return table;
  // A query that comes meanwhile can wait for what this does not need in the end.
  struct Notice {
    MemoryLedger& ledger;
    ~Notice() { ledger.NotifyRelease(); }
  } const after_the_budget{*ledger};
  const auto described = Add(sizeof(BatchData), Add(SchemaBytes(table.schema()), CheckedSize(table.schema().fields.size() + 1, sizeof(Column))));
  const auto runtime = ledger->observer.lock();
  const auto budget = runtime ? runtime->TryReserve(Add(CheckedSize(changed.size() + 1, Add(described, 1024)), CheckedSize(batches.size(), sizeof(Batch)))) : nullptr;
  if (!budget) return table;
  try {
    const auto resource = std::make_shared<BudgetResource>(budget);
    std::pmr::vector<Batch> out(batches.begin(), batches.end(), resource.get());
    for (const auto& [b, columns] : changed) out[b] = MakeUncheckedBatch(budget, table.schema(), batches[b].num_rows(), columns);
    auto result = MakeTable(table.schema(), resource, std::move(out));
    ExportTableBuffers(result);
    return result;
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    return table;
  }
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
  for (const auto& column : Columns(batch)) {
    if (Dictionary(column))
      throw EngineError(ErrorCode::Internal, "private dictionary keys cannot be published");
    if (column.value_width)
      throw EngineError(ErrorCode::Internal, "private decimal storage cannot be published");
  }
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
  if (entries.width == 1) CopyNumbers<uint8_t>(numbers, rows, out);
  else CopyNumbers<uint16_t>(numbers, rows, out);
  Column result(std::move(wide).Freeze(), std::move(validity), column.offset);
  result.children = entries.dictionary;
  return result;
}
}  // namespace

StoredNumbers::~StoredNumbers() { if (budget_) budget_->RemoveSpare(this); }

void StoredNumbers::Close() noexcept {
  if (budget_) budget_->RemoveSpare(this);
  budget_.reset();
  for (const auto& entries : made_) entries->open = false;
  made_.clear();
}

void StoredNumbers::GiveBack() noexcept {
  std::lock_guard lock(mutex_);
  gave_back_ = true;
  for (const auto& entries : made_) entries->Settle(0);
  made_.clear();
  columns_.clear();
}

std::shared_ptr<const TextEntries> StoredNumbers::Keep(const std::shared_ptr<QueryBudget>& budget, size_t column, const std::byte* numbers, uint64_t rows,
                                                       const std::shared_ptr<const NestedColumns>& given) {
  if (!rows || given->length > TextEntries::kMost) return {};
  return Keep(budget, [&] { auto common = Common(budget, column, given);
    return common ? TextEntries::Make(budget, numbers, rows, std::move(common)) : nullptr;
  });
}

std::shared_ptr<const TextEntries> StoredNumbers::Keep(const std::shared_ptr<QueryBudget>& budget,
                                                       const std::function<std::shared_ptr<const TextEntries>()>& make) {
  {
    std::lock_guard lock(mutex_);
    if (gave_back_) return {};
  }
  std::shared_ptr<const TextEntries> entries;
  try {
    entries = make();
  } catch (const EngineError& error) {
    if (error.code() != ErrorCode::ResourceLimit) throw;
    GiveBack();  // The texts alone have to do, and can need what the others have.
  }
  if (!entries) return {};
  entries->open = true;
  bool first = false;
  {
    std::lock_guard lock(mutex_);
    if (gave_back_) return {};
    made_.push_back(entries);
    first = !std::exchange(budget_, budget->state());
  }
  if (first) budget->state()->AddSpare(this, [](void* self) noexcept { static_cast<StoredNumbers*>(self)->GiveBack(); });
  return entries;
}

namespace {
// A copy of a dictionary that the application owns, or the same one if it is not the application's. The table must not keep more of an
// Arrow table alive than it shows, and that can be all other columns. A query reads only those entries that a row has, and so nobody has
// looked at the others yet. Null if one of them does not fit the texts.
std::shared_ptr<const NestedColumns> OwnDictionary(const std::shared_ptr<QueryBudget>& budget, const std::shared_ptr<const NestedColumns>& given) {
  const auto& from = given->columns.front();
  if (!from.values.FromApplication() && !from.offsets.FromApplication() && !from.validity.FromApplication()) return given;
  const auto copy = [&]<class Offset>() -> std::shared_ptr<const NestedColumns> {
    const auto start_of = [starts = from.offsets.data() + from.offset * sizeof(Offset)](uint64_t entry) {
      return static_cast<uint64_t>(LoadOffset<Offset>(starts, entry));
    };
    const auto begin = start_of(0);
    for (uint64_t i = 0; i < given->length; ++i) if (start_of(i) > start_of(i + 1)) return {};
    const auto bytes = start_of(given->length) - begin;
    if (begin > from.values.size() || bytes > from.values.size() - begin) return {};
    // So many bytes would pay only for more rows than that, and nobody knows yet whether they come: see WorthKeeping.
    if (constexpr uint64_t kMostBytes = 64 << 20; bytes > kMostBytes) return {};
    auto offsets = MutableBuffer::Allocate(budget, CheckedSize(given->length + 1, sizeof(Offset)));
    for (uint64_t i = 0; i <= given->length; ++i) reinterpret_cast<Offset*>(offsets.data())[i] = static_cast<Offset>(start_of(i) - begin);
    auto values = MutableBuffer::Allocate(budget, bytes);
    if (bytes) std::memcpy(values.data(), from.values.data() + begin, bytes);
    Column texts(std::move(values).Freeze(), {}, 0, 0, std::move(offsets).Freeze(), sizeof(Offset));
    if (from.validity.size()) {
      const auto* const valid = reinterpret_cast<const uint8_t*>(from.validity.data());
      auto validity = MutableBuffer::Allocate(budget, (given->length + 7) / 8);
      std::memset(validity.data(), 0, validity.size());
      for (uint64_t i = 0; i < given->length; ++i)
        if (bits::GetBit(valid, from.offset + i)) validity.data()[i / 8] |= std::byte(1U << (i % 8));
      texts.validity = std::move(validity).Freeze();
    }
    return NestedColumns::MakeDictionary(budget, given->type, given->length, std::move(texts));
  };
  return from.offset_width == 8 ? copy.template operator()<int64_t>() : copy.template operator()<int32_t>();
}
}  // namespace

std::shared_ptr<const NestedColumns> StoredNumbers::Common(const std::shared_ptr<QueryBudget>& budget, size_t column,
                                                           const std::shared_ptr<const NestedColumns>& given) {
  const auto bytes = [](const NestedColumns& dictionary) {
    const auto& texts = dictionary.columns.front();
    return static_cast<uint64_t>(StringOffset(texts, texts.offset + dictionary.length) - StringOffset(texts, texts.offset));
  };
  const auto same_texts = [](const NestedColumns& a, const NestedColumns& b) {
    for (uint64_t i = 0; i < a.length; ++i)
      if (StringAt(a.columns.front(), i) != StringAt(b.columns.front(), i)) return false;
    return true;
  };
  const auto is_given = [&](const Known& known) { return !known.given.owner_before(given) && !given.owner_before(known.given); };
  std::shared_ptr<const NestedColumns> found, own;
  for (size_t seen = 0;;) {
    std::vector<std::shared_ptr<const NestedColumns>> alike;
    {
      std::lock_guard lock(mutex_);
      if (columns_.size() <= column) columns_.resize(column + 1);
      auto& all = columns_[column];
      // Most batches have the one of the batch before, or of another thread.
      for (auto known = all.rbegin(); known != all.rend(); ++known) if (is_given(*known)) return known->kept;
      if (own && !found)
        for (; seen < all.size(); ++seen)
          if (const auto& kept = all[seen].kept; kept->length == own->length && bytes(*kept) == bytes(*own)) alike.push_back(kept);
      if (own && (found || alike.empty())) {
        if (!found) found = own;
        // A part of a row group that is done leaves its place to the next one.
        const auto free = std::ranges::find_if(all, [&](const Known& known) { return known.kept == found && known.given.expired(); });
        if (free != all.end()) free->given = given;
        else all.push_back({given, found});
        return found;
      }
    }
    // Not under the lock, because a dictionary can have many entries. Meanwhile another thread can add the same one.
    if (!own && !(own = OwnDictionary(budget, given))) return {};
    for (const auto& kept : alike) if (same_texts(*kept, *own)) {
      found = kept;
      break;
    }
  }
}

namespace {
// The texts of a column that has the numbers of dictionary entries.
template <class Offset, class EntryOffset>
Column TextsOfEntries(const std::shared_ptr<QueryBudget>& budget, const Column& column, uint64_t rows) {
  const auto& entries = *Dictionary(column);
  // Both can begin anywhere if they come from an Arrow table.
  const auto entry_of = [numbers = column.values.data() + column.offset * sizeof(uint32_t)](uint64_t row) -> uint64_t {
    uint32_t number;
    std::memcpy(&number, numbers + row * sizeof(number), sizeof(number));
    return number;
  };
  const auto start_of = [starts = entries.offsets.data() + entries.offset * sizeof(EntryOffset)](uint64_t entry) {
    return static_cast<uint64_t>(LoadOffset<EntryOffset>(starts, entry));
  };
  const auto* const valid = column.validity.size() ? reinterpret_cast<const uint8_t*>(column.validity.data()) : nullptr;
  const auto size_of = [&](uint64_t row) -> uint64_t {
    return valid && !bits::GetBit(valid, column.offset + row) ? 0 : start_of(entry_of(row) + 1) - start_of(entry_of(row));
  };
  auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, sizeof(Offset)));
  auto* const ends = reinterpret_cast<Offset*>(offsets.data());
  uint64_t total = 0;
  for (uint64_t row = 0; row < rows; ++row) {
    ends[row] = static_cast<Offset>(total);
    total += size_of(row);
  }
  if (total > static_cast<uint64_t>(std::numeric_limits<Offset>::max()))
    throw EngineError(ErrorCode::ResourceLimit, "byte data exceeds 32-bit offsets");
  ends[rows] = static_cast<Offset>(total);
  auto bytes = MutableBuffer::Allocate(budget, total);
  // Most texts are short. A block of constant size takes no call, and may reach over the end of a text, but not of a buffer.
  constexpr uint64_t kBlock = 16;
  const auto* const from = entries.values.data();
  auto* const to = bytes.data();
  const uint64_t from_size = entries.values.size();
  for (uint64_t row = 0; row < rows; ++row) {
    const auto at = static_cast<uint64_t>(ends[row]), size = static_cast<uint64_t>(ends[row + 1]) - at;
    if (!size) continue;  // There can be anything under a null, and no entry at all.
    const auto start = start_of(entry_of(row));
    if (size <= kBlock && start + kBlock <= from_size && at + kBlock <= total) std::memcpy(to + at, from + start, kBlock);
    else std::memcpy(to + at, from + start, size);
  }
  Column texts(std::move(bytes).Freeze(), {}, 0, 0, std::move(offsets).Freeze(), sizeof(Offset));
  if (valid && !column.offset) {
    texts.validity = column.validity;
  } else if (valid) {
    auto bitmap = MutableBuffer::Allocate(budget, (rows + 7) / 8);
    std::memset(bitmap.data(), 0, bitmap.size());
    for (uint64_t row = 0; row < rows; ++row)
      if (bits::GetBit(valid, column.offset + row)) bitmap.data()[row / 8] |= std::byte(1U << (row % 8));
    texts.validity = std::move(bitmap).Freeze();
  }
  return texts;
}

Column TextsOfEntries(const std::shared_ptr<QueryBudget>& budget, const Type& type, const Column& column, uint64_t rows) {
  const bool wide = Dictionary(column)->offset_width == 8;
  if (type.offset_width() == 8) return wide ? TextsOfEntries<int64_t, int64_t>(budget, column, rows) : TextsOfEntries<int64_t, int32_t>(budget, column, rows);
  return wide ? TextsOfEntries<int32_t, int64_t>(budget, column, rows) : TextsOfEntries<int32_t, int32_t>(budget, column, rows);
}
}  // namespace

Batch StoreTexts(const std::shared_ptr<QueryBudget>& budget, const Batch& batch, StoredNumbers& numbers) {
  const auto given = Columns(batch);
  if (std::ranges::none_of(given, [](const auto& column) { return Dictionary(column) != nullptr; })) return batch;
  const auto rows = batch.num_rows();
  return BuildBatch(budget, batch.schema(), rows, [&](size_t c) {
    const auto& column = given[c];
    if (!Dictionary(column)) return column;
    auto stored = TextsOfEntries(budget, batch.schema().fields[c].type, column, rows);
    stored.children = numbers.Keep(budget, c, column.values.data() + column.offset * sizeof(uint32_t), rows, column.children);
    return stored;
  });
}

Batch ImportBatch(const std::shared_ptr<QueryBudget>& budget, BudgetResource* scratch,
                  const Batch& input, bool check, std::span<const Needed> needed, size_t threads) {
  RequireCanonicalBatch(input);
  std::pmr::unordered_map<const void*, Buffer> owners(scratch);

  auto import = [&](auto& self, const Column& column) -> Column {
    Column result{column.values.ImportInto(budget->state()->ledger, owners),
                       column.validity.ImportInto(budget->state()->ledger, owners), column.offset, 0,
                       column.offsets.ImportInto(budget->state()->ledger, owners), column.offset_width};
    if (column.children && !HasTextEntries(column)) {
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
    if (!needed.empty() && needed[i] == Needed::AsNumbers && PaysAsNumbers(*budget, Columns(input)[i], input.num_rows(), threads)) {
      const auto& column = Columns(input)[i];
      data->columns.push_back(Numbers(budget, column, column.validity.ImportInto(budget->state()->ledger, owners), input.num_rows()));
      continue;
    }
    auto column = import(import, Columns(input)[i]);
    if (check) ValidateColumn(schema.fields[i], input.num_rows(), column, false);
    if (!needed.empty() && needed[i] == Needed::AsStored)
      if (const auto* entries = TextEntriesOf(Columns(input)[i])) {
        auto own = std::make_shared<const TextEntries>(budget->state()->ledger, entries->numbers.ImportInto(budget->state()->ledger, owners),
                                                       entries->width, entries->dictionary_rows, entries->dictionary);
        own->open = true;
        column.children = std::move(own);
      }
    data->columns.push_back(std::move(column));
  }
  return BatchAccess::Make(std::move(data));
}

namespace {
// Sets bits from `to` on, where they are zero. They are those of `from` from `offset` on, or all ones if it has no bits.
void AppendBits(std::byte* bits, uint64_t to, const Buffer& from, uint64_t offset, uint64_t count) {
  for (uint64_t done = 0, taken = 0; done < count; done += taken) {
    const auto shift = (to + done) % 8, place = offset + done, skip = place % 8;
    taken = std::min(8 - shift, count - done);
    unsigned next = 0xFF;
    if (from.size()) {
      next = std::to_integer<unsigned>(from.data()[place / 8]) >> skip;
      if (skip + taken > 8) next |= std::to_integer<unsigned>(from.data()[place / 8 + 1]) << (8 - skip);
    }
    bits[(to + done) / 8] |= static_cast<std::byte>((next & ((1U << taken) - 1)) << shift);
  }
}

MutableBuffer ZeroBits(const std::shared_ptr<QueryBudget>& budget, uint64_t count) {
  auto bits = MutableBuffer::Allocate(budget, (count + 7) / 8);
  std::fill_n(bits.data(), bits.size(), std::byte{});
  return bits;
}
}  // namespace

bool CopiesFit(const BudgetState& budget, uint64_t tables, uint64_t rows, double row_bytes) {
  return static_cast<double>(rows) * (row_bytes + 64) <= static_cast<double>(std::max(budget.limit.load(std::memory_order_relaxed), budget.most)) / 4 / static_cast<double>(tables);
}

uint64_t JoinedBytes(const BudgetState& budget) {
  return std::min<uint64_t>(1 << 20, std::max(budget.limit.load(std::memory_order_relaxed), budget.most) / 256);
}

Batch JoinBatches(const std::shared_ptr<QueryBudget>& budget, std::span<const Batch> batches, std::span<const Needed> needed) {
  const auto& schema = batches.front().schema();
  // Calls visit(batch, the number of rows before it), and returns how many rows there are. A batch without rows need not have buffers.
  const auto each = [&](const auto& visit) {
    uint64_t rows = 0;
    for (const auto& batch : batches)
      if (batch.num_rows()) visit(batch, rows), rows += batch.num_rows();
    return rows;
  };
  const auto rows = each([](const Batch& batch, uint64_t) {
    for (const auto& column : Columns(batch))
      if (Dictionary(column)) throw EngineError(ErrorCode::Internal, "the texts of a dictionary cannot be joined");
  });
  auto data = std::make_shared<BatchData>(budget, schema, rows, std::span<const Column>{});
  data->columns.reserve(schema.fields.size());
  for (size_t c = 0; c < schema.fields.size(); ++c) {
    auto& to = data->columns.emplace_back();
    if (!needed.empty() && needed[c] == Needed::No) continue;
    const auto& type = schema.fields[c].type;
    bool nulls = false;
    each([&](const Batch& batch, uint64_t) { nulls = nulls || Columns(batch)[c].validity.size(); });
    if (nulls) {
      auto validity = ZeroBits(budget, rows);
      each([&](const Batch& batch, uint64_t before) {
        const auto& from = Columns(batch)[c];
        AppendBits(validity.data(), before, from.validity, from.offset, batch.num_rows());
      });
      to.validity = std::move(validity).Freeze();
    }
    if (type.has_byte_offsets()) {
      const auto join = [&]<class Offset>() {
        uint64_t bytes = 0;
        const auto range = [&](const Batch& batch) {
          const auto& from = Columns(batch)[c];
          return std::pair(StringOffset(from, from.offset), StringOffset(from, from.offset + batch.num_rows()));
        };
        each([&](const Batch& batch, uint64_t) { const auto [begin, end] = range(batch); bytes += static_cast<uint64_t>(end - begin); });
        if (bytes > static_cast<uint64_t>(std::numeric_limits<Offset>::max())) throw EngineError(ErrorCode::Internal, "joined texts are too long");
        auto offsets = MutableBuffer::Allocate(budget, CheckedSize(rows + 1, sizeof(Offset)));
        auto texts = MutableBuffer::Allocate(budget, bytes);
        auto* ends = reinterpret_cast<Offset*>(offsets.data());
        ends[0] = 0;
        each([&](const Batch& batch, uint64_t before) {
          const auto& from = Columns(batch)[c];
          const auto [begin, end] = range(batch);
          const auto shift = static_cast<Offset>(ends[before] - static_cast<Offset>(begin));
          for (uint64_t row = 1; row <= batch.num_rows(); ++row) ends[before + row] = static_cast<Offset>(LoadOffset<Offset>(from.offsets.data(), from.offset + row) + shift);
          if (end > begin) std::memcpy(texts.data() + ends[before], from.values.data() + begin, static_cast<size_t>(end - begin));
        });
        to.values = std::move(texts).Freeze();
        to.offsets = std::move(offsets).Freeze();
        to.offset_width = sizeof(Offset);
      };
      if (type.offset_width() == 8) join.template operator()<int64_t>();
      else join.template operator()<int32_t>();
    } else if (type == Type::Boolean) {
      auto values = ZeroBits(budget, rows);
      each([&](const Batch& batch, uint64_t before) {
        const auto& from = Columns(batch)[c];
        AppendBits(values.data(), before, from.values, from.offset, batch.num_rows());
      });
      to.values = std::move(values).Freeze();
    } else {
      // Decimals can be stored as narrower numbers, in each batch with another width. Then all of them get the largest.
      const auto full = ValueBitWidth(type) / 8;
      const auto width_of = [&](const Column& column) { return column.value_width ? column.value_width : full; };
      uint64_t width = 0;
      each([&](const Batch& batch, uint64_t) { width = std::max<uint64_t>(width, width_of(Columns(batch)[c])); });
      to.value_width = width && width < full ? static_cast<uint8_t>(width) : 0;
      auto values = MutableBuffer::Allocate(budget, CheckedSize(rows, width));
      each([&](const Batch& batch, uint64_t before) {
        const auto& from = Columns(batch)[c];
        const auto widen = [&]<class Narrow>() {
          for (uint64_t row = 0; row < batch.num_rows(); ++row) {
            const Int128 value = LoadOffset<Narrow>(from.values.data(), from.offset + row);
            std::memcpy(values.data() + (before + row) * width, &value, width);
          }
        };
        if (const auto narrow = width_of(from); narrow == width) std::memcpy(values.data() + before * width, from.values.data() + from.offset * width, batch.num_rows() * width);
        else if (narrow == 4) widen.template operator()<int32_t>();
        else widen.template operator()<int64_t>();
      });
      to.values = std::move(values).Freeze();
    }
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
    } else if (column.children && !HasTextEntries(column)) {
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
