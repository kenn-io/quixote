// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <string>
#include <utility>
#include <vector>

#include "quixote/export.h"
#include "quixote/profile.h"

namespace quixote {
using Metadata = std::vector<std::pair<std::string, std::string>>;
enum class TypeId : uint8_t { Int64, Boolean, Date32, Decimal128, Int32, Float64, Utf8, Timestamp, Binary, Float32,
                              Int8, Int16, UInt8, UInt16, UInt32, UInt64, kDate64, kLargeUtf8, kLargeBinary, kStruct, kList, kLargeList, kMap,
                              kTime32, kTime64, kDuration };
// Resolution of Timestamp, time-of-day and Duration values. Microseconds is the default.
enum class TimeUnit : uint8_t { Micro = 0, Milli = 1, Second = 2, Nano = 3 };
struct Field;
namespace detail {
struct TypeFields;
}
class QUIXOTE_EXPORT Type {
 public:
  constexpr Type() noexcept = default;
  constexpr ~Type() {
    if (fields_) ReleaseFields(fields_);
  }
  constexpr Type(const Type& o) noexcept
      : id_(o.id_), precision_(o.precision_), scale_(o.scale_), utc_(o.utc_),
        keys_sorted_(o.keys_sorted_), depth_(o.depth_), fields_(o.fields_) {
    if (fields_) RetainFields(fields_);
  }
  constexpr Type(Type&& o) noexcept
      : id_(o.id_), precision_(o.precision_), scale_(o.scale_), utc_(o.utc_),
        keys_sorted_(o.keys_sorted_), depth_(o.depth_), fields_(o.fields_) {
    if (fields_) {
      o.id_ = TypeId::Int64;
      o.precision_ = 0;
      o.scale_ = 0;
      o.utc_ = false;
      o.keys_sorted_ = false;
      o.depth_ = 0;
      o.fields_ = nullptr;
    }
  }
  constexpr Type& operator=(const Type& o) noexcept {
    if (this == &o) return *this;
    const detail::TypeFields* old_fields = fields_;
    const detail::TypeFields* new_fields = o.fields_;
    if (old_fields != new_fields && new_fields) RetainFields(new_fields);
    id_ = o.id_;
    precision_ = o.precision_;
    scale_ = o.scale_;
    utc_ = o.utc_;
    keys_sorted_ = o.keys_sorted_;
    depth_ = o.depth_;
    fields_ = new_fields;
    if (old_fields != new_fields && old_fields) ReleaseFields(old_fields);
    return *this;
  }
  constexpr Type& operator=(Type&& o) noexcept {
    if (this == &o) return *this;
    const detail::TypeFields* old_fields = fields_;
    id_ = o.id_;
    precision_ = o.precision_;
    scale_ = o.scale_;
    utc_ = o.utc_;
    keys_sorted_ = o.keys_sorted_;
    depth_ = o.depth_;
    fields_ = o.fields_;
    if (fields_) {
      o.id_ = TypeId::Int64;
      o.precision_ = 0;
      o.scale_ = 0;
      o.utc_ = false;
      o.keys_sorted_ = false;
      o.depth_ = 0;
      o.fields_ = nullptr;
    }
    if (old_fields) ReleaseFields(old_fields);
    return *this;
  }
  static const Type Int64, Boolean, Date32, Int8, Int16, UInt8, UInt16, UInt32, UInt64, Int32, Float32, Float64, Utf8;
  static constexpr Type Date64() { return Type(TypeId::kDate64); }
  static constexpr Type LargeUtf8() { return Type(TypeId::kLargeUtf8); }
  static constexpr Type LargeBinary() { return Type(TypeId::kLargeBinary); }
  static constexpr Type Binary() { return Type(TypeId::Binary); }
  static constexpr Type TimestampUs() { return Type(TypeId::Timestamp); }
  static constexpr Type TimestampUtc() { return Type(TypeId::Timestamp, 0, 0, true); }
  // Signed counts of `unit` since 1970-01-01 UTC. An empty timezone is naive; any
  // other names the zone values are displayed in (values stay UTC instants).
  static Type Timestamp(TimeUnit unit, std::string_view timezone = {});
  // Time of day as a count of `unit` since midnight: Time32 for seconds and
  // milliseconds, Time64 for microseconds and nanoseconds.
  static constexpr Type Time(TimeUnit unit) {
    return Type(unit == TimeUnit::Second || unit == TimeUnit::Milli ? TypeId::kTime32 : TypeId::kTime64,
                static_cast<uint8_t>(unit));
  }
  constexpr bool is_time() const { return id_ == TypeId::kTime32 || id_ == TypeId::kTime64; }
  // A length of time, such as the difference of two Timestamps: a signed count of `unit`. A day of it always has 24 hours, and it has no
  // months. SQL calls it INTERVAL.
  static constexpr Type Duration(TimeUnit unit) { return Type(TypeId::kDuration, static_cast<uint8_t>(unit)); }
  constexpr bool is_duration() const { return id_ == TypeId::kDuration; }
  // Whether the values are counts of unit(): of a Timestamp, a time-of-day type or a Duration.
  constexpr bool has_unit() const { return id_ == TypeId::Timestamp || is_time() || is_duration(); }
  constexpr TimeUnit unit() const { return static_cast<TimeUnit>(precision_); }
  // Timestamp zone: empty when naive.
  // It lives as long as this Type. Everything here that returns a view is like that, so it cannot be called on a temporary.
  // What returns a reference makes a copy then.
  std::string_view timezone() const&;
  std::string_view timezone() const&& = delete;
  constexpr bool is_unsigned_integer() const { return id_ >= TypeId::UInt8 && id_ <= TypeId::UInt64; }
  constexpr int integer_bits() const {
    switch (id_) {
      case TypeId::Int8: case TypeId::UInt8: return 8;
      case TypeId::Int16: case TypeId::UInt16: return 16;
      case TypeId::Int32: case TypeId::UInt32: return 32;
      case TypeId::Int64: case TypeId::UInt64: return 64;
      default: return 0;
    }
  }
  constexpr bool is_floating() const { return id_ == TypeId::Float32 || id_ == TypeId::Float64; }
  constexpr bool is_text() const { return id_ == TypeId::Utf8 || id_ == TypeId::kLargeUtf8; }
  constexpr bool is_binary() const { return id_ == TypeId::Binary || id_ == TypeId::kLargeBinary; }
  constexpr bool is_date() const { return id_ == TypeId::Date32 || id_ == TypeId::kDate64; }
  constexpr bool has_byte_offsets() const { return is_text() || is_binary(); }
  constexpr uint8_t offset_width() const {
    return id_ == TypeId::kLargeUtf8 || id_ == TypeId::kLargeBinary || id_ == TypeId::kLargeList ? 8 : 4;
  }
  static Type Decimal128(int precision, int scale);
  constexpr TypeId id() const noexcept { return id_; }
  constexpr int precision() const noexcept { return precision_; }
  constexpr int scale() const noexcept { return scale_; }
  constexpr bool operator==(const Type& other) const;
  bool is_list() const { return id_ == TypeId::kList || id_ == TypeId::kLargeList; }
  bool has_list_offsets() const { return is_list() || id_ == TypeId::kMap; }
  bool is_nested() const { return id_ == TypeId::kStruct || has_list_offsets(); }
  static Type Map(Field key, Field item, bool keys_sorted = false);
  static Type Map(Type key, Type item, bool keys_sorted = false);
  const Field& key_field() const&;
  Field key_field() const&&;
  const Field& item_field() const&;
  Field item_field() const&&;
  bool keys_sorted() const { return keys_sorted_; }
  static Type Struct(std::vector<Field> fields);
  static Type List(Field item);
  static Type List(Type item);
  static Type LargeList(Field item);
  static Type LargeList(Type item);
  std::span<const Field> fields() const&;
  std::span<const Field> fields() const&& = delete;
  const Field& value_field() const&;
  Field value_field() const&&;
  std::string ToString() const;
 private:
  constexpr Type(TypeId id, uint8_t precision = 0, int8_t scale = 0, bool utc = false)
      : id_(id), precision_(precision), scale_(scale), utc_(utc) {}
  TypeId id_ = TypeId::Int64;
  uint8_t precision_ = 0;  // decimal precision, or the TimeUnit of a type with a unit
  int8_t scale_ = 0;
  // A zoned Timestamp. Zones other than UTC keep their name in fields_.
  bool utc_ = false;
  bool keys_sorted_ = false;
  uint8_t depth_ = 0;
  static void RetainFields(const detail::TypeFields* fields) noexcept;
  static void ReleaseFields(const detail::TypeFields* fields) noexcept;
  static bool FieldsEqual(const detail::TypeFields* a, const detail::TypeFields* b);
  // Scalar descriptors stay literal types in C++20. Nested types, and timestamps in a
  // zone other than UTC, allocate ref-counted fields.
  const detail::TypeFields* fields_ = nullptr;
  Type(TypeId id, std::vector<Field> fields);
};
inline constexpr Type Type::Int64{TypeId::Int64};
inline constexpr Type Type::Boolean{TypeId::Boolean};
inline constexpr Type Type::Date32{TypeId::Date32};
inline constexpr Type Type::Int8{TypeId::Int8};
inline constexpr Type Type::Int16{TypeId::Int16};
inline constexpr Type Type::UInt8{TypeId::UInt8};
inline constexpr Type Type::UInt16{TypeId::UInt16};
inline constexpr Type Type::UInt32{TypeId::UInt32};
inline constexpr Type Type::UInt64{TypeId::UInt64};
inline constexpr Type Type::Int32{TypeId::Int32};
inline constexpr Type Type::Float32{TypeId::Float32};
inline constexpr Type Type::Float64{TypeId::Float64};
inline constexpr Type Type::Utf8{TypeId::Utf8};
struct Field {
  std::string name;
  Type type;
  bool nullable = true;
  Metadata metadata;
  bool operator==(const Field&) const = default;
};
inline constexpr bool Type::operator==(const Type& o) const {
  return id_ == o.id_ && utc_ == o.utc_ && keys_sorted_ == o.keys_sorted_ && precision_ == o.precision_ && scale_ == o.scale_ &&
         (fields_ == o.fields_ || (fields_ && o.fields_ && FieldsEqual(fields_, o.fields_)));
}
struct Schema {
  std::vector<Field> fields;
  Metadata metadata;
  bool operator==(const Schema&) const = default;
};

namespace detail {
struct BatchData;
struct BatchAccess;
struct TableData;
struct TableAccess;
}

class QUIXOTE_EXPORT Batch {
 public:
  // Copying also handles rvalues: immutable handles always remain usable.
  Batch(const Batch&) = default;
  Batch& operator=(const Batch&) = default;
  // Rows of which only the number matters, for a source that was asked for no columns. `schema` has no
  // fields: it is ScanRequest::Project(registered).
  static Batch WithoutColumns(Schema schema, uint64_t rows);
  uint64_t num_rows() const noexcept;
  const Schema& schema() const& noexcept;
  Schema schema() const&& { return schema(); }
 private:
  friend struct detail::BatchAccess;
  explicit Batch(std::shared_ptr<const detail::BatchData> data);
  std::shared_ptr<const detail::BatchData> data_;
};

class QUIXOTE_EXPORT Table {
 public:
  Table(const Table&) = default;
  Table& operator=(const Table&) = default;
  static Table FromBatches(Schema schema, std::vector<Batch> batches);
  uint64_t num_rows() const noexcept;
  const Schema& schema() const& noexcept;
  Schema schema() const&& { return schema(); }
  std::optional<QueryProfile> profile() const;
  std::span<const Batch> batches() const& noexcept;
  std::span<const Batch> batches() const&& = delete;
 private:
  friend struct detail::TableAccess;
  explicit Table(std::shared_ptr<const detail::TableData> data);
  std::shared_ptr<const detail::TableData> data_;
};
}  // namespace quixote
