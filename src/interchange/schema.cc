// SPDX-License-Identifier: MIT
#include "internal.h"
#include <cerrno>
#include <cstring>
#include <limits>
#include <unordered_set>
#include <vector>

namespace quixote::detail::interop {
void Check(int code, const ArrowError& error) {
  if (code == 0) return;
  if (code == ENOMEM) throw std::bad_alloc();
  throw EngineError(ErrorCode::Invalid, error.message[0] ? error.message : "invalid Arrow C data");
}
namespace {
// As in "struct<a: int64, b: duration('s')>".
std::string TypeName(const ArrowSchema* schema) {
  if (!std::strcmp(schema->format, "n")) return "null";
  char text[200];
  const auto length = ArrowSchemaToString(schema, text, sizeof(text), 1);
  return length < int64_t{sizeof(text)} ? text : std::string(text) + "...";
}
}  // namespace
void RefuseType(const ArrowSchema* schema) {
  throw EngineError(ErrorCode::NotImplemented, "the type " + TypeName(schema) + " is not supported");
}
namespace {
TimeUnit UnitFromArrow(ArrowTimeUnit unit) {
  switch (unit) {
    case NANOARROW_TIME_UNIT_SECOND: return TimeUnit::Second;
    case NANOARROW_TIME_UNIT_MILLI: return TimeUnit::Milli;
    case NANOARROW_TIME_UNIT_MICRO: return TimeUnit::Micro;
    case NANOARROW_TIME_UNIT_NANO: return TimeUnit::Nano;
  }
  throw EngineError(ErrorCode::NotImplemented, "unsupported Arrow time unit");
}
ArrowTimeUnit UnitToArrow(TimeUnit unit) {
  switch (unit) {
    case TimeUnit::Second: return NANOARROW_TIME_UNIT_SECOND;
    case TimeUnit::Milli: return NANOARROW_TIME_UNIT_MILLI;
    case TimeUnit::Micro: return NANOARROW_TIME_UNIT_MICRO;
    case TimeUnit::Nano: return NANOARROW_TIME_UNIT_NANO;
  }
  throw EngineError(ErrorCode::Internal, "invalid time unit");
}

ArrowSchemaView View(const ArrowSchema* schema) {
  if (!schema || !schema->release || !schema->format || schema->n_children < 0 ||
      (schema->n_children && !schema->children)) {
    throw EngineError(ErrorCode::Invalid, "invalid or released Arrow schema");
  }
  if (schema->dictionary) throw EngineError(ErrorCode::NotImplemented, "dictionary arrays are unsupported");
  for (int64_t i = 0; i < schema->n_children; ++i) {
    if (!schema->children[i] || !schema->children[i]->release) {
      throw EngineError(ErrorCode::Invalid, "missing or released child schema");
    }
  }
  if (std::strcmp(schema->format, "+m") == 0) {
    if (schema->n_children != 1) throw EngineError(ErrorCode::Invalid, "map requires one entries field");
    const auto* entries = schema->children[0];
    if (!entries->format || entries->n_children != 2 || !entries->children ||
        !entries->children[0] || !entries->children[1])
      throw EngineError(ErrorCode::Invalid, "map requires key and value fields");
  }
  ArrowSchemaView view{}; ArrowError error{};
  Check(ArrowSchemaViewInit(&view, schema, &error), error);
  if (view.extension_name.data || view.extension_metadata.data) RefuseType(schema);
  return view;
}
Metadata ReadMetadata(const char* data) {
  ArrowMetadataReader reader{}; ArrowError error{};
  Check(ArrowMetadataReaderInit(&reader, data), error);
  if (reader.remaining_keys < 0) throw EngineError(ErrorCode::Invalid, "negative metadata entry count");
  Metadata result;
  while (reader.remaining_keys) {
    ArrowStringView key{}, value{};
    Check(ArrowMetadataReaderRead(&reader, &key, &value), error);
    if (key.size_bytes < 0 || value.size_bytes < 0) {
      throw EngineError(ErrorCode::Invalid, "negative metadata length");
    }
    result.emplace_back(std::string(key.data, key.size_bytes), std::string(value.data, value.size_bytes));
  }
  return result;
}
Field ReadField(const ArrowSchema* schema, unsigned depth = 0) {
  if (depth > 32) throw EngineError(ErrorCode::Invalid, "nested type depth exceeds 32");
  auto view = View(schema);
  Type type;
  switch (view.type) {
    case NANOARROW_TYPE_STRUCT: {
      std::vector<Field> fields;
      for (int64_t i = 0; i < schema->n_children; ++i)
        fields.push_back(ReadField(schema->children[i], depth + 1));
      type = Type::Struct(std::move(fields));
      break;
    }
    case NANOARROW_TYPE_MAP: {
      const auto* entries = schema->children[0];
      auto pair = ReadField(entries, depth + 1);
      type = Type::Map(pair.type.fields()[0], pair.type.fields()[1], schema->flags & ARROW_FLAG_MAP_KEYS_SORTED);
      break;
    }
    case NANOARROW_TYPE_LIST: case NANOARROW_TYPE_LARGE_LIST: {
      auto item = ReadField(schema->children[0], depth + 1);
      type = view.type == NANOARROW_TYPE_LIST ? Type::List(std::move(item)) : Type::LargeList(std::move(item));
      break;
    }
    case NANOARROW_TYPE_DATE64: type = Type::Date64(); break;
    case NANOARROW_TYPE_LARGE_BINARY: type = Type::LargeBinary(); break;
    case NANOARROW_TYPE_LARGE_STRING: type = Type::LargeUtf8(); break;
    case NANOARROW_TYPE_INT8: type = Type::Int8; break;
    case NANOARROW_TYPE_INT16: type = Type::Int16; break;
    case NANOARROW_TYPE_UINT8: type = Type::UInt8; break;
    case NANOARROW_TYPE_UINT16: type = Type::UInt16; break;
    case NANOARROW_TYPE_UINT32: type = Type::UInt32; break;
    case NANOARROW_TYPE_UINT64: type = Type::UInt64; break;
    case NANOARROW_TYPE_INT32: type = Type::Int32; break;
    case NANOARROW_TYPE_FLOAT: type = Type::Float32; break;
    case NANOARROW_TYPE_DOUBLE: type = Type::Float64; break;
    case NANOARROW_TYPE_BINARY: type = Type::Binary(); break;
    case NANOARROW_TYPE_TIMESTAMP:
      type = Type::Timestamp(UnitFromArrow(view.time_unit), view.timezone ? view.timezone : "");
      break;
    case NANOARROW_TYPE_TIME32: case NANOARROW_TYPE_TIME64:
      type = Type::Time(UnitFromArrow(view.time_unit));
      break;
    case NANOARROW_TYPE_DURATION: type = Type::Duration(UnitFromArrow(view.time_unit)); break;
    case NANOARROW_TYPE_STRING: type = Type::Utf8; break;
    case NANOARROW_TYPE_INT64: type = Type::Int64; break;
    case NANOARROW_TYPE_BOOL: type = Type::Boolean; break;
    case NANOARROW_TYPE_DATE32: type = Type::Date32; break;
    case NANOARROW_TYPE_DECIMAL128:
      if (view.decimal_scale < 0 || view.decimal_scale > view.decimal_precision) RefuseType(schema);
      type = Type::Decimal128(view.decimal_precision, view.decimal_scale); break;
    default: RefuseType(schema);
  }
  return {schema->name ? schema->name : "", type,
          bool(schema->flags & ARROW_FLAG_NULLABLE), ReadMetadata(schema->metadata)};
}
void WriteMetadata(const Metadata& metadata, ArrowSchema* out) {
  if (metadata.empty()) return;
  struct MetadataBuffer {
    ArrowBuffer data;
    MetadataBuffer() { ArrowBufferInit(&data); }
    ~MetadataBuffer() { ArrowBufferReset(&data); }
  } buffer;
  ArrowError error{};
  Check(ArrowMetadataBuilderInit(&buffer.data, nullptr), error);
  for (const auto& [key, value] : metadata) {
    if (key == "ARROW:extension:name" || key == "ARROW:extension:metadata") {
      throw EngineError(ErrorCode::NotImplemented, "extension metadata is unsupported");
    }
    if (key.size() > INT32_MAX || value.size() > INT32_MAX) {
      throw EngineError(ErrorCode::Invalid, "metadata entry exceeds the C Data length limit");
    }
    Check(ArrowMetadataBuilderAppend(&buffer.data,
      {key.data(), static_cast<int64_t>(key.size())},
      {value.data(), static_cast<int64_t>(value.size())}), error);
  }
  Check(ArrowSchemaSetMetadata(out, reinterpret_cast<const char*>(buffer.data.data)), error);
}
void WriteField(const Field& field, ArrowSchema* child) {
  ArrowError error{};
  if (field.name.find('\0') != std::string::npos) {
    throw EngineError(ErrorCode::Invalid, "C Data column names cannot contain NUL");
  }
  switch (field.type.id()) {
    case TypeId::kMap:
      Check(ArrowSchemaSetType(child, NANOARROW_TYPE_MAP), error);
      WriteField(field.type.key_field(), child->children[0]->children[0]);
      WriteField(field.type.item_field(), child->children[0]->children[1]);
      break;
    case TypeId::kStruct: case TypeId::kList: case TypeId::kLargeList: {
      if (field.type.is_list())
        Check(ArrowSchemaSetType(child, field.type.id() == TypeId::kList ? NANOARROW_TYPE_LIST : NANOARROW_TYPE_LARGE_LIST), error);
      else Check(ArrowSchemaSetTypeStruct(child, field.type.fields().size()), error);
      for (size_t i = 0; i < field.type.fields().size(); ++i)
        WriteField(field.type.fields()[i], child->children[i]);
      break;
    }
    case TypeId::kDate64: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_DATE64), error); break;
    case TypeId::kLargeBinary: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_LARGE_BINARY), error); break;
    case TypeId::kLargeUtf8: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_LARGE_STRING), error); break;
    case TypeId::Int8: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_INT8), error); break;
    case TypeId::Int16: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_INT16), error); break;
    case TypeId::UInt8: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_UINT8), error); break;
    case TypeId::UInt16: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_UINT16), error); break;
    case TypeId::UInt32: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_UINT32), error); break;
    case TypeId::UInt64: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_UINT64), error); break;
    case TypeId::Int32: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_INT32), error); break;
    case TypeId::Float32: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_FLOAT), error); break;
    case TypeId::Float64: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_DOUBLE), error); break;
    case TypeId::Binary: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_BINARY), error); break;
    case TypeId::Timestamp: {
      const std::string zone(field.type.timezone());
      Check(ArrowSchemaSetTypeDateTime(child, NANOARROW_TYPE_TIMESTAMP, UnitToArrow(field.type.unit()),
                                       zone.empty() ? nullptr : zone.c_str()), error);
      break;
    }
    case TypeId::kTime32: case TypeId::kTime64:
      Check(ArrowSchemaSetTypeDateTime(child,
                                       field.type.id() == TypeId::kTime32 ? NANOARROW_TYPE_TIME32 : NANOARROW_TYPE_TIME64,
                                       UnitToArrow(field.type.unit()), nullptr), error);
      break;
    case TypeId::kDuration:
      Check(ArrowSchemaSetTypeDateTime(child, NANOARROW_TYPE_DURATION, UnitToArrow(field.type.unit()), nullptr), error);
      break;
    case TypeId::Utf8: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_STRING), error); break;
    case TypeId::Int64: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_INT64), error); break;
    case TypeId::Boolean: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_BOOL), error); break;
    case TypeId::Date32: Check(ArrowSchemaSetType(child, NANOARROW_TYPE_DATE32), error); break;
    case TypeId::Decimal128:
      Check(ArrowSchemaSetTypeDecimal(child, NANOARROW_TYPE_DECIMAL128,
                                     field.type.precision(), field.type.scale()), error); break;
    default: throw EngineError(ErrorCode::NotImplemented, "unsupported output column type");
  }
  Check(ArrowSchemaSetName(child, field.name.c_str()), error);
  child->flags = field.nullable ? ARROW_FLAG_NULLABLE : 0;
  if (field.type.keys_sorted()) child->flags |= ARROW_FLAG_MAP_KEYS_SORTED;
  WriteMetadata(field.metadata, child);
}
}  // namespace

Field ReadColumn(const ArrowSchema* schema) {
  if (!NeedsNormalize(schema)) return ReadField(schema);
  Owned<ArrowSchema> normalized;
  NormalizeSchema(schema, &normalized.value);
  return ReadField(&normalized.value);
}
Schema ReadSchema(const ArrowSchema* schema, UnreadColumns* unread) {
  Schema result;
  if (!schema || !schema->format || std::strcmp(schema->format, "+s")) {
    auto& column = result.fields.emplace_back(ReadColumn(schema));
    if (column.name.empty()) column.name = "value";
    return result;
  }
  CheckSchemaTree(schema);
  (void)View(schema);
  result.metadata = ReadMetadata(schema->metadata);
  std::unordered_set<std::string> names;
  UnreadColumns others;
  for (int64_t i = 0; i < schema->n_children; ++i) {
    const auto* column = schema->children[i];
    const std::string name = column->name ? column->name : "";
    if (!names.insert(name).second) throw EngineError(ErrorCode::Invalid, "duplicate column name");
    try {
      result.fields.push_back(ReadColumn(column));
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::NotImplemented) throw;
      auto type = TypeName(column);
      auto why = "cannot read the Arrow column '" + name + "'" + (column->n_children ? " of type " + type : "") + ": " + error.what();
      others.push_back({.place = static_cast<size_t>(i), .name = name, .type = std::move(type), .why = std::move(why), .is_struct = !std::strcmp(column->format, "+s"),
                        .no_values = !std::strcmp((column->dictionary ? column->dictionary : column)->format, "n"),
                        .nullable = (column->flags & ARROW_FLAG_NULLABLE) != 0});
    }
  }
  if (!others.empty() && !unread) throw EngineError(ErrorCode::NotImplemented, others.front().why);
  if (unread) *unread = std::move(others);
  return result;
}
void WriteSchema(const Schema& schema, ArrowSchema* out) {
  Owned<ArrowSchema> result;
  ArrowSchemaInit(&result.value); ArrowError error{};
  Check(ArrowSchemaSetTypeStruct(&result.value, schema.fields.size()), error);
  result.value.flags = 0;
  WriteMetadata(schema.metadata, &result.value);
  for (std::size_t i = 0; i < schema.fields.size(); ++i) {
    const auto& field = schema.fields[i];
    auto* child = result.value.children[i];
    WriteField(field, child);
  }
  result.MoveTo(out);
}
}  // namespace quixote::detail::interop
