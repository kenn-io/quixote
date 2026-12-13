// SPDX-License-Identifier: MIT
// ADBC metadata results built with nanoarrow so their schemas match the
// specification exactly, including on zero rows.
#include "adbc/internal.h"

#include <algorithm>

#include "nanoarrow/nanoarrow.h"
#include "sql/catalog.h"

#ifndef QUIXOTE_ADBC_VERSION
#define QUIXOTE_ADBC_VERSION "unknown"
#endif

namespace quixote::adbc {
namespace {

void Check(ArrowErrorCode code, const char* what) {
  if (code != NANOARROW_OK) Fail(ADBC_STATUS_INTERNAL, std::string("failed to build ") + what);
}

struct SchemaOwner {
  ArrowSchema value{};
  ~SchemaOwner() { if (value.release) value.release(&value); }
};
struct ArrayOwner {
  ArrowArray value{};
  ~ArrayOwner() { if (value.release) value.release(&value); }
};

void Field(ArrowSchema* schema, const char* name, ArrowType type, bool nullable = true) {
  Check(ArrowSchemaSetType(schema, type), name);
  Check(ArrowSchemaSetName(schema, name), name);
  if (!nullable) schema->flags &= ~ARROW_FLAG_NULLABLE;
}

void Struct(ArrowSchema* schema, const char* name, int64_t children, bool nullable = true) {
  Check(ArrowSchemaSetTypeStruct(schema, children), name);
  Check(ArrowSchemaSetName(schema, name), name);
  if (!nullable) schema->flags &= ~ARROW_FLAG_NULLABLE;
}

// list<item: child> where the caller fills schema->children[0].
void List(ArrowSchema* schema, const char* name, bool nullable = true) {
  Check(ArrowSchemaSetFormat(schema, "+l"), name);
  Check(ArrowSchemaAllocateChildren(schema, 1), name);
  ArrowSchemaInit(schema->children[0]);
  Check(ArrowSchemaSetName(schema, name), name);
  if (!nullable) schema->flags &= ~ARROW_FLAG_NULLABLE;
}

void AppendString(ArrowArray* array, std::string_view value) {
  Check(ArrowArrayAppendString(array, ArrowStringView{value.data(), static_cast<int64_t>(value.size())}), "string");
}
void AppendOptionalString(ArrowArray* array, const std::optional<std::string>& value) {
  if (value) AppendString(array, *value);
  else Check(ArrowArrayAppendNull(array, 1), "null");
}
void AppendInt(ArrowArray* array, int64_t value) { Check(ArrowArrayAppendInt(array, value), "integer"); }
void AppendNull(ArrowArray* array) { Check(ArrowArrayAppendNull(array, 1), "null"); }
void Finish(ArrowArray* array) { Check(ArrowArrayFinishElement(array), "element"); }

void Publish(SchemaOwner& schema, ArrayOwner& array, ArrowArrayStream* out) {
  ArrowError error;
  if (ArrowArrayFinishBuildingDefault(&array.value, &error) != NANOARROW_OK)
    Fail(ADBC_STATUS_INTERNAL, std::string("invalid metadata array: ") + error.message);
  ExportSingleBatch(&schema.value, &array.value, out);
}

void StartArray(SchemaOwner& schema, ArrayOwner& array) {
  ArrowError error;
  if (ArrowArrayInitFromSchema(&array.value, &schema.value, &error) != NANOARROW_OK)
    Fail(ADBC_STATUS_INTERNAL, std::string("invalid metadata schema: ") + error.message);
  Check(ArrowArrayStartAppending(&array.value), "metadata");
}

// --- GetInfo ---------------------------------------------------------------

enum UnionCode : int8_t { kString = 0, kBool = 1, kInt64 = 2 };

void InfoSchema(ArrowSchema* root) {
  ArrowSchemaInit(root);
  Check(ArrowSchemaSetTypeStruct(root, 2), "info");
  Field(root->children[0], "info_name", NANOARROW_TYPE_UINT32, false);
  auto* value = root->children[1];
  Check(ArrowSchemaSetTypeUnion(value, NANOARROW_TYPE_DENSE_UNION, 6), "info_value");
  Check(ArrowSchemaSetName(value, "info_value"), "info_value");
  Field(value->children[0], "string_value", NANOARROW_TYPE_STRING);
  Field(value->children[1], "bool_value", NANOARROW_TYPE_BOOL);
  Field(value->children[2], "int64_value", NANOARROW_TYPE_INT64);
  Field(value->children[3], "int32_bitmask", NANOARROW_TYPE_INT32);
  List(value->children[4], "string_list");
  Field(value->children[4]->children[0], "item", NANOARROW_TYPE_STRING);
  auto* map = value->children[5];
  Check(ArrowSchemaSetType(map, NANOARROW_TYPE_MAP), "int32_to_int32_list_map");
  Check(ArrowSchemaSetName(map, "int32_to_int32_list_map"), "int32_to_int32_list_map");
  Check(ArrowSchemaSetType(map->children[0]->children[0], NANOARROW_TYPE_INT32), "map key");
  List(map->children[0]->children[1], "value");
  Field(map->children[0]->children[1]->children[0], "item", NANOARROW_TYPE_INT32);
}

struct InfoValue {
  uint32_t code;
  UnionCode kind;
  std::string text;
  int64_t number = 0;
  bool flag = false;
};

std::vector<InfoValue> SupportedInfo() {
  return {
      {ADBC_INFO_VENDOR_NAME, kString, "Quixote"},
      {ADBC_INFO_VENDOR_VERSION, kString, QUIXOTE_ADBC_VERSION},
      {ADBC_INFO_VENDOR_SQL, kBool, {}, 0, true},
      {ADBC_INFO_VENDOR_SUBSTRAIT, kBool, {}, 0, false},
      {ADBC_INFO_DRIVER_NAME, kString, "ADBC Quixote Driver"},
      {ADBC_INFO_DRIVER_VERSION, kString, QUIXOTE_ADBC_VERSION},
      // The Arrow implementation the driver builds its results with.
      {ADBC_INFO_DRIVER_ARROW_VERSION, kString, "v" NANOARROW_VERSION},
      {ADBC_INFO_DRIVER_ADBC_VERSION, kInt64, {}, ADBC_VERSION_1_1_0},
  };
}

// --- GetObjects ------------------------------------------------------------

void UsageSchema(ArrowSchema* s) {
  Struct(s, "item", 4);
  Field(s->children[0], "fk_catalog", NANOARROW_TYPE_STRING);
  Field(s->children[1], "fk_db_schema", NANOARROW_TYPE_STRING);
  Field(s->children[2], "fk_table", NANOARROW_TYPE_STRING, false);
  Field(s->children[3], "fk_column_name", NANOARROW_TYPE_STRING, false);
}

void ConstraintSchema(ArrowSchema* s) {
  Struct(s, "item", 4);
  Field(s->children[0], "constraint_name", NANOARROW_TYPE_STRING);
  Field(s->children[1], "constraint_type", NANOARROW_TYPE_STRING, false);
  List(s->children[2], "constraint_column_names", false);
  Field(s->children[2]->children[0], "item", NANOARROW_TYPE_STRING);
  List(s->children[3], "constraint_column_usage");
  UsageSchema(s->children[3]->children[0]);
}

void ColumnSchema(ArrowSchema* s) {
  Struct(s, "item", 19);
  Field(s->children[0], "column_name", NANOARROW_TYPE_STRING, false);
  Field(s->children[1], "ordinal_position", NANOARROW_TYPE_INT32);
  Field(s->children[2], "remarks", NANOARROW_TYPE_STRING);
  Field(s->children[3], "xdbc_data_type", NANOARROW_TYPE_INT16);
  Field(s->children[4], "xdbc_type_name", NANOARROW_TYPE_STRING);
  Field(s->children[5], "xdbc_column_size", NANOARROW_TYPE_INT32);
  Field(s->children[6], "xdbc_decimal_digits", NANOARROW_TYPE_INT16);
  Field(s->children[7], "xdbc_num_prec_radix", NANOARROW_TYPE_INT16);
  Field(s->children[8], "xdbc_nullable", NANOARROW_TYPE_INT16);
  Field(s->children[9], "xdbc_column_def", NANOARROW_TYPE_STRING);
  Field(s->children[10], "xdbc_sql_data_type", NANOARROW_TYPE_INT16);
  Field(s->children[11], "xdbc_datetime_sub", NANOARROW_TYPE_INT16);
  Field(s->children[12], "xdbc_char_octet_length", NANOARROW_TYPE_INT32);
  Field(s->children[13], "xdbc_is_nullable", NANOARROW_TYPE_STRING);
  Field(s->children[14], "xdbc_scope_catalog", NANOARROW_TYPE_STRING);
  Field(s->children[15], "xdbc_scope_schema", NANOARROW_TYPE_STRING);
  Field(s->children[16], "xdbc_scope_table", NANOARROW_TYPE_STRING);
  Field(s->children[17], "xdbc_is_autoincrement", NANOARROW_TYPE_BOOL);
  Field(s->children[18], "xdbc_is_generatedcolumn", NANOARROW_TYPE_BOOL);
}

void TableSchema(ArrowSchema* s) {
  Struct(s, "item", 4);
  Field(s->children[0], "table_name", NANOARROW_TYPE_STRING, false);
  Field(s->children[1], "table_type", NANOARROW_TYPE_STRING, false);
  List(s->children[2], "table_columns");
  ColumnSchema(s->children[2]->children[0]);
  List(s->children[3], "table_constraints");
  ConstraintSchema(s->children[3]->children[0]);
}

void ObjectsSchema(ArrowSchema* root) {
  ArrowSchemaInit(root);
  Check(ArrowSchemaSetTypeStruct(root, 2), "objects");
  Field(root->children[0], "catalog_name", NANOARROW_TYPE_STRING);
  List(root->children[1], "catalog_db_schemas");
  auto* db_schema = root->children[1]->children[0];
  Struct(db_schema, "item", 2);
  Field(db_schema->children[0], "db_schema_name", NANOARROW_TYPE_STRING);
  List(db_schema->children[1], "db_schema_tables");
  TableSchema(db_schema->children[1]->children[0]);
}

bool Matches(const std::optional<std::string>& pattern, std::string_view value) {
  return !pattern || MatchPattern(*pattern, value);
}

std::string_view KindName(CatalogObjectKind kind) {
  return kind == CatalogObjectKind::View ? "view" : "table";
}

void AppendColumn(ArrowArray* column, const quixote::Field& field, int32_t ordinal) {
  AppendString(column->children[0], field.name);
  AppendInt(column->children[1], ordinal);
  AppendNull(column->children[2]);
  AppendNull(column->children[3]);
  AppendString(column->children[4], field.type.ToString());
  for (int i = 5; i <= 7; ++i) AppendNull(column->children[i]);
  AppendInt(column->children[8], field.nullable ? 1 : 0);
  for (int i = 9; i <= 12; ++i) AppendNull(column->children[i]);
  AppendString(column->children[13], field.nullable ? "YES" : "NO");
  for (int i = 14; i <= 18; ++i) AppendNull(column->children[i]);
  Finish(column);
}

void AppendTable(ArrowArray* table, const detail::StoredCatalogObject& entry, const Schema& schema,
                 const ObjectFilter& filter) {
  AppendString(table->children[0], entry.name);
  AppendString(table->children[1], KindName(entry.kind()));
  auto* columns = table->children[2];
  auto* constraints = table->children[3];
  if (filter.depth == ADBC_OBJECT_DEPTH_TABLES) {
    AppendNull(columns);
    AppendNull(constraints);
  } else {
    int32_t ordinal = 0;
    for (const auto& field : schema.fields) {
      ++ordinal;
      if (Matches(filter.column_name, field.name)) AppendColumn(columns->children[0], field, ordinal);
    }
    Finish(columns);
    Finish(constraints);
  }
  Finish(table);
}

}  // namespace

namespace {
// Splits UTF-8 text into characters so that _ matches one character, not one byte.
std::vector<std::string_view> Characters(std::string_view text) {
  std::vector<std::string_view> out;
  for (size_t i = 0; i < text.size();) {
    const auto lead = static_cast<unsigned char>(text[i]);
    const size_t width = lead < 0x80 ? 1 : lead >= 0xF0 ? 4 : lead >= 0xE0 ? 3 : lead >= 0xC0 ? 2 : 1;
    const size_t n = std::min(width, text.size() - i);
    out.push_back(text.substr(i, n));
    i += n;
  }
  return out;
}
}  // namespace

bool MatchPattern(std::string_view pattern_text, std::string_view value_text) {
  if (pattern_text.find_first_of("%_") == std::string_view::npos) return pattern_text == value_text;
  // LIKE matching with backtracking on the last %. Wildcards are tested before
  // literal equality, so a pattern % also matches a literal % in the value.
  const auto pattern = Characters(pattern_text);
  const auto value = Characters(value_text);
  size_t p = 0, v = 0, star = std::string_view::npos, mark = 0;
  while (v < value.size()) {
    if (p < pattern.size() && pattern[p] == "%") {
      star = p++;
      mark = v;
    } else if (p < pattern.size() && (pattern[p] == "_" || pattern[p] == value[v])) {
      ++p;
      ++v;
    } else if (star != std::string_view::npos) {
      p = star + 1;
      v = ++mark;
    } else {
      return false;
    }
  }
  while (p < pattern.size() && pattern[p] == "%") ++p;
  return p == pattern.size();
}

void GetInfo(const uint32_t* info_codes, size_t length, ArrowArrayStream* out) {
  auto supported = SupportedInfo();
  std::vector<const InfoValue*> selected;
  if (!info_codes) {
    for (const auto& value : supported) selected.push_back(&value);
  } else {
    for (size_t i = 0; i < length; ++i) {
      for (const auto& value : supported) {
        if (value.code == info_codes[i]) selected.push_back(&value);
      }
    }
  }
  SchemaOwner schema;
  InfoSchema(&schema.value);
  ArrayOwner array;
  StartArray(schema, array);
  auto* root = &array.value;
  for (const auto* value : selected) {
    Check(ArrowArrayAppendUInt(root->children[0], value->code), "info_name");
    auto* u = root->children[1];
    switch (value->kind) {
      case kString: AppendString(u->children[kString], value->text); break;
      case kBool: Check(ArrowArrayAppendInt(u->children[kBool], value->flag ? 1 : 0), "bool"); break;
      case kInt64: AppendInt(u->children[kInt64], value->number); break;
    }
    Check(ArrowArrayFinishUnionElement(u, value->kind), "info_value");
    Finish(root);
  }
  Publish(schema, array, out);
}

void GetTableTypes(ArrowArrayStream* out) {
  SchemaOwner schema;
  ArrowSchemaInit(&schema.value);
  Check(ArrowSchemaSetTypeStruct(&schema.value, 1), "table types");
  Field(schema.value.children[0], "table_type", NANOARROW_TYPE_STRING, false);
  ArrayOwner array;
  StartArray(schema, array);
  for (const char* kind : {"table", "view"}) {
    AppendString(array.value.children[0], kind);
    Finish(&array.value);
  }
  Publish(schema, array, out);
}

void ExportCount(std::optional<int64_t> count, ArrowArrayStream* out) {
  SchemaOwner schema;
  ArrowSchemaInit(&schema.value);
  Check(ArrowSchemaSetTypeStruct(&schema.value, 1), "count");
  Field(schema.value.children[0], "Count", NANOARROW_TYPE_INT64, false);
  ArrayOwner array;
  StartArray(schema, array);
  if (count) {
    AppendInt(array.value.children[0], *count);
    Finish(&array.value);
  }
  Publish(schema, array, out);
}

void GetObjects(const Session& session, const ObjectFilter& filter, ArrowArrayStream* out) {
  // The snapshot owns the names and schemas until the Arrow result is built.
  const auto snapshot = detail::CatalogAccess::Get(session)->Snapshot();
  struct Object {
    const detail::StoredCatalogObject& entry;
    bool is_temp;
  };
  std::map<std::string_view, std::map<std::string_view, std::vector<Object>>> schemas;
  schemas["quixote"]["main"];
  schemas["quixote"]["temp"];
  auto index = [&](const detail::DatabaseCatalog::Version& version, bool is_temp) {
    for (const auto& [_, entry] : *version) {
      auto& tables = schemas[entry.catalog][entry.schema];
      if (filter.depth == ADBC_OBJECT_DEPTH_TABLES || filter.depth == ADBC_OBJECT_DEPTH_ALL)
        tables.push_back({entry, is_temp});
    }
  };
  index(snapshot.main, false);
  index(snapshot.temp, true);

  SchemaOwner schema;
  ObjectsSchema(&schema.value);
  ArrayOwner array;
  StartArray(schema, array);
  auto* root = &array.value;
  for (const auto& [catalog, db_schemas] : schemas) {
    if (!Matches(filter.catalog, catalog)) continue;
    AppendString(root->children[0], catalog);
    auto* schema_list = root->children[1];
    if (filter.depth == ADBC_OBJECT_DEPTH_CATALOGS) {
      AppendNull(schema_list);
      Finish(root);
      continue;
    }
    auto* schema_item = schema_list->children[0];
    for (const auto& [db_schema, tables] : db_schemas) {
      if (!Matches(filter.db_schema, db_schema)) continue;
      AppendString(schema_item->children[0], db_schema);
      auto* table_list = schema_item->children[1];
      if (filter.depth == ADBC_OBJECT_DEPTH_DB_SCHEMAS) {
        AppendNull(table_list);
        Finish(schema_item);
        continue;
      }
      for (const auto& [entry, is_temp] : tables) {
        if (!Matches(filter.table_name, entry.name)) continue;
        if (filter.table_types) {
          const auto kind = KindName(entry.kind());
          if (std::none_of(filter.table_types->begin(), filter.table_types->end(),
                           [&](const std::string& t) { return t == kind; })) continue;
        }
        std::optional<Schema> resolved;
        if (filter.depth == ADBC_OBJECT_DEPTH_ALL && entry.kind() == CatalogObjectKind::View) {
          try {
            resolved = sql::ResolveCatalogObjectSchema(session, snapshot, entry, is_temp);
          } catch (const EngineError&) {
            // Like Session::ListTables, retain the stored schema for a broken view.
          }
        }
        AppendTable(table_list->children[0], entry, resolved ? *resolved : entry.table_schema(), filter);
      }
      Finish(table_list);
      Finish(schema_item);
    }
    Finish(schema_list);
    Finish(root);
  }
  Publish(schema, array, out);
}

}  // namespace quixote::adbc
