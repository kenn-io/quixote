// SPDX-License-Identifier: MIT
// ADBC metadata results built with nanoarrow so their schemas match the
// specification exactly, including on zero rows.
#include "adbc/internal.h"

#include <algorithm>
#include <chrono>

#include "active_statement.h"
#include "nanoarrow/nanoarrow.h"
#include "sql/catalog.h"
#include "stack_guard.h"
#include "utf8_check.h"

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

void AppendTable(ArrowArray* table, std::string_view name, CatalogObjectKind kind, const Schema& schema,
                 const ObjectFilter& filter) {
  AppendString(table->children[0], name);
  AppendString(table->children[1], KindName(kind));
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

void CheckUtf8(std::string_view text, std::string_view what) {
  if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size())) {
    throw EngineError(ErrorCode::Invalid, "catalog returned invalid UTF-8 in " + std::string(what));
  }
}

std::optional<std::string> ExactPattern(const std::optional<std::string>& pattern) {
  if (!pattern || pattern->find_first_of("%_") != std::string::npos) return std::nullopt;
  return pattern;
}

bool MatchesTableType(const ObjectFilter& filter, CatalogObjectKind kind) {
  if (!filter.table_types) return true;
  const auto kind_name = KindName(kind);
  return std::any_of(filter.table_types->begin(), filter.table_types->end(),
                     [&](const std::string& t) { return t == kind_name; });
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

void GetObjects(const Session& session, const ObjectFilter& filter, ArrowArrayStream* out,
                const std::function<bool()>& cancelled) {
  struct StreamOwner {
    ArrowArrayStream value{};
    StreamOwner() = default;
    StreamOwner(StreamOwner&& other) noexcept : value(other.value) { other.value.release = nullptr; }
    StreamOwner& operator=(StreamOwner&& other) noexcept {
      if (this != &other) {
        if (value.release) value.release(&value);
        value = other.value;
        other.value.release = nullptr;
      }
      return *this;
    }
    ~StreamOwner() {
      if (value.release) value.release(&value);
    }
    StreamOwner(const StreamOwner&) = delete;
    StreamOwner& operator=(const StreamOwner&) = delete;
  };

  auto built = detail::ActiveStatement::Plan(session, [&](const detail::ActiveStatement& active) {
    auto check_cancel = [&] {
      if (cancelled && cancelled()) detail::ThrowCancelled();
      active.Check();
    };
    check_cancel();

    // The snapshot owns local names/schemas and registered host catalog pointers until the Arrow result is built.
    const auto snapshot = detail::CatalogAccess::Get(session)->Snapshot();
    struct TableItem {
      std::string name;
      CatalogObjectKind kind = CatalogObjectKind::Table;
      Schema schema;
    };
    std::map<std::string, std::map<std::string, std::vector<TableItem>>> catalogs;

    // 1. Local catalog ("quixote")
    const std::string local_catalog = snapshot.main_catalog->default_catalog();
    if (Matches(filter.catalog, local_catalog)) {
      auto& local_schemas = catalogs[local_catalog];
      local_schemas[snapshot.main_catalog->default_schema()];
      local_schemas[snapshot.temp_catalog->default_schema()];
      auto index_local = [&](const detail::DatabaseCatalog::Version& version, bool is_temp) {
        for (const auto& [_, entry] : *version) {
          if (!Matches(filter.catalog, entry.catalog)) continue;
          auto& tables = catalogs[entry.catalog][entry.schema];
          if (filter.depth != ADBC_OBJECT_DEPTH_TABLES && filter.depth != ADBC_OBJECT_DEPTH_ALL) continue;
          if (!Matches(filter.db_schema, entry.schema)) continue;
          if (!Matches(filter.table_name, entry.name)) continue;
          if (!MatchesTableType(filter, entry.kind())) continue;
          Schema table_schema;
          if (filter.depth == ADBC_OBJECT_DEPTH_ALL) {
            if (entry.kind() == CatalogObjectKind::View) {
              try {
                auto listed = snapshot;
                listed.hosts = nullptr;
                listed.only_listed = true;
                listed.table_functions = nullptr;
                table_schema = sql::ResolveCatalogObjectSchema(session, active, std::move(listed), entry, is_temp);
              } catch (const EngineError& error) {
                if (error.code() == ErrorCode::Cancelled) throw;
                // Like Session::ListTables, retain the stored schema for a broken view.
                table_schema = entry.table_schema();
              }
            } else {
              table_schema = entry.table_schema();
            }
          }
          tables.push_back({entry.name, entry.kind(), std::move(table_schema)});
        }
      };
      index_local(snapshot.main, false);
      index_local(snapshot.temp, true);
    }

    // 2. Opted-in external catalogs
    const bool has_hosts = snapshot.hosts != nullptr || (active.Reads() != nullptr && !active.Reads()->hosts.empty());
    if (has_hosts) {
      const int64_t now_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                 std::chrono::system_clock::now().time_since_epoch())
                                 .count();
      detail::StatementReads own_reads{now_us};
      detail::StatementReads* const reads = active.Reads() ? active.Reads() : &own_reads;
      reads->hosts.push_back(snapshot.hosts);
      struct ReadsScope {
        const detail::ActiveStatement& active;
        detail::StatementReads* reads;
        detail::StatementReads* previous;
        ReadsScope(const detail::ActiveStatement& a, detail::StatementReads* r)
            : active(a), reads(r), previous(a.SetReads(r)) {}
        ~ReadsScope() {
          active.SetReads(previous);
          reads->hosts.pop_back();
        }
      } const reads_scope(active, reads);

      auto acquire_read = [&](const std::shared_ptr<Catalog>& catalog,
                              const std::string& shown) -> detail::CatalogRead& {
        detail::CheckStack();  // The host can run another statement or GetObjects call.
        auto& list = reads->catalogs;
        if (const auto known = std::ranges::find(list, catalog, &detail::CatalogRead::catalog);
            known != list.end()) {
          if (known->beginning) {
            throw EngineError(ErrorCode::Invalid, "cyclic catalog lookup: " + shown);
          }
          return *known;
        }
        const auto read = list.insert(list.end(), {catalog});
        detail::WithCleanup(
            [&] {
              read->transaction = active.AskHost([&](const BindContext& ctx) {
                return catalog->BeginStatement(ctx);
              });
            },
            [&] { list.erase(read); });
        read->beginning = false;
        return *read;
      };

      const auto exact_schema = ExactPattern(filter.db_schema);
      const auto exact_table =
          (filter.depth == ADBC_OBJECT_DEPTH_TABLES || filter.depth == ADBC_OBJECT_DEPTH_ALL)
              ? ExactPattern(filter.table_name)
              : std::nullopt;

      std::map<std::string, std::shared_ptr<const detail::RegisteredCatalog>> candidates;
      if (snapshot.hosts) {
        for (const auto& [folded, entry] : *snapshot.hosts) {
          if (entry && entry->catalog) candidates.emplace(folded, entry);
        }
      }
      if (reads->hosts.size() > 1) {
        for (const auto& hosts : reads->hosts) {
          if (!hosts) continue;
          for (const auto& [folded, entry] : *hosts) {
            if (entry && entry->catalog) candidates.emplace(folded, entry);
          }
        }
      }

      for (const auto& [_, candidate] : candidates) {
        std::shared_ptr<const detail::RegisteredCatalog> effective_entry =
            snapshot.FindHostEntry(candidate->name);
        if (reads->hosts.size() > 1) {
          const auto now_cat = effective_entry ? effective_entry->catalog : nullptr;
          const bool differs = std::ranges::any_of(reads->hosts, [&](const auto& hosts) {
            auto before = detail::FindHost(hosts, candidate->name);
            return before && before != now_cat;
          });
          if (differs) {
            bool any_name_matches = effective_entry && Matches(filter.catalog, effective_entry->name);
            for (const auto& hosts : reads->hosts) {
              if (auto e = detail::FindHostEntry(hosts, candidate->name); e && Matches(filter.catalog, e->name)) {
                any_name_matches = true;
                break;
              }
            }
            if (!any_name_matches) continue;
            for (const auto& hosts : reads->hosts) {
              auto before = detail::FindHostEntry(hosts, candidate->name);
              if (!before || !before->catalog) continue;
              if (const auto it = std::ranges::find(reads->catalogs, before->catalog, &detail::CatalogRead::catalog);
                  it != reads->catalogs.end()) {
                if (it->beginning) {
                  throw EngineError(ErrorCode::Invalid, "cyclic catalog lookup: " + before->name);
                }
                if (it->transaction) {
                  effective_entry = before;
                  break;
                }
                continue;
              }
              if (!before->catalog->SupportsListing()) continue;
              if (acquire_read(before->catalog, before->name).transaction) {
                effective_entry = before;
                break;
              }
            }
          }
        }
        if (!effective_entry || !effective_entry->catalog) continue;
        if (!Matches(filter.catalog, effective_entry->name)) continue;
        if (!effective_entry->catalog->SupportsListing()) continue;
        check_cancel();
        CheckUtf8(effective_entry->name, "catalog name");
        auto& db_schemas = catalogs[effective_entry->name];
        if (filter.depth == ADBC_OBJECT_DEPTH_CATALOGS) continue;

        auto& read = acquire_read(effective_entry->catalog, effective_entry->name);
        if (read.listing) {
          throw EngineError(ErrorCode::Invalid, "cyclic catalog listing: " + effective_entry->name);
        }
        CatalogTransaction* const tx = read.transaction.get();

        auto run_listing = [&](const auto& fn) {
          detail::CheckStack();  // The host can run another statement or GetObjects call while listing.
          struct ListingGuard {
            bool& flag;
            explicit ListingGuard(bool& f) : flag(f) { flag = true; }
            ~ListingGuard() { flag = false; }
          };
          active.AskHost([&](const BindContext& ctx) {
            const ListingGuard guard(read.listing);
            fn(ctx);
            return 0;
          });
        };

        CatalogListFilter schema_filter;
        schema_filter.schema = exact_schema;
        run_listing([&](const BindContext& ctx) {
          const auto emit = [&](std::span<const CatalogSchemaInfo> batch) -> bool {
            check_cancel();
            for (const auto& info : batch) {
              CheckUtf8(info.name, "schema name");
              if (Matches(filter.db_schema, info.name)) db_schemas[info.name];
            }
            return true;
          };
          if (tx) tx->ListSchemas(ctx, schema_filter, emit);
          else effective_entry->catalog->ListSchemas(ctx, schema_filter, emit);
        });

        if (filter.depth == ADBC_OBJECT_DEPTH_TABLES) {
          CatalogListFilter table_filter{exact_schema, exact_table};
          run_listing([&](const BindContext& ctx) {
            const auto emit = [&](std::span<const CatalogTableInfo> batch) -> bool {
              check_cancel();
              for (const auto& info : batch) {
                CheckUtf8(info.schema, "schema name");
                CheckUtf8(info.name, "table name");
                if (!Matches(filter.db_schema, info.schema)) continue;
                auto& tables = db_schemas[info.schema];
                if (!Matches(filter.table_name, info.name)) continue;
                if (!MatchesTableType(filter, info.kind)) continue;
                tables.push_back({info.name, info.kind, {}});
              }
              return true;
            };
            if (tx) tx->ListTables(ctx, table_filter, emit);
            else effective_entry->catalog->ListTables(ctx, table_filter, emit);
          });
        } else if (filter.depth == ADBC_OBJECT_DEPTH_ALL) {
          CatalogListFilter col_filter{exact_schema, exact_table};
          run_listing([&](const BindContext& ctx) {
            const auto emit = [&](std::span<const CatalogTableColumns> batch) -> bool {
              check_cancel();
              for (const auto& info : batch) {
                CheckUtf8(info.schema, "schema name");
                CheckUtf8(info.name, "table name");
                if (!Matches(filter.db_schema, info.schema)) continue;
                auto& tables = db_schemas[info.schema];
                if (!Matches(filter.table_name, info.name)) continue;
                if (!MatchesTableType(filter, info.kind)) continue;
                for (const auto& field : info.table_schema.fields) {
                  CheckUtf8(field.name, "column name");
                  CheckUtf8(field.type.ToString(), "column type");
                }
                tables.push_back({info.name, info.kind, info.table_schema});
              }
              return true;
            };
            if (tx) tx->ListColumns(ctx, col_filter, emit);
            else effective_entry->catalog->ListColumns(ctx, col_filter, emit);
          });
        }

        for (auto& [_, tables] : db_schemas) {
          std::ranges::sort(tables, [](const TableItem& a, const TableItem& b) {
            return std::tie(a.name, a.kind) < std::tie(b.name, b.kind);
          });
        }
      }
    }

    SchemaOwner schema;
    ObjectsSchema(&schema.value);
    ArrayOwner array;
    StartArray(schema, array);
    auto* root = &array.value;
    for (const auto& [catalog, db_schemas] : catalogs) {
      check_cancel();
      AppendString(root->children[0], catalog);
      auto* schema_list = root->children[1];
      if (filter.depth == ADBC_OBJECT_DEPTH_CATALOGS) {
        AppendNull(schema_list);
        Finish(root);
        continue;
      }
      auto* schema_item = schema_list->children[0];
      for (const auto& [db_schema, tables] : db_schemas) {
        check_cancel();
        if (!Matches(filter.db_schema, db_schema)) continue;
        AppendString(schema_item->children[0], db_schema);
        auto* table_list = schema_item->children[1];
        if (filter.depth == ADBC_OBJECT_DEPTH_DB_SCHEMAS) {
          AppendNull(table_list);
          Finish(schema_item);
          continue;
        }
        for (const auto& item : tables) {
          check_cancel();
          AppendTable(table_list->children[0], item.name, item.kind, item.schema, filter);
        }
        Finish(table_list);
        Finish(schema_item);
      }
      Finish(schema_list);
      Finish(root);
    }
    StreamOwner stream;
    Publish(schema, array, &stream.value);
    return stream;
  });
  *out = built.value;
  built.value.release = nullptr;
}

}  // namespace quixote::adbc
