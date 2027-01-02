// SPDX-License-Identifier: MIT
#include "sql/information_schema.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "active_statement.h"
#include "batch.h"
#include "memory.h"
#include "nested.h"
#include "query.h"
#include "quixote/error.h"
#include "scan.h"
#include "sql/catalog.h"
#include "string_ops.h"
#include "utf8_check.h"

namespace quixote::sql {
namespace {

using detail::CellValue;

CellValue TextCell(std::string_view text) noexcept { return {true, 0, text, {}}; }
CellValue OptTextCell(const std::optional<std::string>& text) noexcept {
  return text ? TextCell(*text) : CellValue{};
}
CellValue Int32Cell(int32_t value) noexcept { return {true, value, {}, {}}; }
CellValue OptInt32Cell(std::optional<int32_t> value) noexcept {
  return value ? Int32Cell(*value) : CellValue{};
}

void CheckHostUtf8(std::string_view text, std::string_view what) {
  if (!detail::ValidUtf8(reinterpret_cast<const uint8_t*>(text.data()), text.size())) {
    throw EngineError(ErrorCode::Invalid, "catalog returned invalid UTF-8 in " + std::string(what));
  }
}

std::string LowerUtf8(std::string_view text) {
  std::string out(detail::LetterCaseRoom(text.size()), '\0');
  out.resize(detail::ChangeLetterCase(text, out.data(), true));
  return out;
}

bool MatchesCatalogHint(const InformationSchemaHint& hint, std::string_view catalog) {
  if (!hint.catalogs) return true;
  if (hint.fold_catalogs) {
    const auto lowered = LowerUtf8(catalog);
    return std::ranges::find(*hint.catalogs, lowered) != hint.catalogs->end();
  }
  return std::ranges::find(*hint.catalogs, catalog) != hint.catalogs->end();
}

bool MatchesSchemaHint(const InformationSchemaHint& hint, std::string_view schema) noexcept {
  return !hint.schema || *hint.schema == schema;
}

bool MatchesTableHint(const InformationSchemaHint& hint, std::string_view table) noexcept {
  return !hint.table || *hint.table == table;
}

bool HitRowCap(const InformationSchemaHint& hint, size_t count) noexcept {
  return hint.max_rows && count >= *hint.max_rows;
}

template <class Fn>
void ForEachOptedInHostCatalog(const detail::ActiveStatement& active,
                               const detail::CatalogSnapshot& snapshot,
                               bool include_temp,
                               const InformationSchemaHint& hint,
                               const HostCatalogLister& host_lister,
                               Fn&& fn) {
  if (!include_temp || snapshot.only_listed || !host_lister.with_catalog) return;
  if (host_lister.for_each_catalog) {
    host_lister.for_each_catalog(
        [&](std::string_view name) { return MatchesCatalogHint(hint, name); },
        [&](std::string_view name, const std::shared_ptr<Catalog>& catalog) -> bool {
          if (!catalog || !catalog->SupportsListing()) return true;
          active.Check();
          CheckHostUtf8(name, "catalog name");
          return fn(name, catalog);
        });
    return;
  }
  if (!snapshot.hosts) return;
  for (const auto& [_, entry] : *snapshot.hosts) {
    if (!entry || !entry->catalog) continue;
    if (!MatchesCatalogHint(hint, entry->name)) continue;
    if (!entry->catalog->SupportsListing()) continue;
    active.Check();
    CheckHostUtf8(entry->name, "catalog name");
    if (!fn(entry->name, entry->catalog)) break;
  }
}

std::shared_ptr<detail::QueryBudget> MetadataBudget(size_t nrows, size_t ncols, size_t text_bytes) {
  const uint64_t total = uint64_t{64 * 1024} + uint64_t{nrows} * uint64_t{ncols} * 16 + uint64_t{text_bytes};
  return std::make_shared<detail::QueryBudget>(std::make_shared<detail::MemoryLedger>(),
                                               total * 4 + (1ULL << 20));
}

bool IsInsertable(const detail::StoredCatalogObject& obj) noexcept {
  const auto* table = std::get_if<detail::TableCatalogEntry>(&obj.payload);
  return table != nullptr && table->unread == nullptr;
}

std::string_view TableTypeOf(const detail::StoredCatalogObject& obj, bool is_temp) noexcept {
  if (obj.kind() == CatalogObjectKind::View) return "VIEW";
  return is_temp ? "LOCAL TEMPORARY" : "BASE TABLE";
}

std::string PrimaryKeyConstraintName(const detail::StoredCatalogObject& obj) {
  return obj.name + "_pkey";
}

template <class Fn>
void ForEachLocalObject(const detail::CatalogSnapshot& snapshot, bool include_temp, Fn&& fn) {
  for (const auto& [_, obj] : *snapshot.main) fn(obj, false);
  if (include_temp) {
    for (const auto& [_, obj] : *snapshot.temp) fn(obj, true);
  }
}

Schema ListedViewSchema(const Session& session, const detail::ActiveStatement& active,
                        const detail::CatalogSnapshot& snapshot,
                        const detail::StoredCatalogObject& obj, bool is_temp,
                        const ListedViewResolver& resolve_view) {
  active.Check();
  auto listed = snapshot;
  listed.hosts = nullptr;
  listed.only_listed = true;
  listed.table_functions = nullptr;
  try {
    return resolve_view ? resolve_view(std::move(listed), obj, is_temp)
                        : ResolveCatalogObjectSchema(session, active, std::move(listed), obj, is_temp);
  } catch (const EngineError& error) {
    if (error.code() == ErrorCode::Cancelled) throw;
    // Keep the stored creation-time schema if a view's dependency was dropped,
    // became cyclic, or references an external host catalog or table function.
    return obj.table_schema();
  }
}

std::optional<int32_t> NumericPrecisionOf(const Type& type) noexcept {
  if (int bits = type.integer_bits(); bits > 0) return bits;
  if (type.id() == TypeId::Float32) return 24;
  if (type.id() == TypeId::Float64) return 53;
  if (type.id() == TypeId::Decimal128) return type.precision();
  return std::nullopt;
}

std::optional<int32_t> NumericRadixOf(const Type& type) noexcept {
  if (type.integer_bits() > 0 || type.is_floating()) return 2;
  if (type.id() == TypeId::Decimal128) return 10;
  return std::nullopt;
}

std::optional<int32_t> NumericScaleOf(const Type& type) noexcept {
  if (type.integer_bits() > 0) return 0;
  if (type.id() == TypeId::Decimal128) return type.scale();
  return std::nullopt;
}

std::optional<int32_t> DatetimePrecisionOf(const Type& type) noexcept {
  if (type.is_date()) return 0;
  if (!type.has_unit()) return std::nullopt;
  switch (type.unit()) {
    case TimeUnit::Second: return 0;
    case TimeUnit::Milli: return 3;
    case TimeUnit::Micro: return 6;
    case TimeUnit::Nano: return 9;
  }
  return std::nullopt;
}

// --- 1. information_schema.schemata -----------------------------------------

Table BuildSchemata(const detail::ActiveStatement& active, const detail::CatalogSnapshot& snapshot,
                    bool include_temp, const InformationSchemaHint& hint,
                    const HostCatalogLister& host_lister) {
  Schema schema{{
      {"catalog_name", Type::Utf8, false, {}},
      {"schema_name", Type::Utf8, false, {}},
      {"schema_owner", Type::Utf8, true, {}},
      {"default_character_set_catalog", Type::Utf8, true, {}},
      {"default_character_set_schema", Type::Utf8, true, {}},
      {"default_character_set_name", Type::Utf8, true, {}},
      {"sql_path", Type::Utf8, true, {}},
  }};
  if (snapshot.only_listed || hint.unsatisfiable || HitRowCap(hint, 0)) {
    return Table::FromBatches(std::move(schema), {});
  }

  struct Row {
    std::string catalog;
    std::string schema;
  };
  std::vector<Row> rows;
  std::set<std::pair<std::string, std::string>> seen_local;
  std::set<std::pair<std::string, std::string>> seen_host;
  auto add_local = [&](std::string catalog, std::string name) -> bool {
    if (!MatchesCatalogHint(hint, catalog) || !MatchesSchemaHint(hint, name)) return true;
    if (HitRowCap(hint, rows.size())) return false;
    if (seen_local.emplace(detail::FoldAscii(catalog), detail::FoldAscii(name)).second) {
      rows.push_back({std::move(catalog), std::move(name)});
    }
    return !HitRowCap(hint, rows.size());
  };
  auto add_host = [&](std::string_view catalog, std::string name) -> bool {
    if (!MatchesCatalogHint(hint, catalog) || !MatchesSchemaHint(hint, name)) return true;
    if (HitRowCap(hint, rows.size())) return false;
    if (seen_host.emplace(std::string(catalog), name).second) {
      rows.push_back({std::string(catalog), std::move(name)});
    }
    return !HitRowCap(hint, rows.size());
  };
  const auto& main_cat = *snapshot.main_catalog;
  add_local(main_cat.default_catalog(), "information_schema");
  add_local(main_cat.default_catalog(), main_cat.default_schema());
  for (const auto& [_, obj] : *snapshot.main) {
    if (!add_local(obj.catalog, obj.schema)) break;
  }
  if (include_temp && !HitRowCap(hint, rows.size())) {
    const auto& temp_cat = *snapshot.temp_catalog;
    add_local(temp_cat.default_catalog(), temp_cat.default_schema());
    for (const auto& [_, obj] : *snapshot.temp) {
      if (!add_local(obj.catalog, obj.schema)) break;
    }
  }
  if (!HitRowCap(hint, rows.size())) {
    ForEachOptedInHostCatalog(active, snapshot, include_temp, hint, host_lister,
                              [&](std::string_view catalog_name, const std::shared_ptr<Catalog>& catalog) -> bool {
      if (HitRowCap(hint, rows.size())) return false;
      CatalogListFilter filter;
      filter.schema = hint.schema;
      host_lister.with_catalog(catalog, catalog_name, [&](const BindContext& ctx, CatalogTransaction* tx) {
        const auto emit = [&](std::span<const CatalogSchemaInfo> batch) -> bool {
          active.Check();
          for (const auto& info : batch) {
            CheckHostUtf8(info.name, "schema name");
            if (!add_host(catalog_name, info.name)) return false;
          }
          return !HitRowCap(hint, rows.size());
        };
        if (tx) tx->ListSchemas(ctx, filter, emit);
        else catalog->ListSchemas(ctx, filter, emit);
      });
      return !HitRowCap(hint, rows.size());
    });
  }
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});
  std::ranges::sort(rows, [](const Row& a, const Row& b) {
    return std::tie(a.catalog, a.schema) < std::tie(b.catalog, b.schema);
  });

  size_t text_bytes = 0;
  for (const auto& r : rows) text_bytes += r.catalog.size() + r.schema.size();
  auto budget = MetadataBudget(rows.size(), schema.fields.size(), text_bytes);
  auto batch = detail::BuildBatch(budget, schema, rows.size(), [&](size_t col) {
    switch (col) {
      case 0: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].catalog); });
      case 1: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].schema); });
      default: return detail::NullColumn(budget, schema.fields[col].type, rows.size());
    }
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

// --- 2. information_schema.tables -------------------------------------------

Table BuildTables(const detail::ActiveStatement& active, const detail::CatalogSnapshot& snapshot,
                  bool include_temp, const InformationSchemaHint& hint,
                  const HostCatalogLister& host_lister) {
  Schema schema{{
      {"table_catalog", Type::Utf8, false, {}},
      {"table_schema", Type::Utf8, false, {}},
      {"table_name", Type::Utf8, false, {}},
      {"table_type", Type::Utf8, false, {}},
      {"self_referencing_column_name", Type::Utf8, true, {}},
      {"reference_generation", Type::Utf8, true, {}},
      {"user_defined_type_catalog", Type::Utf8, true, {}},
      {"user_defined_type_schema", Type::Utf8, true, {}},
      {"user_defined_type_name", Type::Utf8, true, {}},
      {"is_insertable_into", Type::Utf8, false, {}},
      {"is_typed", Type::Utf8, false, {}},
      {"commit_action", Type::Utf8, true, {}},
  }};
  if (snapshot.only_listed || hint.unsatisfiable || HitRowCap(hint, 0)) {
    return Table::FromBatches(std::move(schema), {});
  }

  struct Row {
    std::string catalog;
    std::string schema;
    std::string name;
    std::string_view type;
    std::string_view insertable;
    std::optional<std::string> commit_action;
  };
  std::vector<Row> rows;
  rows.reserve(snapshot.main->size() + (include_temp ? snapshot.temp->size() : 0));
  ForEachLocalObject(snapshot, include_temp, [&](const detail::StoredCatalogObject& obj, bool is_temp) {
    if (HitRowCap(hint, rows.size())) return;
    if (!MatchesCatalogHint(hint, obj.catalog) || !MatchesSchemaHint(hint, obj.schema) ||
        !MatchesTableHint(hint, obj.name)) {
      return;
    }
    const auto type = TableTypeOf(obj, is_temp);
    std::optional<std::string> commit_action;
    if (type == "LOCAL TEMPORARY") commit_action = "PRESERVE";
    rows.push_back({obj.catalog, obj.schema, obj.name, type, IsInsertable(obj) ? "YES" : "NO", std::move(commit_action)});
  });
  if (!HitRowCap(hint, rows.size())) {
    ForEachOptedInHostCatalog(active, snapshot, include_temp, hint, host_lister,
                              [&](std::string_view catalog_name, const std::shared_ptr<Catalog>& catalog) -> bool {
      if (HitRowCap(hint, rows.size())) return false;
      CatalogListFilter filter{hint.schema, hint.table};
      host_lister.with_catalog(catalog, catalog_name, [&](const BindContext& ctx, CatalogTransaction* tx) {
        const auto emit = [&](std::span<const CatalogTableInfo> batch) -> bool {
          active.Check();
          for (const auto& info : batch) {
            CheckHostUtf8(info.schema, "schema name");
            CheckHostUtf8(info.name, "table name");
            if (!MatchesSchemaHint(hint, info.schema) || !MatchesTableHint(hint, info.name)) continue;
            if (HitRowCap(hint, rows.size())) return false;
            const std::string_view type = info.kind == CatalogObjectKind::View ? "VIEW" : "BASE TABLE";
            const std::string_view insertable =
                (info.kind != CatalogObjectKind::View && info.insertable) ? "YES" : "NO";
            rows.push_back({std::string(catalog_name), info.schema, info.name, type, insertable, std::nullopt});
            if (HitRowCap(hint, rows.size())) return false;
          }
          return !HitRowCap(hint, rows.size());
        };
        if (tx) tx->ListTables(ctx, filter, emit);
        else catalog->ListTables(ctx, filter, emit);
      });
      return !HitRowCap(hint, rows.size());
    });
  }
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});

  size_t text_bytes = 0;
  for (const auto& r : rows) text_bytes += r.catalog.size() + r.schema.size() + r.name.size() + r.type.size() + 16;
  auto budget = MetadataBudget(rows.size(), schema.fields.size(), text_bytes);
  auto batch = detail::BuildBatch(budget, schema, rows.size(), [&](size_t col) {
    switch (col) {
      case 0: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].catalog); });
      case 1: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].schema); });
      case 2: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].name); });
      case 3: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].type); });
      case 9: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].insertable); });
      case 10: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("NO"); });
      case 11: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return OptTextCell(rows[i].commit_action); });
      default: return detail::NullColumn(budget, schema.fields[col].type, rows.size());
    }
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

// --- 3. information_schema.columns ------------------------------------------

Table BuildColumns(const Session& session, const detail::ActiveStatement& active,
                   const detail::CatalogSnapshot& snapshot, bool include_temp,
                   const FileMetadataInspector& inspect_file,
                   const ListedViewResolver& resolve_view,
                   const InformationSchemaHint& hint,
                   const HostCatalogLister& host_lister) {
  Schema schema{{
      {"table_catalog", Type::Utf8, false, {}},
      {"table_schema", Type::Utf8, false, {}},
      {"table_name", Type::Utf8, false, {}},
      {"column_name", Type::Utf8, false, {}},
      {"ordinal_position", Type::Int32, false, {}},
      {"column_default", Type::Utf8, true, {}},
      {"is_nullable", Type::Utf8, false, {}},
      {"data_type", Type::Utf8, false, {}},
      {"character_maximum_length", Type::Int32, true, {}},
      {"character_octet_length", Type::Int32, true, {}},
      {"numeric_precision", Type::Int32, true, {}},
      {"numeric_precision_radix", Type::Int32, true, {}},
      {"numeric_scale", Type::Int32, true, {}},
      {"datetime_precision", Type::Int32, true, {}},
      {"interval_type", Type::Utf8, true, {}},
      {"interval_precision", Type::Int32, true, {}},
      {"character_set_catalog", Type::Utf8, true, {}},
      {"character_set_schema", Type::Utf8, true, {}},
      {"character_set_name", Type::Utf8, true, {}},
      {"collation_catalog", Type::Utf8, true, {}},
      {"collation_schema", Type::Utf8, true, {}},
      {"collation_name", Type::Utf8, true, {}},
      {"domain_catalog", Type::Utf8, true, {}},
      {"domain_schema", Type::Utf8, true, {}},
      {"domain_name", Type::Utf8, true, {}},
      {"udt_catalog", Type::Utf8, true, {}},
      {"udt_schema", Type::Utf8, true, {}},
      {"udt_name", Type::Utf8, true, {}},
      {"scope_catalog", Type::Utf8, true, {}},
      {"scope_schema", Type::Utf8, true, {}},
      {"scope_name", Type::Utf8, true, {}},
      {"maximum_cardinality", Type::Int32, true, {}},
      {"dtd_identifier", Type::Utf8, true, {}},
      {"is_self_referencing", Type::Utf8, false, {}},
      {"is_identity", Type::Utf8, false, {}},
      {"identity_generation", Type::Utf8, true, {}},
      {"identity_start", Type::Utf8, true, {}},
      {"identity_increment", Type::Utf8, true, {}},
      {"identity_maximum", Type::Utf8, true, {}},
      {"identity_minimum", Type::Utf8, true, {}},
      {"identity_cycle", Type::Utf8, false, {}},
      {"is_generated", Type::Utf8, false, {}},
      {"generation_expression", Type::Utf8, true, {}},
      {"is_updatable", Type::Utf8, false, {}},
  }};
  if (snapshot.only_listed || hint.unsatisfiable || HitRowCap(hint, 0)) {
    return Table::FromBatches(std::move(schema), {});
  }

  struct Row {
    std::string catalog;
    std::string schema;
    std::string table;
    std::string column;
    int32_t ordinal = 0;
    std::string_view is_nullable;
    std::string data_type;
    std::optional<int32_t> numeric_precision;
    std::optional<int32_t> numeric_radix;
    std::optional<int32_t> numeric_scale;
    std::optional<int32_t> datetime_precision;
    std::string_view is_updatable;
  };
  std::vector<Row> rows;
  ForEachLocalObject(snapshot, include_temp, [&](const detail::StoredCatalogObject& obj, bool is_temp) {
    if (HitRowCap(hint, rows.size())) return;
    if (!MatchesCatalogHint(hint, obj.catalog) || !MatchesSchemaHint(hint, obj.schema) ||
        !MatchesTableHint(hint, obj.name)) {
      return;
    }
    active.Check();
    Schema obj_schema;
    std::shared_ptr<const detail::UnreadColumns> owned_unread;
    const detail::UnreadColumns* unread = nullptr;
    if (obj.kind() == CatalogObjectKind::View) {
      obj_schema = ListedViewSchema(session, active, snapshot, obj, is_temp, resolve_view);
    } else if (const auto* file = std::get_if<detail::FileCatalogEntry>(&obj.payload)) {
      std::optional<InspectedFileMetadata> inspected;
      if (inspect_file) {
        const InspectedFileMetadata fallback{obj.table_schema(), file->unread};
        try {
          inspected = inspect_file(file->format, file->paths, &fallback);
        } catch (const EngineError& error) {
          if (error.code() == ErrorCode::Cancelled) throw;
        }
      }
      if (inspected) {
        obj_schema = std::move(inspected->schema);
        owned_unread = std::move(inspected->unread);
        unread = owned_unread.get();
      } else {
        obj_schema = obj.table_schema();
        unread = file->unread.get();
      }
    } else {
      obj_schema = obj.table_schema();
      if (const auto* table = std::get_if<detail::TableCatalogEntry>(&obj.payload)) {
        unread = table->unread.get();
      } else if (const auto* query = std::get_if<detail::QueryCatalogEntry>(&obj.payload)) {
        owned_unread = detail::QueryAccess::UnreadOf(query->query);
        unread = owned_unread.get();
      }
    }
    const size_t others = unread ? unread->size() : 0;
    const size_t total = obj_schema.fields.size() + others;
    const std::string_view updatable = IsInsertable(obj) ? "YES" : "NO";
    for (size_t i = 0, other = 0; i < total; ++i) {
      if (HitRowCap(hint, rows.size())) break;
      const auto ordinal = static_cast<int32_t>(i + 1);
      if (other < others && (*unread)[other].place == i) {
        const auto& col = (*unread)[other++];
        rows.push_back({obj.catalog, obj.schema, obj.name, col.name, ordinal,
                        col.nullable ? "YES" : "NO",
                        col.type + " (cannot be read)", {}, {}, {}, {}, "NO"});
        continue;
      }
      const auto& field = obj_schema.fields[i - other];
      rows.push_back({obj.catalog, obj.schema, obj.name, field.name, ordinal,
                      field.nullable ? "YES" : "NO", field.type.ToString(),
                      NumericPrecisionOf(field.type), NumericRadixOf(field.type),
                      NumericScaleOf(field.type), DatetimePrecisionOf(field.type), updatable});
    }
  });
  if (!HitRowCap(hint, rows.size())) {
    ForEachOptedInHostCatalog(active, snapshot, include_temp, hint, host_lister,
                              [&](std::string_view catalog_name, const std::shared_ptr<Catalog>& catalog) -> bool {
      if (HitRowCap(hint, rows.size())) return false;
      CatalogListFilter filter{hint.schema, hint.table};
      host_lister.with_catalog(catalog, catalog_name, [&](const BindContext& ctx, CatalogTransaction* tx) {
        const auto emit = [&](std::span<const CatalogTableColumns> batch) -> bool {
          active.Check();
          for (const auto& info : batch) {
            CheckHostUtf8(info.schema, "schema name");
            CheckHostUtf8(info.name, "table name");
            if (!MatchesSchemaHint(hint, info.schema) || !MatchesTableHint(hint, info.name)) continue;
            const std::string_view updatable =
                (info.kind != CatalogObjectKind::View && info.insertable) ? "YES" : "NO";
            for (size_t i = 0; i < info.table_schema.fields.size(); ++i) {
              if (HitRowCap(hint, rows.size())) return false;
              const auto& field = info.table_schema.fields[i];
              CheckHostUtf8(field.name, "column name");
              std::string data_type = field.type.ToString();
              CheckHostUtf8(data_type, "column type");
              rows.push_back({std::string(catalog_name), info.schema, info.name, field.name,
                              static_cast<int32_t>(i + 1), field.nullable ? "YES" : "NO", std::move(data_type),
                              NumericPrecisionOf(field.type), NumericRadixOf(field.type),
                              NumericScaleOf(field.type), DatetimePrecisionOf(field.type), updatable});
            }
            if (HitRowCap(hint, rows.size())) return false;
          }
          return !HitRowCap(hint, rows.size());
        };
        if (tx) tx->ListColumns(ctx, filter, emit);
        else catalog->ListColumns(ctx, filter, emit);
      });
      return !HitRowCap(hint, rows.size());
    });
  }
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});

  size_t text_bytes = 0;
  for (const auto& r : rows) {
    text_bytes += r.catalog.size() + r.schema.size() + r.table.size() + r.column.size() + r.data_type.size() + 24;
  }
  auto budget = MetadataBudget(rows.size(), schema.fields.size(), text_bytes);
  auto batch = detail::BuildBatch(budget, schema, rows.size(), [&](size_t col) {
    switch (col) {
      case 0: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].catalog); });
      case 1: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].schema); });
      case 2: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].table); });
      case 3: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].column); });
      case 4: return detail::PackCells(budget, Type::Int32, rows.size(), [&](size_t i) { return Int32Cell(rows[i].ordinal); });
      case 6: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].is_nullable); });
      case 7: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].data_type); });
      case 10: return detail::PackCells(budget, Type::Int32, rows.size(), [&](size_t i) { return OptInt32Cell(rows[i].numeric_precision); });
      case 11: return detail::PackCells(budget, Type::Int32, rows.size(), [&](size_t i) { return OptInt32Cell(rows[i].numeric_radix); });
      case 12: return detail::PackCells(budget, Type::Int32, rows.size(), [&](size_t i) { return OptInt32Cell(rows[i].numeric_scale); });
      case 13: return detail::PackCells(budget, Type::Int32, rows.size(), [&](size_t i) { return OptInt32Cell(rows[i].datetime_precision); });
      case 33:
      case 34:
      case 40: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("NO"); });
      case 41: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("NEVER"); });
      case 43: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].is_updatable); });
      default: return detail::NullColumn(budget, schema.fields[col].type, rows.size());
    }
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

// --- 4. information_schema.views --------------------------------------------

Table BuildViews(const detail::ActiveStatement& active, const detail::CatalogSnapshot& snapshot,
                 bool include_temp, const InformationSchemaHint& hint,
                 const HostCatalogLister& host_lister) {
  Schema schema{{
      {"table_catalog", Type::Utf8, false, {}},
      {"table_schema", Type::Utf8, false, {}},
      {"table_name", Type::Utf8, false, {}},
      {"view_definition", Type::Utf8, true, {}},
      {"check_option", Type::Utf8, false, {}},
      {"is_updatable", Type::Utf8, false, {}},
      {"is_insertable_into", Type::Utf8, false, {}},
      {"is_trigger_updatable", Type::Utf8, false, {}},
      {"is_trigger_deletable", Type::Utf8, false, {}},
      {"is_trigger_insertable_into", Type::Utf8, false, {}},
  }};
  if (snapshot.only_listed || hint.unsatisfiable || HitRowCap(hint, 0)) {
    return Table::FromBatches(std::move(schema), {});
  }

  struct Row {
    std::string catalog;
    std::string schema;
    std::string name;
    std::optional<std::string> definition;
  };
  std::vector<Row> rows;
  ForEachLocalObject(snapshot, include_temp, [&](const detail::StoredCatalogObject& obj, bool) {
    if (HitRowCap(hint, rows.size())) return;
    if (!MatchesCatalogHint(hint, obj.catalog) || !MatchesSchemaHint(hint, obj.schema) ||
        !MatchesTableHint(hint, obj.name)) {
      return;
    }
    const auto* view = std::get_if<detail::ViewCatalogEntry>(&obj.payload);
    if (!view) return;
    std::optional<std::string> def;
    if (!view->sql.empty()) def = view->sql;
    rows.push_back({obj.catalog, obj.schema, obj.name, std::move(def)});
  });
  if (!HitRowCap(hint, rows.size())) {
    ForEachOptedInHostCatalog(active, snapshot, include_temp, hint, host_lister,
                              [&](std::string_view catalog_name, const std::shared_ptr<Catalog>& catalog) -> bool {
      if (HitRowCap(hint, rows.size())) return false;
      CatalogListFilter filter{hint.schema, hint.table};
      host_lister.with_catalog(catalog, catalog_name, [&](const BindContext& ctx, CatalogTransaction* tx) {
        const auto emit = [&](std::span<const CatalogTableInfo> batch) -> bool {
          active.Check();
          for (const auto& info : batch) {
            if (info.kind != CatalogObjectKind::View) continue;
            CheckHostUtf8(info.schema, "schema name");
            CheckHostUtf8(info.name, "table name");
            if (info.view_definition) CheckHostUtf8(*info.view_definition, "view definition");
            if (!MatchesSchemaHint(hint, info.schema) || !MatchesTableHint(hint, info.name)) continue;
            if (HitRowCap(hint, rows.size())) return false;
            rows.push_back({std::string(catalog_name), info.schema, info.name, info.view_definition});
            if (HitRowCap(hint, rows.size())) return false;
          }
          return !HitRowCap(hint, rows.size());
        };
        if (tx) tx->ListTables(ctx, filter, emit);
        else catalog->ListTables(ctx, filter, emit);
      });
      return !HitRowCap(hint, rows.size());
    });
  }
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});

  size_t text_bytes = 0;
  for (const auto& r : rows) {
    text_bytes += r.catalog.size() + r.schema.size() + r.name.size() + (r.definition ? r.definition->size() : 0) + 20;
  }
  auto budget = MetadataBudget(rows.size(), schema.fields.size(), text_bytes);
  auto batch = detail::BuildBatch(budget, schema, rows.size(), [&](size_t col) {
    switch (col) {
      case 0: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].catalog); });
      case 1: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].schema); });
      case 2: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].name); });
      case 3: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return OptTextCell(rows[i].definition); });
      case 4: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("NONE"); });
      default: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("NO"); });
    }
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

// --- 5. information_schema.table_constraints --------------------------------

Table BuildTableConstraints(const detail::CatalogSnapshot& snapshot, bool include_temp) {
  Schema schema{{
      {"constraint_catalog", Type::Utf8, false, {}},
      {"constraint_schema", Type::Utf8, false, {}},
      {"constraint_name", Type::Utf8, false, {}},
      {"table_catalog", Type::Utf8, false, {}},
      {"table_schema", Type::Utf8, false, {}},
      {"table_name", Type::Utf8, false, {}},
      {"constraint_type", Type::Utf8, false, {}},
      {"is_deferrable", Type::Utf8, false, {}},
      {"initially_deferred", Type::Utf8, false, {}},
      {"enforced", Type::Utf8, false, {}},
      {"nulls_distinct", Type::Utf8, true, {}},
  }};
  if (snapshot.only_listed) return Table::FromBatches(std::move(schema), {});

  struct Row {
    std::string catalog;
    std::string schema;
    std::string constraint_name;
    std::string table_name;
  };
  std::vector<Row> rows;
  ForEachLocalObject(snapshot, include_temp, [&](const detail::StoredCatalogObject& obj, bool) {
    if (obj.primary_key.empty()) return;
    rows.push_back({obj.catalog, obj.schema, PrimaryKeyConstraintName(obj), obj.name});
  });
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});

  size_t text_bytes = 0;
  for (const auto& r : rows) {
    text_bytes += (r.catalog.size() + r.schema.size()) * 2 + r.constraint_name.size() + r.table_name.size() + 24;
  }
  auto budget = MetadataBudget(rows.size(), schema.fields.size(), text_bytes);
  auto batch = detail::BuildBatch(budget, schema, rows.size(), [&](size_t col) {
    switch (col) {
      case 0:
      case 3: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].catalog); });
      case 1:
      case 4: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].schema); });
      case 2: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].constraint_name); });
      case 5: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].table_name); });
      case 6: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("PRIMARY KEY"); });
      case 7:
      case 8:
      case 9: return detail::PackCells(budget, Type::Utf8, rows.size(), [](size_t) { return TextCell("NO"); });
      default: return detail::NullColumn(budget, schema.fields[col].type, rows.size());
    }
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

// --- 6. information_schema.key_column_usage ---------------------------------

Table BuildKeyColumnUsage(const detail::ActiveStatement& active, const detail::CatalogSnapshot& snapshot,
                          bool include_temp, const FileMetadataInspector& inspect_file) {
  Schema schema{{
      {"constraint_catalog", Type::Utf8, false, {}},
      {"constraint_schema", Type::Utf8, false, {}},
      {"constraint_name", Type::Utf8, false, {}},
      {"table_catalog", Type::Utf8, false, {}},
      {"table_schema", Type::Utf8, false, {}},
      {"table_name", Type::Utf8, false, {}},
      {"column_name", Type::Utf8, false, {}},
      {"ordinal_position", Type::Int32, false, {}},
      {"position_in_unique_constraint", Type::Int32, true, {}},
  }};
  if (snapshot.only_listed) return Table::FromBatches(std::move(schema), {});

  struct Row {
    std::string catalog;
    std::string schema;
    std::string constraint_name;
    std::string table_name;
    std::string column_name;
    int32_t ordinal = 0;
  };
  std::vector<Row> rows;
  ForEachLocalObject(snapshot, include_temp, [&](const detail::StoredCatalogObject& obj, bool) {
    active.Check();
    if (obj.primary_key.empty()) return;
    std::optional<InspectedFileMetadata> inspected;
    if (const auto* file = std::get_if<detail::FileCatalogEntry>(&obj.payload); file && inspect_file) {
      const InspectedFileMetadata fallback{obj.table_schema(), file->unread};
      try {
        inspected = inspect_file(file->format, file->paths, &fallback);
      } catch (const EngineError& error) {
        if (error.code() == ErrorCode::Cancelled) throw;
      }
    }
    const auto cname = PrimaryKeyConstraintName(obj);
    for (size_t i = 0; i < obj.primary_key.size(); ++i) {
      std::string col_name = obj.primary_key[i];
      if (inspected) {
        const auto folded = detail::FoldAscii(col_name);
        std::optional<std::string_view> unique_match;
        bool ambiguous = false;
        const auto consider = [&](std::string_view name) {
          if (detail::FoldAscii(name) != folded) return;
          if (!unique_match) unique_match = name;
          else ambiguous = true;
        };
        for (const auto& field : inspected->schema.fields) consider(field.name);
        if (inspected->unread) {
          for (const auto& col : *inspected->unread) consider(col.name);
        }
        if (unique_match && !ambiguous) col_name = std::string(*unique_match);
      }
      rows.push_back({obj.catalog, obj.schema, cname, obj.name, std::move(col_name), static_cast<int32_t>(i + 1)});
    }
  });
  if (rows.empty()) return Table::FromBatches(std::move(schema), {});

  size_t text_bytes = 0;
  for (const auto& r : rows) {
    text_bytes += (r.catalog.size() + r.schema.size()) * 2 + r.constraint_name.size() + r.table_name.size() +
                  r.column_name.size();
  }
  auto budget = MetadataBudget(rows.size(), schema.fields.size(), text_bytes);
  auto batch = detail::BuildBatch(budget, schema, rows.size(), [&](size_t col) {
    switch (col) {
      case 0:
      case 3: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].catalog); });
      case 1:
      case 4: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].schema); });
      case 2: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].constraint_name); });
      case 5: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].table_name); });
      case 6: return detail::PackCells(budget, Type::Utf8, rows.size(), [&](size_t i) { return TextCell(rows[i].column_name); });
      case 7: return detail::PackCells(budget, Type::Int32, rows.size(), [&](size_t i) { return Int32Cell(rows[i].ordinal); });
      default: return detail::NullColumn(budget, schema.fields[col].type, rows.size());
    }
  });
  return Table::FromBatches(std::move(schema), {std::move(batch)});
}

}  // namespace

std::optional<Table> BuildInformationSchemaTable(const Session& session,
                                                 const detail::ActiveStatement& active,
                                                 const detail::CatalogSnapshot& snapshot,
                                                 std::string_view folded_name,
                                                 bool include_temp,
                                                 const FileMetadataInspector& inspect_file,
                                                 const ListedViewResolver& resolve_view,
                                                 const InformationSchemaHint& hint,
                                                 const HostCatalogLister& host_lister) {
  if (folded_name == "schemata") return BuildSchemata(active, snapshot, include_temp, hint, host_lister);
  if (folded_name == "tables") return BuildTables(active, snapshot, include_temp, hint, host_lister);
  if (folded_name == "columns") {
    return BuildColumns(session, active, snapshot, include_temp, inspect_file, resolve_view, hint, host_lister);
  }
  if (folded_name == "views") return BuildViews(active, snapshot, include_temp, hint, host_lister);
  if (folded_name == "table_constraints") return BuildTableConstraints(snapshot, include_temp);
  if (folded_name == "key_column_usage") return BuildKeyColumnUsage(active, snapshot, include_temp, inspect_file);
  return std::nullopt;
}

}  // namespace quixote::sql
