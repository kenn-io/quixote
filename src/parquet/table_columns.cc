// SPDX-License-Identifier: MIT
#include "table_columns.h"

#include <algorithm>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "quixote/error.h"
#include "stack_guard.h"

namespace quixote::detail::parquet_scan {
namespace {
ArrowFieldHint HintFor(const Field& field) {
  CheckStack();
  ArrowFieldHint hint{field.name, field.type.id()};
  for (const auto* child : FieldsInside(field.type)) hint.children.push_back(HintFor(*child));
  if (field.type.id() == TypeId::kMap) hint.children = {{"entries", {}, false, std::move(hint.children)}};
  return hint;
}

// How many IDs a column has: its own and those of the fields inside.
size_t CountIds(const Type& type) {
  CheckStack();
  size_t count = 1;
  for (const auto* child : FieldsInside(type)) count += CountIds(child->type);
  return count;
}

bool PromisesSortedKeys(const Type& type) {
  CheckStack();
  return type.keys_sorted() || std::ranges::any_of(FieldsInside(type), [](const Field* child) { return PromisesSortedKeys(child->type); });
}
}  // namespace

std::vector<const Field*> FieldsInside(const Type& type) {
  if (type.id() == TypeId::kMap) return {&type.key_field(), &type.item_field()};
  std::vector<const Field*> fields;
  if (type.is_nested()) for (const auto& field : type.fields()) fields.push_back(&field);
  return fields;
}

TableColumns::TableColumns(std::vector<ParquetColumn> columns)
    : columns_(std::move(columns)), by_id_(!columns_.empty() && !columns_.front().field_ids.empty()) {
  const auto fail = [](const std::string& what) { throw EngineError(ErrorCode::Invalid, what); };
  std::unordered_set<std::string_view> names;
  std::unordered_set<int32_t> ids;
  for (const auto& [name, type, nullable, field_ids] : columns_) {
    if (name.empty() || name.find('\0') != std::string::npos) fail("a ParquetColumn needs a name, without a zero byte");
    const auto column = "the ParquetColumn '" + name + "' ";
    if (!names.insert(name).second) fail(column + "is there twice");
    if (field_ids.empty() == by_id_) fail("either all columns of a Parquet scan have field IDs or none");
    // Whoever reads the result would rely on it.
    if (PromisesSortedKeys(type)) fail(column + "has a map with sorted keys, and a scan does not know whether they are");
    if (by_id_ && field_ids.size() != CountIds(type))
      fail(column + "needs " + std::to_string(CountIds(type)) + " field IDs for " + type.ToString() + " and has " +
           std::to_string(field_ids.size()));
    for (const auto id : field_ids) {
      if (id < 0) fail(column + "has a negative field ID");
      if (!ids.insert(id).second) fail(column + "has the field ID " + std::to_string(id) + ", which is there twice");
    }
    hints_.push_back(HintFor({name, type, nullable}));
  }
}

Schema TableColumns::schema() const {
  Schema schema;
  for (const auto& column : columns_) schema.fields.push_back({column.name, column.type, column.nullable});
  return schema;
}
}  // namespace quixote::detail::parquet_scan
