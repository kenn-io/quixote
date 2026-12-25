// SPDX-License-Identifier: MIT
#include "table_columns.h"

#include <string_view>
#include <unordered_set>
#include <utility>

#include "quixote/error.h"
#include "stack_guard.h"

namespace quixote::detail::parquet_scan {
namespace {
// How many IDs a column of this type has: its own and those of the fields inside.
size_t CountFields(const Type& type) {
  CheckStack();
  size_t count = 1;
  if (type.has_list_offsets() && type.id() != TypeId::kMap) return count + CountFields(type.value_field().type);
  if (type.is_nested())
    for (const auto& field : type.fields()) count += CountFields(field.type);
  return count;
}

ArrowFieldHint HintFor(const Field& field) {
  CheckStack();
  ArrowFieldHint hint{field.name, field.type.id()};
  if (!field.type.is_nested()) return hint;
  if (field.type.id() == TypeId::kMap) {
    hint.sorted = field.type.keys_sorted();
    hint.children = {{"entries", {}, false, {HintFor(field.type.key_field()), HintFor(field.type.item_field())}}};
  } else if (field.type.has_list_offsets()) {
    hint.children = {HintFor(field.type.value_field())};
  } else {
    for (const auto& child : field.type.fields()) hint.children.push_back(HintFor(child));
  }
  return hint;
}
}  // namespace

TableColumns::TableColumns(std::vector<ParquetColumn> columns)
    : columns_(std::move(columns)), by_id_(!columns_.empty() && !columns_.front().field_ids.empty()) {
  const auto fail = [](const std::string& what) { throw EngineError(ErrorCode::Invalid, what); };
  std::unordered_set<std::string_view> names;
  std::unordered_set<int32_t> ids;
  for (const auto& [name, type, nullable, field_ids] : columns_) {
    if (name.empty()) fail("a ParquetColumn needs a name");
    const auto column = "the ParquetColumn '" + name + "' ";
    if (!names.insert(name).second) fail(column + "is there twice");
    if (field_ids.empty() == by_id_) fail("either all columns of a Parquet scan have field IDs or none");
    if (by_id_ && field_ids.size() != CountFields(type))
      fail(column + "needs " + std::to_string(CountFields(type)) + " field IDs for " + type.ToString() + " and has " +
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
