// SPDX-License-Identifier: MIT
#include "table_columns.h"

#include <algorithm>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "constant_column.h"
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
[[noreturn]] void Fail(const std::string& what) { throw EngineError(ErrorCode::Invalid, what); }

std::shared_ptr<const ConstantColumn> MakeConstant(const ParquetColumn& column, const Value& value) {
  const auto name = "the value of the column '" + column.name + "' for Parquet files without it ";
  if (value.type() != column.type) Fail(name + "is " + value.type().ToString() + " and not " + column.type.ToString());
  if (value.is_null() && !column.nullable) Fail(name + "is NULL, and the column is NOT NULL");
  return std::make_shared<const ConstantColumn>(value);
}
}  // namespace

TableColumns::TableColumns(std::vector<ParquetColumn> columns)
    : columns_(std::move(columns)), by_id_(!columns_.empty() && !columns_.front().field_ids.empty()) {
  std::unordered_set<std::string_view> names;
  std::unordered_set<int32_t> ids;
  for (const auto& [name, type, nullable, field_ids, missing] : columns_) {
    if (name.empty()) Fail("a ParquetColumn needs a name");
    const auto column = "the ParquetColumn '" + name + "' ";
    if (!names.insert(name).second) Fail(column + "is there twice");
    if (field_ids.empty() == by_id_) Fail("either all columns of a Parquet scan have field IDs or none");
    if (by_id_ && field_ids.size() != CountFields(type))
      Fail(column + "needs " + std::to_string(CountFields(type)) + " field IDs for " + type.ToString() + " and has " +
           std::to_string(field_ids.size()));
    for (const auto id : field_ids) {
      if (id < 0) Fail(column + "has a negative field ID");
      if (!ids.insert(id).second) Fail(column + "has the field ID " + std::to_string(id) + ", which is there twice");
    }
    hints_.push_back(HintFor({name, type, nullable}));
    missing_.push_back(missing ? MakeConstant(columns_[missing_.size()], *missing) : nullptr);
  }
}

std::vector<std::shared_ptr<const ConstantColumn>> TableColumns::Values(
    const std::function<bool(size_t)>& has, const std::map<std::string, Value>* values) const {
  std::vector<std::shared_ptr<const ConstantColumn>> constants;
  size_t used = 0;
  for (size_t c = 0; c < columns_.size(); ++c) {
    const auto& column = columns_[c];
    const Value* own = nullptr;
    if (values)
      if (const auto found = values->find(column.name); found != values->end()) own = &found->second;
    used += own != nullptr;
    if (has(c)) {
      if (own) Fail("there is a value for the column '" + column.name + "', and the file has this column");
      continue;
    }
    const auto constant = own ? MakeConstant(column, *own) : missing_[c];
    if (!constant)
      Fail("no column '" + column.name + "' of the table: no field has " +
           (by_id_ ? "the ID " + std::to_string(column.field_ids.front()) : "its name") + ", and there is no value for it");
    constants.resize(columns_.size());
    constants[c] = constant;
  }
  if (values && used < values->size()) {
    for (const auto& [name, _] : *values)
      if (std::ranges::none_of(columns_, [&](const auto& column) { return column.name == name; }))
        Fail("there is a value for '" + name + "', which is no column of the table");
  }
  return constants;
}

Schema TableColumns::schema() const {
  Schema schema;
  for (const auto& column : columns_) schema.fields.push_back({column.name, column.type, column.nullable});
  return schema;
}
}  // namespace quixote::detail::parquet_scan
