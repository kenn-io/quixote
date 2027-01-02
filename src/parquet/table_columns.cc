// SPDX-License-Identifier: MIT
#include "table_columns.h"

#include <algorithm>
#include <string_view>
#include <unordered_set>
#include <utility>

#include "made_up_column.h"
#include "quixote/error.h"
#include "stack_guard.h"

namespace quixote::detail::parquet_scan {
namespace {
ArrowFieldHint HintFor(const Field& field) {
  CheckStack();
  ArrowFieldHint hint{field.name, field.type.id()};
  for (const auto* child : FieldsInside(field.type)) hint.children.push_back(HintFor(*child));
  if (field.type.is_duration()) hint.unit = field.type.unit();
  if (field.type.id() == TypeId::kMap) hint.children = {{"entries", {}, false, {}, std::move(hint.children)}};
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

[[noreturn]] void Fail(const std::string& what) { throw EngineError(ErrorCode::Invalid, what); }

std::shared_ptr<const ConstantColumn> MakeConstant(const ParquetColumn& column, const Value& value,
                                                   const std::shared_ptr<MemoryLedger>& ledger) {
  const auto name = "the value of the column '" + column.name + "' for Parquet files without it ";
  if (value.type() != column.type) Fail(name + "is " + value.type().ToString() + " and not " + column.type.ToString());
  if (value.is_null() && !column.nullable) Fail(name + "is NULL, and the column is NOT NULL");
  return std::make_shared<const ConstantColumn>(value, ledger);
}
}  // namespace

std::vector<const Field*> FieldsInside(const Type& type) {
  if (type.id() == TypeId::kMap) return {&type.key_field(), &type.item_field()};
  std::vector<const Field*> fields;
  if (type.is_nested()) for (const auto& field : type.fields()) fields.push_back(&field);
  return fields;
}

TableColumns::TableColumns(ParquetScanOptions options, std::shared_ptr<MemoryLedger> ledger)
    : ledger_(std::move(ledger)), columns_(std::move(options.columns)), stored_(columns_.size()),
      numbers_files_(!options.file_number_column.empty()), by_id_(!columns_.empty() && !columns_.front().field_ids.empty()) {
  for (auto* name : {&options.file_number_column, &options.row_number_column})
    if (!name->empty()) columns_.push_back({.name = std::move(*name), .type = Type::Int64, .nullable = false});
  std::unordered_set<std::string_view> names;
  std::unordered_set<int32_t> ids;
  for (const auto& column_of_table : columns_) {
    const bool number = numbers(hints_.size());
    const auto& [name, type, nullable, field_ids, missing] = column_of_table;
    if (name.empty() || name.find('\0') != std::string::npos) Fail("a ParquetColumn needs a name, without a zero byte");
    const auto column = "the ParquetColumn '" + name + "' ";
    if (!names.insert(name).second) Fail(column + "is there twice");
    if (field_ids.empty() == by_id_ && !number) Fail("either all columns of a Parquet scan have field IDs or none");
    // Whoever reads the result would rely on it.
    if (PromisesSortedKeys(type)) Fail(column + "has a map with sorted keys, and a scan does not know whether they are");
    if (by_id_ && !number && field_ids.size() != CountIds(type))
      Fail(column + "needs " + std::to_string(CountIds(type)) + " field IDs for " + type.ToString() + " and has " +
           std::to_string(field_ids.size()));
    for (const auto id : field_ids) {
      if (id < 0) Fail(column + "has a negative field ID");
      if (!ids.insert(id).second) Fail(column + "has the field ID " + std::to_string(id) + ", which is there twice");
    }
    hints_.push_back(HintFor({name, type, nullable}));
    missing_.push_back(missing ? MakeConstant(column_of_table, *missing, ledger_) : nullptr);
  }
}

TableColumns TableColumns::OfFiles(std::vector<ParquetColumn> columns, std::shared_ptr<MemoryLedger> ledger) {
  TableColumns table;
  table.ledger_ = std::move(ledger);
  table.columns_ = std::move(columns);
  table.stored_ = table.columns_.size();
  table.of_files_ = true;
  for (const auto& column : table.columns_)
    table.missing_.push_back(column.missing ? MakeConstant(column, *column.missing, table.ledger_) : nullptr);
  return table;
}

std::vector<std::shared_ptr<const MadeUpColumn>> TableColumns::MadeUp(
    const std::function<bool(size_t)>& has, const std::map<std::string, Value>& values, std::span<const int64_t> rows,
    size_t file) const {
  std::vector<std::shared_ptr<const MadeUpColumn>> made_up;
  const auto give = [&](size_t c, std::shared_ptr<const MadeUpColumn> column) {
    made_up.resize(columns_.size());
    made_up[c] = std::move(column);
  };
  for (const auto& [name, value] : values) {
    const auto column = std::ranges::find(columns_, name, &ParquetColumn::name);
    if (column == columns_.end() || numbers(column - columns_.begin())) Fail("there is a value for '" + name + "', which is no column of the table");
    auto constant = MakeConstant(*column, value, ledger_);  // Also to check a value that is not needed.
    if (const auto c = static_cast<size_t>(column - columns_.begin()); !has(c)) give(c, std::move(constant));
  }
  if (numbers_files_) give(stored_, std::make_shared<const ConstantColumn>(Value::Int64(static_cast<int64_t>(file)), ledger_));
  for (size_t c = stored_ + numbers_files_; c < columns_.size(); ++c) give(c, std::make_shared<const RowNumberColumn>(rows, ledger_));
  for (size_t c = 0; c < stored_; ++c) {
    if (has(c) || (!made_up.empty() && made_up[c])) continue;
    if (!missing_[c])
      Fail("no column '" + columns_[c].name + "' of the table: no field has " +
           (by_id_ ? "the ID " + std::to_string(columns_[c].field_ids.front()) : "its name") + ", and there is no value for it");
    give(c, missing_[c]);
  }
  return made_up;
}

Schema TableColumns::schema() const {
  Schema schema;
  for (const auto& column : columns_) schema.fields.push_back({column.name, column.type, column.nullable});
  return schema;
}
}  // namespace quixote::detail::parquet_scan
