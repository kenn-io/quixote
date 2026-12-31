// SPDX-License-Identifier: MIT
#include "common_columns.h"

#include <algorithm>
#include <optional>
#include <unordered_map>
#include <utility>

#include "batch.h"
#include "sql/catalog.h"
#include "temporal.h"

namespace quixote::detail::parquet_scan {
namespace {
// A column in one of the files.
struct Part {
  size_t file;
  std::string_view name;
  const Field* field = nullptr;  // Null if Quixote cannot read it. Then `unread` says why.
  const UnreadColumn* unread = nullptr;
  bool only_nulls = false;
};
struct Column {
  std::string_view name;
  std::vector<Part> parts;  // In the order of the files. Not each has one.
};

std::vector<Part> PartsOf(const FileMetadata& file, size_t number) {
  std::vector<Part> parts;
  const auto places = PlacesOfOthers(file.unread.get(), file.schema.fields.size());
  size_t next = 0;
  const auto add_unread = [&](size_t before) {
    for (; file.unread && next < file.unread->size() && (*file.unread)[next].place < before; ++next) {
      const auto& column = (*file.unread)[next];
      parts.push_back({.file = number, .name = column.name, .unread = &column});
    }
  };
  for (size_t c = 0; c < places.size(); ++c) {
    add_unread(places[c]);
    const auto& field = file.schema.fields[c];
    parts.push_back({.file = number, .name = field.name, .field = &field, .only_nulls = file.encodings[c].only_nulls});
  }
  add_unread(SIZE_MAX);
  return parts;
}

// The columns of all files, in the order in which they appear.
std::vector<Column> MatchByName(std::span<const FileMetadata> files) {
  std::vector<Column> columns;
  std::unordered_map<std::string_view, size_t> exact;
  std::unordered_map<std::string, size_t> folded;  // The first one with these letters.
  for (size_t f = 0; f < files.size(); ++f) {
    auto parts = PartsOf(files[f], f);
    const auto taken = [&](size_t c) { return !columns[c].parts.empty() && columns[c].parts.back().file == f; };
    // First those with the very name, which another one must not take.
    std::vector<const Part*> others;
    for (const auto& part : parts) {
      if (const auto at = exact.find(part.name); at != exact.end()) columns[at->second].parts.push_back(part);
      else others.push_back(&part);
    }
    for (const auto* part : others) {
      const auto [at, fresh] = folded.try_emplace(FoldAscii(part->name), columns.size());
      if (!fresh && !taken(at->second)) {
        columns[at->second].parts.push_back(*part);
        continue;
      }
      exact.emplace(part->name, columns.size());
      columns.push_back({part->name, {*part}});
    }
  }
  return columns;
}

TimeUnit FinerUnit(TimeUnit a, TimeUnit b) { return TicksPerSecond(a) >= TicksPerSecond(b) ? a : b; }

// The type for the numbers and times of both, as UNION ALL has it. Nothing if a value could change on the way there, but for a
// BIGINT in a DOUBLE and for a time in a finer unit. The reader checks each of those. Nothing either if the reader cannot do it.
std::optional<Type> CommonType(const Type& a, const Type& b) {
  if (auto type = TypeForBoth(a, b)) return type;
  if (a.integer_bits() && b.integer_bits()) {
    if (a.is_unsigned_integer() == b.is_unsigned_integer()) return a.integer_bits() > b.integer_bits() ? a : b;
    const auto& with_sign = a.is_unsigned_integer() ? b : a;
    const auto bits = (a.is_unsigned_integer() ? a : b).integer_bits();
    for (const auto& type : {Type(Type::Int16), Type(Type::Int32), Type(Type::Int64)})
      if (type.integer_bits() >= with_sign.integer_bits() && type.integer_bits() > bits) return type;
    return {};
  }
  const auto number = [](const Type& type) { return type.integer_bits() || type.is_floating(); };
  if (number(a) && number(b)) return Type::Float64;
  if (a.id() == TypeId::Decimal128 && b.id() == TypeId::Decimal128 && a.scale() == b.scale()) return a.precision() > b.precision() ? a : b;
  if (a.id() == TypeId::Timestamp && b.id() == TypeId::Timestamp)
    return Type::Timestamp(FinerUnit(a.unit(), b.unit()), a.timezone().empty() ? b.timezone() : a.timezone());
  if (a.is_time() && b.is_time()) return Type::Time(FinerUnit(a.unit(), b.unit()));
  if (a == Type::Date32 && b.id() == TypeId::Timestamp) return b;
  if (b == Type::Date32 && a.id() == TypeId::Timestamp) return a;
  return {};
}

std::string Quoted(std::string_view name) { return "'" + std::string(name) + "'"; }
}  // namespace

CommonColumns CompareFiles(std::span<const FileMetadata> files, std::span<const std::string_view> names, bool union_by_name) {
  CommonColumns common;
  const auto columns = MatchByName(files);
  const std::string option = ". The option union_by_name reads it as ";
  const auto type_in = [&](const Part& part) { return part.field->type.ToString() + (part.only_nulls ? " without any value" : "") + " in " + Quoted(names[part.file]); };
  for (size_t place = 0; place < columns.size(); ++place) {
    const auto& [name, parts] = columns[place];
    const auto leave_out = [&](std::string type, const std::string& why, ErrorCode code) {
      const auto* field = parts.front().field;
      const bool is_struct = field ? field->type.id() == TypeId::kStruct : parts.front().unread->is_struct;
      common.left_out.push_back({place, std::string(name), std::move(type), why, is_struct, code});
    };
    if (const auto bad = std::ranges::find_if(parts, [](const Part& part) { return !part.field; }); bad != parts.end()) {
      leave_out(bad->unread->type, bad->unread->why + " (Parquet file " + Quoted(names[bad->file]) + ")", bad->unread->code);
      continue;
    }
    const auto start = "cannot read the column " + Quoted(name) + " of these Parquet files together: ";
    // What all files up to one have, and the first one with this type.
    const Part* first = nullptr;
    std::optional<Type> type;
    bool nullable = parts.size() < files.size(), fits = true;
    for (const auto& part : parts) {
      nullable |= part.field->nullable;
      if (union_by_name && part.only_nulls) continue;
      if (!first) {
        first = &part, type = part.field->type;
        continue;
      }
      const auto both = union_by_name ? CommonType(*type, part.field->type) : TypeForBoth(*type, part.field->type);
      if (both) {
        if (*both != *type && *both == part.field->type) first = &part;
        type = both;
        continue;
      }
      // What the option would do.
      std::optional<Type> all;
      for (const auto& other : parts) {
        if (other.only_nulls) continue;
        all = all ? CommonType(*all, other.field->type) : other.field->type;
        if (!all) break;
      }
      leave_out(first->field->type.ToString() + " or " + part.field->type.ToString(),
                start + "it is " + type_in(*first) + " and " + type_in(part) +
                    (all && !union_by_name ? option + all->ToString() : ". Read these files apart and cast the column in one of them"),
                ErrorCode::Invalid);
      fits = false;
      break;
    }
    if (!fits) continue;
    if (!type) type = parts.front().field->type;  // Without a value in any file.
    if (parts.size() < files.size()) {
      size_t without = 0;
      while (without < parts.size() && parts[without].file == without) ++without;
      const auto one_file = Quoted(names[parts.front().file]) + " has it and " + Quoted(names[without]) + " does not";
      if (!union_by_name) {
        leave_out(type->ToString(), start + one_file + option + "NULL there", ErrorCode::Invalid);
        continue;
      }
      if (type->is_nested()) {
        leave_out(type->ToString(), start + one_file + ", and a NULL for a list, struct or map is not supported there yet", ErrorCode::NotImplemented);
        continue;
      }
    }
    common.columns.push_back({.name = std::string(name), .type = *type, .nullable = nullable});
    if (nullable && !type->is_nested()) common.columns.back().missing = Value::Null(*type);
  }
  return common;
}
}  // namespace quixote::detail::parquet_scan
