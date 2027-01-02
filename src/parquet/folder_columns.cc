// SPDX-License-Identifier: MIT
#include "folder_columns.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <optional>
#include <unordered_map>
#include <utility>

#include "quixote/error.h"
#include "sql/catalog.h"
#include "utf8_check.h"

namespace quixote::detail::parquet_scan {
namespace {
// Hive and all others write a missing value like this.
constexpr std::string_view kMissing = "__HIVE_DEFAULT_PARTITION__";

[[noreturn]] void Fail(const std::string& what) { throw EngineError(ErrorCode::Invalid, what); }

// %C3%A3 stands for two bytes. If the result is no text, the folder was not written that way.
std::string WithoutPercents(std::string_view written) {
  std::string text;
  for (size_t i = 0; i < written.size(); ++i) {
    uint8_t byte = 0;
    const auto* hex = written.data() + i + 1;
    if (written[i] == '%' && i + 2 < written.size() && std::from_chars(hex, hex + 2, byte, 16).ptr == hex + 2) {
      text += static_cast<char>(byte);
      i += 2;
    } else {
      text += written[i];
    }
  }
  const auto valid = [](std::string_view s) { return ValidUtf8(reinterpret_cast<const uint8_t*>(s.data()), s.size()) && s.find('\0') == s.npos; };
  if (valid(text)) return text;
  if (valid(written)) return std::string(written);
  // Linux takes any bytes as a name.
  text.clear();
  for (const char c : written) text += static_cast<unsigned char>(c) < 0x80 ? c : '?';
  Fail("hive_partitioning: a folder has the name or value '" + text + "', where the signs shown as ? are not valid UTF-8");
}

struct Part {
  std::string name;
  std::optional<std::string> value;
  bool operator==(const Part&) const = default;
};

// Only folders, and not the name of the file.
std::vector<Part> PartsOf(std::string_view path) {
  std::vector<Part> parts;
#if defined(_WIN32)
  constexpr std::string_view separators = "/\\";
#else
  constexpr std::string_view separators = "/";
#endif
  for (size_t begin = 0, end; (end = path.find_first_of(separators, begin)) != std::string_view::npos; begin = end + 1) {
    const auto folder = path.substr(begin, end - begin);
    const auto equals = folder.find('=');
    if (!equals || equals == std::string_view::npos || folder.find('=', equals + 1) != std::string_view::npos) continue;
    const auto value = folder.substr(equals + 1);
    parts.push_back({WithoutPercents(folder.substr(0, equals)), value == kMissing ? std::nullopt : std::optional(WithoutPercents(value))});
  }
  return parts;
}

// A zero in front can mean something, as in the postcode 01234.
std::optional<int64_t> WholeNumber(std::string_view text) {
  const auto digits = text.substr(text.starts_with('-'));
  if (digits.empty() || (digits.front() == '0' && text != "0")) return {};
  int64_t number;
  const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), number);
  if (error != std::errc{} || end != text.data() + text.size()) return {};
  return number;
}

std::optional<int32_t> DayOf(std::string_view text) {
  if (text.size() != 10 || text[4] != '-' || text[7] != '-') return {};
  const auto number = [&](size_t at, size_t count) {
    int value = -1;
    const auto* begin = text.data() + at;
    return std::from_chars(begin, begin + count, value).ptr == begin + count ? value : -1;
  };
  const auto year = number(0, 4), month = number(5, 2), day = number(8, 2);
  if (year < 0 || month < 0 || day < 0) return {};
  const std::chrono::year_month_day date{std::chrono::year(year), std::chrono::month(static_cast<unsigned>(month)), std::chrono::day(static_cast<unsigned>(day))};
  if (!date.ok()) return {};
  return static_cast<int32_t>(std::chrono::sys_days(date).time_since_epoch().count());
}

}  // namespace

FolderColumns ColumnsOfFolders(std::span<const std::string_view> paths, bool union_by_name) {
  FolderColumns columns;
  std::vector<std::vector<Part>> parts;
  std::unordered_map<std::string, size_t> places;
  for (const auto path : paths) {
    for (const auto& part : parts.emplace_back(PartsOf(path))) {
      // A query finds a column by its name in either case.
      const auto folded = FoldAscii(part.name);
      if (std::ranges::count(parts.back(), folded, [](const Part& other) { return FoldAscii(other.name); }) > 1)
        Fail("hive_partitioning: the path '" + std::string(path) + "' has two folders for '" + part.name + "'");
      const auto [at, fresh] = places.try_emplace(folded, columns.fields.size());
      if (fresh) columns.fields.push_back({part.name, Type::Utf8, false});
      else if (const auto& name = columns.fields[at->second].name; name != part.name)
        Fail("hive_partitioning: the path '" + std::string(path) + "' has '" + part.name + "' and not '" + name + "' as others");
    }
  }
  const auto count = columns.fields.size();
  if (!count) return columns;
  for (size_t f = 0; f < parts.size() && !union_by_name; ++f) {
    if (parts[f].size() == count) continue;
    const auto missing = std::ranges::find_if(columns.fields, [&](const Field& field) { return std::ranges::find(parts[f], field.name, &Part::name) == parts[f].end(); });
    const auto has = std::ranges::find_if(parts, [&](const auto& other) { return std::ranges::find(other, missing->name, &Part::name) != other.end(); });
    Fail("hive_partitioning: '" + std::string(paths[has - parts.begin()]) + "' has a folder for '" + missing->name + "' and '" + std::string(paths[f]) +
         "' does not. The option union_by_name reads NULL there");
  }
  for (size_t f = 0; f < parts.size(); ++f)
    for (const auto& field : columns.fields)
      if (parts[f].size() < count && std::ranges::find(parts[f], field.name, &Part::name) == parts[f].end()) columns.without.emplace_back(field.name, f);
  std::vector<std::vector<std::optional<std::string>>> texts(paths.size(), std::vector<std::optional<std::string>>(count));
  for (size_t f = 0; f < parts.size(); ++f)
    for (auto& part : parts[f]) texts[f][places.at(FoldAscii(part.name))] = std::move(part.value);
  columns.values.resize(paths.size());
  for (size_t c = 0; c < count; ++c) {
    const auto all = [&](const auto& has_type) {
      bool any = false;
      for (const auto& file : texts) {
        if (!file[c]) continue;
        if (!has_type(*file[c])) return false;
        any = true;
      }
      return any;
    };
    auto& [name, type, nullable, metadata] = columns.fields[c];
    if (all([](const auto& text) { return WholeNumber(text).has_value(); })) type = Type::Int64;
    else if (all([](const auto& text) { return DayOf(text).has_value(); })) type = Type::Date32;
    for (size_t f = 0; f < paths.size(); ++f) {
      const auto& text = texts[f][c];
      nullable |= !text;
      columns.values[f].push_back(!text                 ? Value::Null(type)
                                  : type == Type::Int64 ? Value::Int64(*WholeNumber(*text))
                                  : type == Type::Date32 ? Value::Temporal(type, *DayOf(*text))
                                                         : Value::Utf8(*text));
    }
  }
  return columns;
}
}  // namespace quixote::detail::parquet_scan
