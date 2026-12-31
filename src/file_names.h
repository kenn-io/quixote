// SPDX-License-Identifier: MIT
#pragma once
#include <algorithm>
#include <array>
#include <string>
#include <string_view>
#include <utility>

namespace quixote::detail {
// The kind of file that a name promises if that is not Parquet, such as "a CSV file" for sales.csv and sales.CSV.gz. Empty for all other
// names, also for those that say nothing.
inline std::string_view OtherKindOfFile(std::string_view path) {
  constexpr std::array<std::pair<std::string_view, std::string_view>, 18> kinds{{
      {"arrow", "an Arrow file"}, {"arrows", "an Arrow file"}, {"avro", "an Avro file"}, {"csv", "a CSV file"}, {"feather", "an Arrow file"},
      {"geojson", "a GeoJSON file"}, {"ipc", "an Arrow file"}, {"json", "a JSON file"}, {"jsonl", "a JSON file"}, {"ndjson", "a JSON file"},
      {"orc", "an ORC file"}, {"tab", "a TSV file"}, {"tsv", "a TSV file"}, {"txt", "a text file"}, {"vortex", "a Vortex file"},
      {"xls", "an Excel file"}, {"xlsx", "an Excel file"}, {"xml", "an XML file"}}};
  constexpr std::array<std::string_view, 6> packed{"bz2", "gz", "lz4", "xz", "zip", "zst"};
  auto name = path.substr(path.find_last_of("/\\") + 1);
  while (true) {
    const auto dot = name.rfind('.');
    if (dot == name.npos || dot == 0) return {};
    std::string ending(name.substr(dot + 1));
    for (auto& c : ending) c = c >= 'A' && c <= 'Z' ? static_cast<char>(c + 32) : c;
    if (const auto* const kind = std::ranges::find(kinds, ending, [](const auto& k) { return k.first; }); kind != kinds.end()) return kind->second;
    if (std::ranges::find(packed, ending) == packed.end()) return {};
    name = name.substr(0, dot);
  }
}
}  // namespace quixote::detail
