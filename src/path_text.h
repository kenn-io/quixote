// SPDX-License-Identifier: MIT
#pragma once
#include <filesystem>
#include <string>
#include <string_view>

namespace quixote::detail {
// Paths cross the API as UTF-8 strings. On Windows a std::filesystem::path
// built from a std::string would use the ANSI code page instead; elsewhere
// path bytes pass through unchanged.
inline std::filesystem::path PathFromText(std::string_view text) {
#if defined(_WIN32)
  return std::filesystem::path(std::u8string_view(reinterpret_cast<const char8_t*>(text.data()), text.size()));
#else
  return std::filesystem::path(std::string(text));
#endif
}
inline std::string PathText(const std::filesystem::path& path) {
#if defined(_WIN32)
  const auto text = path.u8string();
  return std::string(reinterpret_cast<const char*>(text.data()), text.size());
#else
  return path.native();
#endif
}
}  // namespace quixote::detail
