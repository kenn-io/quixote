// SPDX-License-Identifier: MIT
#include "lance/library.h"

#include <dlfcn.h>

#include <cstdlib>
#include <filesystem>
#include <mutex>
#include <optional>
#include <vector>

#include "file_error.h"

namespace quixote::detail::lance {
namespace {
#ifdef __APPLE__
constexpr const char* kFile = "libquixote_lance.dylib";
#else
constexpr const char* kFile = "libquixote_lance.so";
#endif

// Where the library can be. An explicit path is the only one then, so that a typing error does not load another one.
std::vector<std::string> Places() {
  if (const char* path = std::getenv("QUIXOTE_LANCE_LIBRARY"); path && *path) return {path};
  std::vector<std::string> places;
  // Beside the module or the program that has this function in it.
  Dl_info self{};
  if (dladdr(reinterpret_cast<const void*>(&Load), &self) && self.dli_fname) {
    std::error_code error;
    const auto file = std::filesystem::canonical(self.dli_fname, error);
    if (!error) places.push_back((file.parent_path() / kFile).string());
  }
  places.push_back(kFile);  // As the system looks for libraries.
  return places;
}

Library Open() {
  std::string reasons;
  for (const auto& place : Places()) {
    // Never closed: its threads can still end when the last table is gone.
    void* handle = dlopen(place.c_str(), RTLD_NOW | RTLD_LOCAL);
    if (!handle) {
      const char* reason = dlerror();
      reasons += std::string(reasons.empty() ? "" : "; ") + (reason ? reason : place.c_str());
      continue;
    }
    const auto fail = [&](const std::string& why) {
      throw EngineError(ErrorCode::NotImplemented, "'" + place + "' does not fit this version of Quixote: " + why);
    };
    Library library;
    const auto find = [&](auto& function, const char* name) {
      function = reinterpret_cast<std::remove_reference_t<decltype(function)>>(dlsym(handle, name));
      if (!function) fail(std::string("it has no ") + name);
    };
    find(library.abi, "qxl_abi");
    if (const auto abi = library.abi(); abi != QXL_ABI)
      fail("it has interface " + std::to_string(abi) + " instead of " + std::to_string(QXL_ABI));
#define QUIXOTE_LANCE_FIND(name) find(library.name, "qxl_" #name);
    QUIXOTE_LANCE_FUNCTIONS(QUIXOTE_LANCE_FIND)
#undef QUIXOTE_LANCE_FIND
    return library;
  }
  throw EngineError(ErrorCode::NotImplemented, std::string("Lance tables need the library ") + kFile +
      ", which was not found. Put it beside Quixote, or set QUIXOTE_LANCE_LIBRARY to its path (" + reasons + ")");
}
}  // namespace

const Library& Load() {
  static std::mutex mutex;
  static std::optional<Library> library;
  std::lock_guard lock(mutex);
  if (!library) library = Open();
  return *library;
}

ErrorText::~ErrorText() {
  if (text_) Load().free_text(text_);
}

void ErrorText::Check(int code, const std::string& operation, const std::string& path) {
  if (code == QXL_OK) return;
  const std::string text = operation + " '" + path + "': " + (text_ ? text_ : "unknown error");
  switch (code) {
    case QXL_NOT_FOUND: throw FileError(std::errc::no_such_file_or_directory, operation + ": " + (text_ ? text_ : "not found"), path);
    case QXL_UNSUPPORTED: throw EngineError(ErrorCode::NotImplemented, text);
    case QXL_IO: throw EngineError(ErrorCode::IO, text);
    default: throw EngineError(ErrorCode::Internal, text);
  }
}
}  // namespace quixote::detail::lance
