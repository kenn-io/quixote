// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "quixote/query.h"

namespace quixote {
struct LanceScanOptions {
  // An earlier version of the table. The latest one if not set.
  std::optional<uint64_t> version;
};
// Reads one version of a local Lance table, which is a directory. Its metadata is read now, and its data when the query
// executes. Later changes to the table do not appear in queries derived from this one. But they fail if the files of the
// version are removed.
// Column names define output order. Omit columns to select all fields. Vectors read as lists.
// Needs the shared library libquixote_lance. It is looked for beside Quixote, or where the environment variable
// QUIXOTE_LANCE_LIBRARY says.
QUIXOTE_EXPORT Query ScanLance(const Session& session, const std::string& path,
    std::optional<std::vector<std::string>> columns = std::nullopt, LanceScanOptions options = {});
// Enables read_lance(...) on this session.
QUIXOTE_EXPORT void EnableLanceSql(Session& session);
// Registers a Lance table as a catalog table. Each statement reads the latest version at that time.
QUIXOTE_EXPORT void RegisterLance(Session& session, std::string name, const std::string& path);
}  // namespace quixote
