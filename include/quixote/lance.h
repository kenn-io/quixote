// SPDX-License-Identifier: MIT
#pragma once
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "quixote/query.h"

// EXPERIMENTAL: everything in this file can still change.
namespace quixote {
struct LanceScanOptions {
  // The version of the table to read. If not set, the latest one at the time of the call, not of the query.
  std::optional<uint64_t> version;
};
// Reads one version of a local Lance table, which is a directory. Its metadata is read now, and its data when the query
// executes. Queries derived from this one keep that version, so the table can change meanwhile. They fail if the files of
// the version are removed.
// Column names define output order. Omit columns to select all fields. Vectors read as lists.
// Needs the shared library libquixote_lance. It is looked for beside Quixote, or where the environment variable
// QUIXOTE_LANCE_LIBRARY says.
QUIXOTE_EXPORT Query ScanLance(const Session& session, const std::string& path,
    std::optional<std::vector<std::string>> columns = std::nullopt, LanceScanOptions options = {});
// Enables read_lance(...) on this session.
QUIXOTE_EXPORT void EnableLanceSql(Session& session);
// Registers a Lance table as a catalog table. Each statement reads the latest version at that time. For one version, give
// a ScanLance of it to Session::RegisterQuery.
QUIXOTE_EXPORT void RegisterLance(Session& session, std::string name, const std::string& path);
}  // namespace quixote
