// SPDX-License-Identifier: MIT
#pragma once
#include <optional>
#include <string>
#include <vector>

#include "quixote/query.h"

namespace quixote {
// Reads local Vortex file metadata now; data reads run when the query executes. As in ScanParquet, a path can also be a
// folder, which stands for its .vortex files, or a glob pattern. Both give their files in sorted order.
// Files must remain unchanged for the lifetime of queries derived from them.
// Column names define output order. Omit columns to select all fields; an empty
// vector preserves rows without reading values. Large string, binary and list
// types read back as their ordinary forms.
QUIXOTE_EXPORT Query ScanVortex(const Session& session, const std::string& path,
    std::optional<std::vector<std::string>> columns = std::nullopt);
// Scan a nonempty list in path order. Selected fields match by name and type.
QUIXOTE_EXPORT Query ScanVortex(const Session& session, const std::vector<std::string>& paths,
    std::optional<std::vector<std::string>> columns = std::nullopt);
// Enables read_vortex(...) and COPY ... TO ... (FORMAT VORTEX) on this session.
QUIXOTE_EXPORT void EnableVortexSql(Session& session);
// Registers a Vortex file or directory of .vortex files as a catalog table.
QUIXOTE_EXPORT void RegisterVortex(Session& session, std::string name, const std::string& path);
QUIXOTE_EXPORT void RegisterVortex(Session& session, std::string name, const std::vector<std::string>& paths);
struct VortexWriteOptions {
  bool overwrite = false;
};
// Writes the query's result to a new local Vortex file. The file appears only
// after a complete write; failure or cancellation leaves no output behind.
QUIXOTE_EXPORT void WriteVortex(const Query&, const std::string& path,
    VortexWriteOptions = {}, ExecutionOptions = {});
QUIXOTE_EXPORT QueryProfile WriteVortexWithProfile(const Query&, const std::string& path,
    VortexWriteOptions = {}, ExecutionOptions = {});
}  // namespace quixote
