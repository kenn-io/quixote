// SPDX-License-Identifier: MIT
// How a finished temporary file gets its name and its permissions, for the writers of Parquet and of Vortex files. Only for POSIX.
#pragma once
#if !defined(_WIN32)
#include <cerrno>
#include <optional>
#include <string>
#include <sys/stat.h>

namespace quixote::detail {
template <class Call>
int Retry(Call call) {
  int result;
  do result = call();
  while (result < 0 && errno == EINTR);
  return result;
}
// What is at `path` and would be replaced, or nothing.
std::optional<struct stat> FileToReplace(const std::string& path);
// The permissions of `file`, which will replace `old` at `path`. Nobody may read it who could not read the old one.
void KeepPermissions(int file, const std::string& path, struct stat old);
// Moves `from`, a name in the open folder `folder` or AT_FDCWD, to `path`. Without `overwrite`, it fails if something is there.
void MoveIntoPlace(int folder, const std::string& from, const std::string& path, bool overwrite);
}  // namespace quixote::detail
#endif
