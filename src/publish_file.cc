// SPDX-License-Identifier: MIT
#include "publish_file.h"
#if !defined(_WIN32)
#include "file_error.h"
#include <cstdio>
#include <fcntl.h>
#include <unistd.h>
#if defined(__APPLE__)
#include <sys/acl.h>
#elif defined(__linux__)
#include <sys/xattr.h>
#endif

namespace quixote::detail {
namespace {
[[noreturn]] void Fail(const std::string& path, int error = errno) { throw FileError({error, std::generic_category()}, path); }
bool IsUnsupported(int error) {
  return error == EPERM || error == ENOTSUP || error == EOPNOTSUPP || error == ENOSYS || error == EINVAL;
}
// Also true if nobody knows. The permissions alone do not say then who may read the file.
bool HasAcl([[maybe_unused]] int file) {
#if defined(__APPLE__)
  const auto acl = ::acl_get_fd_np(file, ACL_TYPE_EXTENDED);
  if (acl) ::acl_free(acl);
  return acl || (errno != ENOENT && errno != ENOTSUP && errno != EOPNOTSUPP);
#elif defined(__linux__)
  return Retry([&] { return static_cast<int>(::fgetxattr(file, "system.posix_acl_access", nullptr, 0)); }) >= 0 ||
         (errno != ENODATA && errno != ENOTSUP);
#else
  return false;
#endif
}
// Fails if there is a file with the new name. Not every file system can do this.
bool RenameToNew([[maybe_unused]] int folder, [[maybe_unused]] const std::string& from, [[maybe_unused]] const std::string& to) {
#if defined(__APPLE__)
  return ::renameatx_np(folder, from.c_str(), AT_FDCWD, to.c_str(), RENAME_EXCL) == 0;
#elif defined(__linux__)
  return ::renameat2(folder, from.c_str(), AT_FDCWD, to.c_str(), RENAME_NOREPLACE) == 0;
#else  // Such as WebAssembly, which has the core of the SDK, too.
  return errno = ENOSYS, false;
#endif
}
}  // namespace

std::optional<struct stat> FileToReplace(const std::string& path) {
  struct stat old;
  if (Retry([&] { return ::stat(path.c_str(), &old); }) == 0) return old;
  // A link that leads nowhere is replaced as well. So is one into a folder that this user may not enter. Nobody knows who may
  // read the file there, so only its owner may read the new one.
  if (errno == ENOENT || errno == ELOOP) return {};
  const int error = errno;
  if (Retry([&] { return ::lstat(path.c_str(), &old); }) || !S_ISLNK(old.st_mode)) Fail(path, error);
  old.st_mode = S_IFLNK | 0600;
  return old;
}

// Only the owner may read the new file, unless the permissions of the old one say everything, and are those of the same file even if
// another writer replaces it meanwhile.
void KeepPermissions(int file, const std::string& path, struct stat old) {
  bool plain = false;
  if (S_ISREG(old.st_mode)) {  // It could have an effect to open a pipe or a device.
    const int replaced = Retry([&] { return ::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC); });
    if (replaced >= 0) {
      plain = !Retry([&] { return ::fstat(replaced, &old); }) && S_ISREG(old.st_mode) && !HasAcl(replaced) && !HasAcl(file);
      ::close(replaced);
    }
  }
  auto mode = old.st_mode & (plain ? 0777 : 0700);
  struct stat now;
  if (Retry([&] { return ::fstat(file, &now); })) Fail(path);
  if (now.st_gid != old.st_gid && Retry([&] { return ::fchown(file, static_cast<uid_t>(-1), old.st_gid); })) {
    // The members of the old group are among the others now. So these get only what both had.
    const auto both = mode >> 3 & mode & 07;
    mode = (mode & 0700) | both << 3 | both;
  }
  // Where a file system has the same permissions for all files, there is nothing to change.
  if ((now.st_mode & 0777) != mode && Retry([&] { return ::fchmod(file, mode); })) Fail(path);
}

void MoveIntoPlace(int folder, const std::string& from, const std::string& path, bool overwrite) {
  if (overwrite) {
    if (::renameat(folder, from.c_str(), AT_FDCWD, path.c_str())) Fail(path);
  } else if (::linkat(folder, from.c_str(), AT_FDCWD, path.c_str(), 0) == 0) {
    if (::unlinkat(folder, from.c_str(), 0)) Fail(from);
  } else {
    // Not every file system has hard links.
    if (!IsUnsupported(errno)) Fail(path);
    if (RenameToNew(folder, from, path)) return;
    if (!IsUnsupported(errno)) Fail(path);
    throw FileError(std::errc::operation_not_supported,
                    "this file system cannot name a file without the risk of replacing another one; only a write with overwrite=True works here", path);
  }
}
}  // namespace quixote::detail
#endif
