// SPDX-License-Identifier: MIT
// POSIX publication with the same rules as the Parquet writer: rename replaces
// an existing file, while link fails if another writer created the target.
#include "vortex/publish.h"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

#include "quixote/error.h"

namespace quixote::detail::vortex {
namespace {
constexpr const char* kStagedFileName = "data.vortex";

[[noreturn]] void Fail(const std::string& what, const std::string& path) {
  throw EngineError(ErrorCode::IO, what + " '" + path + "': " + std::strerror(errno));
}
std::string MakeStageDir(const std::string& target, bool overwrite) {
  if (target.empty() || target.find('\0') != std::string::npos)
    throw EngineError(ErrorCode::Invalid, "invalid Vortex output path");
  struct stat info;
  if (!overwrite && ::stat(target.c_str(), &info) == 0)
    throw EngineError(ErrorCode::IO, "Vortex output already exists: '" + target + "'");
  std::string dir = target + ".quixote-XXXXXX";
  if (!::mkdtemp(dir.data())) Fail("create Vortex staging directory for", target);
  return dir;
}
}  // namespace

TemporaryPath::TemporaryPath(const std::string& target, bool overwrite)
    : TemporaryPath(target, overwrite, MakeStageDir(target, overwrite)) {}

TemporaryPath TemporaryPath::OpenStaged(const std::string& target, bool overwrite, std::string stage_dir) {
  if (target.empty() || target.find('\0') != std::string::npos)
    throw EngineError(ErrorCode::Invalid, "invalid Vortex output path");
  struct stat info;
  if (!overwrite && ::stat(target.c_str(), &info) == 0)
    throw EngineError(ErrorCode::IO, "Vortex output already exists: '" + target + "'");
  return TemporaryPath(target, overwrite, std::move(stage_dir));
}

TemporaryPath::TemporaryPath(const std::string& target, bool overwrite, std::string stage_dir)
    : target_(target), stage_dir_(std::move(stage_dir)), overwrite_(overwrite) {
  // Stage inside an owner-only (0700) sibling directory and hold open fds to
  // both the directory and the 0600 file so another OS user cannot substitute
  // the path between creation, Vortex's open, and atomic publication.
  bool owned_dir = false;
  bool created_file = false;
  auto cleanup_ctor = [&]() noexcept {
    if (file_fd_ >= 0) ::close(std::exchange(file_fd_, -1));
    if (dir_fd_ >= 0) {
      if (created_file) ::unlinkat(dir_fd_, kStagedFileName, 0);
      ::close(std::exchange(dir_fd_, -1));
    }
    if (owned_dir && !stage_dir_.empty()) ::rmdir(stage_dir_.c_str());
    stage_dir_.clear();
  };
  dir_fd_ = ::open(stage_dir_.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW);
  if (dir_fd_ < 0) {
    const int err = errno;
    cleanup_ctor();
    errno = err;
    Fail("open Vortex staging directory for", target_);
  }
  const uid_t euid = ::geteuid();
  struct stat dir_st{};
  if (::fstat(dir_fd_, &dir_st) != 0) {
    const int err = errno;
    cleanup_ctor();
    errno = err;
    Fail("inspect Vortex staging directory for", target_);
  }
  if (!S_ISDIR(dir_st.st_mode) || dir_st.st_uid != euid || (dir_st.st_mode & 0777) != 0700) {
    cleanup_ctor();
    throw EngineError(ErrorCode::IO, "Vortex staging directory permissions changed for '" + target_ + "'");
  }
  owned_dir = true;
  file_fd_ = ::openat(dir_fd_, kStagedFileName, O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
  if (file_fd_ < 0) {
    const int err = errno;
    cleanup_ctor();
    errno = err;
    Fail("create Vortex temporary file for", target_);
  }
  created_file = true;
  struct stat file_st{};
  if (::fstat(file_fd_, &file_st) != 0) {
    const int err = errno;
    cleanup_ctor();
    errno = err;
    Fail("inspect Vortex temporary file for", target_);
  }
  if (!S_ISREG(file_st.st_mode) || file_st.st_uid != euid || (file_st.st_mode & 0777) != 0600) {
    cleanup_ctor();
    throw EngineError(ErrorCode::IO, "Vortex temporary file permissions changed for '" + target_ + "'");
  }
  stage_dev_ = file_st.st_dev;
  stage_ino_ = file_st.st_ino;
#if defined(__APPLE__)
  write_path_ = "/dev/fd/" + std::to_string(file_fd_);
#else
  write_path_ = "/proc/self/fd/" + std::to_string(file_fd_);
#endif
}

TemporaryPath::~TemporaryPath() {
  if (file_fd_ >= 0) ::close(file_fd_);
  if (dir_fd_ >= 0) {
    struct stat file_st{};
    if (::fstatat(dir_fd_, kStagedFileName, &file_st, AT_SYMLINK_NOFOLLOW) == 0 &&
        file_st.st_dev == stage_dev_ && file_st.st_ino == stage_ino_) {
      ::unlinkat(dir_fd_, kStagedFileName, 0);
    }
    ::close(dir_fd_);
  }
  if (!stage_dir_.empty()) ::rmdir(stage_dir_.c_str());
}

void TemporaryPath::Publish() {
  if (dir_fd_ < 0) throw EngineError(ErrorCode::Internal, "Vortex output is already published");
  if (file_fd_ >= 0) ::close(std::exchange(file_fd_, -1));
  const uid_t euid = ::geteuid();
  struct stat dir_st{};
  if (::fstat(dir_fd_, &dir_st) != 0) Fail("inspect Vortex staging directory for", target_);
  if (!S_ISDIR(dir_st.st_mode) || dir_st.st_uid != euid || (dir_st.st_mode & 0777) != 0700)
    throw EngineError(ErrorCode::IO, "Vortex staging directory permissions changed for '" + target_ + "'");
  struct stat file_st{};
  if (::fstatat(dir_fd_, kStagedFileName, &file_st, AT_SYMLINK_NOFOLLOW) != 0)
    Fail("inspect Vortex temporary file for", target_);
  if (!S_ISREG(file_st.st_mode) || file_st.st_uid != euid || (file_st.st_mode & 0777) != 0600 ||
      file_st.st_dev != stage_dev_ || file_st.st_ino != stage_ino_) {
    throw EngineError(ErrorCode::IO, "Vortex temporary file changed before publication for '" + target_ + "'");
  }
  if (overwrite_) {
    if (::renameat(dir_fd_, kStagedFileName, AT_FDCWD, target_.c_str())) Fail("publish Vortex file", target_);
  } else {
    if (::linkat(dir_fd_, kStagedFileName, AT_FDCWD, target_.c_str(), 0)) Fail("publish Vortex file", target_);
    if (::unlinkat(dir_fd_, kStagedFileName, 0)) Fail("remove Vortex temporary file for", target_);
  }
  ::close(std::exchange(dir_fd_, -1));
  ::rmdir(stage_dir_.c_str());
  stage_dir_.clear();
  write_path_.clear();
}
}  // namespace quixote::detail::vortex
