// SPDX-License-Identifier: MIT
#include "file_error.h"
#include "profile.h"
#include "write_file.h"
#include "write_metadata.h"
#include "quixote/error.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <utility>
#include <vector>
#if defined(_WIN32)
#include "win32.h"
#else
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/uio.h>
#if defined(__APPLE__)
#include <sys/acl.h>
#elif defined(__linux__)
#include <sys/xattr.h>
#endif
#endif

namespace quixote::detail::parquet_write {
namespace {
[[noreturn]] void IOError(const char* action) {
  const int error = errno;
  throw EngineError(ErrorCode::IO, std::string(action) + ": " + std::strerror(error));
}
// Both name the file that was asked for, also if the error is about the temporary one beside it.
#if defined(_WIN32)
[[noreturn]] void FileFailed(const std::string& path, DWORD error = GetLastError()) {
  throw FileError({static_cast<int>(error), std::system_category()}, path);
}
#else
[[noreturn]] void FileFailed(const std::string& path, int error = errno) {
  throw FileError({error, std::generic_category()}, path);
}
#endif
[[noreturn]] void NoProgress(const std::string& path) {
  throw FileError(std::errc::io_error, "Parquet write made no progress", path);
}

#if defined(_WIN32)

class LocalWriteFile final : public WriteFile {
 public:
  LocalWriteFile(std::string path, bool overwrite, std::function<bool()> cancel_check)
      : path_(std::move(path)), overwrite_(overwrite), cancel_check_(std::move(cancel_check)) {
    if (path_.empty() || path_.find('\0') != std::string::npos)
      throw EngineError(ErrorCode::Invalid, "invalid Parquet output path");
  }
  ~LocalWriteFile() override {
    if (file_ != INVALID_HANDLE_VALUE) CloseHandle(file_);
    if (!temporary_.empty()) DeleteFileW(temporary_.c_str());
  }
  void Write(std::span<const std::byte> bytes) override {
    ProfileScope io(ProfileScope::Current(), "ParquetWrite.IO", ProfilePhase::Write);
    Open();
    while (!bytes.empty()) {
      CheckCancelled();
      DWORD written = 0;
      if (!::WriteFile(file_, bytes.data(), win32::Chunk(bytes.size()), &written, nullptr))
        FileFailed(path_);
      if (!written) NoProgress(path_);
      io.bytes += written;
      bytes = bytes.subspan(written);
    }
    CheckCancelled();
  }
  void Finish() override {
    Open();
    finished_ = true;
    CheckCancelled();
    const auto target = win32::Widen(path_);
    const DWORD renamed = Rename(target);
    const auto file = std::exchange(file_, INVALID_HANDLE_VALUE);
    if (!CloseHandle(file)) FileFailed(path_);
    if (renamed == ERROR_SUCCESS) {
      temporary_.clear();
      return;
    }
    if (renamed != ERROR_INVALID_PARAMETER && renamed != ERROR_NOT_SUPPORTED && renamed != ERROR_INVALID_FUNCTION)
      FileFailed(path_, renamed);
    // Volumes without POSIX renames. Without MOVEFILE_REPLACE_EXISTING the move fails if
    // the path exists, as link() does.
    if (!MoveFileExW(temporary_.c_str(), target.c_str(), overwrite_ ? MOVEFILE_REPLACE_EXISTING : 0))
      FileFailed(path_);
    temporary_.clear();
  }
  void RequestCancel() noexcept override { cancelled_ = true; }
 private:
  void CheckCancelled() {
    if (cancelled_ || (cancel_check_ && cancel_check_()))
      throw EngineError(ErrorCode::Cancelled, "Parquet write cancelled");
  }
  // Renames the open temporary file with POSIX semantics: a reader that still has the
  // replaced file open does not block publication, as with rename() elsewhere.
  DWORD Rename(const std::wstring& target) {
    const auto name_bytes = target.size() * sizeof(wchar_t);
    std::vector<std::byte> buffer(sizeof(FILE_RENAME_INFO) + name_bytes);
    auto* info = reinterpret_cast<FILE_RENAME_INFO*>(buffer.data());
    info->Flags = FILE_RENAME_FLAG_POSIX_SEMANTICS | (overwrite_ ? FILE_RENAME_FLAG_REPLACE_IF_EXISTS : 0);
    info->RootDirectory = nullptr;
    info->FileNameLength = static_cast<DWORD>(name_bytes);
    std::memcpy(info->FileName, target.data(), name_bytes);
    return SetFileInformationByHandle(file_, FileRenameInfoEx, info, static_cast<DWORD>(buffer.size()))
        ? ERROR_SUCCESS : GetLastError();
  }
  void Open() {
    CheckCancelled();
    if (finished_) throw EngineError(ErrorCode::Internal, "Parquet output is already finished");
    if (file_ != INVALID_HANDLE_VALUE) return;
    static std::atomic<uint64_t> counter{};
    const auto base = win32::Widen(path_) + L".quixote-" + std::to_wstring(GetCurrentProcessId()) + L"-";
    for (;;) {
      auto name = base + std::to_wstring(counter.fetch_add(1, std::memory_order_relaxed));
      file_ = CreateFileW(name.c_str(), GENERIC_WRITE | DELETE, FILE_SHARE_READ, nullptr, CREATE_NEW,
                          FILE_ATTRIBUTE_NORMAL, nullptr);
      if (file_ != INVALID_HANDLE_VALUE) {
        temporary_ = std::move(name);
        return;
      }
      if (GetLastError() != ERROR_FILE_EXISTS) FileFailed(path_);
    }
  }
  std::string path_;
  std::wstring temporary_;
  bool overwrite_, finished_ = false;
  HANDLE file_ = INVALID_HANDLE_VALUE;
  std::atomic<bool> cancelled_{false};
  std::function<bool()> cancel_check_;
};
#else
template <class Call>
int Retry(Call call) {
  int result;
  do result = call();
  while (result < 0 && errno == EINTR);
  return result;
}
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
bool RenameToNew(const std::string& from, const std::string& to) {
#if defined(__APPLE__)
  return ::renamex_np(from.c_str(), to.c_str(), RENAME_EXCL) == 0;
#else
  return ::renameat2(AT_FDCWD, from.c_str(), AT_FDCWD, to.c_str(), RENAME_NOREPLACE) == 0;
#endif
}

class LocalWriteFile final : public WriteFile {
 public:
  LocalWriteFile(std::string path, bool overwrite, std::function<bool()> cancel_check)
      : path_(std::move(path)), overwrite_(overwrite), cancel_check_(std::move(cancel_check)) {
    if (path_.empty() || path_.find('\0') != std::string::npos)
      throw EngineError(ErrorCode::Invalid, "invalid Parquet output path");
  }
  ~LocalWriteFile() override {
    if (fd_ >= 0) ::close(fd_);
    if (!temporary_.empty()) ::unlink(temporary_.c_str());
  }
  void Write(std::span<const std::byte> bytes) override {
    ProfileScope io(ProfileScope::Current(), "ParquetWrite.IO", ProfilePhase::Write);
    Open();
    while (!bytes.empty()) {
      CheckCancelled();
      const auto written = ::write(fd_, bytes.data(), bytes.size());
      if (written < 0) { if (errno == EINTR) continue; FileFailed(path_); }
      if (!written) NoProgress(path_);
      io.bytes += written;
      bytes = bytes.subspan(written);
    }
    CheckCancelled();
  }
  void WriteMany(std::span<const ByteBuffer> parts) override {
    if (parts.size() == 1) return Write(parts.front().view());
    ProfileScope io(ProfileScope::Current(), "ParquetWrite.IO", ProfilePhase::Write);
    Open();
    // POSIX guarantees space for at least 16 entries. A short write can
    // finish in the middle of any page, including its header.
    std::array<iovec, 16> vectors;
    while (!parts.empty()) {
      const auto n = std::min(parts.size(), vectors.size());
      for (size_t i = 0; i < n; ++i) {
        const auto bytes = parts[i].view();
        vectors[i] = {const_cast<std::byte*>(bytes.data()), bytes.size()};
      }
      size_t first = 0;
      while (first < n) {
        CheckCancelled();
        const auto written = ::writev(fd_, vectors.data() + first, static_cast<int>(n - first));
        if (written < 0) { if (errno == EINTR) continue; FileFailed(path_); }
        if (!written) NoProgress(path_);
        io.bytes += written;
        auto consumed = static_cast<size_t>(written);
        while (first < n && consumed >= vectors[first].iov_len) consumed -= vectors[first++].iov_len;
        if (consumed) {
          auto& part = vectors[first];
          part.iov_base = static_cast<std::byte*>(part.iov_base) + consumed;
          part.iov_len -= consumed;
        }
      }
      parts = parts.subspan(n);
    }
    CheckCancelled();
  }
  void Finish() override {
    Open();
    finished_ = true;
    const auto fd = fd_; fd_ = -1;
    if (::close(fd)) FileFailed(path_);
    CheckCancelled();
    if (overwrite_) {
      if (::rename(temporary_.c_str(), path_.c_str())) FileFailed(path_);
    } else if (::link(temporary_.c_str(), path_.c_str()) == 0) {
      if (::unlink(temporary_.c_str())) FileFailed(temporary_);
    } else {
      // Not every file system has hard links.
      if (!IsUnsupported(errno)) FileFailed(path_);
      if (!RenameToNew(temporary_, path_)) {
        if (!IsUnsupported(errno)) FileFailed(path_);
        throw FileError(std::errc::operation_not_supported,
                        "this file system cannot name a file without the risk of replacing another one; only a write with overwrite=True works here", path_);
      }
    }
    temporary_.clear();
  }
  void RequestCancel() noexcept override { cancelled_ = true; }
 private:
  void CheckCancelled() {
    if (cancelled_ || (cancel_check_ && cancel_check_()))
      throw EngineError(ErrorCode::Cancelled, "Parquet write cancelled");
  }
  void Open() {
    CheckCancelled();
    if (finished_) throw EngineError(ErrorCode::Internal, "Parquet output is already finished");
    if (fd_ >= 0) return;
    // Only its owner could read a file of mkstemp(). A new file gets the usual permissions of the user, and one that replaces
    // another keeps those of the old one.
    struct stat old;
    bool replaces = overwrite_ && Retry([&] { return ::stat(path_.c_str(), &old); }) == 0;
    // A link that leads nowhere is replaced as well. So is one into a folder that this user may not enter. Nobody knows who may
    // read the file there, so only its owner may read the new one.
    if (overwrite_ && !replaces && errno != ENOENT && errno != ELOOP) {
      const int error = errno;
      if (Retry([&] { return ::lstat(path_.c_str(), &old); }) || !S_ISLNK(old.st_mode)) FileFailed(path_, error);
      old.st_mode = S_IFLNK | 0600;
      replaces = true;
    }
    static std::atomic<uint64_t> counter{};
    int error = 0;
    do {
      auto number = (counter.fetch_add(1, std::memory_order_relaxed) << 32 ^ static_cast<uint64_t>(::getpid())) * 0x9e3779b97f4a7c15 >> 16;
      auto name = path_ + ".quixote-";
      for (int i = 0; i < 6; ++i, number /= 36) name += "0123456789abcdefghijklmnopqrstuvwxyz"[number % 36];
      fd_ = ::open(name.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, replaces ? 0600 : 0666);
      error = errno;
      // Only now is it ours, and may be deleted.
      if (fd_ >= 0) temporary_ = std::move(name);
    } while (fd_ < 0 && error == EEXIST);
    if (fd_ < 0) FileFailed(path_, error);
    if (replaces) KeepPermissions(old);
  }
  // Nobody may read the new file who could not read the old one. So only its owner may, unless the permissions of the old one say
  // everything, and are those of the same file even if another writer replaces it meanwhile.
  void KeepPermissions(struct stat old) {
    bool plain = false;
    if (S_ISREG(old.st_mode)) {  // It could have an effect to open a pipe or a device.
      const int file = Retry([&] { return ::open(path_.c_str(), O_RDONLY | O_NONBLOCK | O_CLOEXEC); });
      if (file >= 0) {
        plain = !Retry([&] { return ::fstat(file, &old); }) && S_ISREG(old.st_mode) && !HasAcl(file) && !HasAcl(fd_);
        ::close(file);
      }
    }
    auto mode = old.st_mode & (plain ? 0777 : 0700);
    struct stat now;
    if (Retry([&] { return ::fstat(fd_, &now); })) FileFailed(path_);
    if (now.st_gid != old.st_gid && Retry([&] { return ::fchown(fd_, static_cast<uid_t>(-1), old.st_gid); })) {
      // The members of the old group are among the others now. So these get only what both had.
      const auto both = mode >> 3 & mode & 07;
      mode = (mode & 0700) | both << 3 | both;
    }
    // Where a file system has the same permissions for all files, there is nothing to change.
    if ((now.st_mode & 0777) != mode && Retry([&] { return ::fchmod(fd_, mode); })) FileFailed(path_);
  }
  std::string path_, temporary_;
  bool overwrite_, finished_ = false;
  int fd_ = -1;
  std::atomic<bool> cancelled_{false};
  std::function<bool()> cancel_check_;
};
#endif
}
void WriteFile::WriteMany(std::span<const ByteBuffer> parts) {
  for (const auto& part : parts) Write(part.view());
}
void IndexSpool::Append(std::span<const std::byte> bytes) {
  if (const auto size = memory_.size() + bytes.size(); !file_ && size <= most_) {
    try {
      if (size > memory_.capacity()) memory_.reserve(std::min(most_, std::max<std::size_t>(2 * size, 1024)));
      memory_.insert(memory_.end(), bytes.begin(), bytes.end());
      return;
    } catch (const EngineError& error) {
      if (error.code() != ErrorCode::ResourceLimit) throw;
    }
  }
  if (!memory_.empty()) {
    WriteToFile(memory_);
    std::pmr::vector<std::byte>(memory_.get_allocator()).swap(memory_);
  }
  WriteToFile(bytes);
}

void IndexSpool::WriteToFile(std::span<const std::byte> bytes) {
  if (!file_) {
    file_.reset(std::tmpfile());
    if (!file_) IOError("create Parquet index spool");
    std::setbuf(file_.get(), nullptr);
  }
  if (std::fwrite(bytes.data(), 1, bytes.size(), file_.get()) != bytes.size())
    IOError("write Parquet index spool");
}

void IndexSpool::CopyTo(WriteFile& out) {
  if (!memory_.empty()) out.Write(memory_);
  if (!file_) return;
  if (std::fseek(file_.get(), 0, SEEK_SET)) IOError("rewind Parquet index spool");
  std::array<std::byte, 8192> buffer;
  while (auto n = std::fread(buffer.data(), 1, buffer.size(), file_.get()))
    out.Write(std::span(buffer).first(n));
  if (std::ferror(file_.get())) IOError("read Parquet index spool");
  file_.reset();
}
std::shared_ptr<WriteFile> OpenWriteFile(const std::string& path, bool overwrite, std::function<bool()> cancelled) {
  return std::make_shared<LocalWriteFile>(path, overwrite, std::move(cancelled));
}
}  // namespace quixote::detail::parquet_write
