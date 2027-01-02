// SPDX-License-Identifier: MIT
#include "vortex/ffi.h"

#include <cerrno>
#include <filesystem>
#include <mutex>
#include <optional>
#include <vector>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>

#include "file_error.h"

namespace quixote::detail::vortex {
ErrorSlot::~ErrorSlot() {
  if (error_) vx_error_free(error_);
}

vx_error** ErrorSlot::out() noexcept {
  if (error_) vx_error_free(std::exchange(error_, nullptr));
  return &error_;
}

std::pair<std::string, bool> ErrorSlot::Take(std::string_view operation) {
  vx_error* error = std::exchange(error_, nullptr);
  const bool panic = vx_error_get_code(error) == VX_ERROR_CODE_PANIC;
  std::string message(operation);
  message += panic ? ": Vortex panicked: " : ": ";
  message += View(vx_error_message(error));
  vx_error_free(error);
  return {std::move(message), panic};
}

void ErrorSlot::Check(std::string_view operation, ErrorCode code) {
  if (!error_) return;
  auto [message, panic] = Take(operation);
  throw EngineError(panic ? ErrorCode::Internal : code, std::move(message));
}

void ErrorSlot::CheckFile(std::string_view operation, const std::string& path) {
  if (!error_) return;
  auto [message, panic] = Take(operation);
  if (panic) throw EngineError(ErrorCode::Internal, message + ": '" + path + "'");
  throw FileError(std::errc::io_error, std::move(message), path);
}

namespace {
struct FileIdentity {
  dev_t device;
  ino_t inode;
  off_t size;
  int64_t modified_ns;
  int64_t changed_ns;  // Inode change time: users cannot set it back.
  bool operator==(const FileIdentity&) const = default;
};

std::optional<FileIdentity> Identify(const std::string& path) {
  struct stat info;
  if (::stat(path.c_str(), &info) != 0) return std::nullopt;
#if defined(__APPLE__)
  const auto& modified = info.st_mtimespec;
  const auto& changed = info.st_ctimespec;
#else
  const auto& modified = info.st_mtim;
  const auto& changed = info.st_ctim;
#endif
  return FileIdentity{info.st_dev, info.st_ino, info.st_size,
                      int64_t(modified.tv_sec) * 1000000000 + modified.tv_nsec,
                      int64_t(changed.tv_sec) * 1000000000 + changed.tv_nsec};
}
}  // namespace

std::shared_ptr<const SessionHandle> SharedSession(std::span<const std::string> paths) {
  // Never destroyed: freeing a Vortex session during process exit would run
  // Rust teardown after other static state is gone.
  struct State {
    std::mutex mutex;
    std::shared_ptr<const SessionHandle> current;
    std::unordered_map<std::string, FileIdentity> seen;
  };
  static State* const state = new State;
  auto& [mutex, current, seen] = *state;
  std::vector<std::pair<std::string, FileIdentity>> identities;
  for (const auto& path : paths)
    if (auto identity = Identify(path)) identities.emplace_back(path, *identity);
  std::shared_ptr<const SessionHandle> retired;
  std::shared_ptr<const SessionHandle> result;
  {
    std::lock_guard lock(mutex);
    bool replaced = false;
    std::size_t unseen = 0;
    std::unordered_set<std::string_view> batch_unseen;
    for (const auto& [path, identity] : identities) {
      const auto it = seen.find(path);
      if (it != seen.end()) {
        replaced |= !(it->second == identity);
      } else if (batch_unseen.insert(path).second) {
        ++unseen;
      }
    }
    // Bound the paths remembered here.
    constexpr std::size_t max_paths = 4096;
    if (!current || replaced || (unseen > 0 && seen.size() + unseen > max_paths)) {
      retired = std::move(current);
      current = std::make_shared<const SessionHandle>(NewSession());
      seen.clear();
    }
    for (auto& [path, identity] : identities) seen.insert_or_assign(std::move(path), identity);
    result = current;
  }
  if (retired) {
    RunVortexTasks(retired->get());
    retired.reset();
  }
  return result;
}

std::string LiteralPath(const std::string& path) {
  // Resolve symlinks before ".." as the OS does, then check the whole string
  // Vortex will see, including the working directory a relative path gains.
  std::error_code error;
  const auto resolved = std::filesystem::weakly_canonical(std::filesystem::absolute(path, error), error);
  if (error) throw FileError(error, path);
  auto text = resolved.string();
  if (text.find_first_of("*?[]{}") != std::string::npos)
    throw EngineError(ErrorCode::NotImplemented,
                      "Vortex paths with glob characters (*?[]{}) are not supported: '" + text + "'");
  // Vortex takes a missing file for a pattern without a match, so ask the system first. A named pipe must not wait here.
  const int file = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK);
  if (file < 0) throw FileError({errno, std::generic_category()}, path);
  ::close(file);
  return text;
}

SessionHandle NewSession() {
  SessionHandle session(vx_session_new());
  if (!session) throw EngineError(ErrorCode::ResourceLimit, "failed to create a Vortex session");
  return session;
}

void RunVortexTasks(const vx_session* session) noexcept {
  if (!session) return;
  const DtypeHandle dtype(vx_dtype_new_null());
  ErrorSlot opened, closed;
  if (auto* sink = vx_array_sink_open_file(session, View(std::string_view("")), dtype.get(), opened.out()))
    vx_array_sink_close(sink, closed.out());
}
}  // namespace quixote::detail::vortex
