// SPDX-License-Identifier: MIT
#pragma once
// Private ownership and error handling for Vortex's C FFI. Quixote code above
// src/vortex never sees vx_* handles or vx_error.
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include "quixote/c_abi.h"
#include "quixote/error.h"

#define USE_OWN_ARROW
typedef struct ArrowSchema FFI_ArrowSchema;
typedef struct ArrowArray FFI_ArrowArray;
typedef struct ArrowArrayStream FFI_ArrowArrayStream;
#include "vortex.h"

namespace quixote::detail::vortex {
// Move-only owner that frees with the matching vx_*_free exactly once.
template <class T, void (*Free)(const T*)>
class Handle {
 public:
  Handle() = default;
  explicit Handle(const T* value) noexcept : value_(const_cast<T*>(value)) {}
  Handle(Handle&& other) noexcept : value_(std::exchange(other.value_, nullptr)) {}
  Handle& operator=(Handle&& other) noexcept {
    if (this != &other) {
      reset();
      value_ = std::exchange(other.value_, nullptr);
    }
    return *this;
  }
  Handle(const Handle&) = delete;
  Handle& operator=(const Handle&) = delete;
  ~Handle() { reset(); }
  T* get() const noexcept { return value_; }
  // Transfers ownership to an FFI call that consumes the handle.
  T* release() noexcept { return std::exchange(value_, nullptr); }
  void reset() noexcept {
    if (value_) Free(std::exchange(value_, nullptr));
  }
  explicit operator bool() const noexcept { return value_ != nullptr; }

 private:
  T* value_ = nullptr;
};

using SessionHandle = Handle<vx_session, vx_session_free>;
using DataSourceHandle = Handle<vx_data_source, vx_data_source_free>;
using ScanHandle = Handle<vx_scan, vx_scan_free>;
using PartitionHandle = Handle<vx_partition, vx_partition_free>;
using ArrayHandle = Handle<vx_array, vx_array_free>;
using DtypeHandle = Handle<vx_dtype, vx_dtype_free>;
using ExpressionHandle = Handle<vx_expression, vx_expression_free>;

// Collects the vx_error an FFI call may write. Check throws EngineError with the
// operation and the Vortex diagnostic. Vortex 0.93 reports only "other" and
// "panic", so the caller names the category; a panic is always Internal.
class ErrorSlot {
 public:
  ErrorSlot() = default;
  ErrorSlot(const ErrorSlot&) = delete;
  ErrorSlot& operator=(const ErrorSlot&) = delete;
  ~ErrorSlot();
  vx_error** out() noexcept;
  void Check(std::string_view operation, ErrorCode code);
  // The same for reading or writing `path`, as a FileError. Vortex does not pass on the number that the system gave.
  void CheckFile(std::string_view operation, const std::string& path);

 private:
  // The text of the error and whether it is a panic. There has to be one.
  std::pair<std::string, bool> Take(std::string_view operation);
  vx_error* error_ = nullptr;
};

SessionHandle NewSession();

// Vortex has no executor threads of its own and drives queued tasks while
// waiting on FFI calls. Runs a lightweight failing FFI call to pump pending
// tasks (such as aborted sinks or pruned scan cleanups).
void RunVortexTasks(const vx_session* session) noexcept;

// Plans and writers share a Vortex session so repeated scans reuse cached
// footers without rebuilding session state on every call. Sessions cache
// footers by path: when a path seen before now names a different file (device,
// inode, size, modification or change time), or after enough distinct paths,
// later callers get a fresh session and the old one is released once active
// scans drop their handles.
std::shared_ptr<const SessionHandle> SharedSession(std::span<const std::string> paths);

// Vortex reads every path as a glob pattern. Returns the absolute, normalized
// path, and rejects paths containing glob characters.
std::string LiteralPath(const std::string& path);

inline std::string_view View(vx_view value) noexcept { return {value.ptr, value.len}; }
inline vx_view View(std::string_view value) noexcept { return {value.data(), value.size()}; }
}  // namespace quixote::detail::vortex
