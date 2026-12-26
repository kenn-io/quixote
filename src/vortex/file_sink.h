// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstddef>
#include <memory>
#include <string>

#include "quixote/batch.h"
#include "vortex/ffi.h"

namespace quixote::detail::vortex {
// Writes engine batches to one Vortex file at `path`. Errors name `target` if there is one. Close writes the footer;
// Abort (also run by the destructor when neither ran) leaves the file invalid
// and frees the batches that Vortex still has.
class FileSink {
 public:
  FileSink(const SessionHandle& session, const std::string& path, const Schema& schema, const std::string& target = {});
  FileSink(const FileSink&) = delete;
  FileSink& operator=(const FileSink&) = delete;
  ~FileSink();
  void Push(const Batch& batch);
  void Close();
  void Abort() noexcept;

 private:
  const vx_session* session_;
  std::string target_;
  vx_array_sink* sink_ = nullptr;
  std::shared_ptr<std::atomic<size_t>> unreleased_ = std::make_shared<std::atomic<size_t>>(0);  // batches
};
}  // namespace quixote::detail::vortex
