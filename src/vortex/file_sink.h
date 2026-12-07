// SPDX-License-Identifier: MIT
#pragma once
#include <string>

#include "quixote/batch.h"
#include "vortex/ffi.h"

namespace quixote::detail::vortex {
// Writes engine batches to one Vortex file at `path`. Close writes the footer;
// Abort (also run by the destructor when neither ran) leaves the file invalid.
class FileSink {
 public:
  FileSink(const SessionHandle& session, const std::string& path, const Schema& schema);
  FileSink(const FileSink&) = delete;
  FileSink& operator=(const FileSink&) = delete;
  ~FileSink();
  void Push(const Batch& batch);
  void Close();
  void Abort() noexcept;

 private:
  const vx_session* session_;
  std::string path_;
  vx_array_sink* sink_ = nullptr;
};
}  // namespace quixote::detail::vortex
