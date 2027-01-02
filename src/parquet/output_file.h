// SPDX-License-Identifier: MIT
#pragma once
#include <exception>
#include "cancel_token.h"
#include "quixote/file.h"
#include "write_file.h"

namespace quixote::detail::parquet_write {
// A file of the application, which outlives the calls of this class.
class HostWriteFile final : public WriteFile {
 public:
  explicit HostWriteFile(OutputFile& file, const CancelToken& outer = {}) : file_(file), cancel_(outer) {}
  void Write(std::span<const std::byte>) override;
  void Finish() override;
  bool CallsApplication() const noexcept override { return true; }
  void RequestCancel() noexcept override;
  // For whoever waits for the write, once it is over: whether Finish() was called, and what it threw.
  bool finish_called() const { return finish_called_; }
  std::exception_ptr finish_error() const { return finish_error_; }
 private:
  OutputFile& file_;
  CancelSource cancel_;
  bool finish_called_ = false;
  std::exception_ptr finish_error_;
};
}  // namespace quixote::detail::parquet_write
