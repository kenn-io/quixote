// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdio>
#include <exception>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include "cancel_token.h"
#include "quixote/file.h"

namespace quixote::detail::parquet_write {
class ByteBuffer;
// Normal methods run on the I/O executor. Cancellation is nonblocking and may
// run concurrently; destruction removes unpublished data after accepted I/O drains.
class WriteFile {
 public:
  virtual ~WriteFile() = default;
  virtual void Write(std::span<const std::byte>) = 0;
  virtual void WriteMany(std::span<const ByteBuffer>);
  virtual void Finish() = 0;
  virtual void RequestCancel() noexcept = 0;
};
// Data chunks are published in order. Spool their compact indexes so only
// one column's page statistics need to fit in the writer's working grant.
class IndexSpool {
 public:
  void Append(std::span<const std::byte>);
  void CopyTo(WriteFile&);
 private:
  struct Close { void operator()(std::FILE* f) const { std::fclose(f); } };
  std::unique_ptr<std::FILE, Close> file_;
};
// A file of the application, which outlives the calls of this class.
class HostWriteFile final : public WriteFile {
 public:
  explicit HostWriteFile(OutputFile& file) : file_(file) {}
  void Write(std::span<const std::byte>) override;
  void Finish() override;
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
std::shared_ptr<WriteFile> OpenWriteFile(const std::string& path, bool overwrite, std::function<bool()> cancelled = {});
}  // namespace quixote::detail::parquet_write
