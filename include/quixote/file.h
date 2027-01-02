// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdint>
#include <span>
#include <string>

#include "quixote/cancel_token.h"
#include "quixote/export.h"

namespace quixote {
// EXPERIMENTAL: this can still change.
// One version of a file that the application reads itself, for example an object in a store. Its bytes must never
// change. If the store can replace the file, ask it for the version that you opened, and throw if it has another one.
//
// Quixote calls ReadAt on any thread, several times at once and also for the same bytes. It must not wait for a query
// of the same runtime. The last query that uses the file can destroy it on any thread.
class QUIXOTE_EXPORT RandomAccessFile {
 public:
  virtual ~RandomAccessFile() = default;
  // Quixote asks for the size and the name when it plans a query. Nothing can interrupt these calls, so they must not
  // wait. A file can have up to INT64_MAX bytes.
  virtual uint64_t size() const = 0;
  // What error messages call the file. ParquetScanOptions::hive_partitioning finds the folders in it.
  virtual std::string name() const { return {}; }
  // Fills all of `to` with the bytes from `offset` on, and returns how many it got. Any other number than to.size()
  // fails the query, and so does an exception, which reaches the caller as it is. The range is always inside of the
  // file and not empty. `to` is only valid during the call.
  // Can take as long as it needs. While a query runs, each call has a thread of its own. The end of a file is read when
  // the query is planned, on the thread that plans it or on another one.
  // `cancel` tells when nobody needs the bytes any more, also because a LIMIT has enough rows. Return or throw soon
  // after that. What you return or throw does not count then, but the query waits for it.
  virtual std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) = 0;
};

// EXPERIMENTAL: this can still change.
// A file that the application writes itself, for example an upload. It gets the bytes in order, one call at a
// time, and never calls of two threads at once. Write() and Finish() run on an I/O thread of the runtime. They can
// wait, but not for a query of the same runtime. An exception from them ends the write, and the caller of the write
// gets it as it is, unless the query was cancelled or failed before that.
//
// Every write ends with one call of Finish() or one of Abandon(), also if it failed before the first byte.
class QUIXOTE_EXPORT OutputFile {
 public:
  virtual ~OutputFile() = default;
  // `bytes` are at least one, and valid only during the call. A slow call holds the query back. `cancel` tells
  // when nobody needs the file any more. Return or throw soon after that.
  virtual void Write(std::span<const std::byte> bytes, const CancelToken& cancel) = 0;
  // The file has all of its bytes, and all other work of the query has ended without an error. If this returns, the
  // write has succeeded, even if it was cancelled meanwhile. If it throws, the caller gets this exception, and only
  // the application can know whether there is a file.
  virtual void Finish(const CancelToken& cancel) = 0;
  // The file will never be complete. Runs instead of Finish() and never after it, on any thread, but never while
  // another call is running, and before the caller of the write gets the error.
  virtual void Abandon() noexcept = 0;
};
}  // namespace quixote
