// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <span>

#include "quixote/cancel_token.h"
#include "quixote/export.h"

namespace quixote {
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
