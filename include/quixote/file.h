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
  // What error messages call the file.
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
}  // namespace quixote
