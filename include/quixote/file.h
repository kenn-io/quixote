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
// Any thread can make any of these calls, and several at once, also for the same bytes. None of them may wait for a
// query of the same runtime. The last query that uses the file can destroy it on any thread.
class QUIXOTE_EXPORT RandomAccessFile {
 public:
  virtual ~RandomAccessFile() = default;
  // Must not wait. Quixote asks once, when a query is planned.
  virtual uint64_t size() const = 0;
  // What error messages call the file.
  virtual std::string name() const { return {}; }
  // Fills `to` with the bytes from `offset` on, and returns how many it got. Fewer than asked fail the query, and so
  // does an exception, which reaches the caller as it is. Can take as long as it needs: each call has a thread of its
  // own while a query runs. `to` is only valid during the call.
  // `cancel` tells when nobody needs the bytes any more, also because a LIMIT has enough rows. Return or throw soon
  // after that. What you return or throw does not count then, but the query waits for it.
  virtual std::size_t ReadAt(uint64_t offset, std::span<std::byte> to, const CancelToken& cancel) = 0;
};
}  // namespace quixote
