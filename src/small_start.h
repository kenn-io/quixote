// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <memory>
#include <mutex>

#include "runtime.h"

namespace quixote::detail {
struct OutputState;
struct QueryData;

// A query that does not find all of its memory free can begin with a small part of it. Most small queries never need more, so a lookup
// does not wait for the large ones beside it. The contexts first run a pipeline of their own, with an output that nobody else sees. If
// that comes to its end, its rows are the result. If it needs more, all of it goes, and the query waits at its old place in the queue for
// the whole. As soon as it has that, the contexts run its real pipeline, which nothing has touched. If the small pipeline still runs then
// and uses all contexts, as with much memory, it goes on with the whole. So a query is never later than without the small start. See
// QueryState::BeginAgain.
//
// So the query must be able to run twice: it calls no code of the application, reads no source that can be read only once, and writes
// nothing. And a stream hands out its first row only when it has all of them.
class SmallStart final : public SmallBeginning {
 public:
  // The result goes to `output`, as a table or, for a stream, in batches. The caller holds the plan, `source`, until the query is over. The
  // query does not, since the plan belongs to the runtime, and a worker must not be the last to let go of that. Nearly every query makes
  // one of these and never needs it, so it does nothing before that.
  SmallStart(std::weak_ptr<const QueryData> source, std::shared_ptr<OutputState> output, bool collect, size_t contexts, uint64_t limit);
  ~SmallStart() override;
  Invocation Begin(Invocation whole, uint64_t bytes) override;
  // Tells the small pipeline that the query is over.
  void RequestCancel();

 // How many queries have begun again because a small part was not enough. For tests.
  static inline constinit std::atomic<uint64_t> begun_again{0};

 private:
  class Run;
  const std::weak_ptr<const QueryData> source_;
  const std::shared_ptr<OutputState> output_;
  const size_t contexts_;
  const uint64_t limit_;
  const bool collect_;
  bool cancelled_ = false;
  std::mutex mutex_;  // For these two.
  std::shared_ptr<Run> run_;
};
}  // namespace quixote::detail
