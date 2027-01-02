// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>

#include "pipeline.h"
#include "runtime.h"

namespace quixote::detail {
// A query that does not find all of its memory free can begin with a small part of it. Most small queries never need more, so a lookup
// does not wait for the large ones beside it. The contexts first run a pipeline of their own, with an output that nobody else sees. If
// that comes to its end, its rows are the result. If it needs more, all of it goes, and the query waits at its old place in the queue for
// the whole. As soon as it has that, also if the small pipeline still runs, the contexts run its real pipeline, which nothing has
// touched. So it never begins later than without the small start. See QueryState::BeginAgain.
//
// So the query must be able to run twice: it calls no code of the application, reads no source that can be read only once, and writes
// nothing. And a stream hands out its first row only when it has all of them.
class SmallStart {
 public:
  using Prepare = std::function<PreparedPipeline(std::shared_ptr<OutputState>, size_t contexts)>;
  // The result goes to `output`, as a table or, for a stream, in batches. `prepare` makes a pipeline for that many contexts that
  // collects the rows of the same query.
  SmallStart(std::shared_ptr<OutputState> output, bool collect, size_t contexts, uint64_t bytes, Prepare prepare);
  ~SmallStart();
  // What the contexts run if the query begins like this. `whole` is its real pipeline.
  Invocation Wrap(Invocation whole);
  // Tells the small pipeline that the query is over.
  void RequestCancel();

 private:
  class Run;
  const std::shared_ptr<Run> run_;
};
}  // namespace quixote::detail
