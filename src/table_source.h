// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <vector>
#include "expression.h"
#include "quixote/query.h"

namespace quixote::detail {
class QueryState;
// What joins tell the source of a host's table before it opens. A row whose key is outside cannot
// match. Each join writes its own entries before it lets the source start.
struct SourceBounds {
  struct Key {
    size_t column;  // Position in ScanRequest::columns.
    int64_t low = INT64_MIN, high = INT64_MAX;  // Any, if the join does not know.
  };
  std::vector<Key> keys;
  std::atomic<bool> no_rows{false};  // A join has nothing on its other side.
};
using OpenSource = std::function<std::shared_ptr<BatchSource>(const ScanRequest&)>;

// One execution's read of a host's table with this `schema`, as `request` says. It
// calls `open` in its first Next(), so on a waiting thread, and passes on at most one
// RequestCancel(), also when that arrives before or during the open.
std::shared_ptr<BatchSource> OpenOnFirstRead(const Schema& schema, ScanRequest request,
                                             std::shared_ptr<const OpenSource> open,
                                             std::shared_ptr<const SourceBounds> bounds = {});

// A source that can leave it to its reader to check the batches, as ImportStream makes them. The check reads all offsets
// of texts and lists, and a source gives one batch after the other. Call it before the first read, and only if the
// reader checks each column before it uses it.
class UncheckedReads {
 public:
  virtual void LeaveCheckToReader() noexcept = 0;
 protected:
  ~UncheckedReads() = default;
};

// The next batch of any source, for `query`. A host's table is neither opened nor read for the
// first time once the query is over. With `reader_checks`, the batch can be unchecked, see UncheckedReads.
std::optional<Batch> ReadSource(BatchSource& source, const QueryState& query, bool reader_checks = false);

// What the filter of `plan` says about single columns of `schema`. Leaves out what a source
// must not act on, because skipping a row could hide an error that the filter would raise
// for it.
std::vector<ScanRequest::Filter> FilterHints(const Schema& schema, const BoundPlan& plan);
}  // namespace quixote::detail
