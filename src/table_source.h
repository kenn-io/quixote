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

struct NestedColumns;
class QueryBudget;
// A text column of a source, by its position after pruning, and the dictionary that its last batch had.
struct SourceKey {
  // Where the application has the entries.
  struct Entries {
    const void *offsets = nullptr, *bytes = nullptr;
    int64_t offset = 0, length = 0;
    bool operator==(const Entries&) const = default;
  };
  size_t column;
  Entries entries{};
  uint64_t rows = 0;  // That came with these entries while the query did not use them as a dictionary.
  // Keeps the buffers of the first batch that had it. Otherwise the application could free them, and put other entries at
  // the same addresses, before the next batch comes.
  std::shared_ptr<const NestedColumns> dictionary{};
  bool offsets_checked = false;
};
struct SourceRead {
  const std::shared_ptr<QueryBudget>& budget;
  std::span<SourceKey> keys;  // Texts read only as group keys.
  bool reader_checks = false;  // A projection that checks the offsets and nulls of every column it hands on.
  bool bound = false;  // The source already checked the batch and bound it to this query.
};

// Private reads of an Arrow stream. A public Next() always gives checked, ordinary columns.
class QueryReads {
 public:
  virtual std::optional<Batch> NextForQuery(SourceRead& read) = 0;
 protected:
  ~QueryReads() = default;
};

// The next batch of any source, for `query`. A host's table is neither opened nor read for the
// first time once the query is over.
std::optional<Batch> ReadSource(BatchSource& source, const QueryState& query, SourceRead* read = nullptr);

// What the filter of `plan` says about single columns of `schema`. Leaves out what a source
// must not act on, because skipping a row could hide an error that the filter would raise
// for it.
std::vector<ScanRequest::Filter> FilterHints(const Schema& schema, const BoundPlan& plan);
}  // namespace quixote::detail
