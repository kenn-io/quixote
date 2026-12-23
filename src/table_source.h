// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <vector>
#include "expression.h"
#include "quixote/query.h"

namespace quixote::detail {
using OpenSource = std::function<std::shared_ptr<BatchSource>(const ScanRequest&)>;

// One execution's read of a host's table with this `schema`, as `request` says. It
// calls `open` in its first Next(), so on an I/O worker, and passes on at most one
// RequestCancel(), also when that arrives before or during the open.
std::shared_ptr<BatchSource> OpenOnFirstRead(const Schema& schema, ScanRequest request,
                                             std::shared_ptr<const OpenSource> open);

// What the filter of `plan` says about single columns of `schema`. Leaves out what a source
// must not act on, because skipping a row could hide an error that the filter would raise
// for it.
std::vector<ScanRequest::Filter> FilterHints(const Schema& schema, const BoundPlan& plan);
}  // namespace quixote::detail
