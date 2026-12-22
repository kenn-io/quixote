// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <memory>
#include <vector>
#include "quixote/query.h"

namespace quixote::detail {
using OpenSource = std::function<std::shared_ptr<BatchSource>(const ScanRequest&)>;

// One execution's read of a host's table, narrowed to `columns` of `schema`. It
// calls `open` in its first Next(), so on an I/O worker, and passes on at most one
// RequestCancel(), also when that arrives before or during the open.
std::shared_ptr<BatchSource> OpenOnFirstRead(const Schema& schema, std::vector<std::size_t> columns,
                                             std::shared_ptr<const OpenSource> open);
}  // namespace quixote::detail
