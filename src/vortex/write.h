// SPDX-License-Identifier: MIT
#pragma once
#include <functional>
#include <string>

#include "quixote/vortex.h"
#include "sink.h"

namespace quixote::detail::vortex {
// Starts WriteVortex without waiting, for callers that wait interruptibly.
SinkExecution StartWrite(const Query& query, const std::string& path, VortexWriteOptions options,
                         ExecutionOptions execution, std::function<bool()> cancelled = {});
}  // namespace quixote::detail::vortex
