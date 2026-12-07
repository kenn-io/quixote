// SPDX-License-Identifier: MIT
#pragma once
#include <string>

#include "quixote/vortex.h"
#include "sink.h"

namespace quixote::detail::vortex {
// Starts WriteVortex without waiting, for callers that wait interruptibly.
SinkExecution StartWrite(const Query& query, const std::string& path, VortexWriteOptions options,
                         ExecutionOptions execution);
}  // namespace quixote::detail::vortex
