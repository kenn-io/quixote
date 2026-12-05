// SPDX-License-Identifier: MIT
#include "quixote/error.h"

#include <utility>

namespace quixote {

EngineError::EngineError(ErrorCode code, std::string message)
    : code_(code), message_(std::make_shared<const std::string>(std::move(message))) {}

ErrorCode EngineError::code() const noexcept { return code_; }

}  // namespace quixote
