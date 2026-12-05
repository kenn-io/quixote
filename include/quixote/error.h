// SPDX-License-Identifier: MIT
#pragma once

#include <exception>
#include <memory>
#include <string>

#include "quixote/export.h"

namespace quixote {

enum class ErrorCode { Invalid, Type, ResourceLimit, Cancelled, IO, NotImplemented, Internal };

// Export the class, not just its methods. Inline virtuals permit non-unique
// RTTI on Apple ARM64, so independently loaded copies of the static archive
// can match this exception by type name (including Python extension modules).
class QUIXOTE_EXPORT EngineError : public std::exception {
 public:
  EngineError(ErrorCode code, std::string message);
  ~EngineError() noexcept override = default;
  ErrorCode code() const noexcept;
  const char* what() const noexcept override { return message_->c_str(); }

 private:
  ErrorCode code_;
  // Shared, so copying the error never allocates. MSVC's std::rethrow_exception
  // throws a copy, which must not turn into std::bad_alloc under memory pressure.
  std::shared_ptr<const std::string> message_;
};

}  // namespace quixote
