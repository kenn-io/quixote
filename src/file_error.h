// SPDX-License-Identifier: MIT
#pragma once

#include <memory>
#include <string>
#include <system_error>
#include <utility>

#include "quixote/error.h"
#include "quixote/export.h"

namespace quixote::detail {
// An error about one file or folder. Python raises it as the OSError that its own `open` raises for the same reason,
// so it keeps the number and the path. Exported, inline and cheap to copy for the reasons that its base gives.
class QUIXOTE_EXPORT FileError : public EngineError {
 public:
  FileError(std::error_code error, std::string path) : FileError(error, error.message(), std::move(path)) {}
  // With a text of its own, where the system would say less.
  FileError(std::error_code error, std::string text, std::string path)
      : EngineError(ErrorCode::IO, text + ": '" + path + "'"),
        about_(std::make_shared<const About>(error, std::move(text), std::move(path))) {}
  FileError(std::errc error, std::string text, std::string path)
      : FileError(std::make_error_code(error), std::move(text), std::move(path)) {}

  std::error_code error() const noexcept { return about_->error; }
  const std::string& text() const noexcept { return about_->text; }
  const std::string& path() const noexcept { return about_->path; }

 private:
  struct About {
    About(std::error_code e, std::string t, std::string p) : error(e), text(std::move(t)), path(std::move(p)) {}
    std::error_code error;
    std::string text, path;
  };
  std::shared_ptr<const About> about_;
};
}  // namespace quixote::detail
