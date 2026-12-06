// SPDX-License-Identifier: MIT
#pragma once
#include <string>

namespace quixote::detail::vortex {
// A sibling temporary file that becomes `target` only on Publish. Without
// overwrite, an existing target fails at construction and at publication.
// The destructor removes an unpublished temporary file.
class TemporaryPath {
 public:
  TemporaryPath(const std::string& target, bool overwrite);
  TemporaryPath(const TemporaryPath&) = delete;
  TemporaryPath& operator=(const TemporaryPath&) = delete;
  ~TemporaryPath();
  const std::string& path() const noexcept { return write_path_; }
  void Publish();

 private:
  std::string target_, stage_dir_, write_path_;
  int dir_fd_ = -1, file_fd_ = -1;
  bool overwrite_;
};
}  // namespace quixote::detail::vortex
