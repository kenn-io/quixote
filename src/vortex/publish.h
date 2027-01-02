// SPDX-License-Identifier: MIT
#pragma once
#include <string>
#include <sys/types.h>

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
  const std::string& target() const noexcept { return target_; }
  void Publish();
  // Opens and validates an existing staging directory (shared with the
  // constructor after mkdtemp; exposed for deterministic substitution tests).
  static TemporaryPath OpenStaged(const std::string& target, bool overwrite, std::string stage_dir);

 private:
  TemporaryPath(const std::string& target, bool overwrite, std::string stage_dir, bool owns_dir);
  void Init(std::string stage_dir, bool owns_dir);
  std::string target_, stage_dir_, write_path_;
  int dir_fd_ = -1, file_fd_ = -1;
  dev_t stage_dev_ = 0;
  ino_t stage_ino_ = 0;
  mode_t usual_mode_ = 0;
  bool overwrite_;
};
}  // namespace quixote::detail::vortex
