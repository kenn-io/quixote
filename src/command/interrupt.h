// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <cstdio>
#include <memory>

#include "quixote/runtime.h"

namespace quixote::command {
// While it lives, the first Ctrl-C cancels what the session does. The second one ends the program as usual. Only one can live at a time.
class Interrupt {
 public:
  explicit Interrupt(Session& session);
  ~Interrupt();
  Interrupt(const Interrupt&) = delete;
  Interrupt& operator=(const Interrupt&) = delete;
  // A statement that begins after the Ctrl-C is not cancelled by it. So somebody has to ask between two of them.
  bool happened() const noexcept;
  // Waits until `file`, the standard output or the error stream, takes some bytes at once, at most `wanted`, and says how many. Or 0 after a
  // Ctrl-C: a reader that stands still must not keep the program from ending. Only a pipe has to be asked.
  std::size_t Writable(std::FILE* file, std::size_t wanted) const noexcept;

 private:
  struct State;
  std::unique_ptr<State> state_;
};
}  // namespace quixote::command
