// SPDX-License-Identifier: MIT
#pragma once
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

 private:
  struct State;
  std::unique_ptr<State> state_;
};
}  // namespace quixote::command
