// SPDX-License-Identifier: MIT
#include <csignal>

#include "command/command.h"

int main(int count, char** arguments) {
  const int code = quixote::command::Main(count, arguments);
#ifndef _WIN32
  if (code == quixote::command::kInterrupted) {
    // So that a shell sees that it was interrupted, and a loop in a script ends as well.
    std::signal(SIGINT, SIG_DFL);
    std::raise(SIGINT);
  }
#endif
  return code;
}
