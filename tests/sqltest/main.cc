// SPDX-License-Identifier: MIT
#include <cstdlib>
#include <iostream>

#include "program.h"
#include "running.h"
#ifdef _WIN32
constexpr bool kTerminal = false;
#else
#include <unistd.h>
const bool kTerminal = isatty(STDOUT_FILENO) && !std::getenv("NO_COLOR");
#endif

int main(int count, char** arguments) {
  sqltest::NameRunningAtTheEnd();
  return sqltest::Program(arguments[0], {arguments + 1, arguments + count}, std::cout, std::cerr, kTerminal);
}
