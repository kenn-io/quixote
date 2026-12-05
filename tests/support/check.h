// SPDX-License-Identifier: MIT
#pragma once

#include <stdexcept>
#include <string>

#define CHECK(condition)                                                         \
  do {                                                                           \
    if (!(condition)) {                                                          \
      throw std::runtime_error(std::string(__FILE__) + ":" +                     \
                               std::to_string(__LINE__) + ": " #condition);     \
    }                                                                            \
  } while (false)

#if defined(_WIN32)
#include <cstdio>
#include <cstdlib>
#include <exception>
// The MSVC runtime ends silently on an uncaught exception; report it as libstdc++ does.
inline const bool check_reports_uncaught = [] {
  std::set_terminate([] {
    try {
      if (auto error = std::current_exception()) std::rethrow_exception(error);
      std::fputs("terminate called without an active exception\n", stderr);
    } catch (const std::exception& error) {
      std::fprintf(stderr, "terminate called after throwing an exception\n  what():  %s\n", error.what());
    } catch (...) {
      std::fputs("terminate called after throwing a non-standard exception\n", stderr);
    }
    std::fflush(stderr);
    std::abort();
  });
  return true;
}();
#endif
