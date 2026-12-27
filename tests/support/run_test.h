// SPDX-License-Identifier: MIT
#pragma once

#include <chrono>
#include <cstdio>

// For a program with several tests: `RUN(ParallelJoin(4));` writes the name of the test before it begins. So the output
// of a program that crashes or runs out of time ends with the test that did. A test that takes long says how long.
#define RUN(...) RunTest(#__VA_ARGS__, [&] { __VA_ARGS__; })

template <class Test>
void RunTest(const char* name, Test&& test) {
  using namespace std::chrono;
  std::fprintf(stderr, "%s\n", name);
  std::fflush(stderr);
  const auto began = steady_clock::now();
  test();
  const auto took = steady_clock::now() - began;
  if (took > seconds(1)) std::fprintf(stderr, "  took %.1f s\n", duration<double>(took).count());
}
