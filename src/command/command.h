// SPDX-License-Identifier: MIT
// The program `quixote`, which runs SQL and Sancho from a shell.
#pragma once

namespace quixote::command {
// It was ended by Ctrl-C, after the query was cancelled. This is what a shell shows for that.
inline constexpr int kInterrupted = 130;

// Runs it with the standard streams of the process, and returns its exit code. Texts are UTF-8.
int Main(int count, const char* const* arguments) noexcept;
}  // namespace quixote::command
