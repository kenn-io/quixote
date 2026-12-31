// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <optional>

namespace quixote::detail {
struct QueryData;
// How many seconds one thread would need for a query, roughly, from what is known before it runs: the rows and the bytes of
// its columns, and what each step costs for a row. Nothing if a part of the query has rows that nobody has counted, or runs
// code of the application. Three times too much or too little is good enough for WorthThreads().
std::optional<double> EstimateSeconds(const QueryData& query);

// A query gets no fewer threads than this because of an estimate. It can be wrong, and few threads cost little: with 192 of them,
// 32 were best for the shortest queries, and with 32, all were better than 16 for a scan of 20 milliseconds.
inline constexpr std::size_t kFewestThreads = 32;
// How many of `threads` such a query is worth. Each further thread takes a fixed time to wake, to give tables, and to merge what
// it found. So the best number grows with the square root of the work. The second thread of a core adds about a fifth of a
// core, and pays only for much work. `cores` is 0 if nobody knows it.
std::size_t WorthThreads(double seconds, std::size_t threads, std::size_t cores);
}  // namespace quixote::detail
