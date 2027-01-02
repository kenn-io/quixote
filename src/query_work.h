// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
#include <limits>
#include <optional>

#include "expression.h"

namespace quixote::detail {
struct QueryData;
// How many seconds one thread would need for a query, roughly, from what is known before it runs: the rows and the bytes of
// its columns, and what each step costs for a row. Nothing if a part of the query has rows that nobody has counted, or does
// something that is not on the list in query_work.cc. Three times too much or too little is good enough for WorthThreads().
struct QueryWork {
  double seconds = 0;
  // Whether each thread keeps something that has to be put together at the end: groups, sorted rows, a table of a join.
  // Without that, a thread that only adds up what it scans costs little.
  bool merges = false;
};
// It looks at no more than some hundred row groups of a scan, and it stops with nothing as soon as the work is more than `enough`
// seconds: it runs before the query, on one thread, and a file can have many thousands of row groups.
std::optional<QueryWork> EstimateWork(const QueryData& query, double enough = std::numeric_limits<double>::infinity());
// Whether the work is more than so many seconds. Not if nobody knows.
bool IsMoreWork(const QueryData& query, double seconds);
// What is on that list: an operation with its nanoseconds for a row, and the types of values.
std::optional<double> CountedOperation(Op op);
bool CountedType(const Type& type);

// On a machine with no more cores than this, or if nobody knows how many it has, a query takes all threads. On a larger one it gets
// no fewer than this, as the estimate can be wrong, and few threads cost little: with 192 of them, 32 were best for the shortest
// queries, and with 32, all were better than 16 for a scan of 20 milliseconds.
inline constexpr std::size_t kFewestThreads = 32;
// How many of `threads` a query is worth on a machine with so many cores. No more than one for each core, also if nobody knows its
// work: the second thread of a core made three of 97 queries a little faster, and most others slower. How much of that comes from
// the memory, and how much from locks that the threads share, has not been measured. So look again when a lock is gone. Each further
// thread takes a fixed time to wake, to give tables, and to merge what it found. So the best number grows with the square root of
// the work.
std::size_t WorthThreads(std::optional<QueryWork> work, std::size_t threads, std::size_t cores);
// From how many seconds of work on a query is worth all of `threads`, whatever it does.
double EnoughWork(std::size_t threads);
// How many of `threads` a query takes that may take `limit` bytes. Those of a join would mostly wait for memory if they had less than
// kJoinThreadBytes each: whenever one gives some back all others wake up, and only one of them can go on. In the end even that one may
// find nothing. Other steps need less, or find out themselves how many threads have room.
std::size_t ThreadsWithRoom(const QueryData& query, std::size_t threads, uint64_t limit);
}  // namespace quixote::detail
