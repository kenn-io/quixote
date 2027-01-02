// SPDX-License-Identifier: MIT
#pragma once
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include "executor.h"
#include "join.h"
#include "quixote/runtime.h"
#include "spill.h"
#ifdef QUIXOTE_TEST_TBB
#include "quixote/tbb.h"
#include "tbb/executor.h"
#endif

namespace quixote::detail {
std::atomic<uint64_t>& RowsPerContext();
}

inline std::shared_ptr<quixote::Runtime> MakeTestRuntime(quixote::RuntimeOptions options = {}) {
  // The tables of most tests have a few rows. Their joins are to divide the build side like those of large tables.
  quixote::detail::PartLimits().rows_per_part = 2;
  // The tables of most tests have a few rows. Their queries still have to run on all threads.
  quixote::detail::RowsPerContext() = 1;
  // As if the process had too many files open: all temporary ones are regions of a single file then.
  if (std::getenv("QUIXOTE_TEST_ONE_SPILL_FILE")) quixote::detail::TestSpillLimits().own_files = 0, quixote::detail::TestSpillLimits().region_bytes = 64 << 10;
#ifdef QUIXOTE_TEST_TBB
  return quixote::MakeTbbRuntime(options);
#else
  return quixote::Runtime::Make(options);
#endif
}
inline std::unique_ptr<quixote::detail::Executor> MakeTestExecutor(std::size_t workers) {
#ifdef QUIXOTE_TEST_TBB
  return quixote::detail::MakeTbbExecutor(workers);
#else
  return quixote::detail::MakeThreadPool(workers);
#endif
}
