// SPDX-License-Identifier: MIT
#pragma once
#include "executor.h"
#include "join.h"
#include "quixote/runtime.h"
#ifdef QUIXOTE_TEST_TBB
#include "quixote/tbb.h"
#include "tbb/executor.h"
#endif

inline std::shared_ptr<quixote::Runtime> MakeTestRuntime(quixote::RuntimeOptions options = {}) {
  // The tables of most tests have a few rows. Their joins are to divide the build side like those of large tables.
  quixote::detail::PartLimits().rows_per_part = 2;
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
