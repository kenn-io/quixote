// SPDX-License-Identifier: MIT
#pragma once
#include <cstdlib>
#if !defined(_WIN32)
#include <sys/resource.h>
#endif

#include "spill.h"

// Whether all temporary files are regions of a single one, as if the process had too many files open. So it is with QUIXOTE_TEST_ONE_SPILL_FILE in the
// environment, from before main() on, unless the process may not write long files.
inline const bool all_in_one_spill_file = [] {
#if !defined(_WIN32)
  rlimit longest;
  if (!std::getenv("QUIXOTE_TEST_ONE_SPILL_FILE") || ::getrlimit(RLIMIT_FSIZE, &longest) != 0 || longest.rlim_cur != RLIM_INFINITY) return false;
  quixote::detail::TestSpillLimits().own_files = 0;
  quixote::detail::TestSpillLimits().region_bytes = 64 << 10;
  return true;
#else
  return false;
#endif
}();
