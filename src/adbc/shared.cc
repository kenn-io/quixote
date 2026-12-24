// SPDX-License-Identifier: MIT
// libquixote_adbc: the standard ADBC entry point for driver managers.
#include "quixote/adbc.h"

#ifdef __APPLE__
#include <cstdlib>
// Trial only: damages the heap inside the driver library, to see what CI keeps.
__attribute__((noinline)) static void FreeTwiceForTheTrial() {
  void* volatile block = std::malloc(48);
  std::free(block);
  std::free(block);
}
#endif

extern "C" QUIXOTE_EXPORT AdbcStatusCode AdbcDriverInit(int version, void* driver, struct AdbcError* error) {
#ifdef __APPLE__
  FreeTwiceForTheTrial();
#endif
  return QuixoteAdbcDriverInit(version, driver, error);
}
