// SPDX-License-Identifier: MIT
// libquixote_adbc: the standard ADBC entry point for driver managers.
#include "quixote/adbc.h"

extern "C" QUIXOTE_EXPORT AdbcStatusCode AdbcDriverInit(int version, void* driver, struct AdbcError* error) {
  return QuixoteAdbcDriverInit(version, driver, error);
}
