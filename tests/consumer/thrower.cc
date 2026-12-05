// SPDX-License-Identifier: MIT
#include <new>
#include "quixote/error.h"

#if defined(_WIN32)
#define THROWER_EXPORT __declspec(dllexport)
#else
#define THROWER_EXPORT QUIXOTE_EXPORT
#endif

extern "C" THROWER_EXPORT void ThrowBudgetError() {
  throw quixote::EngineError(quixote::ErrorCode::ResourceLimit,
                            "query reservation exceeded");
}

extern "C" THROWER_EXPORT void ThrowAllocationError() { throw std::bad_alloc(); }
