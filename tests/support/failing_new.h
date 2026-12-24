// SPDX-License-Identifier: MIT
#pragma once
#include <cstddef>
// Caller-thread C++ allocator failure; -1 disables, 0 rejects, N permits N calls.
void FailNewAfter(int count) noexcept;
// The same, but only one call fails. Those after it have memory again.
void FailOneNewAfter(int count) noexcept;
int FailedNewCount() noexcept;
// Calls `call(argument)` once, before the next C++ allocation of this thread that has at least
// `bytes`, with no memory taken yet. What the call throws, that allocation throws. Null disables.
void CallBeforeNew(std::size_t bytes, void (*call)(void*), void* argument) noexcept;
