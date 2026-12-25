// SPDX-License-Identifier: MIT
#pragma once
// Caller-thread C++ allocator failure; -1 disables, 0 rejects, N permits N calls.
void FailNewAfter(int count) noexcept;
// The same, but only one call fails. Those after it have memory again.
void FailOneNewAfter(int count) noexcept;
int FailedNewCount() noexcept;
// Calls `call(argument)` before each C++ allocation of this thread until it returns true, not for
// those that the call makes itself. What it throws, that allocation throws. Null disables.
// On Windows the standard library's memory resources allocate in its own DLL and are not seen.
void CallBeforeNew(bool (*call)(void*), void* argument) noexcept;
