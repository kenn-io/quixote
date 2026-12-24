// SPDX-License-Identifier: MIT
#pragma once
// Caller-thread C++ allocator failure; -1 disables, 0 rejects, N permits N calls.
void FailNewAfter(int count) noexcept;
// The same, but only one call fails. Those after it have memory again.
void FailOneNewAfter(int count) noexcept;
int FailedNewCount() noexcept;
