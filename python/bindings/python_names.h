// SPDX-License-Identifier: MIT
#pragma once

namespace quixote::python {
// A program can load the module as the ADBC driver before it has Python. All references to Python are empty then, and stay so.
// This is one of them, or null if there is none.
const char* MissingPythonName() noexcept;
// Something of the Python that runs in this process now, or null.
void* FindInPython(const char* name) noexcept;
}  // namespace quixote::python
