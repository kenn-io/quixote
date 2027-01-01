// SPDX-License-Identifier: MIT
#pragma once

namespace quixote::python {
// Null if the module has found all of Python that it uses. Otherwise a name that this Python does not have, or an empty one if there
// was no Python yet when a program loaded this file.
const char* MissingPythonName() noexcept;
// Something of the Python that runs in this process now, or null.
void* FindInPython(const char* name) noexcept;
}  // namespace quixote::python
