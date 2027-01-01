// SPDX-License-Identifier: MIT
// For Windows. The module is the ADBC driver as well, and a program without Python can load it only if its import table does not
// name Python's DLL. So the pointers that the compiler expects from that table are here. They are empty at first, and get their
// values while the module is loaded, if the process has Python already. A call costs the same as with an import table.
#include <windows.h>

#include <cstdint>

#include "python_names.h"
// Made by cmake/python_names.py: the pointers, and a list of those that something uses.
#include "python_names.inc"

#pragma section(".qxpy$a", read)
#pragma section(".qxpy$z", read)

struct QuixotePythonName {
  const char* name;
  void** pointer;
};
// The linker sorts the parts of a section by what follows the dollar sign, so the list is between these two.
extern "C" {
__declspec(allocate(".qxpy$a")) extern const QuixotePythonName quixote_python_names_begin = {nullptr, nullptr};
__declspec(allocate(".qxpy$z")) extern const QuixotePythonName quixote_python_names_end = {nullptr, nullptr};
}

namespace quixote::python {
void* FindInPython(const char* name) noexcept {
  // Only a Python that runs in this process. To load one by its name could take a file from a folder of the program.
  const auto python = GetModuleHandleW(QUIXOTE_PYTHON_DLL);
  return python ? reinterpret_cast<void*>(GetProcAddress(python, name)) : nullptr;
}

namespace {
const char* FindAll() noexcept {
  const auto python = GetModuleHandleW(QUIXOTE_PYTHON_DLL);
  if (!python) return "";
  const char* missing = nullptr;
  const auto end = reinterpret_cast<std::uintptr_t>(&quixote_python_names_end);
  for (auto at = reinterpret_cast<std::uintptr_t>(&quixote_python_names_begin) + sizeof(QuixotePythonName); at < end; at += sizeof(QuixotePythonName)) {
    const auto entry = reinterpret_cast<const QuixotePythonName*>(at);
    if (entry->name && !(*entry->pointer = reinterpret_cast<void*>(GetProcAddress(python, entry->name)))) missing = entry->name;
  }
  return missing;
}
}  // namespace

// Before the other objects of this kind: nanobind has tables that are filled from these pointers.
#pragma init_seg(lib)
static const char* const missing_python_name = FindAll();

const char* MissingPythonName() noexcept { return missing_python_name; }
}  // namespace quixote::python
