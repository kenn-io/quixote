// SPDX-License-Identifier: MIT
#pragma once
// Included before everything else in the files of the Python module, which is the ADBC driver as well. A program without Python
// can load it only if nothing of Python has to be there. So these are weak references: they are null in such a program, where
// only the driver runs and nothing uses them. Python.h has definitions of its own if there are none yet.
#define PyAPI_FUNC(type) __attribute__((weak, visibility("default"))) type
#define PyAPI_DATA(type) extern __attribute__((weak, visibility("default"))) type
#define QUIXOTE_OPTIONAL_PYTHON 1
