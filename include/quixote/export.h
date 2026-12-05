// SPDX-License-Identifier: MIT
#pragma once

// PIC static archives also form part of shared libraries and Python extensions.
#if (defined(__GNUC__) || defined(__clang__)) && !defined(_WIN32)
#define QUIXOTE_EXPORT __attribute__((visibility("default")))
#else
#define QUIXOTE_EXPORT
#endif
