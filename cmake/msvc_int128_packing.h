// SPDX-License-Identifier: MIT
// Included first in every C++ source on Windows. MSVC's headers pack their types to
// 8 bytes (_CRT_PACKING), so std::optional<__int128> and similar types could hold a
// 16-byte integer at an 8-byte boundary while clang loads it with 16-byte aligned
// instructions, which fault on x86-64. Packing to 16, the x64 default, changes only
// types with members aligned beyond 8 bytes.
#pragma once
#include <vadefs.h>
#undef _CRT_PACKING
#define _CRT_PACKING 16
