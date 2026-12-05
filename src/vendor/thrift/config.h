// Quixote configuration for the private Thrift subset on Linux, macOS and Windows.
#pragma once

// C++20 defines signed right shift as arithmetic.
#define ARITHMETIC_RIGHT_SHIFT 1
#define SIGNED_RIGHT_SHIFT_IS 1
#define HAVE_INTTYPES_H 1
#define HAVE_STDINT_H 1
#if defined(_WIN32)
// Windows targets are little-endian. Compiler byte swaps stand in for Winsock's,
// which would bring in windows.h and its macros.
#define __THRIFT_BYTE_ORDER 1234
#define __THRIFT_LITTLE_ENDIAN 1234
#define __THRIFT_BIG_ENDIAN 4321
#define htons(x) __builtin_bswap16(x)
#define ntohs(x) __builtin_bswap16(x)
#define htonl(x) __builtin_bswap32(x)
#define ntohl(x) __builtin_bswap32(x)
#else
#define HAVE_NETINET_IN_H 1
#define HAVE_SYS_PARAM_H 1
#endif
