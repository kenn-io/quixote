// SPDX-License-Identifier: MIT
// The POSIX calls native tests use for guard pages and temporary directories.
// Windows gets equivalents over VirtualAlloc and _mkdir.
#pragma once
#if defined(_WIN32)
#include <windows.h>
#include <direct.h>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <random>

#define PROT_NONE 0
#define PROT_READ 1
#define PROT_WRITE 2
#define MAP_PRIVATE 0x02
#define MAP_ANON 0x20
#define MAP_ANONYMOUS MAP_ANON
#define MAP_FAILED (reinterpret_cast<void*>(-1))
#define _SC_PAGESIZE 30

inline long sysconf(int) {
  SYSTEM_INFO info;
  GetSystemInfo(&info);
  return static_cast<long>(info.dwPageSize);
}
// Anonymous private mappings only.
inline void* mmap(void*, std::size_t length, int, int, int, long) {
  void* memory = VirtualAlloc(nullptr, length, MEM_RESERVE | MEM_COMMIT, PAGE_READWRITE);
  return memory ? memory : MAP_FAILED;
}
inline int mprotect(void* address, std::size_t length, int protection) {
  const DWORD mode = protection == PROT_NONE ? PAGE_NOACCESS
      : (protection & PROT_WRITE) ? PAGE_READWRITE : PAGE_READONLY;
  DWORD previous;
  return VirtualProtect(address, length, mode, &previous) ? 0 : -1;
}
inline int munmap(void* address, std::size_t) { return VirtualFree(address, 0, MEM_RELEASE) ? 0 : -1; }
inline char* mkdtemp(char* name) {
  const std::size_t length = std::strlen(name);
  if (length < 6 || std::strcmp(name + length - 6, "XXXXXX") != 0) { errno = EINVAL; return nullptr; }
  static constexpr char letters[] = "abcdefghijklmnopqrstuvwxyz0123456789";
  std::random_device random;
  for (int attempt = 0; attempt < 100; ++attempt) {
    for (std::size_t i = length - 6; i < length; ++i) name[i] = letters[random() % (sizeof(letters) - 1)];
    if (_mkdir(name) == 0) return name;
    if (errno != EEXIST) return nullptr;
  }
  return nullptr;
}
#else
#include <sys/mman.h>
#include <unistd.h>
#endif

#include <filesystem>
#include <string>
// A new private directory under the system temporary directory.
inline std::filesystem::path MakeTestDirectory(const std::string& prefix) {
  auto name = (std::filesystem::temp_directory_path() / (prefix + "-XXXXXX")).string();
  if (!mkdtemp(name.data())) throw std::filesystem::filesystem_error(
      "mkdtemp", name, std::error_code(errno, std::generic_category()));
  return std::filesystem::canonical(name);
}
