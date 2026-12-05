/* SPDX-License-Identifier: MIT */
/* Loading a shared library and running a thread from C or C++ tests. */
#pragma once
#if defined(_WIN32)
#include <stdio.h>
#include <stdlib.h>
#include <windows.h>

typedef HMODULE TestLibrary;
static inline TestLibrary TestLibraryOpen(const char* path) { return LoadLibraryA(path); }
static inline void* TestLibrarySymbol(TestLibrary library, const char* name) {
  return (void*)GetProcAddress(library, name);
}
static inline int TestLibraryClose(TestLibrary library) { return FreeLibrary(library) ? 0 : -1; }
static inline const char* TestLibraryError(void) {
  static char message[64];
  snprintf(message, sizeof(message), "LoadLibrary failed with error %lu", GetLastError());
  return message;
}

typedef struct {
  HANDLE handle;
  void* (*main)(void*);
  void* argument;
} TestThread;
static DWORD WINAPI TestThreadTrampoline(LPVOID thread) {
  TestThread* self = (TestThread*)thread;
  self->main(self->argument);
  return 0;
}
/* The TestThread must stay in place until TestThreadJoin returns. */
static inline int TestThreadCreate(TestThread* thread, void* (*main)(void*), void* argument) {
  thread->main = main;
  thread->argument = argument;
  thread->handle = CreateThread(NULL, 0, TestThreadTrampoline, thread, 0, NULL);
  return thread->handle ? 0 : -1;
}
static inline void TestSleepMilliseconds(unsigned milliseconds) { Sleep(milliseconds); }
static inline int TestThreadJoin(TestThread* thread) {
  const int failed = WaitForSingleObject(thread->handle, INFINITE) != WAIT_OBJECT_0;
  CloseHandle(thread->handle);
  return failed ? -1 : 0;
}
#else
#include <dlfcn.h>
#include <pthread.h>
#include <time.h>

typedef void* TestLibrary;
static inline TestLibrary TestLibraryOpen(const char* path) { return dlopen(path, RTLD_NOW | RTLD_LOCAL); }
static inline void* TestLibrarySymbol(TestLibrary library, const char* name) { return dlsym(library, name); }
static inline int TestLibraryClose(TestLibrary library) { return dlclose(library); }
static inline const char* TestLibraryError(void) { return dlerror(); }

typedef struct {
  pthread_t handle;
} TestThread;
static inline int TestThreadCreate(TestThread* thread, void* (*main)(void*), void* argument) {
  return pthread_create(&thread->handle, NULL, main, argument);
}
static inline int TestThreadJoin(TestThread* thread) { return pthread_join(thread->handle, NULL); }
static inline void TestSleepMilliseconds(unsigned milliseconds) {
  const struct timespec pause = {milliseconds / 1000, (long)(milliseconds % 1000) * 1000000};
  nanosleep(&pause, NULL);
}
#endif
