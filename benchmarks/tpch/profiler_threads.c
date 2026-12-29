// SPDX-License-Identifier: MIT
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <gperftools/profiler.h>
#include <pthread.h>
#include <stdlib.h>

typedef int (*CreateThread)(pthread_t*, const pthread_attr_t*, void* (*)(void*), void*);
static CreateThread next_create;
static pthread_once_t resolve_once = PTHREAD_ONCE_INIT;

static void Resolve(void) {
  next_create = (CreateThread)dlsym(RTLD_NEXT, "pthread_create");
}

struct Start {
  void* (*function)(void*);
  void* argument;
};

static void* RegisteredStart(void* opaque) {
  const struct Start start = *(struct Start*)opaque;
  free(opaque);
  ProfilerRegisterThread();
  return start.function(start.argument);
}

int pthread_create(pthread_t* thread, const pthread_attr_t* attributes,
                   void* (*function)(void*), void* argument) {
  pthread_once(&resolve_once, Resolve);
  if (!next_create) return ENOSYS;
  struct Start* start = malloc(sizeof(*start));
  if (!start) return ENOMEM;
  *start = (struct Start){function, argument};
  const int result = next_create(thread, attributes, RegisteredStart, start);
  if (result) free(start);
  return result;
}
