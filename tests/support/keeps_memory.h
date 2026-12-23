/* SPDX-License-Identifier: MIT */
#pragma once
#if defined(__linux__)
#include <stdio.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

/* Whether a runtime in this process can keep memory between queries. The tests find that out for
   themselves: if they asked the runtime, they would skip whatever it wrongly turns off. */
static inline int SystemKeepsMemory(void) {
#if defined(__linux__) && __SIZEOF_POINTER__ == 8
  struct rlimit space;
  int mode = '0';
  FILE* file = fopen("/proc/sys/vm/overcommit_memory", "r");
  if (file) {
    mode = fgetc(file);
    fclose(file);
  }
  return mode != '2' && sysconf(_SC_PAGESIZE) == 4096 && getrlimit(RLIMIT_AS, &space) == 0 &&
         space.rlim_cur == RLIM_INFINITY;
#else
  return 0;
#endif
}
