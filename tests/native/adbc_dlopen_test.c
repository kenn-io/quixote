/* SPDX-License-Identifier: MIT */
/* Loads libquixote_adbc like a driver manager: only the ADBC entry points are visible. */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <arrow-adbc/adbc.h>

#include "c_platform.h"

#define CHECK(cond)                                                       \
  do {                                                                    \
    if (!(cond)) {                                                        \
      fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #cond); \
      exit(1);                                                            \
    }                                                                     \
  } while (0)

static void LoadAndQuery(const char* path) {
  TestLibrary library = TestLibraryOpen(path);
  if (!library) fprintf(stderr, "%s\n", TestLibraryError());
  CHECK(library);
  AdbcDriverInitFunc init = (AdbcDriverInitFunc)TestLibrarySymbol(library, "AdbcDriverInit");
  CHECK(init && TestLibrarySymbol(library, "QuixoteAdbcDriverInit"));
  /* Driver-manager and internal names must not be exported: they could interpose. */
  CHECK(!TestLibrarySymbol(library, "AdbcDatabaseNew") && !TestLibrarySymbol(library, "AdbcStatementExecuteQuery"));

  struct AdbcDriver driver;
  memset(&driver, 0, sizeof(driver));
  struct AdbcError error = ADBC_ERROR_INIT;
  CHECK(init(ADBC_VERSION_1_1_0, &driver, &error) == ADBC_STATUS_OK);
  struct AdbcDatabase db = {0};
  struct AdbcConnection conn = {0};
  struct AdbcStatement stmt = {0};
  CHECK(driver.DatabaseNew(&db, &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseInit(&db, &error) == ADBC_STATUS_OK);
  CHECK(driver.ConnectionNew(&conn, &error) == ADBC_STATUS_OK);
  CHECK(driver.ConnectionInit(&conn, &db, &error) == ADBC_STATUS_OK);
  CHECK(driver.StatementNew(&conn, &stmt, &error) == ADBC_STATUS_OK);
  CHECK(driver.StatementSetSqlQuery(&stmt, "SELECT 40 + 2 AS answer", &error) == ADBC_STATUS_OK);
  struct ArrowArrayStream stream;
  CHECK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &error) == ADBC_STATUS_OK);
  struct ArrowArray array;
  CHECK(stream.get_next(&stream, &array) == 0 && array.release && array.length == 1);
  CHECK(((const int64_t*)array.children[0]->buffers[1])[array.children[0]->offset] == 42);
  array.release(&array);
  stream.release(&stream);
  CHECK(driver.StatementRelease(&stmt, &error) == ADBC_STATUS_OK);
  CHECK(driver.ConnectionRelease(&conn, &error) == ADBC_STATUS_OK);
  CHECK(driver.DatabaseRelease(&db, &error) == ADBC_STATUS_OK);
  CHECK(driver.release(&driver, &error) == ADBC_STATUS_OK);
  CHECK(TestLibraryClose(library) == 0);
}

/* A program that has the Python module as its driver, and starts Python later. An import of that file cannot work any more, because
 * its references to Python stay empty. It has to say so, and not to crash. */
static void StartPythonLate(const char* path, const char* python) {
  CHECK(TestLibraryOpen(path));
#if defined(_WIN32)
  TestLibrary library = TestLibraryOpen(python);
#else
  TestLibrary library = dlopen(python, RTLD_NOW | RTLD_GLOBAL);
#endif
  if (!library) fprintf(stderr, "%s\n", TestLibraryError());
  CHECK(library);
  void (*start)(int) = (void (*)(int))TestLibrarySymbol(library, "Py_InitializeEx");
  int (*run)(const char*) = (int (*)(const char*))TestLibrarySymbol(library, "PyRun_SimpleString");
  CHECK(start && run);
  start(0);
  CHECK(run("try: import _native\n"
            "except ImportError as error: assert 'before it started Python' in str(error), error\n"
            "else: raise AssertionError('no error')\n") == 0);
}

int main(int argc, char** argv) {
  CHECK(argc == 2 || argc == 3);
  /* A driver manager may close the driver and load it again. Neither may leak. */
  LoadAndQuery(argv[1]);
  LoadAndQuery(argv[1]);
  if (argc == 3) StartPythonLate(argv[1], argv[2]);
  puts("adbc_dlopen_test passed");
  return 0;
}
