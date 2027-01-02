/* SPDX-License-Identifier: MIT */
/* ADBC 1.0/1.1 behavior of the statically linked driver, exercised from C11. */
#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include "c_platform.h"
#include "keeps_memory.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "quixote/adbc.h"

#if defined(__SANITIZE_ADDRESS__)
#define ADDRESS_SANITIZER 1
#elif defined(__has_feature)
#if __has_feature(address_sanitizer)
#define ADDRESS_SANITIZER 1
#endif
#endif
#ifndef ADDRESS_SANITIZER
#define ADDRESS_SANITIZER 0
#endif

#define CHECK(cond)                                                       \
  do {                                                                    \
    if (!(cond)) {                                                        \
      fprintf(stderr, "%s:%d: check failed: %s\n", __FILE__, __LINE__, #cond); \
      exit(1);                                                            \
    }                                                                     \
  } while (0)

#define OK(call)                                                          \
  do {                                                                    \
    struct AdbcError ok_error = ADBC_ERROR_INIT;                          \
    AdbcStatusCode ok_status = (call);                                    \
    if (ok_status != ADBC_STATUS_OK) {                                    \
      fprintf(stderr, "%s:%d: %s -> %d: %s\n", __FILE__, __LINE__, #call, \
              (int)ok_status, ok_error.message ? ok_error.message : "");  \
      exit(1);                                                            \
    }                                                                     \
    if (ok_error.release) ok_error.release(&ok_error);                    \
  } while (0)

static struct AdbcDriver driver;

/* --- Minimal Arrow producers for bound parameters and ingest ---------------- */

struct Owned {
  int64_t values[8];
  const void* buffers[2];
  struct ArrowArray child;
  struct ArrowArray* children[1];
  struct ArrowSchema child_schema;
  struct ArrowSchema* child_schemas[1];
};

static void ReleaseArray(struct ArrowArray* array) {
  if (array->private_data) free(array->private_data);
  array->private_data = NULL;
  array->release = NULL;
}
static void ReleaseChildArray(struct ArrowArray* array) { array->release = NULL; }
static void ReleaseSchema(struct ArrowSchema* schema) {
  if (schema->private_data) free(schema->private_data);
  schema->private_data = NULL;
  schema->release = NULL;
}
static void ReleaseChildSchema(struct ArrowSchema* schema) { schema->release = NULL; }

/* One non-null int64 column named `name`, as a struct batch. */
static void MakeInt64Batch(const char* name, const int64_t* values, int64_t length, struct ArrowSchema* schema,
                           struct ArrowArray* array) {
  struct Owned* owned = calloc(1, sizeof(struct Owned));
  struct Owned* schema_owned = calloc(1, sizeof(struct Owned));
  CHECK(owned && schema_owned && length <= 8);
  memcpy(owned->values, values, (size_t)length * sizeof(int64_t));
  owned->buffers[0] = NULL;
  owned->buffers[1] = owned->values;
  owned->child = (struct ArrowArray){length, 0, 0, 2, 0, owned->buffers, NULL, NULL, ReleaseChildArray, NULL};
  owned->children[0] = &owned->child;
  static const void* struct_buffers[1] = {NULL};
  *array = (struct ArrowArray){length, 0, 0, 1, 1, struct_buffers, owned->children, NULL, ReleaseArray, owned};
  schema_owned->child_schema = (struct ArrowSchema){"l", name, NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
  schema_owned->child_schemas[0] = &schema_owned->child_schema;
  *schema = (struct ArrowSchema){"+s", "", NULL, 0, 1, schema_owned->child_schemas, NULL, ReleaseSchema, schema_owned};
}

/* --- Result helpers ------------------------------------------------------ */

/* Sums column 0 (int64) over the stream and returns the row count. */
static int64_t ReadInt64Sum(struct ArrowArrayStream* stream, int64_t* sum) {
  struct ArrowSchema schema;
  CHECK(stream->get_schema(stream, &schema) == 0);
  CHECK(schema.n_children >= 1);
  CHECK(strcmp(schema.children[0]->format, "l") == 0);
  schema.release(&schema);
  int64_t rows = 0;
  *sum = 0;
  for (;;) {
    struct ArrowArray array;
    CHECK(stream->get_next(stream, &array) == 0);
    if (!array.release) break;
    const struct ArrowArray* column = array.children[0];
    const int64_t* values = (const int64_t*)column->buffers[1];
    for (int64_t i = 0; i < array.length; ++i) *sum += values[column->offset + i];
    rows += array.length;
    array.release(&array);
  }
  stream->release(stream);
  return rows;
}

static int64_t QueryInt64Sum(struct AdbcConnection* conn, const char* sql, int64_t* sum) {
  struct AdbcStatement stmt = {0};
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, sql, &ok_error));
  struct ArrowArrayStream stream;
  int64_t affected = 0;
  OK(driver.StatementExecuteQuery(&stmt, &stream, &affected, &ok_error));
  const int64_t rows = ReadInt64Sum(&stream, sum);
  OK(driver.StatementRelease(&stmt, &ok_error));
  return rows;
}

static AdbcStatusCode Update(struct AdbcConnection* conn, const char* sql, int64_t* affected) {
  struct AdbcStatement stmt = {0};
  struct AdbcError error = ADBC_ERROR_INIT;
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, sql, &ok_error));
  const AdbcStatusCode status = driver.StatementExecuteQuery(&stmt, NULL, affected, &error);
  if (error.release) error.release(&error);
  OK(driver.StatementRelease(&stmt, &ok_error));
  return status;
}

static int64_t StreamRows(struct ArrowArrayStream* stream) {
  int64_t rows = 0;
  for (;;) {
    struct ArrowArray array;
    CHECK(stream->get_next(stream, &array) == 0);
    if (!array.release) break;
    rows += array.length;
    array.release(&array);
  }
  stream->release(stream);
  return rows;
}

/* --- Tests --------------------------------------------------------------- */

static void VersionNegotiation(void) {
  unsigned char raw[sizeof(struct AdbcDriver)];
  memset(raw, 0xAB, sizeof(raw));
  OK(QuixoteAdbcDriverInit(ADBC_VERSION_1_0_0, raw, &ok_error));
  for (size_t i = ADBC_DRIVER_1_0_0_SIZE; i < sizeof(raw); ++i) CHECK(raw[i] == 0xAB);
  struct AdbcDriver* v10 = (struct AdbcDriver*)raw;
  CHECK(v10->DatabaseNew && v10->StatementExecuteQuery && v10->release);

  struct AdbcError error = ADBC_ERROR_INIT;
  CHECK(QuixoteAdbcDriverInit(2000000, &driver, &error) == ADBC_STATUS_NOT_IMPLEMENTED);
  CHECK(error.message && error.release);
  error.release(&error);
  CHECK(QuixoteAdbcDriverInit(2000000, &driver, NULL) == ADBC_STATUS_NOT_IMPLEMENTED);

  memset(&driver, 0, sizeof(driver));
  OK(QuixoteAdbcDriverInit(ADBC_VERSION_1_1_0, &driver, &ok_error));
  CHECK(driver.StatementCancel && driver.ErrorFromArrayStream && driver.ConnectionGetOption);
}

/* A 1.0 caller's AdbcError has no private fields; vendor_code 0 must keep them untouched. */
static void LegacyErrorLeavesPrivateFields(struct AdbcConnection* conn) {
  struct AdbcStatement stmt = {0};
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  struct AdbcError error;
  memset(&error, 0, sizeof(error));
  error.private_data = (void*)0x1;
  error.private_driver = (struct AdbcDriver*)0x2;
  CHECK(driver.StatementExecuteQuery(&stmt, NULL, NULL, &error) == ADBC_STATUS_INVALID_STATE);
  CHECK(error.private_data == (void*)0x1 && error.private_driver == (struct AdbcDriver*)0x2);
  CHECK(error.message && error.release && error.vendor_code == 0);
  error.release(&error);
  CHECK(driver.StatementExecuteQuery(&stmt, NULL, NULL, NULL) == ADBC_STATUS_INVALID_STATE);
  OK(driver.StatementRelease(&stmt, &ok_error));
}

static void QueriesDdlAndParameters(struct AdbcConnection* conn) {
  int64_t sum = 0;
  CHECK(QueryInt64Sum(conn, "SELECT x * 2 AS y FROM (VALUES (1), (2), (3)) t(x)", &sum) == 3);
  CHECK(sum == 12);

  int64_t affected = -7;
  CHECK(Update(conn, "CREATE TABLE base AS SELECT x FROM (VALUES (1), (2), (3)) t(x)", &affected) == ADBC_STATUS_OK);
  CHECK(affected == 3);
  /* With a result stream, a statement without rows returns its Count, as DuckDB does. */
  CHECK(QueryInt64Sum(conn, "CREATE TABLE counted AS SELECT x FROM base WHERE x > 1", &sum) == 1 && sum == 2);
  CHECK(Update(conn, "SELECT (", &affected) == ADBC_STATUS_INVALID_ARGUMENT);
  CHECK(Update(conn, "SELECT * FROM missing", &affected) == ADBC_STATUS_INVALID_ARGUMENT);

  /* Bound parameter: one row. */
  struct AdbcStatement stmt = {0};
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT x FROM base WHERE x >= ?", &ok_error));
  OK(driver.StatementPrepare(&stmt, &ok_error));
  struct ArrowSchema param_schema;
  OK(driver.StatementGetParameterSchema(&stmt, &param_schema, &ok_error));
  CHECK(param_schema.n_children == 1);
  param_schema.release(&param_schema);
  const int64_t two = 2;
  struct ArrowSchema schema;
  struct ArrowArray array;
  MakeInt64Batch("p", &two, 1, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  CHECK(!array.release && !schema.release);
  struct ArrowArrayStream stream;
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  CHECK(ReadInt64Sum(&stream, &sum) == 2 && sum == 5);
  OK(driver.StatementRelease(&stmt, &ok_error));

  /* Missing parameters are reported. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS v", &ok_error));
  struct AdbcError error = ADBC_ERROR_INIT;
  CHECK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &error) == ADBC_STATUS_INVALID_STATE);
  error.release(&error);
  OK(driver.StatementRelease(&stmt, &ok_error));
}

static AdbcStatusCode IngestRows(struct AdbcConnection* conn, const char* table, const char* mode,
                                 const int64_t* values, int64_t length, int64_t* affected) {
  struct AdbcStatement stmt = {0};
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, table, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_MODE, mode, &ok_error));
  struct ArrowSchema schema;
  struct ArrowArray array;
  MakeInt64Batch("v", values, length, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  struct AdbcError error = ADBC_ERROR_INIT;
  const AdbcStatusCode status = driver.StatementExecuteQuery(&stmt, NULL, affected, &error);
  if (error.release) error.release(&error);
  OK(driver.StatementRelease(&stmt, &ok_error));
  return status;
}

static void BulkIngest(struct AdbcConnection* conn) {
  const int64_t first[3] = {1, 2, 3};
  const int64_t second[2] = {10, 20};
  int64_t affected = 0;
  CHECK(IngestRows(conn, "ingested", ADBC_INGEST_OPTION_MODE_CREATE, first, 3, &affected) == ADBC_STATUS_OK);
  CHECK(affected == 3);
  CHECK(IngestRows(conn, "ingested", ADBC_INGEST_OPTION_MODE_CREATE, first, 3, &affected) ==
        ADBC_STATUS_ALREADY_EXISTS);
  CHECK(IngestRows(conn, "ingested", ADBC_INGEST_OPTION_MODE_APPEND, second, 2, &affected) == ADBC_STATUS_OK);
  CHECK(IngestRows(conn, "absent", ADBC_INGEST_OPTION_MODE_APPEND, second, 2, &affected) == ADBC_STATUS_NOT_FOUND);
  int64_t sum = 0;
  CHECK(QueryInt64Sum(conn, "SELECT v FROM ingested", &sum) == 5 && sum == 36);
  CHECK(IngestRows(conn, "ingested", ADBC_INGEST_OPTION_MODE_REPLACE, second, 2, &affected) == ADBC_STATUS_OK);
  CHECK(QueryInt64Sum(conn, "SELECT v FROM ingested", &sum) == 2 && sum == 30);
}

static void Metadata(struct AdbcConnection* conn) {
  struct ArrowArrayStream stream;
  OK(driver.ConnectionGetInfo(conn, NULL, 0, &stream, &ok_error));
  CHECK(StreamRows(&stream) >= 5);
  const uint32_t codes[2] = {ADBC_INFO_VENDOR_NAME, 999999};
  OK(driver.ConnectionGetInfo(conn, codes, 2, &stream, &ok_error));
  CHECK(StreamRows(&stream) == 1);
  OK(driver.ConnectionGetInfo(conn, codes, 0, &stream, &ok_error));
  CHECK(StreamRows(&stream) == 0);

  OK(driver.ConnectionGetTableTypes(conn, &stream, &ok_error));
  CHECK(StreamRows(&stream) == 2);

  OK(driver.ConnectionGetObjects(conn, ADBC_OBJECT_DEPTH_ALL, NULL, NULL, NULL, NULL, NULL, &stream, &ok_error));
  struct ArrowSchema schema;
  CHECK(stream.get_schema(&stream, &schema) == 0);
  CHECK(schema.n_children == 2 && strcmp(schema.children[0]->name, "catalog_name") == 0);
  schema.release(&schema);
  CHECK(StreamRows(&stream) == 1);

  /* Truncated depths return the parents with a null child list. */
  OK(driver.ConnectionGetObjects(conn, ADBC_OBJECT_DEPTH_CATALOGS, NULL, NULL, NULL, NULL, NULL, &stream, &ok_error));
  {
    struct ArrowArray array;
    CHECK(stream.get_next(&stream, &array) == 0 && array.length == 1);
    const struct ArrowArray* schemas = array.children[1];
    const uint8_t* validity = (const uint8_t*)schemas->buffers[0];
    CHECK(schemas->null_count == 1 || (validity && !(validity[0] & 1)));
    array.release(&array);
    stream.release(&stream);
  }
  OK(driver.ConnectionGetObjects(conn, ADBC_OBJECT_DEPTH_TABLES, NULL, NULL, "bas%", NULL, NULL, &stream, &ok_error));
  CHECK(StreamRows(&stream) == 1);
  struct AdbcError depth_error = ADBC_ERROR_INIT;
  CHECK(driver.ConnectionGetObjects(conn, 7, NULL, NULL, NULL, NULL, NULL, &stream, &depth_error) ==
        ADBC_STATUS_INVALID_ARGUMENT);
  depth_error.release(&depth_error);

  OK(driver.ConnectionGetTableSchema(conn, NULL, NULL, "base", &schema, &ok_error));
  CHECK(schema.n_children == 1 && strcmp(schema.children[0]->name, "x") == 0);
  schema.release(&schema);
  struct AdbcError error = ADBC_ERROR_INIT;
  CHECK(driver.ConnectionGetTableSchema(conn, NULL, NULL, "absent", &schema, &error) == ADBC_STATUS_NOT_FOUND);
  error.release(&error);
}

static void ReExecuteInvalidatesOnlyTheOldStream(struct AdbcConnection* conn) {
  struct AdbcStatement stmt = {0};
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT x FROM base", &ok_error));
  struct ArrowArrayStream first, second;
  OK(driver.StatementExecuteQuery(&stmt, &first, NULL, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, &second, NULL, &ok_error));
  struct ArrowArray array;
  CHECK(first.get_next(&first, &array) == ECANCELED);
  AdbcStatusCode status = ADBC_STATUS_OK;
  const struct AdbcError* detail = driver.ErrorFromArrayStream(&first, &status);
  CHECK(detail && detail->message && status == ADBC_STATUS_CANCELLED);
  first.release(&first);
  int64_t sum = 0;
  CHECK(ReadInt64Sum(&second, &sum) == 3 && sum == 6);
  /* With nothing left to cancel, cancel reports INVALID_STATE (adbc.h). */
  struct AdbcError cancel_error = ADBC_ERROR_INIT;
  CHECK(driver.StatementCancel(&stmt, &cancel_error) == ADBC_STATUS_INVALID_STATE);
  cancel_error.release(&cancel_error);
  CHECK(driver.ConnectionCancel(conn, &cancel_error) == ADBC_STATUS_INVALID_STATE);
  cancel_error.release(&cancel_error);
  OK(driver.StatementRelease(&stmt, &ok_error));
}

/* Cancelling one statement leaves another statement's stream running. */
static void CancelIsOwnedByOneStatement(struct AdbcConnection* conn) {
  struct AdbcStatement a = {0}, b = {0};
  OK(driver.StatementNew(conn, &a, &ok_error));
  OK(driver.StatementNew(conn, &b, &ok_error));
  OK(driver.StatementSetSqlQuery(&a, "SELECT x FROM base", &ok_error));
  OK(driver.StatementSetSqlQuery(&b, "SELECT x FROM base", &ok_error));
  struct ArrowArrayStream sa, sb;
  OK(driver.StatementExecuteQuery(&a, &sa, NULL, &ok_error));
  OK(driver.StatementExecuteQuery(&b, &sb, NULL, &ok_error));
  OK(driver.StatementCancel(&b, &ok_error));
  struct ArrowArray array;
  CHECK(sb.get_next(&sb, &array) == ECANCELED);
  sb.release(&sb);
  int64_t sum = 0;
  CHECK(ReadInt64Sum(&sa, &sum) == 3 && sum == 6);
  OK(driver.StatementRelease(&a, &ok_error));
  OK(driver.StatementRelease(&b, &ok_error));
}

/* A producer that cancels the binding statement from inside get_next. */
static struct AdbcStatement* cancel_target;
static struct AdbcConnection* cancel_connection; /* cancels the connection instead when set */
static int cancel_calls;
static int CancellingSchema(struct ArrowArrayStream* s, struct ArrowSchema* out) {
  (void)s;
  struct ArrowArray array;
  const int64_t one = 1;
  MakeInt64Batch("v", &one, 1, out, &array);
  array.release(&array);
  return 0;
}
static int CancellingNext(struct ArrowArrayStream* s, struct ArrowArray* out) {
  (void)s;
  if (cancel_calls++ > 0) {
    out->release = NULL;
    return 0;
  }
  struct AdbcError error = ADBC_ERROR_INIT;
  if (cancel_connection) CHECK(driver.ConnectionCancel(cancel_connection, &error) == ADBC_STATUS_OK);
  else CHECK(driver.StatementCancel(cancel_target, &error) == ADBC_STATUS_OK);
  struct ArrowSchema schema;
  const int64_t one = 1;
  MakeInt64Batch("v", &one, 1, &schema, out);
  schema.release(&schema);
  return 0;
}
static const char* CancellingError(struct ArrowArrayStream* s) { (void)s; return NULL; }
static void CancellingRelease(struct ArrowArrayStream* s) { s->release = NULL; }

static void BindingAndIngestRules(struct AdbcConnection* conn) {
  struct AdbcStatement stmt = {0};
  struct AdbcError error = ADBC_ERROR_INIT;
  struct ArrowSchema schema;
  struct ArrowArray array;
  struct ArrowArrayStream stream;
  int64_t affected = -1, sum = 0;

  /* A cancel during BindStream stops the ingest before it publishes anything. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "never", &ok_error));
  cancel_target = &stmt;
  struct ArrowArrayStream producer = {CancellingSchema, CancellingNext, CancellingError, CancellingRelease, NULL};
  CHECK(driver.StatementBindStream(&stmt, &producer, &error) == ADBC_STATUS_CANCELLED);
  error.release(&error);
  CHECK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &error) == ADBC_STATUS_INVALID_STATE);
  error.release(&error);
  OK(driver.StatementRelease(&stmt, &ok_error));

  /* ConnectionCancel also stops a binding in progress. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "never", &ok_error));
  cancel_connection = conn;
  cancel_calls = 0;
  struct ArrowArrayStream connection_producer = {CancellingSchema, CancellingNext, CancellingError, CancellingRelease,
                                                 NULL};
  CHECK(driver.StatementBindStream(&stmt, &connection_producer, &error) == ADBC_STATUS_CANCELLED);
  error.release(&error);
  cancel_connection = NULL;
  OK(driver.StatementRelease(&stmt, &ok_error));

  /* A failed ingest keeps its binding, so it can run again in another mode. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "retried", &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_APPEND, &ok_error));
  const int64_t retry_values[2] = {4, 5};
  MakeInt64Batch("v", retry_values, 2, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  CHECK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &error) == ADBC_STATUS_NOT_FOUND);
  error.release(&error);
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_CREATE, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
  CHECK(affected == 2);
  OK(driver.StatementRelease(&stmt, &ok_error));
  CHECK(QueryInt64Sum(conn, "SELECT v FROM retried", &sum) == 2 && sum == 9);

  /* Ingest into schema temp lands where SQL reads temp. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "hidden", &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_DB_SCHEMA, "temp", &ok_error));
  const int64_t seven = 7;
  MakeInt64Batch("v", &seven, 1, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
  CHECK(affected == 1);
  OK(driver.StatementRelease(&stmt, &ok_error));
  CHECK(QueryInt64Sum(conn, "SELECT v FROM temp.hidden", &sum) == 1 && sum == 7);

  /* A query runs once per bound row, results in row order; new SQL drops old bindings. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS v", &ok_error));
  const int64_t pair[2] = {45, 70};
  MakeInt64Batch("p", pair, 2, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  {
    struct ArrowArray batch;
    int64_t seen[2], n = 0;
    for (;;) {
      CHECK(stream.get_next(&stream, &batch) == 0);
      if (!batch.release) break;
      const int64_t* values = (const int64_t*)batch.children[0]->buffers[1];
      for (int64_t i = 0; i < batch.length; ++i) {
        CHECK(n < 2);
        seen[n++] = values[batch.children[0]->offset + i];
      }
      batch.release(&batch);
    }
    stream.release(&stream);
    CHECK(n == 2 && seen[0] == 45 && seen[1] == 70);
  }
  /* INSERT runs once per bound row and reports their total Count. */
  CHECK(Update(conn, "CREATE TABLE many_rows (v BIGINT)", NULL) == ADBC_STATUS_OK);
  OK(driver.StatementSetSqlQuery(&stmt, "INSERT INTO many_rows VALUES (?)", &ok_error));
  MakeInt64Batch("p", pair, 2, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  CHECK(ReadInt64Sum(&stream, &sum) == 1 && sum == 2);
  CHECK(QueryInt64Sum(conn, "SELECT v FROM many_rows", &sum) == 2 && sum == 115);
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT x FROM base", &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  CHECK(ReadInt64Sum(&stream, &sum) == 3);

  /* Zero bound rows run nothing. */
  OK(driver.StatementSetSqlQuery(&stmt, "CREATE TABLE zero_rows AS SELECT CAST(? AS BIGINT) AS v", &ok_error));
  MakeInt64Batch("p", pair, 0, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
  CHECK(affected == 0);
  OK(driver.StatementRelease(&stmt, &ok_error));
  CHECK(Update(conn, "SELECT * FROM zero_rows", &affected) == ADBC_STATUS_INVALID_ARGUMENT);

  /* Parameterized scripts are rejected before any statement runs. */
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, "CREATE TABLE script_t AS SELECT ? AS x; SELECT x FROM script_t", &ok_error));
  CHECK(driver.StatementPrepare(&stmt, &error) == ADBC_STATUS_NOT_IMPLEMENTED);
  error.release(&error);
  OK(driver.StatementRelease(&stmt, &ok_error));
}

static int BrokenNext(struct ArrowArrayStream* s, struct ArrowArray* out) { (void)s; (void)out; return EIO; }

/* If the data of an ingest cannot be bound, the statement has the query again that it had before. The cursor of the
   Python driver manager relies on that: it sends the text of a query only if it is not the last one. */
static void FailedBindingGivesBackTheQuery(struct AdbcConnection* conn) {
  struct AdbcStatement stmt = {0};
  struct AdbcError error = ADBC_ERROR_INIT;
  struct ArrowSchema schema;
  struct ArrowArray array;
  struct ArrowArrayStream stream;
  const int64_t kept[2] = {1, 2}, rows[2] = {30, 40};
  int64_t affected = -1, sum = 0;
  CHECK(Update(conn, "CREATE TABLE kept_log (v BIGINT)", NULL) == ADBC_STATUS_OK);
  MakeInt64Batch("v", kept, 2, &schema, &array);
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "kept", &ok_error));
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
  for (int whole = 0; whole < 2; ++whole) {
    OK(driver.StatementSetSqlQuery(&stmt, "INSERT INTO kept_log VALUES (?)", &ok_error));
    OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "kept", &ok_error));
    OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_REPLACE, &ok_error));
    if (whole) {
      /* A column alone is no batch. The caller keeps it. */
      MakeInt64Batch("v", rows, 2, &schema, &array);
      CHECK(driver.StatementBind(&stmt, array.children[0], schema.children[0], &error) == ADBC_STATUS_INVALID_ARGUMENT);
      array.release(&array);
      schema.release(&schema);
    } else {
      struct ArrowArrayStream broken = {CancellingSchema, BrokenNext, CancellingError, CancellingRelease, NULL};
      CHECK(driver.StatementBindStream(&stmt, &broken, &error) == ADBC_STATUS_IO);
    }
    error.release(&error);
    MakeInt64Batch("p", rows, 2, &schema, &array);
    OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
    OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
    CHECK(affected == 2);
  }
  CHECK(QueryInt64Sum(conn, "SELECT v FROM kept", &sum) == 2 && sum == 3);
  CHECK(QueryInt64Sum(conn, "SELECT v FROM kept_log", &sum) == 4 && sum == 140);

  /* The same for a query. It does not get the data that was bound for the ingest. */
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT v FROM kept", &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "kept", &ok_error));
  MakeInt64Batch("v", rows, 2, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  struct ArrowArrayStream again = {CancellingSchema, BrokenNext, CancellingError, CancellingRelease, NULL};
  CHECK(driver.StatementBindStream(&stmt, &again, &error) == ADBC_STATUS_IO);
  error.release(&error);
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  CHECK(ReadInt64Sum(&stream, &sum) == 2 && sum == 3);

  /* An ingest that has no data and is asked for rows. */
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "kept", &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  CHECK(ReadInt64Sum(&stream, &sum) == 2 && sum == 3);

  /* Once an ingest was executed, the statement is an ingest, whether it failed or not. */
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "kept", &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_CREATE, &ok_error));
  MakeInt64Batch("v", rows, 2, &schema, &array);
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  CHECK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &error) == ADBC_STATUS_ALREADY_EXISTS);
  error.release(&error);
  struct ArrowArrayStream third = {CancellingSchema, BrokenNext, CancellingError, CancellingRelease, NULL};
  CHECK(driver.StatementBindStream(&stmt, &third, &error) == ADBC_STATUS_IO);
  error.release(&error);
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_MODE, ADBC_INGEST_OPTION_MODE_APPEND, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
  CHECK(affected == 2);
  CHECK(QueryInt64Sum(conn, "SELECT v FROM kept", &sum) == 4 && sum == 73);
  OK(driver.StatementRelease(&stmt, &ok_error));
}

/* Runs `sql` with one bound row taken from a struct batch over values[0..length). */
static int64_t BoundQuery(struct AdbcConnection* conn, const char* sql, const int64_t* values, int64_t length,
                          int64_t offset, const uint8_t* struct_validity) {
  struct AdbcStatement stmt = {0};
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, sql, &ok_error));
  struct ArrowSchema schema;
  struct ArrowArray array;
  MakeInt64Batch("p", values, length, &schema, &array);
  static const void* validity_buffers[1];
  if (struct_validity) {
    validity_buffers[0] = struct_validity;
    array.buffers = validity_buffers;
    array.null_count = -1;
  }
  array.offset = offset;
  array.length = 1;
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  struct ArrowArrayStream stream;
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  int64_t sum = 0;
  CHECK(ReadInt64Sum(&stream, &sum) == 1);
  OK(driver.StatementRelease(&stmt, &ok_error));
  return sum;
}

/* Parameters read the bound struct's own slice and validity, not the children's. */
static void SlicedParameters(struct AdbcConnection* conn) {
  const int64_t values[3] = {10, 20, 30};
  CHECK(BoundQuery(conn, "SELECT ? AS v", values, 3, 1, NULL) == 20);
  const uint8_t middle_null = 0x5; /* rows 0 and 2 valid */
  const char* sql = "SELECT CAST(COALESCE(?, -1) AS BIGINT) AS v";
  CHECK(BoundQuery(conn, sql, values, 3, 1, &middle_null) == -1);
  CHECK(BoundQuery(conn, sql, values, 3, 2, &middle_null) == 30);
}

/* Streams released early or queries that fail leave nothing for ConnectionCancel. */
static void FinishedWorkIsNotCancellable(struct AdbcConnection* conn) {
  struct AdbcStatement stmt = {0};
  struct AdbcError error = ADBC_ERROR_INIT;
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT x FROM base", &ok_error));
  struct ArrowArrayStream stream;
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  stream.release(&stream);
  CHECK(driver.ConnectionCancel(conn, &error) == ADBC_STATUS_INVALID_STATE);
  error.release(&error);
  OK(driver.StatementSetSqlQuery(&stmt, "SELECT CAST(s AS INTEGER) AS v FROM (VALUES ('x')) t(s)", &ok_error));
  CHECK(driver.StatementExecuteQuery(&stmt, NULL, NULL, &error) != ADBC_STATUS_OK);
  error.release(&error);
  CHECK(driver.ConnectionCancel(conn, &error) == ADBC_STATUS_INVALID_STATE);
  error.release(&error);
  OK(driver.StatementRelease(&stmt, &ok_error));
}

struct ExplainRun {
  struct AdbcStatement* stmt;
  AdbcStatusCode status;
  int finished;
};

static void* RunExplain(void* arg) {
  struct ExplainRun* run = arg;
  struct AdbcError error = ADBC_ERROR_INIT;
  run->status = driver.StatementExecuteQuery(run->stmt, NULL, NULL, &error);
  if (error.release) error.release(&error);
  __atomic_store_n(&run->finished, 1, __ATOMIC_RELEASE);
  return NULL;
}

/* EXPLAIN ANALYZE reports a profile, and cancelling it leaves other statements' streams. */
static void ExplainAnalyzeIsOwnedByItsStatement(struct AdbcConnection* conn) {
  struct AdbcStatement explain = {0}, other = {0};
  OK(driver.StatementNew(conn, &explain, &ok_error));
  OK(driver.StatementSetSqlQuery(&explain, "EXPLAIN ANALYZE SELECT sum(x) AS s FROM base", &ok_error));
  struct ArrowArrayStream stream;
  OK(driver.StatementExecuteQuery(&explain, &stream, NULL, &ok_error));
  struct ArrowArray array;
  CHECK(stream.get_next(&stream, &array) == 0 && array.length == 1);
  const int32_t* offsets = array.children[0]->buffers[1];
  const char* text = array.children[0]->buffers[2];
  char plan[4096] = {0};
  const int32_t size = offsets[1] - offsets[0];
  CHECK(size > 0 && size < (int32_t)sizeof(plan));
  memcpy(plan, text + offsets[0], (size_t)size);
  CHECK(strstr(plan, "Execution Profile") != NULL);
  array.release(&array);
  stream.release(&stream);

  CHECK(Update(conn, "CREATE TABLE ten AS SELECT x FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)) t(x)",
               NULL) == ADBC_STATUS_OK);
  CHECK(Update(conn, "CREATE TABLE wide AS SELECT a.x FROM ten a, ten b, ten c, ten d", NULL) == ADBC_STATUS_OK);
  OK(driver.StatementSetSqlQuery(&explain, "EXPLAIN ANALYZE SELECT count(*) AS n FROM wide a, wide b, wide c",
                                 &ok_error));
  OK(driver.StatementNew(conn, &other, &ok_error));
  OK(driver.StatementSetSqlQuery(&other, "SELECT x FROM base", &ok_error));
  struct ArrowArrayStream kept;
  OK(driver.StatementExecuteQuery(&other, &kept, NULL, &ok_error));

  /* The statements share a connection, whose lock the running EXPLAIN holds;
     cancel takes no lock. Retry until the profiled query is running. */
  struct ExplainRun run = {&explain, ADBC_STATUS_OK, 0};
  TestThread thread;
  CHECK(TestThreadCreate(&thread, RunExplain, &run) == 0);
  int cancelled = 0;
  for (int i = 0; i < 60000 && !cancelled && !__atomic_load_n(&run.finished, __ATOMIC_ACQUIRE); ++i) {
    struct AdbcError error = ADBC_ERROR_INIT;
    cancelled = driver.StatementCancel(&explain, &error) == ADBC_STATUS_OK;
    if (error.release) error.release(&error);
    if (!cancelled) TestSleepMilliseconds(1);
  }
  CHECK(TestThreadJoin(&thread) == 0);
  CHECK(cancelled && run.status == ADBC_STATUS_CANCELLED);
  int64_t sum = 0;
  CHECK(ReadInt64Sum(&kept, &sum) == 3 && sum == 6);
  OK(driver.StatementRelease(&other, &ok_error));
  OK(driver.StatementRelease(&explain, &ok_error));
}

/* A small query memory limit caps buffered stream input, and DDL results need no query. */
static int limit_batches;
static int LimitSchema(struct ArrowArrayStream* s, struct ArrowSchema* out) { return CancellingSchema(s, out); }
static int LimitNext(struct ArrowArrayStream* s, struct ArrowArray* out) {
  (void)s;
  if (limit_batches++ >= 64) {
    out->release = NULL;
    return 0;
  }
  const int64_t values[8] = {1, 2, 3, 4, 5, 6, 7, 8};
  struct ArrowSchema schema;
  MakeInt64Batch("v", values, 8, &schema, out);
  schema.release(&schema);
  return 0;
}

static void SmallMemoryLimit(void) {
  struct AdbcDatabase db = {0};
  OK(driver.DatabaseNew(&db, &ok_error));
  OK(driver.DatabaseSetOption(&db, "quixote.query_memory_limit", "1024", &ok_error));
  OK(driver.DatabaseInit(&db, &ok_error));
  struct AdbcConnection conn = {0};
  OK(driver.ConnectionNew(&conn, &ok_error));
  OK(driver.ConnectionInit(&conn, &db, &ok_error));

  struct AdbcStatement stmt = {0};
  struct AdbcError error = ADBC_ERROR_INIT;
  OK(driver.StatementNew(&conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "too_big", &ok_error));
  limit_batches = 0;
  struct ArrowArrayStream producer = {LimitSchema, LimitNext, CancellingError, CancellingRelease, NULL};
  CHECK(driver.StatementBindStream(&stmt, &producer, &error) == ADBC_STATUS_INTERNAL);
  CHECK(error.message && strstr(error.message, "memory limit"));
  error.release(&error);
  CHECK(limit_batches < 64);

  OK(driver.StatementSetSqlQuery(&stmt, "CREATE VIEW small AS SELECT 1 AS x", &ok_error));
  struct ArrowArrayStream stream;
  OK(driver.StatementExecuteQuery(&stmt, &stream, NULL, &ok_error));
  int64_t count = -1;
  CHECK(ReadInt64Sum(&stream, &count) == 1 && count == 0);
  OK(driver.StatementRelease(&stmt, &ok_error));
  OK(driver.ConnectionRelease(&conn, &ok_error));
  OK(driver.DatabaseRelease(&db, &ok_error));
}

/* Replacing a table releases the old data after the driver's locks: a producer's release
   callback may call back into the same connection. */
static struct AdbcConnection* reentry_conn;
static int reentered;
static void ReenteringRelease(struct ArrowArray* array) {
  struct ArrowArrayStream objects;
  struct AdbcError error = ADBC_ERROR_INIT;
  if (driver.ConnectionGetObjects(reentry_conn, ADBC_OBJECT_DEPTH_TABLES, NULL, NULL, NULL, NULL, NULL, &objects,
                                  &error) == ADBC_STATUS_OK) {
    objects.release(&objects);
    reentered = 1;
  }
  if (error.release) error.release(&error);
  ReleaseArray(array);
}

static void ReplacedDataReleasesOutsideLocks(struct AdbcConnection* conn) {
  const int64_t first[2] = {1, 2};
  struct AdbcStatement stmt = {0};
  struct ArrowSchema schema;
  struct ArrowArray array;
  int64_t affected = 0;
  OK(driver.StatementNew(conn, &stmt, &ok_error));
  OK(driver.StatementSetOption(&stmt, ADBC_INGEST_OPTION_TARGET_TABLE, "reentry", &ok_error));
  MakeInt64Batch("v", first, 2, &schema, &array);
  array.release = ReenteringRelease;
  reentry_conn = conn;
  OK(driver.StatementBind(&stmt, &array, &schema, &ok_error));
  OK(driver.StatementExecuteQuery(&stmt, NULL, &affected, &ok_error));
  OK(driver.StatementRelease(&stmt, &ok_error));
  CHECK(!reentered);
  CHECK(IngestRows(conn, "reentry", ADBC_INGEST_OPTION_MODE_REPLACE, first, 1, &affected) == ADBC_STATUS_OK);
  CHECK(reentered);
}

/* What a statement answers whose connection has been released. */
static void CheckClosed(AdbcStatusCode status, struct AdbcError* error) {
  CHECK(status != ADBC_STATUS_OK && error->message && strstr(error->message, "closed"));
  error->release(error);
}

/* A connection can be released before its statements, and then the database. The driver manager forgets the driver at the
   first release of a connection, whatever that returns, and frees something else at a second one. */
static void ReleaseOrder(struct AdbcDatabase* open_db) {
  struct AdbcDatabase db = {0};
  struct AdbcConnection conn = {0};
  struct AdbcStatement reading = {0}, idle = {0};
  struct ArrowSchema schema = {0};
  const int64_t values[] = {1, 2};
  struct ArrowArrayStream stream = {0};
  struct ArrowArray batch = {0};
  struct AdbcError error = ADBC_ERROR_INIT;
  OK(driver.DatabaseNew(&db, &ok_error));
  OK(driver.DatabaseInit(&db, &ok_error));
  OK(driver.ConnectionNew(&conn, &ok_error));
  OK(driver.ConnectionInit(&conn, &db, &ok_error));
  OK(driver.StatementNew(&conn, &idle, &ok_error));
  OK(driver.StatementNew(&conn, &reading, &ok_error));
  OK(driver.StatementSetSqlQuery(&reading, "SELECT range AS x FROM range(1000000)", &ok_error));
  OK(driver.StatementExecuteQuery(&reading, &stream, NULL, &ok_error));
  CHECK(stream.get_next(&stream, &batch) == 0 && batch.release);
  batch.release(&batch);
  CHECK(driver.DatabaseRelease(&db, &error) == ADBC_STATUS_INVALID_STATE);
  error.release(&error);
  OK(driver.ConnectionRelease(&conn, &ok_error));
  CHECK(!conn.private_data);
  OK(driver.StatementSetSqlQuery(&idle, "SELECT ? + 1", &ok_error));
  OK(driver.StatementPrepare(&idle, &ok_error)); /* only parses */
  CheckClosed(driver.StatementGetParameterSchema(&idle, &schema, &error), &error);
  CheckClosed(driver.StatementExecuteSchema(&idle, &schema, &error), &error);
  OK(driver.StatementSetSqlQuery(&idle, "SELECT 1", &ok_error));
  CheckClosed(driver.StatementExecuteQuery(&idle, NULL, NULL, &error), &error);
  /* An ingest asks the catalog of the session. */
  OK(driver.StatementSetOption(&idle, ADBC_INGEST_OPTION_TARGET_TABLE, "late", &ok_error));
  MakeInt64Batch("v", values, 2, &schema, &batch);
  OK(driver.StatementBind(&idle, &batch, &schema, &ok_error));
  CheckClosed(driver.StatementExecuteQuery(&idle, NULL, NULL, &error), &error);
  CHECK(driver.StatementCancel(&idle, &error) == ADBC_STATUS_INVALID_STATE); /* nothing to cancel */
  error.release(&error);
  (void)driver.StatementCancel(&reading, &error); /* the release may have ended its query already */
  if (error.release) error.release(&error);
  OK(driver.DatabaseRelease(&db, &ok_error));
  OK(driver.StatementRelease(&idle, &ok_error));
  OK(driver.StatementRelease(&reading, &ok_error));
  stream.release(&stream);
  /* That has not touched another database. */
  CHECK(driver.DatabaseRelease(open_db, &error) == ADBC_STATUS_INVALID_STATE);
  error.release(&error);
}

struct UnalignedStreamState {
  int sent;
  unsigned char raw_i64[1 + 2 * sizeof(int64_t)];
  unsigned char raw_off[1 + 3 * sizeof(int32_t)];
  char chars[5];
  const void* c0_bufs[2];
  const void* c1_bufs[3];
  const void* struct_bufs[1];
  struct ArrowArray c0, c1;
  struct ArrowArray* children[2];
  struct ArrowSchema s0, s1;
  struct ArrowSchema* child_schemas[2];
};
static int UnalignedGetSchema(struct ArrowArrayStream* s, struct ArrowSchema* out) {
  struct UnalignedStreamState* u = (struct UnalignedStreamState*)s->private_data;
  *out = (struct ArrowSchema){"+s", "", NULL, 0, 2, u->child_schemas, NULL, ReleaseChildSchema, NULL};
  return 0;
}
static int UnalignedGetNext(struct ArrowArrayStream* s, struct ArrowArray* out) {
  struct UnalignedStreamState* u = (struct UnalignedStreamState*)s->private_data;
  if (u->sent) { out->release = NULL; return 0; }
  u->sent = 1;
  *out = (struct ArrowArray){2, 0, 0, 1, 2, u->struct_bufs, u->children, NULL, ReleaseChildArray, NULL};
  return 0;
}
static const char* UnalignedError(struct ArrowArrayStream* s) { (void)s; return NULL; }
static void UnalignedRelease(struct ArrowArrayStream* s) { s->release = NULL; }

struct BadStreamState {
  int sent;
  struct ArrowSchema child_schema;
  struct ArrowSchema* child_schemas[1];
};
static int BadStreamGetSchema(struct ArrowArrayStream* s, struct ArrowSchema* out) {
  struct BadStreamState* st = (struct BadStreamState*)s->private_data;
  *out = (struct ArrowSchema){"+s", "", NULL, 0, 1, st->child_schemas, NULL, ReleaseChildSchema, NULL};
  return 0;
}
static int BadStreamGetNext(struct ArrowArrayStream* s, struct ArrowArray* out) {
  struct BadStreamState* st = (struct BadStreamState*)s->private_data;
  if (st->sent) { out->release = NULL; return 0; }
  st->sent = 1;
  /* Struct with valid release callback, n_buffers=1, but buffers=NULL (would crash nanoarrow without preflight). */
  *out = (struct ArrowArray){1, 0, 0, 1, 1, NULL, NULL, NULL, ReleaseChildArray, NULL};
  return 0;
}

static void InvalidUnalignedAndExtensionParams(struct AdbcConnection* conn) {
  /* H5: two-row UTF-8 parameter batch with non-monotonic offsets [0, 100, 1] and 1-byte buffer
     must be rejected with INVALID_ARGUMENT before copying bytes. */
  {
    struct AdbcStatement stmt = {0};
    struct AdbcError error = ADBC_ERROR_INIT;
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS s", &ok_error));
    int32_t bad_offsets[3] = {0, 100, 1};
    char one_byte[1] = {'x'};
    const void* child_bufs[3] = {NULL, bad_offsets, one_byte};
    struct ArrowArray child = {2, 0, 0, 3, 0, child_bufs, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowArray* children[1] = {&child};
    const void* struct_bufs[1] = {NULL};
    struct ArrowArray batch = {2, 0, 0, 1, 1, struct_bufs, children, NULL, ReleaseChildArray, NULL};
    struct ArrowSchema child_schema = {"u", "p0", NULL, ARROW_FLAG_NULLABLE, 0, NULL, NULL, ReleaseChildSchema, NULL};
    struct ArrowSchema* child_schemas[1] = {&child_schema};
    struct ArrowSchema schema = {"+s", "", NULL, 0, 1, child_schemas, NULL, ReleaseChildSchema, NULL};
    OK(driver.StatementBind(&stmt, &batch, &schema, &ok_error));
    struct ArrowArrayStream out;
    CHECK(driver.StatementExecuteQuery(&stmt, &out, NULL, &error) == ADBC_STATUS_INVALID_ARGUMENT);
    CHECK(error.message && strstr(error.message, "offset"));
    error.release(&error);
    OK(driver.StatementRelease(&stmt, &ok_error));
  }

  /* M10: unaligned int64 values and unaligned int32 string offsets must succeed without UB
     in both StatementBind (ParamRows) and StatementBindStream (BufferBytes). */
  {
    unsigned char raw_i64[1 + 2 * sizeof(int64_t)];
    unsigned char raw_off[1 + 3 * sizeof(int32_t)];
    const int64_t vals[2] = {10, 32};
    const int32_t offs[3] = {0, 2, 5};
    const char chars[5] = {'h', 'i', 'b', 'y', 'e'};
    memcpy(raw_i64 + 1, vals, sizeof(vals));
    memcpy(raw_off + 1, offs, sizeof(offs));
    const void* c0_bufs[2] = {NULL, raw_i64 + 1};
    const void* c1_bufs[3] = {NULL, raw_off + 1, chars};
    struct ArrowArray c0 = {2, 0, 0, 2, 0, c0_bufs, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowArray c1 = {2, 0, 0, 3, 0, c1_bufs, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowArray* children[2] = {&c0, &c1};
    const void* struct_bufs[1] = {NULL};
    /* Slice 1 row at offset 1 so unaligned loads and non-zero offsets are exercised with a result set. */
    struct ArrowArray batch = {1, 0, 1, 1, 2, struct_bufs, children, NULL, ReleaseChildArray, NULL};
    struct ArrowSchema s0 = {"l", "n", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    struct ArrowSchema s1 = {"u", "s", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    struct ArrowSchema* child_schemas[2] = {&s0, &s1};
    struct ArrowSchema schema = {"+s", "", NULL, 0, 2, child_schemas, NULL, ReleaseChildSchema, NULL};

    struct AdbcStatement stmt = {0};
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? + length(?) AS total", &ok_error));
    OK(driver.StatementBind(&stmt, &batch, &schema, &ok_error));
    struct ArrowArrayStream out;
    OK(driver.StatementExecuteQuery(&stmt, &out, NULL, &ok_error));
    int64_t sum = 0;
    CHECK(ReadInt64Sum(&out, &sum) == 1 && sum == 32 + 3);
    OK(driver.StatementRelease(&stmt, &ok_error));

    /* Also exercise StatementBindStream on unaligned buffers (BufferBytes + multi-row ParamRows). */
    struct UnalignedStreamState u;
    memset(&u, 0, sizeof(u));
    memcpy(u.raw_i64 + 1, vals, sizeof(vals));
    memcpy(u.raw_off + 1, offs, sizeof(offs));
    memcpy(u.chars, chars, sizeof(chars));
    u.c0_bufs[1] = u.raw_i64 + 1;
    u.c1_bufs[1] = u.raw_off + 1;
    u.c1_bufs[2] = u.chars;
    u.c0 = (struct ArrowArray){2, 0, 0, 2, 0, u.c0_bufs, NULL, NULL, ReleaseChildArray, NULL};
    u.c1 = (struct ArrowArray){2, 0, 0, 3, 0, u.c1_bufs, NULL, NULL, ReleaseChildArray, NULL};
    u.children[0] = &u.c0;
    u.children[1] = &u.c1;
    u.s0 = (struct ArrowSchema){"l", "n", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    u.s1 = (struct ArrowSchema){"u", "s", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    u.child_schemas[0] = &u.s0;
    u.child_schemas[1] = &u.s1;
    struct ArrowArrayStream ustream = {UnalignedGetSchema, UnalignedGetNext, UnalignedError, UnalignedRelease, &u};
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "CREATE OR REPLACE TABLE unaligned_res AS SELECT ? + length(?) AS total",
                                   &ok_error));
    OK(driver.StatementBindStream(&stmt, &ustream, &ok_error));
    int64_t rows = -1;
    OK(driver.StatementExecuteQuery(&stmt, NULL, &rows, &ok_error));
    CHECK(rows == 2);
    OK(driver.StatementRelease(&stmt, &ok_error));
    sum = 0;
    CHECK(QueryInt64Sum(conn, "SELECT total FROM unaligned_res", &sum) == 1 && sum == 32 + 3);
    CHECK(Update(conn, "DROP TABLE unaligned_res", NULL) == ADBC_STATUS_OK);
  }

  /* M12: Arrow extension metadata on a parameter column must be rejected with NOT_IMPLEMENTED. */
  {
    /* Encoded Arrow metadata: 1 entry, key="ARROW:extension:name" (20 bytes), value="example.ext" (11 bytes). */
    unsigned char meta[4 + 4 + 20 + 4 + 11];
    int32_t n = 1, klen = 20, vlen = 11;
    memcpy(meta, &n, 4);
    memcpy(meta + 4, &klen, 4);
    memcpy(meta + 8, "ARROW:extension:name", 20);
    memcpy(meta + 28, &vlen, 4);
    memcpy(meta + 32, "example.ext", 11);

    int64_t val = 7;
    const void* c_bufs[2] = {NULL, &val};
    struct ArrowArray c0 = {1, 0, 0, 2, 0, c_bufs, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowArray* children[1] = {&c0};
    const void* struct_bufs[1] = {NULL};
    struct ArrowArray batch = {1, 0, 0, 1, 1, struct_bufs, children, NULL, ReleaseChildArray, NULL};
    struct ArrowSchema s0 = {"l", "ext_col", (const char*)meta, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    struct ArrowSchema* child_schemas[1] = {&s0};
    struct ArrowSchema schema = {"+s", "", NULL, 0, 1, child_schemas, NULL, ReleaseChildSchema, NULL};

    struct AdbcStatement stmt = {0};
    struct AdbcError error = ADBC_ERROR_INIT;
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS x", &ok_error));
    OK(driver.StatementBind(&stmt, &batch, &schema, &ok_error));
    struct ArrowArrayStream out;
    CHECK(driver.StatementExecuteQuery(&stmt, &out, NULL, &error) == ADBC_STATUS_NOT_IMPLEMENTED);
    CHECK(error.message && strstr(error.message, "extension"));
    error.release(&error);
    OK(driver.StatementRelease(&stmt, &ok_error));
  }

  /* Round-2 review (9b6d0eb): malformed bound schemas/arrays must be rejected before nanoarrow touches them. */
  {
    /* 1. Struct array with valid release callback, n_buffers=1, buffers=NULL. */
    int64_t val = 1;
    const void* c_bufs[2] = {NULL, &val};
    struct ArrowArray c0 = {1, 0, 0, 2, 0, c_bufs, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowArray* children[1] = {&c0};
    struct ArrowArray batch = {1, 0, 0, 1, 1, NULL, children, NULL, ReleaseChildArray, NULL};
    struct ArrowSchema s0 = {"l", "x", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    struct ArrowSchema* child_schemas[1] = {&s0};
    struct ArrowSchema schema = {"+s", "", NULL, 0, 1, child_schemas, NULL, ReleaseChildSchema, NULL};
    struct AdbcStatement stmt = {0};
    struct AdbcError error = ADBC_ERROR_INIT;
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS x", &ok_error));
    OK(driver.StatementBind(&stmt, &batch, &schema, &ok_error));
    struct ArrowArrayStream out;
    CHECK(driver.StatementExecuteQuery(&stmt, &out, NULL, &error) == ADBC_STATUS_INVALID_ARGUMENT);
    error.release(&error);
    OK(driver.StatementRelease(&stmt, &ok_error));
  }
  {
    /* 2. Int64 child array with valid release callback, n_buffers=2, buffers=NULL. */
    struct ArrowArray c0 = {1, 0, 0, 2, 0, NULL, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowArray* children[1] = {&c0};
    const void* struct_bufs[1] = {NULL};
    struct ArrowArray batch = {1, 0, 0, 1, 1, struct_bufs, children, NULL, ReleaseChildArray, NULL};
    struct ArrowSchema s0 = {"l", "x", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    struct ArrowSchema* child_schemas[1] = {&s0};
    struct ArrowSchema schema = {"+s", "", NULL, 0, 1, child_schemas, NULL, ReleaseChildSchema, NULL};
    struct AdbcStatement stmt = {0};
    struct AdbcError error = ADBC_ERROR_INIT;
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS x", &ok_error));
    OK(driver.StatementBind(&stmt, &batch, &schema, &ok_error));
    struct ArrowArrayStream out;
    CHECK(driver.StatementExecuteQuery(&stmt, &out, NULL, &error) == ADBC_STATUS_INVALID_ARGUMENT);
    error.release(&error);
    OK(driver.StatementRelease(&stmt, &ok_error));
  }
  {
    /* 3. Struct schema with n_children=1, children=NULL: rejected at bind; the caller keeps both. */
    const void* struct_bufs[1] = {NULL};
    struct ArrowArray batch = {1, 0, 0, 1, 1, struct_bufs, NULL, NULL, ReleaseChildArray, NULL};
    struct ArrowSchema schema = {"+s", "", NULL, 0, 1, NULL, NULL, ReleaseChildSchema, NULL};
    struct AdbcStatement stmt = {0};
    struct AdbcError error = ADBC_ERROR_INIT;
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS x", &ok_error));
    CHECK(driver.StatementBind(&stmt, &batch, &schema, &error) == ADBC_STATUS_INVALID_ARGUMENT);
    CHECK(batch.release && schema.release);
    error.release(&error);
    OK(driver.StatementRelease(&stmt, &ok_error));
  }
  {
    /* 4. StatementBindStream with malformed struct array (buffers=NULL). */
    struct BadStreamState bs;
    memset(&bs, 0, sizeof(bs));
    bs.child_schema = (struct ArrowSchema){"l", "x", NULL, 0, 0, NULL, NULL, ReleaseChildSchema, NULL};
    bs.child_schemas[0] = &bs.child_schema;
    struct ArrowArrayStream bad_stream = {BadStreamGetSchema, BadStreamGetNext, UnalignedError, UnalignedRelease, &bs};
    struct AdbcStatement stmt = {0};
    struct AdbcError error = ADBC_ERROR_INIT;
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT ? AS x", &ok_error));
    CHECK(driver.StatementBindStream(&stmt, &bad_stream, &error) == ADBC_STATUS_INVALID_ARGUMENT);
    error.release(&error);
    OK(driver.StatementRelease(&stmt, &ok_error));
  }

  /* Round-2 review (9b6d0eb): Count and EXPLAIN ANALYZE streams must be invalidated on prepare/re-execute. */
  {
    struct AdbcStatement stmt = {0};
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "EXPLAIN ANALYZE SELECT sum(x) AS s FROM base", &ok_error));
    struct ArrowArrayStream explain_stream;
    OK(driver.StatementExecuteQuery(&stmt, &explain_stream, NULL, &ok_error));
    /* Preparing invalidates the unread EXPLAIN ANALYZE stream. */
    OK(driver.StatementPrepare(&stmt, &ok_error));
    struct ArrowArray array;
    CHECK(explain_stream.get_next(&explain_stream, &array) == ECANCELED);
    AdbcStatusCode st_code = ADBC_STATUS_OK;
    const struct AdbcError* detail = driver.ErrorFromArrayStream(&explain_stream, &st_code);
    CHECK(detail && detail->message && st_code == ADBC_STATUS_CANCELLED);
    explain_stream.release(&explain_stream);

    /* Count stream from CREATE TABLE AS is invalidated by re-executing, without re-running DDL. */
    OK(driver.StatementSetSqlQuery(&stmt, "CREATE TABLE cnt_inv AS SELECT 1 AS x", &ok_error));
    struct ArrowArrayStream count_stream;
    OK(driver.StatementExecuteQuery(&stmt, &count_stream, NULL, &ok_error));
    OK(driver.StatementSetSqlQuery(&stmt, "SELECT x FROM cnt_inv", &ok_error));
    struct ArrowArrayStream query_stream;
    OK(driver.StatementExecuteQuery(&stmt, &query_stream, NULL, &ok_error));
    CHECK(count_stream.get_next(&count_stream, &array) == ECANCELED);
    st_code = ADBC_STATUS_OK;
    detail = driver.ErrorFromArrayStream(&count_stream, &st_code);
    CHECK(detail && detail->message && st_code == ADBC_STATUS_CANCELLED);
    count_stream.release(&count_stream);
    int64_t sum = 0;
    CHECK(ReadInt64Sum(&query_stream, &sum) == 1 && sum == 1);

    /* An already-delivered batch from EXPLAIN ANALYZE stays valid after re-execution invalidates the stream. */
    OK(driver.StatementSetSqlQuery(&stmt, "EXPLAIN ANALYZE SELECT sum(x) AS s FROM base", &ok_error));
    OK(driver.StatementExecuteQuery(&stmt, &explain_stream, NULL, &ok_error));
    struct ArrowArray kept_batch;
    CHECK(explain_stream.get_next(&explain_stream, &kept_batch) == 0 && kept_batch.length == 1);
    OK(driver.StatementPrepare(&stmt, &ok_error));
    CHECK(explain_stream.get_next(&explain_stream, &array) == ECANCELED);
    explain_stream.release(&explain_stream);
    CHECK(kept_batch.children[0]->length == 1);
    kept_batch.release(&kept_batch);
    OK(driver.StatementRelease(&stmt, &ok_error));
    CHECK(Update(conn, "DROP TABLE cnt_inv", NULL) == ADBC_STATUS_OK);
  }

  /* Round-2 review (9b6d0eb): cancelling CREATE TABLE AS preserves earlier script statements
     and never publishes the cancelled target table. */
  {
    struct AdbcStatement stmt = {0};
    OK(driver.StatementNew(conn, &stmt, &ok_error));
    OK(driver.StatementSetSqlQuery(
        &stmt,
        "CREATE TABLE kept_ddl AS SELECT 1 AS x; "
        "CREATE TABLE cancelled_ddl AS SELECT count(*) AS n FROM wide a, wide b, wide c",
        &ok_error));
    struct ExplainRun run = {&stmt, ADBC_STATUS_OK, 0};
    TestThread thread;
    CHECK(TestThreadCreate(&thread, RunExplain, &run) == 0);
    /* Wait until the first statement publishes kept_ddl before cancelling the script. */
    int kept_visible = 0;
    for (int i = 0; i < 60000 && !kept_visible && !__atomic_load_n(&run.finished, __ATOMIC_ACQUIRE); ++i) {
      struct ArrowSchema schema = {0};
      struct AdbcError error = ADBC_ERROR_INIT;
      const AdbcStatusCode status = driver.ConnectionGetTableSchema(conn, NULL, NULL, "kept_ddl", &schema, &error);
      if (status == ADBC_STATUS_OK) {
        schema.release(&schema);
        kept_visible = 1;
      } else {
        CHECK(status == ADBC_STATUS_NOT_FOUND);
        if (error.release) error.release(&error);
        TestSleepMilliseconds(1);
      }
    }
    CHECK(kept_visible);
    int cancelled = 0;
    for (int i = 0; i < 60000 && !cancelled && !__atomic_load_n(&run.finished, __ATOMIC_ACQUIRE); ++i) {
      struct AdbcError error = ADBC_ERROR_INIT;
      cancelled = driver.StatementCancel(&stmt, &error) == ADBC_STATUS_OK;
      if (error.release) error.release(&error);
      if (!cancelled) TestSleepMilliseconds(1);
    }
    CHECK(TestThreadJoin(&thread) == 0);
    CHECK(cancelled && run.status == ADBC_STATUS_CANCELLED);
    int64_t sum = 0;
    CHECK(QueryInt64Sum(conn, "SELECT x FROM kept_ddl", &sum) == 1 && sum == 1);
    CHECK(Update(conn, "SELECT * FROM cancelled_ddl", NULL) == ADBC_STATUS_INVALID_ARGUMENT);
    OK(driver.StatementRelease(&stmt, &ok_error));
    CHECK(Update(conn, "DROP TABLE kept_ddl", NULL) == ADBC_STATUS_OK);
  }

  /* Multi-row bound-parameter streams support StatementCancel (isolated) and ConnectionCancel. */
  {
    struct AdbcStatement held = {0}, multi = {0};
    OK(driver.StatementNew(conn, &held, &ok_error));
    OK(driver.StatementSetSqlQuery(&held, "SELECT x FROM base", &ok_error));
    struct ArrowArrayStream held_stream = {0};
    OK(driver.StatementExecuteQuery(&held, &held_stream, NULL, &ok_error));

    OK(driver.StatementNew(conn, &multi, &ok_error));
    OK(driver.StatementSetSqlQuery(&multi, "SELECT count(*) AS n FROM wide a, wide b, wide c WHERE a.x >= ?",
                                   &ok_error));
    const int64_t params[2] = {0, 1};
    struct ArrowSchema pschema = {0};
    struct ArrowArray parray = {0};
    MakeInt64Batch("p", params, 2, &pschema, &parray);
    OK(driver.StatementBind(&multi, &parray, &pschema, &ok_error));

    struct ArrowArrayStream out_stream = {0};
    OK(driver.StatementExecuteQuery(&multi, &out_stream, NULL, &ok_error));
    OK(driver.StatementCancel(&multi, &ok_error));
    struct ArrowArray batch = {0};
    CHECK(out_stream.get_next(&out_stream, &batch) == ECANCELED);
    out_stream.release(&out_stream);
    int64_t kept_sum = 0;
    CHECK(ReadInt64Sum(&held_stream, &kept_sum) == 3 && kept_sum == 6);

    /* ConnectionCancel stops both an open stream and a multi-row stream, leaving busy at zero. */
    OK(driver.StatementExecuteQuery(&held, &held_stream, NULL, &ok_error));
    OK(driver.StatementExecuteQuery(&multi, &out_stream, NULL, &ok_error));
    OK(driver.ConnectionCancel(conn, &ok_error));
    CHECK(out_stream.get_next(&out_stream, &batch) != 0);
    out_stream.release(&out_stream);
    held_stream.release(&held_stream);
    OK(driver.StatementRelease(&multi, &ok_error));
    OK(driver.StatementRelease(&held, &ok_error));
    struct AdbcError cancel_err = ADBC_ERROR_INIT;
    CHECK(driver.ConnectionCancel(conn, &cancel_err) == ADBC_STATUS_INVALID_STATE);
    if (cancel_err.release) cancel_err.release(&cancel_err);
  }
}

static void SharedDatabaseCatalog(struct AdbcDatabase* db) {
  struct AdbcConnection other = {0};
  OK(driver.ConnectionNew(&other, &ok_error));
  OK(driver.ConnectionInit(&other, db, &ok_error));
  int64_t sum = 0;
  CHECK(QueryInt64Sum(&other, "SELECT v FROM ingested", &sum) == 2 && sum == 30);
  OK(driver.ConnectionRelease(&other, &ok_error));
}

static void DatabaseOptionsAndHostDefaults(void) {
  struct AdbcDatabase db = {0};
  OK(driver.DatabaseNew(&db, &ok_error));
  OK(driver.DatabaseInit(&db, &ok_error));

  int64_t cpu = 0, io = 0, mem = 0, qmem = 0;
  OK(driver.DatabaseGetOptionInt(&db, "quixote.cpu_threads", &cpu, &ok_error));
  OK(driver.DatabaseGetOptionInt(&db, "quixote.io_threads", &io, &ok_error));
  OK(driver.DatabaseGetOptionInt(&db, "quixote.memory_limit", &mem, &ok_error));
  OK(driver.DatabaseGetOptionInt(&db, "quixote.query_memory_limit", &qmem, &ok_error));
  CHECK(cpu >= 1);
  CHECK(io == (cpu > 8 ? 8 : cpu));
  CHECK(mem > 0);
  CHECK(qmem == (mem >= 64 ? mem / 64 * 15 : 1));

  char buf[64] = {0};
  size_t len = sizeof(buf);
  OK(driver.DatabaseGetOption(&db, "quixote.cpu_threads", buf, &len, &ok_error));
  CHECK(len == strlen(buf) + 1);
  CHECK(strtoll(buf, NULL, 10) == cpu);

  /* Buffer-size query: length 0 returns required bytes including NUL. */
  size_t needed = 0;
  OK(driver.DatabaseGetOption(&db, "quixote.memory_limit", NULL, &needed, &ok_error));
  CHECK(needed > 1);

  struct AdbcError error = ADBC_ERROR_INIT;
  CHECK(driver.DatabaseGetOptionInt(&db, "quixote.unknown", &cpu, &error) == ADBC_STATUS_NOT_FOUND);
  error.release(&error);
  OK(driver.DatabaseRelease(&db, &ok_error));

  /* Explicit cpu_threads / memory_limit derive io_threads and query_memory_limit. */
  struct AdbcDatabase custom = {0};
  OK(driver.DatabaseNew(&custom, &ok_error));
  OK(driver.DatabaseSetOption(&custom, "quixote.cpu_threads", "2", &ok_error));
  OK(driver.DatabaseSetOption(&custom, "quixote.memory_limit", "67108864", &ok_error));
  OK(driver.DatabaseInit(&custom, &ok_error));
  OK(driver.DatabaseGetOptionInt(&custom, "quixote.cpu_threads", &cpu, &ok_error));
  OK(driver.DatabaseGetOptionInt(&custom, "quixote.io_threads", &io, &ok_error));
  OK(driver.DatabaseGetOptionInt(&custom, "quixote.memory_limit", &mem, &ok_error));
  OK(driver.DatabaseGetOptionInt(&custom, "quixote.query_memory_limit", &qmem, &ok_error));
  CHECK(cpu == 2 && io == 2 && mem == 67108864 && qmem == 15728640);
  /* By default a database keeps a quarter of its limit between queries. The address sanitizer turns that off, and so does zero. */
  int64_t kept = -1;
  OK(driver.DatabaseGetOptionInt(&custom, "quixote.kept_memory_limit", &kept, &ok_error));
  CHECK(kept == (SystemKeepsMemory() && !ADDRESS_SANITIZER ? 16777216 : 0));
  OK(driver.DatabaseRelease(&custom, &ok_error));
  const char* limits[] = {"0", "1048576"};
  for (int i = 0; i < 2; ++i) {
    struct AdbcDatabase keeping = {0};
    OK(driver.DatabaseNew(&keeping, &ok_error));
    OK(driver.DatabaseSetOption(&keeping, "quixote.memory_limit", "67108864", &ok_error));
    OK(driver.DatabaseSetOption(&keeping, "quixote.kept_memory_limit", limits[i], &ok_error));
    OK(driver.DatabaseInit(&keeping, &ok_error));
    OK(driver.DatabaseGetOptionInt(&keeping, "quixote.kept_memory_limit", &kept, &ok_error));
    /* Where nothing can be kept, the option says so. */
    CHECK(kept == (SystemKeepsMemory() ? strtoll(limits[i], NULL, 10) : 0));
    OK(driver.DatabaseRelease(&keeping, &ok_error));
  }

  struct AdbcDatabase wide = {0};
  OK(driver.DatabaseNew(&wide, &ok_error));
  OK(driver.DatabaseSetOption(&wide, "quixote.cpu_threads", "12", &ok_error));
  OK(driver.DatabaseInit(&wide, &ok_error));
  OK(driver.DatabaseGetOptionInt(&wide, "quixote.cpu_threads", &cpu, &ok_error));
  OK(driver.DatabaseGetOptionInt(&wide, "quixote.io_threads", &io, &ok_error));
  CHECK(cpu == 12 && io == 8);
  OK(driver.DatabaseRelease(&wide, &ok_error));
}

int main(void) {
  VersionNegotiation();
  DatabaseOptionsAndHostDefaults();
  /* Driver managers pass the whole URI when the scheme selects the driver. */
  {
    const char* accepted[] = {"quixote://", "quixote:", "quixote://:memory:", ":memory:", ""};
    for (size_t i = 0; i < sizeof(accepted) / sizeof(accepted[0]); ++i) {
      struct AdbcDatabase probe = {0};
      OK(driver.DatabaseNew(&probe, &ok_error));
      OK(driver.DatabaseSetOption(&probe, "uri", accepted[i], &ok_error));
      OK(driver.DatabaseRelease(&probe, &ok_error));
    }
    struct AdbcDatabase probe = {0};
    struct AdbcError uri_error = ADBC_ERROR_INIT;
    OK(driver.DatabaseNew(&probe, &ok_error));
    CHECK(driver.DatabaseSetOption(&probe, "uri", "quixote://somewhere", &uri_error) == ADBC_STATUS_INVALID_ARGUMENT);
    uri_error.release(&uri_error);
    OK(driver.DatabaseRelease(&probe, &ok_error));
  }
  struct AdbcDatabase db = {0};
  OK(driver.DatabaseNew(&db, &ok_error));
  OK(driver.DatabaseSetOption(&db, "quixote.cpu_threads", "2", &ok_error));
  struct AdbcError error = ADBC_ERROR_INIT;
  CHECK(driver.DatabaseSetOption(&db, "quixote.cpu_threads", "zero", &error) == ADBC_STATUS_INVALID_ARGUMENT);
  error.release(&error);
  OK(driver.DatabaseInit(&db, &ok_error));
  struct AdbcConnection conn = {0};
  OK(driver.ConnectionNew(&conn, &ok_error));
  OK(driver.ConnectionInit(&conn, &db, &ok_error));
  CHECK(driver.ConnectionSetOption(&conn, ADBC_CONNECTION_OPTION_AUTOCOMMIT, ADBC_OPTION_VALUE_DISABLED, &error) ==
        ADBC_STATUS_NOT_IMPLEMENTED);
  error.release(&error);

  LegacyErrorLeavesPrivateFields(&conn);
  QueriesDdlAndParameters(&conn);
  BulkIngest(&conn);
  Metadata(&conn);
  ReExecuteInvalidatesOnlyTheOldStream(&conn);
  CancelIsOwnedByOneStatement(&conn);
  BindingAndIngestRules(&conn);
  FailedBindingGivesBackTheQuery(&conn);
  SlicedParameters(&conn);
  FinishedWorkIsNotCancellable(&conn);
  ExplainAnalyzeIsOwnedByItsStatement(&conn);
  SmallMemoryLimit();
  ReplacedDataReleasesOutsideLocks(&conn);
  InvalidUnalignedAndExtensionParams(&conn);
  SharedDatabaseCatalog(&db);
  ReleaseOrder(&db);

  OK(driver.ConnectionRelease(&conn, &ok_error));
  OK(driver.DatabaseRelease(&db, &ok_error));
  puts("adbc_test passed");
  return 0;
}
