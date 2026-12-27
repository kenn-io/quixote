/* SPDX-License-Identifier: MIT */
/* The C interface of libquixote_lance, the shared library that reads Lance tables (rust/quixote_lance). Quixote loads it
 * when it opens the first table, so nothing else depends on Lance or on Rust. The two are built from the same source, and
 * QXL_ABI changes with every change here.
 *
 * Rows are numbered from 0 in the order of the table, without the deleted ones. A table is one version of it for as long
 * as it is open. */
#pragma once
#include <stddef.h>
#include <stdint.h>

#include "quixote/c_abi.h"

#ifdef __cplusplus
extern "C" {
#endif

#define QXL_ABI 1

typedef struct qxl_table qxl_table;
typedef struct qxl_reader qxl_reader;

/* What a call returns. After anything but QXL_OK, `*error` has a text for qxl_free_text. */
enum {
  QXL_OK = 0,
  QXL_IO = 1,          /* A file cannot be read, or its content is damaged. */
  QXL_NOT_FOUND = 2,   /* There is no table, or not this version. */
  QXL_UNSUPPORTED = 3, /* This version of Lance cannot read it. */
  QXL_INTERNAL = 4     /* A panic, or a call that breaks the rules below. */
};

uint32_t qxl_abi(void);
/* The version of Lance, for messages. Static. */
const char* qxl_lance_version(void);
void qxl_free_text(char* text);

/* `path` is a local directory. Version 0 is the latest. The cache for the metadata of pages and for dictionaries keeps up
 * to `cache_bytes`. Several threads can use a table at once. */
int qxl_table_open(const char* path, uint64_t version, uint64_t cache_bytes, qxl_table** out, char** error);
void qxl_table_close(qxl_table* table);
uint64_t qxl_table_version(const qxl_table* table);
/* The columns of the table, as the fields of a struct. */
int qxl_table_schema(const qxl_table* table, struct ArrowSchema* out, char** error);
/* The table is a list of fragments. This is the first row of each and, as the last entry, the number of all rows. The
 * array has one entry more than there are fragments and lives as long as the table. */
const uint64_t* qxl_table_starts(const qxl_table* table, size_t* fragments);
/* About how much the cache holds now. */
uint64_t qxl_table_cached_bytes(const qxl_table* table);

/* Reads some of the columns, given by their place in the schema, in this order. There has to be at least one. A reader
 * keeps the table open. Only one thread can use it at a time. It decodes on that thread, and reads files on up to four of
 * its own. */
int qxl_reader_open(const qxl_table* table, const uint32_t* columns, size_t count, qxl_reader** out, char** error);
void qxl_reader_close(qxl_reader* reader);
/* Ends what the reader was at, and starts with the rows [begin, end) of one fragment, in batches of about `batch_rows`. */
int qxl_reader_range(qxl_reader* reader, uint64_t begin, uint64_t end, uint32_t batch_rows, char** error);
/* The same with the rows of these numbers, which have to increase. They come in one batch. */
int qxl_reader_rows(qxl_reader* reader, const uint64_t* rows, size_t count, char** error);
/* The next batch, as a struct array of the columns. Released already (`release` is null) after the last one. */
int qxl_reader_next(qxl_reader* reader, struct ArrowArray* out, char** error);

#ifdef __cplusplus
}
#endif
